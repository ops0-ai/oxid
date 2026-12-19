# Design: Terraform modules

Status: revised for the product owner's decision that the next release supports modules fully:
local, registry, git and https sources, so that real registry modules run unchanged. References
are to `main` at 482cf47 (d3ce371 plus `oxid state export`). Oxid follows OpenTofu 1.11.5
(`OPENTOFU_LANGUAGE_VERSION`, `src/config/loader.rs:50`).

## 1. Goal and definition of done

A configuration that calls these modules (eks is a stretch goal and does not gate the release)
at the pinned versions plans, applies, re-plans with no changes and destroys under Oxid, and `oxid plan --json` agrees with `tofu show -json` on
addresses, actions and known values (section 10):

| Module (registry address) | Version | Commit the registry resolves to |
| --- | --- | --- |
| terraform-aws-modules/vpc/aws | 6.9.0 | de96717f (tag v6.9.0) |
| terraform-aws-modules/s3-bucket/aws | 5.18.0 | 65413dde |
| terraform-aws-modules/iam/aws `//modules/iam-user`, `//modules/iam-role` | 6.12.0 | b14e67d7 |
| terraform-aws-modules/security-group/aws (root and `//modules/http-80`) | 6.0.0 | 58d8e895 |
| terraform-google-modules/network/google | 18.4.0 | 42394da3 |
| Azure/avm-res-network-virtualnetwork/azurerm | 0.23.0 | 874b2d1c |
| terraform-aws-modules/eks/aws (stretch goal) | 21.30.2 | 25c846a3 |

The nested registry modules they call come along: terraform-aws-modules/kms/aws 4.0.0 (from eks)
and Azure/avm-utl-interfaces/azure 0.10.0 (from the Azure module). terraform-google-modules/cloud-dns/google
`~> 7.2` (7.2.1 today) is called only by the google package's `private-service-connect` and `foundation/network`
submodules, which the root network module does not reach. In v6 the iam package renamed `iam-assumable-role` to
`iam-role`; the v6 module is the target.

Everything below is one release. Tracks land on `main` one by one while the loader keeps refusing
`module` blocks (`src/config/loader.rs:37-44`); the last track lifts the refusal. Each new construct
that also works at the root stays refused at load until the track that executes it lands (section
8), so `main` never plans a configuration it would get wrong.

## 2. Feature inventory

Method: each module in the table, and the kms, avm-utl-interfaces, cloudposse/label/null and
hashicorp/dir/template modules, was downloaded as a GitHub tarball (codeload, no `.git`) of the tag or commit above and read,
never run (cloud-dns, reached only through one google submodule, was not read). The counts
cover the module's own `.tf` files, not `examples/`, `tests/`, `wrappers/` or generator
directories (security-group's `generate/` is a maintainer tool, so its `templatefile` and `file`
calls do not count). "Oxid today" is `main` at 482cf47.

### 2.1 Language

| Feature | Used by | Oxid today | Track |
| --- | --- | --- | --- |
| `module` blocks with local sources (`./modules/x`, `../../`, `../_user_data`); every target is itself called through one | eks, s3-bucket, security-group (each of its 53 `modules/*` calls `../../`), google, Azure | refused, `src/config/loader.rs:37-44`; the parser turns `count`/`for_each` into inputs and drops nested blocks, `src/hcl/parser.rs:612-630` | T2, T4, T5 |
| Registry sources inside modules | eks (kms 4.0.0), Azure (avm-utl-interfaces 0.10.0), two google submodules (cloud-dns `~> 7.2`) | none | T8 |
| `count` / `for_each` on module calls | eks, s3-bucket, Azure, google | see first row | T5 |
| `count` / `for_each` on data sources | eks 47, iam 39, s3-bucket 30, vpc 11, Azure 3, google 1 | refused, `src/dag/resource_graph.rs:194-199` | T5 |
| `count` depending on a data source (`length(var.azs)` with `azs` from `data.aws_availability_zones` in vpc's own examples) | vpc (`count` at main.tf:146; the local `nat_gateway_count`, :1203, used by `count` at :325) | evaluated before any data source is read, so it errors, `src/dag/resource_graph.rs:484-495` | T5, T6 |
| `for_each` over a child's output (`module.interfaces.role_assignments_azapi`) | Azure (main.interfaces.tf:41, :71) | `module.*` bails, `src/executor/eval.rs:582-584` | T4, T5 |
| `dynamic` blocks | eks 169, s3-bucket 89, iam 79, google 30, vpc 23, security-group 1; `iterator` in google | refused, `src/hcl/parser.rs:307`, `:846-849` | T2, T4 |
| `moved` blocks, also inside child modules and for module calls (`module.gcr` to `module.gcr[0]`) | eks (4 submodules), iam (iam-user, iam-group), Azure, google | refused, `src/hcl/parser.rs:84-86`, `src/hcl/json_parser.rs:66-71` | T2, T6 |
| `removed` blocks with `lifecycle { destroy = false }` | Azure, avm-utl-interfaces | same | T2, T6 |
| `lifecycle { precondition }` on resources | s3-bucket 8, Azure 3, eks 1, google 1, avm-utl-interfaces 1 | refused, `src/hcl/parser.rs:399-402` | T2, T6 |
| `lifecycle { postcondition }` | none of these | same | T2, T6 |
| `lifecycle.replace_triggered_by` | Azure peering submodule (6) | refused, `src/hcl/parser.rs:393-395` | T2, T6 |
| `ignore_changes` with nested paths (`scaling_config[0].desired_size`) | eks | refused, `src/hcl/parser.rs:429-433`; `apply_ignore_changes` is top-level only, `src/executor/engine.rs:4248` | T2, T6 |
| `terraform { provider_meta "…" { … } }` (`"aws"` with `user_agent`; google uses `"google"`/`"google-beta"` with `module_name`) | vpc, s3-bucket, iam, eks, google, security-group (root only) | refused, `src/hcl/parser.rs:135` | T2 |
| Template directives (`%{ if }` in eks; `%{ for }` in none) and `~` strip markers on directives (12) and on interpolations (5: `pre_bootstrap_user_data`, `post_bootstrap_user_data`, `bootstrap_extra_args`) in eks's `templates/*.tpl`, through `templatefile` | eks | directives refused, `src/hcl/parser.rs:686-688`, `src/executor/eval.rs:506`; an interpolation's `strip` is dropped, `src/hcl/parser.rs:682-684` | T2, T4 |
| Argument expansion `f(list...)` | cloudposse/label/null (`descriptors.tf:25`, a CI compatibility case) | refused, `src/hcl/parser.rs:713-718` | T2, T4 |
| `terraform_data` (built-in `terraform` provider) | Azure (telemetry, peering triggers), avm-utl-interfaces | refused, `src/executor/engine.rs:2110-2114` | T6 |
| `nullable = false`: a null input takes the default | eks 101, security-group 265, Azure 36, s3-bucket 19 | root semantics only (null errors), `src/executor/eval.rs:1969-1974` | T4 |
| Variable `validation` on inputs that are unknown at plan | security-group 108, Azure 41, google 10, s3-bucket 1 | an unknown condition errors, `src/executor/eval.rs:1988-1993` | T4 |
| `optional(type, default)` | all seven targets (kms uses `optional` only without defaults) | supported, `src/executor/eval.rs:2160-2181`; an unknown value fails conversion (`convert_to_type` passes only null, `:2053`) | T4 |
| `sensitive = true` outputs read by a caller | iam (3), kms | marks were per workspace (`Marks`, `src/executor/marks.rs`); since 0003 step 5 they are on values, and T4 carries them across module boundaries | T4 |
| `file`, `fileexists`, `templatefile` with `path.module` / `path.root` | Azure, avm-utl-interfaces, eks | not built in; `path.module` is the root, `src/executor/eval.rs:569-573` | T3, T4 |
| `provider = google-beta` and other non-default providers in children | google | supported at the root | T5 |
| IPv6 `cidrsubnet` / `cidrhost` | vpc (when `enable_ipv6`), eks (`modules/_user_data/main.tf:52`), Azure validations | IPv4 only, `src/executor/eval.rs:1886-1902` | T3 |
| `azapi_resource.body` and other dynamically typed attributes | Azure, avm-utl-interfaces | encoded as plain msgpack, `src/provider/protocol.rs:1413`; `coerce_value_to_cty_type` passes `"dynamic"` through, `src/executor/engine.rs:3633` | T9 |
| `provider` blocks in a child | none of these (Terraform supports them as legacy) | parse; never reach a child today | T5, T6 |
| `-target=module.x` | used by operators, not modules | targets match resource addresses only, `src/executor/engine.rs:3673-3689` | T6 |
| `try` / `can` | every target uses one or both | supported, `src/executor/eval.rs:1124-1150` | — |
| `check`, `import` blocks, `terraform_remote_state`, `ephemeral` variables, outputs and resources, provisioners | none of these modules | refused (`src/hcl/parser.rs:84-87`, `:480`, `:553`, `:308`; engine.rs:2110-2114) | stay refused |

`self` appears only as an attribute name (eks, vpc) or a string (`"self"` in security-group and
s3-bucket), never as a reference. Override files, `provider::` functions and
`-var` into children appear in none. The nested modules add nothing new: kms has 20 `dynamic`
blocks and 3 data sources with `count`/`for_each`; avm-utl-interfaces 8 `nullable = false`, 15
validations and 3 data sources with `count`/`for_each`; null-label 5 validations. null-label and
template-dir also use P1 functions (`coalescelist`, `title`, `trimsuffix`; `templatefile`,
`setunion`, `sha1`). s3-bucket's `...` at `modules/file-system/main.tf:568` is `for` grouping,
which Oxid supports.

### 2.2 Built-in functions

`BUILTINS` (`src/executor/eval.rs:1304-1353`) has 48 names; `try` and `can` are handled before it
(`:1124-1150`). OpenTofu 1.11.5 has 121 (`tofu metadata functions -json`), each also reachable as
`core::<name>`. 71 are missing (`issensitive` is named in `src/executor/marks.rs:315`, deleted since by 0003, but not in
`BUILTINS`, so `check_static` refuses it at `src/executor/eval.rs:1235`).

| Priority | Functions | Why |
| --- | --- | --- |
| P1, used by the target modules or their nested modules | `base64decode` (eks), `base64encode` (eks, google), `coalescelist` (eks, iam, vpc, google, kms), `file` (Azure, avm-utl-interfaces), `fileexists` (same), `formatlist` (eks, vpc, google), `plantimestamp` (Azure, avm-utl-interfaces), `pow` (Azure), `range` (eks, google), `setproduct` (security-group), `setunion` (avm-utl-interfaces), `sha1` (Azure, avm-utl-interfaces), `templatefile` (eks), `title` (s3-bucket), `trimprefix` (iam), `trimsuffix` (vpc), `uuidv5` (avm-utl-interfaces), `basename` (avm-utl-interfaces); IPv6 in `cidrhost`/`cidrsubnet` | the definition of done |
| P2, used by their examples, by local-only compatibility modules (cloudposse/label/null, hashicorp/dir/template) or common in root configs | `chomp`, `md5`, `filemd5`, `formatdate`, `timeadd`, `timestamp`, `setintersection`, `fileset`, `filebase64`, `filesha1`, `filesha256`, `filesha512`, `filebase64sha256`, `filebase64sha512`, `sha256`, `sha512`, `base64sha256`, `base64sha512`, `issensitive`, `templatestring`, `abs`, `ceil`, `floor`, `log`, `parseint`, `signum`, `index`, `sort`, `setsubtract`, `transpose`, `matchkeys`, `chunklist`, `cidrsubnets`, `indent`, `strrev`, `urlencode`, `yamlencode`, `yamldecode`, `csvdecode`, `textencodebase64`, `textdecodebase64`, `base64gzip`, `timecmp`, `dirname`, `abspath`, `pathexpand`, `uuid` | the rest of the everyday library |
| P3, rare or OpenTofu-only | `bcrypt`, `rsadecrypt`, `base64gunzip`, `urldecode`, `cidrcontains`, `ephemeralasnull` (identity without ephemeral values) | completeness |

`provider::<p>::<f>` functions stay an "unknown function" error.

## 3. Model

**Configuration tree.** Each module call loads into a child `WorkspaceConfig`. Expressions are not
rewritten and nothing is flattened. A child has its own variables, locals, outputs, resources,
data sources, `required_providers` and `provider` blocks.

**Addresses.** A module instance path is written as tfstate's `module` field: `""`,
`module.net`, `module.net[0].module.sg`, `module.net["a"]`. An object's address is the path plus
`[data.]type.name[key]`. State rows, locks, journal rows, history, plans and plan JSON use this
address unchanged. One parser and printer, `src/config/address.rs` (T1), replaces every ad hoc
split that assumes a root address; today these are `src/executor/engine.rs:393`, `:588`, `:3946`,
`:3949`, `:4103-4108`, `:4205-4208`, `:4347`, `src/executor/eval.rs:222`,
`src/output/formatter.rs:213-224`, `:784-799`, `:820-823`, `:879`, `src/main.rs:1483`, `:1587`,
`:2923-2944` and `src/dag/resource_graph.rs:241`, `:303`. `ResourceAddress`
(`src/config/types.rs:518-523`, `:532-598`, `:600-604`) has no callers and its `parse` cannot
read `module.x[0]`; it is deleted (`ResourceIndex`, `:526-530`, stays). `src/config/types.rs` is
T2's, so T2 deletes it; T1 adds `address.rs` and leaves `types.rs` alone. The ad hoc splits listed
above move to the parser in the track that owns each file (T6 for `engine.rs`, `eval.rs` and the
`main.rs` commands it lists, T5 for `resource_graph.rs`, T7 for `formatter.rs`); T1 moves
`parse_instance_address` and `export_tfstate`.

**Schema.** `module_path` already exists on `resources` and `resource_outputs`
(`src/state/schema.rs:42`, `:73`; `src/state/postgres_schema.rs:41`, `:72`, with an index at
`schema.rs:154` and `postgres_schema.rs:139`). No migration. Root rows keep `module_path = ""`.

**Scopes.** Evaluation has one scope per module instance. A scope knows its configuration, its
module path, its caller scope and the instance key it was called with, and the call's argument
expressions. Module variables and outputs are not graph nodes; like locals today they are
expressions resolved on demand, and graph edges pass through them.

## 4. Design

### 4.1 Loading and syntax (T2)

| Concern | Rule (OpenTofu) | Integration point |
| --- | --- | --- |
| Module call | Reserved arguments: `source`, `version`, `count`, `for_each`, `depends_on`, `providers`. Anything else is an input. `version` only with a registry source. Deliberate gaps, refused with a named error: OpenTofu 1.8+ early evaluation (variables and locals in `source`/`version`), OpenTofu 1.11's `lifecycle { enabled }` on calls, and the `_ {}` escape block; any other nested block is an error. | `parse_module_block`, `src/hcl/parser.rs:595-642`; tf.json, `src/hcl/json_parser.rs:10-19` |
| Local source | `./` or `../`, resolved against the calling module's directory. Inside a remote package it may not leave the package root. Recursion rejects cycles and caps nesting at 64. | `parse_directory`, `src/hcl/mod.rs:13` |
| Variable values | Only the root reads `.tfvars`, `TF_VAR_*`, `-var` and `-var-file`. Split that step out of `parse_directory` so a child directory is parsed without it. | `src/hcl/mod.rs:77-102` |
| Override files | As in the root: still refused, in a child too. | `src/hcl/mod.rs:44-55` |
| `dynamic "x" { for_each, iterator, content }` | Becomes an expression yielding a list of block objects, each evaluated with the iterator bound to `{key, value}`. Static `x` blocks and dynamic ones concatenate in source order. Nested `dynamic` inside `content` works. `labels` is refused. A single-nesting block takes a list of zero or one. HCL and tf.json. | `src/hcl/parser.rs:307`, `:846-849`; `add_nested_block`, `:358-378`; `collect_block_paths`, `:348` |
| `moved { from, to }`, `removed { from, lifecycle { destroy } }` | Parsed into the module's `WorkspaceConfig`; addresses are relative to the module. | `src/hcl/parser.rs:84-86`, `src/hcl/json_parser.rs:66-71` |
| `lifecycle` | Adds `precondition` and `postcondition` blocks, `replace_triggered_by` (references), and `ignore_changes` paths (`a[0].b`, `a["k"]`). | `parse_lifecycle_block`, `src/hcl/parser.rs:380-441`; `LifecycleConfig`, `src/config/types.rs:172-177` |
| Template directives | `if`/`else`/`endif` and `for`/`endfor`, from hcl-rs's template elements, into structured `TemplatePart`s that replace the never-built `TemplatePart::Directive` (matched at `src/dag/validation.rs:201`, `src/dag/resource_graph.rs:761`, `src/executor/eval.rs:506`, `src/executor/marks.rs:457`), with the `~` strip markers of directives and of interpolations (dropped today, `:682-684`). | `parse_template`, `src/hcl/parser.rs:675-695`; `TemplatePart`, `src/config/types.rs:383-387` |
| Argument expansion | `f(a, list...)` parses into the call with its last argument marked for expansion. | `src/hcl/parser.rs:713-718` |
| `provider_meta` | Accepted and ignored: providers get the all-null value they get today (`build_provider_meta`, `src/provider/protocol.rs:1247`). It only feeds the AWS provider's User-Agent. | `src/hcl/parser.rs:135` |
| `configuration_aliases` | Parsed (ignored today, `src/hcl/parser.rs:193`). | `RequiredProvider`, `src/config/types.rs:134-137` |
| YAML modules | Stay refused. `yaml_to_workspace` turns them into `ModuleRef`s (`src/config/yaml_converter.rs:25-40`), and only the generic refusal (`src/config/loader.rs:37-44`) stops them, so T10 keeps a YAML-only refusal when it lifts that one. | `src/config/loader.rs` |

As built in T2 (where the design was unclear or wrong against the code, the safer reading):

- **Strip markers** are applied when the template is parsed: a `~` trims the adjacent literal, which
  is static, so the result is the same as applying it at evaluation. In a quoted string they trim
  all whitespace, newlines included, as OpenTofu does (`tofu console`: `"a  \n\n  ${~ "x" ~}  \n\n b"`
  is `"axb"`; hcl-rs's own evaluator stops at the first newline). (Corrected in T4: in heredocs,
  template files and `.tf.json` strings hclsyntax makes each line a token, so a marker trims only
  the adjacent line.) So there is no `strip` flag: neither
  `TemplatePart::Interpolation` nor the directives carry one, and T4's `eval_template` only evaluates
  `TemplatePart::If { condition, then_parts, else_parts }` and `TemplatePart::For { key_var,
  value_var, collection, body }`. Interpolation strip markers therefore work at the root from T2
  on (a behaviour fix in the CHANGELOG); `TemplatePart::expressions()` lists a part's expressions
  for the reference walkers, and `Expression::walk` visits every nested expression.
- **`dynamic` blocks.** `Expression::DynamicBlocks { for_each, iterator, content }`, where `content`
  is the `content` body as a map literal. A block name given only by one `dynamic` block has the
  `DynamicBlocks` as its value; with several blocks of one name the value is a `Value::List` in
  source order whose `dynamic` elements are `Value::Expr(DynamicBlocks)`, which T4 splices into the
  list (a static block alone stays a map, as before). `dynamic "lifecycle"`, `"provisioner"` and
  `"connection"` are refused, as in OpenTofu.
- **`provider_meta`** is accepted and dropped: no `WorkspaceConfig.provider_meta` field, since nothing
  would read it (section 12 never sends the values).
- **`resolve_source(source, version, caller_dir, package_root: Option<&Path>)`**: T2 has no
  manifest to pass, so the last parameter is the remote package root a local path may not leave
  (always `None` until T8, tested directly). T8 adds the manifest. A `version` on a local source is
  refused here, at load.
- **`load_tree` and `load_workspace`** share one private loader: the module refusal comes before any
  child is loaded, so the error a user gets for a modular configuration is unchanged whatever its
  sources. The YAML-module refusal is in place already, also under the test switch and in
  `load_tree`. The load-time refusals of section 8 are `refuse_unsupported` in
  `src/config/loader.rs`, over the whole tree; `eval.rs` also refuses `DynamicBlocks`,
  directives and `expand_last`, since map keys are parsed again at evaluation and never pass the
  loader.
- **Module calls** also refuse the arguments `lifecycle`, `_` and `locals` (reserved names; tf.json
  gives blocks as attributes) and duplicate call names. A child's `root_dir` is the root's
  (`path.root`); its `path.module` is `ModuleRef::dir`.
- **`moved`/`removed` addresses** must parse as a managed resource (instance) or a module
  (instance) with `config::address`; T6 checks the rest. `ignore_changes` paths are stored as
  written (a legacy `a.0.b` as `a[0].b`) after checking that each is a name followed by names and
  literal keys.
- **An argument and a block of one name** in one body are refused (OpenTofu refuses them in native
  syntax): otherwise one replaced the other silently. In tf.json, where static blocks are
  arguments, this refuses `"ingress": [...]` beside `"dynamic": {"ingress": ...}`, which OpenTofu
  accepts with the schema; write them all under `dynamic` (T4 may lift it with the schema). A
  second `lifecycle` block is refused, since it replaced the first and its conditions.
- **Left for T4** when it lifts the refusals: `check_static` (`src/executor/eval.rs`) refuses
  directives, argument expansion and `DynamicBlocks` (so `try`/`can`, which run it first, never
  take those refusals for an ordinary failure) and must walk them instead; plan JSON's reference
  collectors in `src/executor/engine.rs` (`expr_to_config_json`, `collect_expr_refs`, T6's) skip
  directives and `DynamicBlocks`. Map keys and reference index strings (`a[f(l...)]`) are kept as
  text and parsed again at evaluation; the loader (`refused`) and `check_static` parse them too
  (`types::reference_indexes`), and `eval_expr`/`eval_template` refuse them there as well. In tf.json, an object key `dynamic`
  anywhere below a resource, data source, provider or `content` body
  (`"features": {"dynamic": ...}`) is refused: only the schema tells a nested block from a map
  argument, so it was sent as an argument (and dropped for providers); T4 decides it with the
  schema; meta-arguments (`count`, `for_each`, `depends_on`, `provider`) are not checked. Keys in
  `.tfvars.json` are escaped, as JSON keys are literal. A child's
  `workspace_name` is empty: T4 gives `terraform.workspace` the root's in every module.
  `removed.from` with an instance key, labels on `moved`/`removed` and a second `lifecycle` in
  `removed` are refused at parse. A legacy index `a.0` is written `a[0]` wherever an address
  is read from an expression in `.tf` (`depends_on`, `ignore_changes`, `moved`); before T2
  `depends_on = [x.a.0]` meant all of `x.a`. A `depends_on` index waits for that instance, or for
  the whole resource when it has no such instance (before, it then waited for nothing). `provider_meta` is accepted with a warning
  that it is ignored.
- **Notes for T4:** `error_message` in variable validations and conditions is kept as template
  source (`expr_to_string`) and must be evaluated as a template, as OpenTofu does. The tree has
  no cap on the total number of module instances (only depth 64): a configuration whose calls
  fan out (each module calling several others, 64 deep) loads exponentially many children; cap
  the total (OpenTofu has none either, so a generous one) when instances expand.
- **`try`/`can` catch only genuine failures.** The evaluator raises typed errors (`eval.rs`):
  `Unsupported` for what oxid does not evaluate yet (dynamic blocks, directives, argument
  expansion, format flags/width/precision and `%b %o %x %X %e %g`, IPv6 CIDR functions, `self`
  and `module.*` references) and `InvalidReference` for what OpenTofu rejects before evaluating
  (`count.index` without `count`, `each` without `for_each`, `terraform.x` other than
  `workspace`, a variable with no value). `try` and `can` re-raise both (`is_uncatchable`); T3
  and T4 must raise `Unsupported` for anything they leave out, and lift it where they add the
  feature. Index text in references (`a[expr]`) is now parsed at load, by the loader and by
  `check_static`. A `depends_on` entry must parse as a resource address (a literal key, nothing
  after it). In tf.json, object keys holding `${` or `%{` are templates, as in OpenTofu, and the
  `dynamic` refusal matches only a value shaped like dynamic blocks (labels to bodies with
  `for_each` or `content`, also as a list of label objects). A tf.json variable `default` is
  literal (no templates in values or keys), as in OpenTofu. `InvalidReference` also covers a
  name with no attribute (`try(foo, ...)`, `try(var, ...)`) and a cycle between locals;
  `path.x` and `terraform.workspace` traverse what follows them. Still open, for the tracks
  that own the code: an attribute a provider schema does not define is a plain (catchable)
  error, where OpenTofu checks it against the schema before evaluating (T6); builtins oxid
  implements only partly give `try` fallbacks where OpenTofu gives values (`element` with a
  negative index, negative or zero-padded CIDR numbers, RE2-only regex syntax, `%v` of null,
  a bool index into a map, numbers beyond f64) and two give values where OpenTofu errors
  (`" 5" + 1`, `split("", s)`): T3 implements or raises `Unsupported` for each; and
  `check_workspace_static` runs only in `oxid validate`, so an undeclared name on a branch
  plan never takes (`true || var.nope`) is not reported by `plan` (T4/T6).
- **Instance keys stay unescaped** (the question T1 left to T2): escaping would change state
  addresses, which are T1's and T6's; T1's import refusal of keys holding `"` or `\` stands.

### 4.2 Evaluation (T3, T4)

- **Variables of a child.** `var.x` evaluates the call's argument in the caller's scope, with the
  caller's instance (`count.index`, `each.*` of the module instance). Then, as OpenTofu: a missing
  argument takes the default; a missing one without default errors; an undeclared argument
  errors; a null argument to `nullable = false` takes the default (null without one is an error);
  the value converts to the type, and an unknown value or unknown part passes conversion
  (`convert_to_type`, `src/executor/eval.rs:2051`); `validation` runs when its condition is known
  and otherwise at apply, where it must be known (today unknown errors, `:1988-1993`). Root
  variables keep `build_variable_defaults` (`:1951`).
- **Outputs of a child.** `module.c.o`, `module.c[0].o`, `module.c["k"].o`, `module.c[*].o`,
  `module.c` (an object of outputs; a list with `count`, a map with `for_each`). A child output's
  `precondition`s are checked as root outputs are (`check_output_preconditions`, `:2010`), and its
  `depends_on` adds edges for whatever reads it.
- **Resolution.** `resolve_reference` (`:519-600`) looks up `var`, `local`, resources and data
  sources in the current scope; resource state keys are full addresses, so `resource_states`
  stays one map. `path.root` is unchanged; `path.module` is the module's `Dir` (4.7), which is
  relative to the working directory and normalized without a leading `./`, so run from the
  configuration directory it is the string OpenTofu gives (`modules/x`, `.terraform/modules/vpc`).
  `self` is bound in
  postconditions only.
- **Marks.** Replaced by design 0003 (T4a): marks are carried on values, and `marks.rs` was
  deleted in its step 5. A child's `var.x` takes the marks of the argument's value, and an
  output's value carries its marks back to the caller (an output declared `sensitive` marks its
  whole value); `refuse_sensitive_for_each` (`src/dag/resource_graph.rs`, from the value's own
  mark) covers module `for_each`; `configured_marks_of` (`src/executor/engine.rs`), which `oxid
  state export` uses, takes full addresses; `issensitive(x)` reads the value's mark (0003,
  section 11).
- **Templates.** `eval_template` (`:483-514`) renders directives and strip markers.
  `templatefile(path, vars)` parses the file as a template and evaluates it with only `vars`
  bound; `templatestring` likewise. Both live in `eval.rs` because they need the evaluator.
- **Functions.** T3 adds a new `src/executor/functions.rs` with every function in 2.2 except
  `templatefile`, `templatestring` and `issensitive`; `builtin()` (`:1475`) falls back to it and
  `BUILTINS` lists the new names. T3 also moves the CIDR helpers (`parse_cidr` to `cidrhost_impl`,
  `:1886-1946`, and their arms at `:1679-1695`) into `functions.rs` and adds IPv6 there. `core::name` maps to `name`. File functions read paths relative to the working
  directory, as Terraform does; `path.module` and `path.root` are working-directory-relative, so
  `"${path.module}/f"` works under `-c dir`. `plantimestamp()` is the plan's start time, saved in
  the plan so apply sees the same value; `timestamp()` and `uuid()` are unknown during plan, as in
  Terraform, so `FnEnv` carries the phase (plan or apply) besides the timestamp. Every file a
  function reads during plan is recorded (path and SHA-256) for saved plans (4.4). T3 defines
  `FnEnv` with defaults, T4 threads it through `EvalContext`, and T6 supplies the real time and
  phase and saves the log. New dependencies: `md-5` and `sha1` (RustCrypto, like `sha2`), the `v5` feature of
  `uuid`, `csv` for `csvdecode`, `encoding_rs` for `textencodebase64`/`textdecodebase64`, `bcrypt`
  and `rsa` for P3. `serde_yaml`, `base64`, `flate2`, `chrono` and `glob` are already
  dependencies; `yamlencode` gets its own emitter, because its bytes must match OpenTofu's in plan
  values and `serde_yaml` formats differently.
- **As built in T3.** `functions::call(name, &[Json], &FnEnv)` and `functions::is_function`;
  `FnEnv { plan_timestamp, phase }` (`FnEnv::new(phase, ts)`; the log of files read for
  saved plans is left to T6, which has a reader for it). Until T4 threads it,
  `builtin()` passes `FnEnv::default()`, whose missing phase makes `timestamp`, `uuid`, `bcrypt`
  and `plantimestamp` raise `Unsupported`; `bcrypt` is phase-dependent too (OpenTofu makes it
  unknown during plan). `templatefile`, `templatestring` and `issensitive` are listed and raise
  `Unsupported` for T4. Arithmetic moved to `src/executor/number.rs` (cty's 512-bit floats; a
  result oxid cannot hold exactly raises `Unsupported`, and so does a quotient of two integers
  not exact in 64 bits, since cty holds integers from functions to 64 bits and oxid does not
  track where a number came from; T4/T6 could lift that by carrying precision with values); `yamlencode`/`yamldecode` drive libyaml
  through the one `unsafe` module, `src/executor/libyaml.rs`. Every string an expression or a
  function yields is NFC, as in cty. New dependencies: `md-5`, `sha1`, `rsa`, `num-bigint-dig`,
  `num-traits`, `num-integer`, `unicode-segmentation`, `unicode-normalization`, `unsafe-libyaml`
  (all already in Cargo.lock) and `bcrypt`; `serde_json` gains `float_roundtrip`. Not `csv`,
  `encoding_rs` or the `v5` feature of `uuid`: Go's CSV reader, the three supported text
  encodings and UUIDv5 are a few lines each. Oxid cannot tell a list from a set, so `index` and
  `element` accept a set (OpenTofu errors) and `setproduct` refuses when the result's order
  would depend on it (so `setproduct(["b", "a"], ["x"])` is refused: `["x"]` might be a set).
  Left to T6: values from providers are read as their shortest decimal, where OpenTofu holds a
  provider's float to 53 bits. Left to T4/T6: a function with an argument that holds an unknown
  is wholly unknown (`call_function`), where OpenTofu keeps what it can (`chunklist`, `concat`,
  `keys`, ...); only `length` of a map with unknown values is known today (not of a list,
  which oxid cannot tell from a set whose unknown elements may merge). `log` gives only
  `log(1, b)` for b > 1 and `log(b, b)` (Go's `math.Log` is not reproduced) and `pow` only
  whole and half powers (Go's `math.Pow` is ported for those). Text with a code point Unicode
  15.0 (Go 1.24's) does not assign is refused by case mapping, `title`, regexes, grapheme
  clusters and set ordering (`src/executor/unicode15.rs`, from `scripts/gen-unicode15.py`).
  For T2: a fractional number literal of 17 or more significant digits
  (`1.0000000000000001`, `0.30000000000000001`) rounds silently to an f64, a literal `-0` is
  read as `0` (OpenTofu keeps the negative zero), and literals at or past 2^64 do not parse,
  because hcl-rs gives no source text; whole literals past 64 bits are refused (in .tf.json
  only beyond -2^63, which serde rounds into range first). HCL's parser also accepts the
  `\f` and `\a` escapes in strings, which OpenTofu rejects. Until T6 supplies the phase,
  every call passes an empty `FnEnv`, so `timestamp`, `uuid`, `bcrypt` and `plantimestamp`
  always raise `Unsupported`. For T4/T6, values lose their cty types: a `map(number)`
  variable's `lookup` with a string default gives the default unconverted, `list(number)`
  compared with `[1, 2]`, a `set(string)` passed to `element`, `concat`, `slice` or `index`
  (OpenTofu errors on `element`/`slice`/`index` of a set), and a conditional's arms are not
  unified (`true ? 1 : "a"` is `"1"` in OpenTofu). **Release blocker for modules:** sets are
  not tracked as sets, so `for i, v in toset(...)` binds indexes instead of the values,
  `toset([...]) == [...]` is true, and list functions accept sets; `for` over a set is common
  in modules, so this needs the typed value model before T10. Also for T4/T6: a function whose
  argument holds an unknown is wholly unknown even where OpenTofu knows the result
  (`keys({a = u})`, `coalesce("a", u)`, `anytrue([u, true])`, `startswith(u, "")`). For T2:
  a number literal that underflows f64 (`1e-400`) becomes 0, and an object literal with a
  repeated key (`{a = var.s, a = "pub"}`, which OpenTofu accepts with the later value) fails to
  parse in hcl-rs. For T7: the plan display does not escape control characters as OpenTofu
  does, and renders `jsonencode(...)` values differently. For T4: `error_message` in validations and preconditions
  is printed as written, not interpolated (OpenTofu interpolates it, and hides it when it is
  sensitive), and an attribute name written with a combining accent (`local.m.é` in NFD) does
  not resolve. Also typed-value gaps: `oxid output -json` types a `keys()`
  result as `tuple` where OpenTofu says `list`, and a map element of the wrong type reaches
  the provider (whose diagnostic is masked with the run's secrets) instead of failing the
  conversion first. Over-refusals: `for_each = nonsensitive(toset(var.l))` is refused as
  sensitive (taken since 0003 step 5), and a template directive in an input value (`TF_VAR_x='["%{ for ... }"]'`) is
  refused as a reference. **Release blocker for modules (T5 expansion):** a `for_each`
  whose keys are known but whose values are not (`for_each = {a = random_password.p.result}`)
  is refused; OpenTofu plans it, and modules do this a lot. For T6: values are not converted to
  the schema type before the provider call, so a wrong type reaches the provider (masked with
  the run's secrets) instead of OpenTofu's "a number is required", and `triggers = {x = ["a",
  "b"]}` fails in msgpack (`invalid code=92`) instead of "element "x": string required, but
  have tuple". For T4/T6: `output -json` reports `object` where OpenTofu reports `map`, and
  `templatestring` with a literal template differs. For T7: "Apply complete!" is printed before
  an output that fails to evaluate; OpenTofu reports only the error. For T5: a local is evaluated again for each instance that reads
  it (3000 instances reading a `range()` local plan in 2.3s against 1.2s with a literal map); a
  per-run cache of local values would remove it. Over-marking with `ignore_changes`: the stored marks it keeps are
  joined across all instances of a resource (a mark of `a[0]` marks `a[1]` too, which then
  plans a marks-only update), and the configuration's marks are added to the kept ones (adding
  `sensitive()` under `ignore_changes` plans a marks-only update OpenTofu does not), because the
  marks engine knows marks per resource and `for_each` key, not per instance; a replacement
  with `create_before_destroy` and `ignore_changes` stores the new value marked where
  OpenTofu stores it plain. All mark more, never less (all three closed by 0003 step 5: marks
  are per instance, from values). For T4: `null_resource.fe[*].triggers` on a `for_each` resource gives
  a list where OpenTofu reports "Unsupported attribute" (a splat over a map is the map). Under the sets limit: a mark saved by position inside a set-typed
  attribute or block (`attr[1]`) masks that position, which a provider may reorder; OpenTofu
  marks the whole set. For T4/T6: a splat over a typed null list (`type = list(...)`,
  `default = null`) gives `[]` where OpenTofu reports "Splat of null value".
- **Cost.** Locals are re-evaluated on every reference today (`eval_local`, `:602`); children
  multiply that. A per-scope cache of values that hold no unknowns is added if the bench gate
  (section 8) shows a regression; security-group (216 files, 53 nested calls) is the stress case.

- **As built in T4.** In `src/executor/eval.rs`:
  - `ConfigScope` (one per module path: its declarations, `dir` for `path.module`, its
    variables, outputs and calls) and `ConfigScopes::new(root)` (`get(path)`, the path without
    instance keys); `EvalScope { config: Arc<ConfigScope>, module, caller, ... }` with
    `EvalScope::instance(config, caller: Arc<EvalScope>, key: Option<ResourceIndex>)` as the
    contract (section 9) says. `EvalScope::from_workspace` builds the root's scope with its
    children, so `module.x.o` resolves wherever a root context is built today. An instance's
    `types`, `instances` and `secrets` start empty: T5/T6 fill them for the node scopes they
    build (keys relative to the module, as the module's resource references are); a
    reference's state lookups use the absolute address (`EvalScope::absolute`).
  - `EvalContext::var_values` are the root module's in every context. In a child, `var.x`
    evaluates the call's argument in a context of the caller's scope with the instance's
    `count.index` / `each`, then prepares it as `prepareFinalInputVariableValue` does
    (`module_input`: default when not given, required otherwise; `optional` defaults and
    conversion, an unknown passing; null to `nullable = false` takes the default; marked when
    declared sensitive), then runs its `validation` rules in the child (unknown: skipped, or an
    error at apply). Undeclared and missing arguments are refused at load
    (`check_arguments` in the loader), as `tofu validate` refuses them.
  - `module.c` is an object of the outputs, a tuple of them with `count`, an object by key
    with `for_each` (`count`/`for_each` evaluated in the caller, through
    `resource_graph::{count_value, for_each_value}`; one not known at plan is refused, as
    OpenTofu refuses it, also with known keys and unknown values until T5 expands those). `module.c.o` and `module.c[k].o` evaluate that one output
    only, so two calls reading each other's other outputs are no cycle (OpenTofu has a node
    per output and variable); a real cycle is an error (`cycle in local values: ...`, the
    stack of locals, variables and outputs by address). A splat or the whole call evaluates
    every output. An output declared sensitive is marked; others carry their values' marks
    (only root outputs must be declared sensitive, `NodeApplyableOutput`). A child output's
    preconditions run as root outputs' do. Errors of a child's variables and outputs are not
    `try` fallbacks (they are `InvalidReference`). Within one context (one node) every
    module instance's context, and the variables and outputs it evaluated, are cached
    (`EvalContext::children`).
  - `FnEnv` is `EvalContext::fn_env` (`with_fn_env`); T6 sets the phase and plan timestamp.
  - Templates: `%{ if }` is the conditional of two templates and `%{ for }` a `for` whose
    strings are joined (hclsyntax's `TemplateJoinExpr`). `templatefile` / `templatestring` run
    in `functions::implementation` after the wrapper (so their `Allow*` flags hold) through
    `eval::render_template`: vars must be a map or object of names holding every name the
    template refers to (hcl's `Variables()`, `template_roots`). `templatefile` nests at most 16
    deep (OpenTofu: 1024); deeper is `Unsupported` (the evaluator recurses on the thread's
    stack). Where OpenTofu panics (`templatestring` with vars marked as a whole) oxid marks
    the result.
  - Argument expansion as hclsyntax's `ExpandFinal` (in `try`/`can`: `Unsupported`).
    `dynamic` blocks evaluate to a tuple of the blocks' objects, spliced into a list of
    same-named blocks; an unknown `for_each` makes the whole block list unknown; the marks of
    `for_each` go to each generated block's top-level entries (nested blocks included, where
    dynblock marks attributes only: more marks, never fewer). The decoder already takes a list
    of zero or one for a single block. In `.tf.json`, a `dynamic` inside a nested block stays
    refused at parse (only the schema could tell).
  - `error_message` is an `Expression` (`ValidationRule`) evaluated when a condition fails, as
    OpenTofu does: a sensitive one is not shown. Its references are checked (`check_static`)
    whatever the condition, and an output precondition's add graph edges, as OpenTofu evaluates
    the message every time. In a child, an error whose evaluation read a
    sensitive value is hidden whole (`SENSITIVE_ERROR`), as everywhere else, so such a failed
    validation shows less than OpenTofu.
  - Templates are parsed in two modes (`parse_template` for quoted strings,
    `parse_template_text` for heredocs, template files and `.tf.json` strings, which
    `json_parser` now hands over as heredocs): in a quoted string the literals inside
    directives have their backslash escapes decoded (hcl-rs decodes only those outside
    directives) and a strip marker trims all adjacent whitespace; elsewhere nothing is decoded
    and a marker trims the adjacent line only, as hclsyntax's scanner makes each line a token
    (both checked against `tofu plan`; the T2 test that expected all-whitespace trimming in a
    heredoc was wrong).
  - `validate_locals`, which plan runs on the root context, also evaluates every variable and
    output of every module instance (recursively), so one that fails, or a cycle, fails the plan
    even when nothing reads it, as OpenTofu's per-node graph does. A call's arguments are
    evaluated with the caches of the caller's context that made the child's
    (`EvalContext::caller_caches`, weak references), so fan-in chains evaluate each module once.
    A chain of more than 64 module variables, outputs and locals is `Unsupported` (the
    evaluator recurses on the thread's stack; best effort: deep expressions in each link can
    still exhaust a thread's stack, as a long chain of root locals could before T4). A child output's preconditions are checked
    before its value, as `node_output.go` does. A null `default` with `nullable = false` is
    refused at load, root and children.
  - Left for T5/T6: child output `depends_on`; graph edges through `module.x.o` (the DAG
    builder treats `module.*` as opaque, so behind the test switch a resource reading a module
    output is not ordered after what the output reads); the phase in `FnEnv` (until T6 sets
    it, an unknown validation is never checked at apply; `with_fn_env` starts new caches);
    `check_workspace_static` over children;
    plan JSON's reference collectors (`expr_to_config_json`, `collect_expr_refs`) still skip
    directives and `dynamic` contents (T6); the `configured_marks_of` call in `state export`
    is unchanged (it evaluates root configurations only until T6 expands modules).

### 4.3 Graph and expansion (T5)

- **Scope tree.** One configuration scope per module path is built from the configuration; the
  builder creates an instance scope for each instance as it expands a call, since instance keys
  can depend on data sources (below).
- **Instances.** `build_dag` (`src/dag/resource_graph.rs:102-357`) walks the tree. A module call's
  `count`/`for_each` is evaluated like a resource's (`evaluate_count`, `:484`;
  `evaluate_for_each`, `:532`) in the caller's scope and yields instances; children expand per
  instance. Data sources expand like resources. `DagNode::{Resource, DataSource}` carry the module
  path; `address` and `base_address` include it.
- **Expansion that needs data sources.** `count`/`for_each` may depend on data sources, directly
  or through variables, locals and module outputs. `build_resource_dag` takes the data source
  values already known and reports the expansions it could not evaluate, with the data sources
  they wait for. Plan reads those data sources first (only those whose own dependencies are data
  sources, variables and locals) and builds again, until nothing is left or nothing changes; an
  expansion still unknown errors as today (`:490-495`). Apply builds from the data values the plan
  read (the `planned_state` of the plan's data source changes, which `PlanSummary` already
  carries), so it expands the instances the plan expanded. Oxid does not store data source results in state, so destroy and
  the commands that start no provider for data sources (`graph`, `blast-radius`, `drift
  --no-refresh`, `state export`, `import resource`, `validate`) expand such a `count`/`for_each`
  to the instances state holds under that address, which is what they act on. OpenTofu also reads
  a data source at plan when it depends on a managed resource with no pending change; Oxid does
  not, and such an expansion errors (0.7.2 does, design 0005).
- **Edges.** A child's `var.x` contributes the references of the call's argument in the caller;
  `module.c.o` contributes the references of the output's value, `precondition`s and `depends_on`
  in the child, the same way `resolve_through_locals` (`:634`) expands locals. `module.*` is
  ignored today (`:691-694`), and `extract_refs_from_interpolation` (`:828-875`) reads
  `module.x.y` as a resource named `module.x`, which matches no node.
- **`depends_on`.** On a call: every node in the instance waits for the targets. Naming
  `module.x` waits for every node under it. The `declared` check (`:229-249`) accepts module
  addresses. Data sources under a call with `depends_on` are read at apply when a target has a
  pending change, through the existing `data_deps` (`src/executor/engine.rs:424-431`).
- **Providers.** Each module resolves a provider local name through its own `required_providers`.
  A resource uses, in order: its module's `provider` block of that name (and alias); the
  configuration the call's `providers = { name = parent.alias }` passes; for an unaliased name,
  the caller's default configuration of the same source, recursively. An alias listed in
  `configuration_aliases` and not passed errors. `resolve_provider_source` (`:893-919`) and
  `provider_local_name` (`:880-889`) take the module scope. `count`, `for_each` and `depends_on` on
  a call whose subtree has `provider` blocks error, as in OpenTofu.
- **Callers.** T5 keeps `build_resource_dag`, `build_destroy_dag`, `statically_empty`,
  `resolve_provider_source` and `provider_local_name` with their current signatures as wrappers,
  so their callers (`src/main.rs:785`, `:2423`; `src/executor/engine.rs:309`, `:2083`, `:2109`,
  `:3127`; `tests/eval_test.rs:943`, `tests/provider_compat_test.rs:63`, `:67`) compile unchanged;
  T6 moves the callers. T5 also adds the new `module` field to the one full `DagNode` literal
  outside its files, in `add_orphans` (`src/executor/engine.rs:4101`).
- **Validation.** `validate_count_references` (`src/dag/validation.rs`) and
  `check_workspace_static` (`src/executor/eval.rs:1173`) walk children with their scopes.

As built in T5 (where the design was unclear or wrong against the code, the safer reading):

- **Interface.** `build_graph(workspace, provider_map, var_values, expansion, destroy) ->
  BuiltGraph { graph, nodes, pending, scopes }` in `src/dag/resource_graph.rs`; `scopes` holds
  each module instance's `EvalScope` by its address. `build_resource_dag` and `build_destroy_dag`
  keep their signatures: they build with no data values and fail with the first pending
  expansion's error, which is today's (`x: `count` depends on values that are not known until
  apply`; for a module call OpenTofu's "Invalid count or for_each argument"). `DagNode::{Resource,
  DataSource}` carry `module`, and `address`/`base_address` include it; `DagNode::module()`.
- **`Expansion`.** `Expansion::Data(&HashMap<String, Value>)`: typed, marked values by instance
  address, as `resource_states` holds them, not the contract's JSON, so that a sensitive
  attribute in a `for_each` is still refused and types hold. Every instance of a data source or
  none: a whole multi-instance data source is read from the instances the map holds, so a
  partial or stale set is refused (`check_data_values`) rather than expanding what reads it to
  the wrong instances (and planning the others' deletion).
  `Expansion::State(&[String])` takes the stored rows' addresses. `PendingExpansion { address,
  waits_for, error }`: `waits_for` lists the data source instances it reads (through variables,
  locals and module outputs) that are not in the map, and the addresses of pending expansions it
  reads (a chain of them). An expansion that reads none fails at once. Nothing is expanded under
  a pending module call, so the graph is incomplete: T6 must not plan, find orphans or resolve
  `-target` from a graph with pending expansions (rows under a pending call would look like
  orphans and be planned for deletion).
- **Expansion order.** Everything is expanded once top-down. The instance keys of each
  `count`/`for_each` object, once expanded, go into one map by absolute address that every scope
  the builder makes reads (`EvalScope::expanded`, inherited by `EvalScope::instance`, so also
  the child contexts a `module.c.o` reference evaluates in). An expansion whose value is not
  known is then evaluated again, with fresh caches, until a pass expands nothing, so `for_each =
  null_resource.a`, `for_each = data.x.y` and `count = length(null_resource.a)` over a
  `count`/`for_each` object expand by its keys, as OpenTofu expands after it. Before T5 those
  were refused at the root (now in the CHANGELOG). Only then are the rest pending, failed, or
  (with `State`) expanded from the rows; children created then are not evaluated again. A pass
  sees what it expanded itself, so a chain of 1,000 `for_each` resources and 3,000 expansions
  over one resource's keys each build in one pass; `for_each = module.c.ids` over a child's
  `for_each` resource expands as `tofu plan` does. What variables and outputs reach is cached;
  the cache is dropped before each `State` expansion and once `settle` is done.
- **Known keys, unknown values** (the release blocker of 4.2) expand for resources, data sources
  and module calls (`for_each_keys_known`: a known map or object, or a wholly known set).
  `each.value` is then unknown in the node's index, so `EvalContext::with_instance(config,
  index)` evaluates the `for_each` again when the index's value is not wholly known; the
  engine's five `with_index` calls became `with_instance` (one-line changes in `engine.rs`,
  T6's file; without them apply sent the unknown). `call_instances` (`eval.rs`) leaves a call
  whose keys are unknown as an unknown value; the builder refuses or defers it. T6: the module
  instance scopes in `BuiltGraph::scopes` hold `each.value` as known at build; evaluate the
  call's `for_each` again (or build again with the plan's values) before using them at apply.
- **Edges.** `collect_references` returns `var.x` and module references (written
  `"\0module\0" name "\0" index "\0" output`, so an index holding dots stays whole); a
  child's `var.x` reaches what its call's argument reads in the caller for that instance's
  `count.index`/`each`; `module.c.o` and `module.c[k].o` what that output's value,
  preconditions and `depends_on` reach in each selected instance (`module.c[*].o` and an index
  not known before planning: every instance); a reference without an output (`module.c`,
  `length(module.c)`, `module.c[1]`) is OpenTofu's `module.c (close)`: every node and output
  of every instance.
  Memoized per instance and variable or output. OpenTofu's graph has one node per configured
  object, so `module.c[count.index].o` waits there for `module.c (close)`, all of `c`; oxid
  links the one instance's output, as for resources: a deliberate, finer difference that
  evaluation allows (it reads only that instance). A call's `count`/`for_each` references are
  implicit edges to every node of its instances (OpenTofu's module expansion node), its
  `depends_on` explicit ones, nested calls included; every output of an instance waits for the
  same (an output node waits for `module.x (expand)` in OpenTofu), so what reads even a
  constant output waits for the call's `depends_on`. `depends_on = [module.x]` and
  `[module.x[0]]` both name every node and output under every instance (OpenTofu's `module.x
  (close)`, which ignores the key), `[module.x.o]` what that output reaches, as `tofu graph`
  shows them. Data source references now keep their
  index (`data.x.y[1]` links that instance). The `depends_on` of calls and child outputs is
  checked even where nothing reads it. Checked against `tofu graph -type=plan`
  (`tests/modules_graph_test.rs`, `EDGES`).
- **Providers.** `ModuleProviders::new(root, provider_map)` builds one table per module path,
  checked as `validateProviderConfigs` and `ProviderTransformer` do: a module's own `provider`
  blocks; what its call's `providers` passes, which must exist at the caller's own level (a
  configuration the caller only inherits is "missing provider module.a.provider[...]", as `tofu
  plan` says); for a default configuration, the caller's of the same provider source (compared
  with `registry.terraform.io` as the default host), up to the root, whose implied default is
  the resource's own source. An empty block in a child is replaced by a passed configuration;
  one not passed is the child's own, as in OpenTofu; a non-empty one that is also passed is
  refused. Root resources resolve exactly as before (`resolve_provider_source`). A child's own
  configuration is written with the full provider address, as `tfstate_provider` writes root
  ones, `module.own.provider["registry.terraform.io/hashicorp/null"]` (plus `.alias`); T6
  starts it. A `configuration_aliases` entry needs a passed configuration or a non-empty block
  (an empty one stands only for a passed one). A block with only `version` is not counted as
  configured (OpenTofu counts it): oxid copies `required_providers` versions into blocks, so it
  cannot tell. Sources compare with `registry.terraform.io` as the default host, oxid's
  convention (`tfstate_provider`), where OpenTofu's is `registry.opentofu.org`: so errors name
  that host, and `registry.opentofu.org/hashicorp/x` is not the same provider as `hashicorp/x`
  (OpenTofu: the reverse). Refused with OpenTofu's summaries: a `configuration_aliases` entry
  neither configured nor passed, an alias a module uses but neither configures nor receives
  ("Provider configuration not present"), `count`/`for_each`/`depends_on` on a call whose subtree
  has a non-empty `provider` block, a type mismatch. `oxid validate` runs the same checks
  (`check_workspace_static`). `terraform_data`'s built-in address stays T6's (4.4); the T5 test
  list's line for it contradicts 4.4.
- **Validation.** `validate_count_references` walks children (sources such as
  `module.m.output.o`) and checks call arguments; `check_workspace_static` walks children with
  instance scopes (key `None`) and checks call arguments, `count` and `for_each`.
  `ConfigScope::multi_instance` and `EvalScope::with_graph` include data sources, and
  `with_graph` records only the nodes of the scope's own module, by relative address.
- **Bench** (`bench/run.sh`, oxid only, release builds of main at 06486b9 and of T5; destroy
  left out by the session's policy): N=1000, medians of three, main then T5: first apply
  1.01 s / 0.95 s, no-op plan 0.38 s / 0.40 s (refresh on), 0.28 s / 0.28 s (off); N=5000 once:
  3.97 s / 3.92 s, 1.74 s / 1.81 s, 1.32 s / 1.31 s.
- **Also changed** (found by review): `add_orphans` takes a row's base address from
  `Address::parse` (it gave `module.a` for `module.a[0].x.y[1]`), and `drift` expands a
  `for_each` with known keys and unknown values by its keys; `oxid validate` no longer warns
  about `depends_on` entries naming modules, data sources or instances (the graph checks them). `with_instance` evaluates the
  whole `for_each` for each such instance (a `shortcut:`; k keys, k evaluations).
- **Left for T6:** the plan's data-source loop over `pending` and apply from the plan's data
  values; `Expansion::State` for the commands of 4.3; per-node scopes (the builder's child
  scopes know no statically empty resources, types or secrets); starting child-configured
  providers; `terraform_data`; a sensitive module `for_each` is refused by evaluation for
  destroy too (`call_instances`, a `shortcut:`).

### 4.4 Engine (T6)

- **Scopes per node.** One `EvalScope` per workspace is built today in plan, apply, destroy and
  provider startup (`src/executor/engine.rs:386-397`, `:814-819`, `:1761`, `:2049-2050`),
  `store_outputs` (`src/main.rs:2023`), `EvalContext::for_workspace` (`src/executor/eval.rs:209`)
  and the DAG builder (`src/dag/resource_graph.rs:120`, `:461`); each builds the scope tree and
  picks a node's scope by its module path. `main.rs` callers of `build_resource_dag`
  (`store_outputs`, `src/main.rs:2015`; `import resource`, `:3002`; `graph`, `:3277`;
  `blast-radius`, `:3881`; `drift`, `:4284`) and of `statically_empty` (`export_tfstate`,
  `:2464`; `drift`, `:4422`) expand from state (4.3).
- **Providers.** `initialize_providers` (`:2043-2146`) starts one instance per provider
  configuration in the tree. A configuration from a child's `provider` block gets an instance key
  that includes the module path, written in state as tfstate writes it
  (`module.net.provider["registry.terraform.io/hashicorp/aws"]`); `provider_instance`
  (`src/state/models.rs:68`), `tfstate_provider` (`:540`) and `split_instance`
  (`src/provider/manager.rs:28`) read and write that form. `configured_providers`
  (`src/main.rs:765`) and `cmd_init` collect `required_providers` from every module.
- **The built-in provider's address.** `terraform_data` resolves to
  `terraform.io/builtin/terraform`, not the `hashicorp/terraform` that `resolve_provider_source`
  (`src/dag/resource_graph.rs:917`) derives today; the refusal at `:2110` checks that string, so
  the change and the refusal's replacement land together in T6, with a regression test (none
  exists today). Plan JSON (`normalize_provider_name`, `src/output/formatter.rs:803-811`) and
  tfstate export (`tfstate_provider`, `src/state/models.rs:540`) write it as OpenTofu does.
- **`terraform_data`.** An in-process provider for `terraform.io/builtin/terraform` in a new
  `src/executor/builtin_provider.rs`: `input`, `output`, `triggers_replace`, `id` (a UUID set at
  create); replaced when `triggers_replace` changes. `ProviderManager` routes that source to it
  instead of a plugin. It replaces the refusal at `:2110-2114` and the special case at
  `src/main.rs:786`. `terraform_remote_state` stays refused.
- **`moved` blocks.** Explicit moves are resolved first and implied moves (`implied_moves`,
  `:3978-4021`) only fill the gaps they leave, as in OpenTofu. Both produce the same `moved_from`,
  so plan shows the move and apply moves rows before anything else (`:907-942`; a module move
  goes through `move_resources`, so it is all or nothing). Rules as OpenTofu: `from`/`to` are
  resources, instances, module calls or module instances, relative to the declaring module;
  chains collapse; a `from` that is still configured and two moves to one address are errors; a
  move whose `from` is absent from state does nothing, and one whose `to` is already in state is
  skipped with a warning. A move between resource types (the Azure module moves
  `azurerm_management_lock.this[0]` to `azapi_resource.lock[0]`, `main.interfaces.tf:94-107`) is
  checked only when `from` is in state: then it calls the destination provider's
  `MoveResourceState` (in both protos, `proto/tfplugin5.proto:343`, `proto/tfplugin6.proto:363`,
  with no client today), and errors if the provider does not support it. The addresses in
  `moved` and `removed` blocks add no provider requirements (Azure names `modtm_telemetry` and
  `random_uuid`, whose providers it no longer declares).
- **`removed` blocks.** `destroy = false`: plan shows "will be removed from state, not
  destroyed"; apply deletes the row (a new `Forget` action, whose arms T6 adds to the exhaustive
  `ResourceAction` matches in `src/output/formatter.rs:166-174`, `:176-183`, `:746-750`, with
  `["forget"]` in plan JSON). `destroy = true`: an ordinary delete. Without a `lifecycle` block
  OpenTofu 1.11.5 forgets, with a warning; T6 checks that against `tofu plan`. A `from` that is
  still configured is an error.
- **Conditions.** A resource or data source `precondition` is checked before it is planned; a
  `postcondition` after its plan and again after apply, with `self` bound. An unknown condition is
  checked at apply, where it must be known.
- **`replace_triggered_by`.** A reference to a resource instance or one of its attributes
  replaces the resource when the referenced instance is planned to be created, replaced or
  updated (an attribute: when it changes); a reference to a whole multi-instance resource
  triggers on a change to any instance. The reference adds a graph edge.
- **`ignore_changes` paths.** `apply_ignore_changes` (`:4248-4265`) and `check_ignore_changes`
  (`:4269-4296`) take paths.
- **Orphans.** Plan refuses, instead of planning a delete, a root orphan that was imported (its
  first history action is `import`, `src/state/sqlite.rs:1090`), whose type and name match a
  resource in a configured module, and that no `moved` or `removed` block covers: it may be a row
  an earlier oxid collapsed (section 7). Rows oxid created itself are never refused. The error
  names the ways out: a `moved` block, `oxid state rm`, or a targeted destroy
  (`-target=<address>`) to delete it on purpose. Other rows with no node are destroyed as today (`orphan_rows`, `:3935-3953`;
  `add_orphans`, `:4062-4155`; `check_orphans_prevent_destroy`, `:4342-4356`), with addresses
  parsed by `src/config/address.rs`. An orphan whose provider was configured in a removed child
  errors like the missing alias at `:2006-2010`.
- **`-target`.** `module.x` selects every node under any instance of `module.x`;
  `module.x[0]` only that instance; `module.x.aws_s3_bucket.b` that resource in every instance
  (`targeted_nodes`, `:3673-3689`; `orphan_rows`, `:3950`; `destroy_addresses`, `:4207-4208`).
- **Possible-move warning.** When a delete and a create of the same type, name and key differ
  only in module path, plan warns: `possible move: add a moved block, or run oxid state mv
  aws_s3_bucket.b module.s3.aws_s3_bucket.b`.
- **Saved plans.** `config_digest` (`src/main.rs:1236-1273`) also hashes every module directory's
  configuration files (relative path, length, contents) and `.terraform/modules/modules.json`.
  `SavedPlan` also records every file the functions read during plan (path and SHA-256), and
  apply checks them before it changes anything: `check_approved`
  (`src/executor/engine.rs:4602`) runs per resource, after earlier ones are applied, and does not
  see values that were unknown at plan, outputs or instance sets. A saved plan carries
  `plantimestamp`; `SavedPlan` (`src/main.rs:1220-1228`) binds the oxid version, so plan
  files from before this change are refused anyway.
- **Plan JSON configuration.** In `src/executor/engine.rs`, `build_plan_configuration`
  (`:2730-2837`) writes
  `configuration.root_module.module_calls` with `source`, `version_constraint`, `expressions`,
  `count_expression`/`for_each_expression` and the child `module`, and its reference collectors
  (`expr_to_config_json`, `:2916`; `collect_expr_refs`, `:2985`) handle dynamic blocks and
  template directives.
- **Data filters.** `starts_with("data.")` at `src/main.rs:1483`, `:1587` and
  `src/executor/engine.rs:393`, `:588`, `:3946` use the parsed address's mode.

As built in T6 (where the design was unclear or wrong against the code, the safer reading):

- **Interfaces.** In `src/executor/engine.rs`: `NodeScopes::new(root, &BuiltGraph::scopes)` makes
  every module instance's scope again from the run's root scope (`get(module)`, `context(vars,
  states, node)`); `config_tree(ws)` (every module with its path without keys) and
  `module_config(ws, path)`; `state_graph(ws, rows, destroy)` (the graph from stored rows, for
  destroy, `graph`, `drift`, `blast-radius`, `import resource`, `state export`'s marks) and
  `plan_graph(ws, .., plan, scope)` (the graph from a plan's data values, for apply,
  `store_outputs` and the `-target` warning); `target_selects(target, address)`;
  `refuse_builtin_unsupported(ws)`. `PlannedChange::moved_object`, `ResourceAction::Forget`,
  `PlanSummary::{forgets, plan_timestamp, files_read}`, `ApplySummary::forgotten`. In
  `src/executor/eval.rs` (T4's file, small changes the scopes needed): `EvalScope::types` is an
  `Arc` keyed by base address with the module path without keys (`module.a.aws_x.y`), so one map
  types every module's states (`eval::type_key(address)`); `secrets`, `types`, `fn_env` and
  `destroying` are inherited by `EvalScope::instance`; `key()`, `caller()`, `called_by(caller)`
  and `refreshed(ctx)`; `check_conditions` and `EvalContext::with_self`. `FnEnv::reads`
  (`functions.rs`) logs what the file functions read. `ProviderManager` reads a child's own
  configuration, `module.a.provider["registry.terraform.io/hashicorp/aws"][.alias]`, as its own
  instance (`split_instance`, `instance_module`), and gains `move_resource_state`
  (`ProviderConnection::move_resource_state`, both protocols). `src/executor/builtin_provider.rs`
  is the in-process provider; `ProviderSchema::from_v5` builds its schema.
- **T5's hand-off.** (1) Plan builds with `Expansion::Data`; while expansions wait, it reads the
  data sources they wait for (every instance of each, with what they read, which must be data
  sources: one reading a managed resource leaves the expansion unknown and the plan fails with
  its error; 0.7.2 plans managed resources there too, design 0005) through the same planner, and builds again; the reads are reused, not read twice.
  Apply builds from the plan's `Read` changes (whole data sources only), and so do
  `store_outputs` and the `-target` warning; destroy and the commands above build from stored
  rows. (2) No graph with waiting expansions is planned, searched for orphans or targeted: plan
  fails first (`test_unexpanded_module_rows_are_not_orphans`). (3) Module instance scopes whose
  key's `each.value` was not wholly known when the graph was built are made again per node with
  the call's `for_each` evaluated in the caller (`EvalScope::refreshed`). (4) Child-configured
  providers start in `initialize_providers` (configured in the module's scope; such a module has
  one instance), and every module's resources start the root's implied defaults they resolve
  to. (5) A destroy takes a sensitive module `for_each` (`EvalScope::destroying`). (6) The
  `for_each` that `with_instance` evaluates again is cached per resource (data sources apart)
  and scope (one plan or apply): every instance waits for the same dependencies.
- **`-target`** follows OpenTofu's `TargetContains`, checked with `tofu plan -target` on new
  state: a module target whose last step has no key (`module.a`, `module.a["x"].module.b`)
  selects every instance of that call; any other step without a key, and every step of a
  resource target, names the instance without a key, so `module.a.null_resource.r` and
  `module.a.module.b[1]` select nothing when `module.a` has `for_each` (tofu: "No changes").
  Deliberate difference: for orphans (rows of instances no longer configured) OpenTofu selects
  more loosely (`-target=module.a.null_resource.ra` plans the deletion of an orphaned
  `module.a["y"].null_resource.ra`); oxid applies the same rule as for configured instances,
  so a targeted run deletes fewer orphans, never more.
- **`moved`.** A `from` still declared is refused also when it has no instances (`count = 0`,
  a module call), checked against the configuration (where its module steps name single
  instances) as well as the graph; so is a `removed` block's. Endpoints are compared from the
  root, so two blocks in different modules moving to one address are "Ambiguous move
  statements" and chains across modules collapse. A plan with `-target` that does not select
  both ends of every move (explicit or implied) is refused with OpenTofu's "Moved resource
  instances excluded by targeting" and the `-target` options to add (checked with `tofu
  plan`). Statements are ordered so that one moving to another's `from` runs first (chains
  collapse; a cycle is an error), then applied to the stored rows in memory, in every instance of
  the declaring module; implied moves fill the gaps. Endpoints follow OpenTofu's
  `MoveDestination`: unkeyed on both sides moves every instance with its key; a keyed side names
  one instance (`module.gcr` to `module.gcr[0]` moves the instance without a key). Apply moves
  every same-type row with one `move_resources` call; a cross-type move (only when `from` is in
  state) is planned through the destination provider's MoveResourceState and applied as one
  `commit_batch` (new row, old row deleted). The design's fake provider was not built: the
  built-in provider's `null_resource` to `terraform_data` move (as OpenTofu's) and hashicorp/
  random's refusal ("Unable to Move Resource State", its own diagnostic) are real both ways.
  Destroy deletes rows where they are stored and ignores `moved` blocks (so `prevent_destroy` on
  a `to` does not protect a row still at its `from` during a destroy).
- **`removed`.** A destroy (and `plan -destroy`) also only forgets what a `removed` block
  without `destroy = true` names (`Resources: 1 destroyed, 1 forgotten.`): not compared with
  OpenTofu, whose destroy the session's hook refuses to run; forgetting is the reading that
  cannot delete an object the configuration says to keep. OpenTofu 1.11.5 checked: without
  `lifecycle` it forgets, with the warning "Missing
  lifecycle from the removed block"; `Plan: ..., 2 to forget.` and `Apply complete! Resources:
  ..., 2 forgotten.` only when something is forgotten. A forget calls no provider (its provider may
  be gone, as in the Azure module), so the plan shows the stored object as stored. A module
  `from` covers every instance of the call.
- **Conditions** are checked again at apply only for resources with a change (unchanged ones
  return before evaluation); errors are one line, `x: Resource precondition failed: <message>`,
  where OpenTofu prints a diagnostic with the source range and values.
- **`replace_triggered_by`** takes references only (`x.y`, `x.y[<index>]`, `x.y.attr...`, with
  `count.index`/`each.key` in the index); a reference to a whole resource triggers on any
  instance's create, update or replace, an attribute when its planned value differs from the prior
  one or is unknown. Its references (and conditions') add graph edges (`resource_graph.rs`).
- **`ignore_changes` paths** replace that part of the proposed value and, as OpenTofu's
  `processIgnoreChanges`, of the configuration sent (`all` only of the proposed value): a
  replacement keeps ignored parts. Marks under a path keep both the configuration's and the
  stored ones (more marks, never fewer).
- **`terraform_data`** follows `internal/builtin/providers/tf/resource_data.go`: create makes `id`
  and `output` unknown (`output` null for a null `input`); a changed `triggers_replace` replaces
  it; a changed `input` makes `output` unknown; apply sets `output` to `input` and a UUIDv4 `id`.
  `resolve_provider_source` gives `terraform.io/builtin/terraform` for the local name
  `terraform` (`resource_graph::default_source`); this resolves the contradiction between 4.4
  and T5's test list: T6 owns it and tests it. Its dynamic values are stored as plain JSON (no
  `{"value", "type"}` wrapper in a tfstate export, as OpenTofu writes them): T9.
- **Orphans.** The refusal of root rows that look collapsed uses the oldest history row
  (`get_resource_history`); a `-target` naming the row lets it be deleted. An orphan whose
  provider was a removed child's own fails with OpenTofu's "Provider configuration not present".
  The possible-move warning names `oxid state mv <old> <new>`.
- **Saved plans.** `config_digest` also hashes every module directory's configuration files (by
  path) and `.terraform/modules/modules.json`. `files_read` holds what `file`, `filebase64`,
  `file*sha*`, `filemd5` and `templatefile` read during the plan (path, SHA-256), also while
  `count` and `for_each` are expanded (`build_graph_in` takes the run's `FnEnv`); apply refuses
  before changing anything if one changed (`plan_stale`), and also when its graph expands
  other instances than the plan holds (`refuse_other_instances`: a planned instance missing,
  or, without `-target`, an instance not planned). A data source read to expand stays in a
  targeted plan, so its apply expands as the plan did. `fileexists` and `fileset` results are
  not recorded. `FnEnv` now has the phase and plan timestamp in every plan, apply, destroy and
  `store_outputs` context (on the root scope, inherited), so `timestamp()`, `uuid()`, `bcrypt()`
  and `plantimestamp()` evaluate (a CHANGELOG entry).
- **Plan JSON.** `configuration.root_module.module_calls` as `tofu show -json` writes it:
  `source`, `version_constraint`, `expressions`, `count_expression`/`for_each_expression`,
  `depends_on`, and `module` (resources, child variables as `{"default"}` or `{"required":
  true}`, nested calls); a resource in a child takes its caller's `provider_config_key` for the
  same provider, else `module.a:null`, added to `provider_config` with `module_address`, as
  OpenTofu keys them. Reference collectors walk directives and `dynamic` contents. Root
  `outputs` and the reference lists' extra whole-object entries (`null_resource.a.id` and
  `null_resource.a`) are T7's.
- **`configured_providers`** (init, `providers`) collects every module's providers, by registry
  address, joining each module's version constraints; init installs a provider only a child uses.
- **Also changed:** `drift` lists the instances the graph expands (state rows for waiting
  expansions) in every module; a `for_each` over a resource with no instances has none (the old
  code reported the whole resource as new, a test expected that). `state list` shows a child's
  own provider by its type. `validate` accepts `terraform_data` and refuses
  `terraform_remote_state` (and any other built-in type), as plan does.
- **Compared with OpenTofu 1.11.5** (`tofu apply`, `tofu plan`, `tofu state list`, `tofu show
  -json` on the same configurations, recorded in `tests/modules_engine_test.rs`): state
  addresses of nested `count`/`for_each` modules and of a module `for_each` over a data source;
  re-plans with no changes; `-target` selections; orphans of a removed instance; `moved` plans
  (`has moved to`) and conflicts; cross-type moves; `removed` plans, counts and warnings;
  condition messages; `replace_triggered_by` replacements; `terraform_data` plans and state;
  `ignore_changes` paths; postconditions failing at apply; `module_calls` and `provider_config`.
  Not compared (the session's hook refuses destroy commands): `tofu destroy` against `oxid
  destroy`; oxid's destroys run in the tests only.
- **Bench** (`bench/run.sh`, oxid only, release builds of main at 64a7ba6 and of T6 after both
  reviews, runs interleaved, destroy left out by the session's policy); seconds, N=1000 the median of three,
  N=5000 once, main / T6:

  | step | N=1000 | N=5000 |
  | --- | --- | --- |
  | init (providers cached) | 0.10 / 0.12 | 0.89 / 0.86 |
  | first apply | 1.05 / 0.98 | 3.80 / 3.87 |
  | no-op plan (refresh on) | 0.38 / 0.37 | 1.75 / 1.77 |
  | no-op plan (refresh off) | 0.27 / 0.27 | 1.26 / 1.28 |

  `tests/e2e/provider_matrix.sh` with the local cases (random, noblock, indexed, null, time,
  tls, local, external, archive, shell): all pass, the destroy step skipped (`E2E_SKIP_DESTROY`).
- **Left for T7:** the human plan of a module resource (`resource "module" "a.null_resource.x"`
  instead of `resource "null_resource" "x"`), OpenTofu's `(because module.b["k2"] is not in
  configuration)` and `will be replaced due to changes in replace_triggered_by` lines, a
  forgotten object's attributes; plan JSON's module addresses, root outputs and reference
  lists. **For T9:** dynamic attributes (`terraform_data`'s) in msgpack and tfstate. **For T10:**
  the loader refusal and the test switch; `tests/e2e/08-modules`; `modules_compat.sh`.

### 4.5 Plan output (T7)

- Human plan: `# module.vpc.aws_vpc.this[0] will be created` and the
  `resource "aws_vpc" "this"` block, as OpenTofu (`print_resource_change`,
  `src/output/formatter.rs:152-401`).
- JSON (`print_plan_json`, `:813-961`): `module_address` on each resource change;
  `planned_values.root_module.child_modules` nested by module address; `provider_name` of the
  built-in provider (4.3). The `configuration` section is T6's (4.4).

As built in T7 (checked against `tofu plan`, `tofu show -json` and `tofu console` of OpenTofu
1.11.5; `tests/modules_plan_json_test.rs` compares a two-step nested fixture,
`tests/fixtures/modules/plan/v1` applied then `v2` planned, with the committed `tofu-plan.txt` and
`tofu-plan.json`, ids written `ID`):

- **Reasons.** `PlannedChange::action_reason` (OpenTofu's `action_reason`, saved in plans) is set
  by the engine: `delete_reason` for rows no node has (`no_resource_config` when the module path
  or the resource is not configured, `no_module` when the call is but that instance is not
  expanded, `count_index`, `each_key`, `wrong_repetition`; `no_move_target` for a row moved to an
  address not configured), also for forgets (OpenTofu gives forgets
  `delete_because_no_resource_config`), none in a destroy; `replace_because_tainted`,
  `replace_by_triggers`, `replace_because_cannot_update`, in that order when several hold (a
  tainted replacement shows no `# forces replacement` and has no `replace_paths`, as in
  OpenTofu); `read_because_config_unknown`, `read_because_dependency_pending`. The human plan
  prints the matching line under the header (none for a forget, as OpenTofu), then, for a move
  with a change, `# (moved from x)`; a move without one prints `# x has moved to y` and the
  object.
- **Human plan.** Changes sorted as `AbsResourceInstance.Less` (`tofu_order`); the block header
  from `config::address`; attributes rendered by the output renderer (`render_as`/`diff_as`, now
  with a `maps` mode: quoted keys, "element", `-> null` for a removed element), sorted, null ones
  left out, unchanged ones hidden but `id`, `name`, `tags`, names padded to the longest non-null
  one, hidden ones included (inside objects and maps too), as OpenTofu pads them; a forgotten
  object as OpenTofu 1.11.5 prints it (four columns to the left, closing brace at column 0);
  `jsonencode(...)` for strings holding a JSON object or list, diffed inside (`jsonencode({})` on
  one line); lists are never paired into one changed element (objects are); Go's
  `strconv.Quote` for strings (`cty::set::go_quote`); the legend in OpenTofu's order. A deferred
  read shows the schema's attributes: its `user_config` is the planned data object
  (configuration plus unknown computed attributes), which only display, plan JSON and marks
  read. Byte-identical to `tofu plan` from "will perform the following actions" to the summary,
  and in "Changes to Outputs", on the configurations compared (moves into a module and to an
  address not configured, `removed`, `replace_triggered_by` alone and with a forced
  replacement, every delete reason, nested `count`/`for_each` modules, a deferred read,
  `jsonencode` values created and updated, control characters, padding to hidden names).
- **Plan JSON.** Written as `tofu show -json`: `module_address`, `action_reason`, `replace_paths`;
  `resource_changes` in `tofu_order`; `planned_values` and the new `prior_state` nested by module
  instance (`module_tree`; intermediate modules included; child modules by address text);
  `planned_values` resources sorted by address text (`x[10]` before `x[2]`, as OpenTofu),
  `prior_state`'s in `tofu_order`; forgets in `planned_values` without values; data sources read
  during the plan in `prior_state`, not in `resource_changes`; `omit_unknowns` for `after` and
  values; `after_unknown` `{}` when wholly known, else OpenTofu's shape; outputs with `type`
  (`PlannedOutput::value_type`, from the typed value), `before`, partly known values
  (`PlannedOutput::value` now keeps a partly known value, `value_known` false);
  `prior_state.values.outputs` holds the stored outputs with the values the plan knows over
  them, as OpenTofu's does (a stored value's type is guessed from its JSON); `timestamp`; empty
  sections and fields left out. `configuration`: every module's `outputs`; `config_references`
  lists references as `marshalExpression` does (the reference, its shorter traversals, then the
  unkeyed resource or call), skipping names bound by `for`, splats and `dynamic`;
  `expr_to_config_json` writes a constant only for an expression without references or function
  calls (`check_constant`), else `{}`; `argument_config_json` writes only `block_paths` as block
  lists; resources managed first, then data sources, each by address; variables with `type` and
  `required` (no type for `any`); data sources with their `depends_on`; root providers keyed by
  local name (implied ones from root resources) and, for every provider the root names in
  `required_providers` or a `provider` block, a default configuration keyed by its type that
  children inherit. The 33 reference forms of `tests/fixtures/modules/plan/refs` match
  (`test_configuration_references_match_tofu`). `module_tree` groups once (maps by module and by
  parent), so it stays linear in the number of module instances.
- **Apply.** `store_outputs` prints the apply's summary after every output evaluated (the design's
  "For T7" note in 4.2), and before any other error it returns (a drop guard), so only an
  output's own failure hides what was applied.
- **Deliberate differences** (recorded in the CHANGELOG): oxid's name; `applyable` and `complete`
  kept; no `relevant_attributes`; no `depends_on` or `tainted` on `prior_state` objects (oxid
  keeps no dependencies in state); `schema_version` 0; without the provider schema in the plan,
  nested blocks show as attributes (a list of objects with quoted keys) and hidden blocks count
  as attributes (since T10 only in updates and replacements, 4.9), and `after_sensitive`/`sensitive_values` lack OpenTofu's `{}` for an unknown map
  or object (whose type oxid's unknown does not carry); a mark inside a map or object marks the
  whole attribute there and in the human plan (more, never less; as before T7); a marks-only
  change shows the attribute without OpenTofu's warning comment; a child module's implied
  provider inherits the root's key for the same provider even where the root resolves it
  through another local name (`rnd = { source = "hashicorp/random" }`: oxid `rnd`, OpenTofu
  `random`); under `-target`, `prior_state` holds only the targeted objects and their outputs
  (the plan keeps no other rows; OpenTofu writes the whole state); a stored output's type in
  `prior_state` is guessed from its JSON (a set reads as a tuple); `terraform_data`'s object values show as maps until T9 stores their types (wrapped
  dynamic values of an object type already show as objects). Not compared: `plan -destroy` (the
  session's hook refuses destroy commands).
- **Bench** (`bench/run.sh`, oxid only, release builds of main at 34e1dbd and of T7 after both
  reviews, runs interleaved, destroy left out by the session's policy); seconds, N=1000 the
  median of three, N=5000 once, main / T7:

  | step | N=1000 | N=5000 |
  | --- | --- | --- |
  | init (providers cached) | 0.11 / 0.10 | 0.90 / 0.89 |
  | first apply | 1.06 / 1.06 | 3.90 / 3.90 |
  | no-op plan (refresh on) | 0.37 / 0.37 | 1.74 / 1.74 |
  | no-op plan (refresh off) | 0.27 / 0.28 | 1.27 / 1.29 |

  `oxid show --json` of a plan with 6,000 module instances (12,000 resources) takes 0.95 s in a
  debug build. `tests/e2e/provider_matrix.sh` with the local cases (random, noblock, indexed,
  null, time, tls, local, external, archive, shell): all pass, the destroy step skipped
  (`E2E_SKIP_DESTROY`).
- **Found, not changed** (pre-existing, outside T7's files or scope): changing `count` to
  `for_each` moves `x[0]` to `x["0"]` where OpenTofu deletes and creates (it implies moves only
  between no key and `[0]`); a `-0` variable shows as `-0`; an apply with no changes prints no
  `Apply complete!` line; apply lists outputs in configuration order, OpenTofu by name.

### 4.6 State (T1)

- **Rows.** `ResourceState::new` (`src/state/models.rs:37-60`) sets `module_path` from the
  address, so every row it builds is right: apply (`src/executor/engine.rs:1304`),
  `oxid import resource` (`src/main.rs:3062`) and `state recover` (`UnsavedObject::resource`,
  `src/executor/journal.rs:116-139`). The errored-objects file needs no new field.
- **tfstate import and sync.** `TfState::parse` refuses any resource with a `module`
  (`src/state/models.rs:696-712`). It reads `module` instead: `instances()` (`:738`) prefixes the
  address and the inserts bind `module_path` instead of `''` (`src/state/sqlite.rs:1063`, `:1157`;
  `src/state/postgres.rs:1964`, `:2063`). Copies of `aws_s3_bucket.this` under `module.a` and
  `module.b` become two rows. A provider recorded as `module.x.provider["…"]` is stored and
  exported verbatim (T1); running it is T6's (4.4).
- **tfstate export.** `TfState::export` refuses rows with a `module_path` (`:781-783`). It groups by
  module, mode, type and name (`:834`) and writes `module` (`:890`). `export_tfstate`
  (`src/main.rs:2348`) takes marks for full addresses (`Marks::config_of` then; since 0003 step 5,
  `configured_marks_of`).
- **Lifting the refusals safely.** The import and export refusals are lifted in T1, while the
  loader still refuses `module` blocks: imported module rows can be listed, shown, moved, removed
  and exported, but a configuration with module blocks cannot be planned until T10. `oxid import
  tfstate`, `oxid sync`, and `oxid init` in a directory with no configuration (it ignores the
  missing configuration, `src/main.rs:897`, and imports at `:911-925`) reach the lifted path; with
  a modular configuration `oxid init` still returns the loader's error (`:825`, `:896`) first. A
  root-only
  configuration planned against state with module rows plans their deletion, as OpenTofu does
  for a removed module call; that needs a root-only configuration pointed at a modular project's
  state, and plan shows every delete. Of section 7's rule for rows an earlier oxid collapsed,
  T1 ships the CHANGELOG's re-import instructions; the plan refusal needs a configured module
  to compare with, so it lands with the orphan rules in T6 (4.4).
- **`state mv`, `state rm`.** Both accept module addresses, and a module instance prefix
  (`module.a` to `module.b`; `state rm module.a`) covers every row under it. Types must match.
  A move derives the row's new `module_path`, `resource_name` and `index_key` from `to`. Both
  lock every source and destination row, not only the two strings they lock today
  (`src/main.rs:2608-2613`). A new `move_resources(ws, moves)` moves several rows in one transaction, so a
  module move is all or nothing; `move_resource` (`src/state/sqlite.rs:611`,
  `src/state/postgres.rs:1345`, trait `src/state/backend.rs:162`) keeps its signature and derives
  `module_path` from `to` (`src/main.rs:2603-2650`; `parse_instance_address`, `:2923-2944`).
  As built in T1: `move_resource` is a provided trait method that calls `move_resources` with one
  move, so its `resource_name` and `index_key` arguments are unused (they always equal what `to`
  gives). A module instance prefix covers that instance and the modules it calls, not other
  instances of the call (`module.a` is not `module.a[0]`). Mode and type must match. As in
  Terraform, a module instance moves only to one with no rows in state (counting the modules it
  calls, which may be stricter than Terraform) and never into itself. Moves (also apply's implied
  moves, through `move_resource`) and export now need an address the parser reads: a row whose
  name is not an identifier (possible only from YAML configurations) or whose key holds `"]` is
  refused rather than written wrongly. Because oxid writes keys unescaped, tfstate import and sync
  refuse an instance key (module or resource) holding `"` or `\`; T2 decides whether to escape
  keys. Left for the tracks that own the code, now reachable with module rows: `state list`
  prints a child-configured provider garbled (`provider_instance`, T6), plan stops on such a row
  with an "Invalid provider source" error (T6), and `add_orphans` derives `base_address` by
  splitting at `[`, which gives `module.c` for `module.c[0].x.y` (T6).
  Rows are read again under the locks, and the command stops if what it locked changed. `state
  rm` deletes the locked rows in one transaction (`commit_batch`), each checked against the
  version just read and with a `delete` history row. Both refuse while journaled operations at a
  source address were never saved. Until T6, `plan`, `apply` and `destroy` refuse to delete any
  row with a `module_path` (`engine::refuse_module_deletes`), since the formatter, plan JSON and
  `-target` still read root addresses; T6 removes that refusal. `import tfstate` refuses when a
  root row has the type and `id` of an incoming module instance (a row oxid v0.5.1 collapsed);
  `sync` needs no such check, since it replaces that root row with the file's.
- **`state list`.** `--filter module=PATH` exists (`src/main.rs:2548`) and now finds rows; it
  matches `module_path` exactly (`src/state/sqlite.rs:284-285`), so nested children are not
  included.

### 4.7 Sources and installation (T8)

`oxid init` (`src/main.rs:801`) installs modules before providers, since modules add provider
requirements. It cannot load the whole tree first (remote children are not there yet), so the
installer parses the root, installs its calls, then parses each installed child and installs its
calls, recursively; only then does init load the tree as every other command does. `plan`, `apply`, `validate` and every other command never fetch: a missing or
changed module fails with `module.x: not installed (or changed since oxid init); run oxid init`.
`-upgrade` re-resolves versions and refs.

**Source forms.**

| Source | Handling |
| --- | --- |
| `./x`, `../x` | Local (4.1). Never installed. |
| `[host/]namespace/name/system[//subdir]` | Registry, below. `version` applies only here. |
| `git::https://…`, `git::ssh://…`, `git::git@host:org/repo.git`, `github.com/org/repo`, `git@github.com:org/repo.git`; `?ref=`, `?depth=`, `//subdir` | git, below. |
| `https://….zip`, `.tar.gz`, `.tgz`, `?archive=zip|tar.gz`, `?checksum=sha256:<hex>`; `https://…` answering with `X-Terraform-Get` | https archive, below. |
| `s3::`, `gcs::`, `hg::`, `bitbucket.org/` shorthand, `http://`, `git://`, `file::`, absolute paths, `sshkey=`, `.tar.bz2`/`.tar.xz` | Refused with the reason and a working alternative. |

**Registry.**
- Discovery: `GET https://<host>/.well-known/terraform.json`, field `modules.v1` (relative to the
  host or absolute). Both registries answer `{"modules.v1":"/v1/modules/",…}` (checked
  2026-12-15).
- Versions: `GET <modules.v1><ns>/<name>/<system>/versions`; the constraint goes through
  `select_version` (`src/provider/registry.rs:297`), with the installed version as `locked` only
  while it still satisfies the constraint (unlike providers, `:351-360`, a changed constraint
  reinstalls without `-upgrade`, as OpenTofu does), and never with `-upgrade`.
- Download: `GET …/<version>/download`. registry.terraform.io answers `204` with
  `X-Terraform-Get`; registry.opentofu.org answers `200` with `{"location": "…"}`. Both are
  accepted. A relative location resolves against the download URL. The location then goes through
  the same source parser and refusal table as a configured source, so a registry or an
  `X-Terraform-Get` header cannot point at `file::`, an absolute path, `s3::`, `git://` or another
  registry. Every target resolves to `git::https://github.com/…?ref=<sha>`. A registry-relative
  `//subdir` is appended to the location's own.
- **Default host: registry.opentofu.org**, as OpenTofu. Oxid's language is OpenTofu's, both
  registries resolve the seven targets, kms 4.0.0, avm-utl-interfaces 0.10.0 and cloud-dns 7.2.0 to
  the same ref (checked on 2026-12-15; for Azure only the case of the GitHub owner differs), and
  OpenTofu's
  registry has no terms restricting other tools. A source naming a host uses it. Correction to the
  brief: the provider default is registry.terraform.io (`RegistryClient::default`,
  `src/provider/registry.rs:117-118`); registry.opentofu.org is used only when
  `.terraform.lock.hcl` pins a provider there alone (`ProviderManager::qualify`,
  `src/provider/manager.rs:129-147`). Aligning the two defaults is outside this design.
- **Private registries (in).** A bearer token for a host comes from, in this order:
  `TF_TOKEN_<host>` (dots as `_`, hyphens as `__`); `credentials "<host>" { token = … }` in the CLI
  configuration, found as OpenTofu finds it (`TF_CLI_CONFIG_FILE`, `TERRAFORM_CONFIG`,
  `~/.tofurc`, `$XDG_CONFIG_HOME/opentofu/tofurc`, `~/.terraformrc`, plus `*.tfrc` and
  `*.tfrc.json` in the CLI configuration directory); `credentials.tfrc.json` in that directory
  (`~/.terraform.d/` or its XDG equivalent; written by `tofu login` / `terraform login`). The token
  goes only to that host over https, never to a download location on another host, and never into
  logs or errors. `credentials_helper` is out.

**git.**
- Shells out to `git`; no new dependency. Without `git` on `PATH`, init fails naming the module
  and saying that registry modules resolve to git sources.
- Install: `git init` a temporary directory; `git fetch --depth 1 -- <url> <ref>` (a branch, tag
  or SHA; GitHub and GitLab serve a reachable SHA). If the server refuses a SHA, fetch every branch
  and tag (`'+refs/heads/*:refs/remotes/origin/*' '+refs/tags/*:refs/tags/*'`) and resolve the SHA
  locally. Peel with `git rev-parse FETCH_HEAD^{commit}`: a registry ref can be an annotated tag
  object (registry.opentofu.org returns the tag object `57846988…` for hashicorp/dir/template
  1.0.2, registry.terraform.io its commit `556bd649…`). Then `git checkout --detach <commit>`,
  `git submodule update --init --recursive`, record the ref and the commit, remove `.git`, check
  symlinks as for archives, and move into place.
- Every command runs with `-c protocol.allow=never -c protocol.https.allow=always
  -c protocol.ssh.allow=always -c protocol.file.allow=never -c protocol.ext.allow=never
  -c protocol.git.allow=never` (the explicit denials win over a user's own
  `protocol.file.allow=always`; all of them also cover submodules) and `GIT_TERMINAL_PROMPT=0`, so
  `ext::` (runs commands), `file::`/local and plain `git://` transports fail. The URL comes after
  `--`, and a host or path starting with `-` is refused before git runs; a ref must match
  `^[A-Za-z0-9][A-Za-z0-9._/+@-]*$`. `GIT_SSH_COMMAND` defaults to `ssh -o BatchMode=yes` (a
  user's own value is kept) so ssh never waits on a prompt. Each git command has a 10-minute
  timeout, and a checkout over the archive caps below is refused. The user's credential helpers
  and ssh agent still work for private repositories.

**https archives.**
- `reqwest`, as the provider downloader (`RegistryClient::fetch`, `src/provider/registry.rs:447`),
  https only, redirects only to https. A plain https URL is first asked for `X-Terraform-Get`
  (`?terraform-get=1`), as go-getter does; HTML meta tags are not read.
- `checksum=sha256:<hex>` is verified before extraction.
- Download cap 256 MiB; extraction caps of 1 GiB in total and 100,000 entries (archive bombs).
- zip (the `zip` crate) and tar.gz (`flate2` and `tar`), already dependencies.
- Every entry is checked before it is written: no absolute paths, drive prefixes, backslashes or
  `..` components (zip-slip); no device files, FIFOs or hard links; no duplicate names, also
  compared case-insensitively (macOS); a symlink only if it is relative and resolves inside the
  package, and symlinks are created after every regular file, so none can redirect a later
  entry. Modes are clamped to 0644/0755. Extraction goes to a
  temporary directory beside the destination, then is renamed into place.
  `extract_provider_archive` (`src/provider/registry.rs:868-906`) is flat-only by design and is
  not reused.

**Installed layout and pinning.**
- Packages go under `.terraform/modules/` in the working directory, beside `.terraform.lock.hcl`
  (which Oxid reads from there, `src/provider/cache.rs:80`), as Terraform keeps both in its data
  directory; `Dir` values are relative to it, so run from the configuration directory they equal
  OpenTofu's. The manifest is
  `.terraform/modules/modules.json` in Terraform's format: `{"Modules":[{"Key":"vpc","Source":
  "registry.opentofu.org/terraform-aws-modules/vpc/aws","Version":"6.9.0","Dir":
  ".terraform/modules/vpc"}]}`, with keys as call names joined by `.` (`eks.kms`), the root as
  `Key ""`/`Dir "."`, local children recorded with their relative `Dir`, and subdirectories
  appended to `Dir`. Reasons: `path.module` then has the value OpenTofu gives it, so planned values
  built from it match (section 10); modules that read the manifest work (Azure's telemetry reads
  `${path.root}/.terraform/modules/modules.json`, `main.telemetry.tf:25-28`); `.terraform.lock.hcl`
  is already shared with Terraform (`src/provider/lockfile.rs:7`).
- Oxid's pins are its own: `modules.lock.json` in Oxid's working directory (`-w`, default `.oxid`,
  `src/main.rs:67-69`; owner-only) records per key the source, the
  selected version, the resolved location (git URL and commit, or archive URL and SHA-256) and the
  `h1:` hash of the installed tree. Every command verifies each remote module's tree against it
  before parsing. `package_h1` (`src/provider/registry.rs:684-704`) reads one flat directory and
  refuses anything but regular files; beside it goes Oxid's own tree hash: `h1:` over relative
  paths, with a symlink hashed as its target path (Go's `dirhash` has no symlinks).
- A directory a different tool installed (in `modules.json`, not in Oxid's lock) is not trusted:
  `oxid init` fetches the source and adopts the directory if the hashes agree, else replaces it.
  It only ever writes or removes `.terraform/modules/<key>` paths it derives from call keys, never
  a `Dir` read from the file. `resolve_source` also derives every path, from the call key for a
  remote module and from the source for a local one, and reads `modules.json` only to check that
  a key is installed for the same source and version.
- `modules.json` records registry sources with the host Oxid used (registry.opentofu.org by
  default), as OpenTofu does; Terraform, which writes registry.terraform.io, then asks for
  `terraform init`, exactly as it does after `tofu init` today. No state or infrastructure is
  affected.
- No global download cache: init downloads what it has not pinned.

**Out: `s3::` and `gcs::` sources.** The product owner's list is local, registry, git and https;
neither appears in the target modules; `gcs::` needs a new SDK; `s3::` would tie module installs to
the `s3-backend` feature (on by default, but optional). The error names the alternatives: a registry, git, or a
pre-signed https archive URL.

As built in T8 (where the design was unclear or wrong against the code, the safer reading):

- **Interfaces.** `resolve_source` stays the local-path resolver T2 tests; the loader calls a new
  `resolve_module(source, version, caller_dir, package_root, key) -> (dir, package_root)`, which
  resolves local paths through it and remote ones through `module_install::installed_dir`
  (`modules.json` record for that key, source and version; pin in `modules.lock.json`; tree hash).
  `module_install::install(root, upgrade)` takes no working directory: `modules.lock.json` is
  found through `module_install::set_working_dir`, which `main` calls once with `-w` (`.oxid` when
  unset, for library callers). `RegistryClient::fetch` is not reused: module downloads need the
  256 MiB cap, https-only redirects and errors without the URL's query, so the installer has its
  own client. The recursive hash is `registry::tree_h1` (Go's `dirhash` for regular files; a
  symlink is hashed as its target under its name plus a NUL).
- **Pins.** Each lock entry has `source`, `version`, `location` (the package actually fetched,
  after any `X-Terraform-Get`, redacted: for people only), `commit` or `sha256`, `subdir` and `h1`.
  A pinned module whose tree is intact is not fetched; one re-fetched without `-upgrade` fetches
  the pinned commit and must match commit or SHA-256 and tree hash, or init stops naming
  `-upgrade`. The location is not compared: private registries sign a new download URL per
  request. A directory another tool installed is never adopted: without an Oxid pin it is fetched
  and replaced. Symlinks are checked lexically and where they resolve, in the temporary directory
  and again once the package is in place.
- **Credentials.** Registry tokens go only to registry API calls (discovery, versions, download
  location) on the host they are for, never to downloads, even on that host; OpenTofu sends the
  registry host's token to its `modules.v1` service even on another host, which Oxid does not.
  Files are read as OpenTofu merges them (a later file wins; with `TF_CLI_CONFIG_FILE` or
  `TERRAFORM_CONFIG` set, only that file). Downloads (archives
  and `X-Terraform-Get` requests) use `~/.netrc` or `$NETRC`, as OpenTofu's go-getter does (not in
  the design). Credentials written in a source URL are refused rather than redacted; messages drop
  query strings other than `ref`, `depth` and `archive` (pre-signed URLs).
- **git.** `GIT_ALLOW_PROTOCOL=https:ssh` is set besides the `-c protocol.*` settings, because
  that variable overrides them; hooks are off (`core.hooksPath=/dev/null`), and so is git-lfs
  (`GIT_LFS_SKIP_SMUDGE=1`, empty `filter.lfs.*`), which downloads from any URL a repository
  names; `origin` is added
  before fetching so relative submodule URLs resolve as in a clone. Query parameters other than
  `ref`, `depth` and `sshkey` (refused) are refused; `depth` is accepted and Oxid fetches with
  depth 1 anyway. `.git` entries are removed everywhere, archives included.
- **Also refused:** `oci::`, subdirectory globs (`//*`), `checksum=` types other than sha256 and on
  non-archive URLs, and module names that are not identifiers (by the installer; the parser does
  not check them yet, which OpenTofu does at parse: left for T2's code).
- **`X-Terraform-Get` subdirectories.** As go-getter's `getSubdir`, the `//subdir` an
  `X-Terraform-Get` answer names becomes the package root (only it is kept), and the configured
  `//subdir` is the module's directory inside it; a registry location's `//subdir` is joined with
  the registry address's instead, as OpenTofu does. A re-fetch must also match the pinned
  subdirectory. tar long names and pax headers count against a decompression budget (the tar
  crate reads them whole). An exact constraint `6.9` selects `6.9.0`, as go-version compares
  them (`select_version`, shared with providers). git fetches are bounded by the timeout and the
  checkout caps, not by bytes.
- **Cycles.** The installer refuses a cycle as the loader does (canonical directories, plus source
  and version for remote packages, which are new on disk for every key) and stops after 10,000
  module calls, so calls that fan out cannot run it forever. Until T10, `oxid init` reports the
  module refusal when an install fails, with the install error as a warning.
- **Test switch.** Debug builds with `OXID_TEST_FAULT=allow-local:modules` accept `http://`
  registries, archives and `X-Terraform-Get`, and `git::file://` for the top-level fetch (never
  for submodules), so `tests/module_install_test.rs` runs against a local server and repositories.
- **Compared with `tofu get`** (OpenTofu 1.11.5) on vpc 6.9.0, security-group `//modules/http-80`
  6.0.0 (local `../..` inside it), eks 21.30.2 (kms nested), the Azure vnet 0.23.0
  (avm-utl-interfaces nested twice), google network 18.4.0, s3-bucket 5.18.0, iam `//modules/iam-role`,
  a `github.com/...//subdir?ref=` source, `git::https://` sources and nested local modules:
  `modules.json` is byte-identical, and the trees are identical apart from `.git` (removed by
  Oxid) and dot-files OpenTofu leaves out when it copies an earlier install of the same package in
  one run (`copy.CopyDir` skips them; Oxid fetches each key).
- **Left:** (cloudposse/label/null 0.25.0's `main.tf`, a conditional spanning lines in an object
  `for`, parses since hcl-rs 0.20.2 / hcl-edit 0.10.1; `tests/fixtures/modules/eval/cloudposse-label`.)
  Registry versions are written as the registry lists them,
  where go-version would normalize `1.0` to `1.0.0`. The tree is hashed before the loader parses
  it, so a local process writing to `.terraform/modules` between the two is not detected (it can
  write the configuration anyway).

### 4.8 Dynamically typed attributes (T9)

cty's msgpack form of a `DynamicPseudoType` value is a two-element array of the JSON type and the
value; Oxid encodes JSON as plain msgpack (`json_to_msgpack`, `src/provider/protocol.rs:1413`).
Encode and decode attributes whose schema type is `"dynamic"` in that form, using the schema that
`build_full_resource_config` already has. T9 first confirms from the azapi schema which attributes
are dynamic (in azapi 2.x `body`, `output`, `sensitive_body` and
`replace_triggers_external_values` are expected to be; `headers` is `map(string)`); if none are,
T9 reduces to a regression test.

As built in T9 (checked against `tofu plan`, `tofu show -json`, `tofu apply` and its
terraform.tfstate of OpenTofu 1.11.5, and go-cty v1.16.2 itself):

- **azapi.** The schema of azure/azapi 2.8.0 (downloaded by `oxid init`, read with `tofu
  providers schema -json`; no credentials, nothing created) has these dynamic attributes, all at
  the top level of their block: `azapi_resource` and `azapi_data_plane_resource` `body`,
  `output`, `replace_triggers_external_values`, `response_export_values` (and
  `azapi_resource.sensitive_body`, which is write-only); `azapi_update_resource` `body`,
  `output`, `response_export_values`, `sensitive_body`; `azapi_resource_action` (resource, data
  source and ephemeral) `body`, `output`, `response_export_values`, `sensitive_output`,
  `sensitive_response_export_values`; data `azapi_resource` and `azapi_resource_list` `output`,
  `response_export_values`. There is no `headers`: `create_headers`, `read_headers`,
  `update_headers` and `delete_headers` are `map(string)`. The provider configuration has none.
  azapi plans offline with fake credentials and `schema_validation_enabled = false`: oxid's
  plan of an `azapi_resource` with a `tolist` inside `body` matches `tofu plan` but for the known
  differences (an empty `identity` block shown, `schema_version` 0, the registry host) and the
  `sensitive_body = (write-only attribute)` line (below); plan JSON's output of `body` has
  OpenTofu's type (`tags_list` a `list(string)`, a tuple before).
- **The codec** already wrote cty's `[type JSON, value]` (design 0003, step 2);
  `tests/dynamic_type_test.rs` checks it byte for byte against go-cty's `msgpack.Marshal`
  (primitives, list, set, map, tuple, object, typed and untyped nulls and unknowns, a dynamic
  attribute inside an object type) and `ctyjson.Marshal`'s `{"value", "type"}`.
- **Types kept.** Two places lost them: (1) the configuration reached `decode_config` as JSON,
  so `tolist`, `toset` and `tomap` became tuples and objects; `ConfigSpec::decode` now takes the
  evaluated value too (`decode_for(.., (json, Some(&configured)), ..)`) and converts each
  attribute from it (destroy, which sends a configuration with unknowns nulled, and provider
  blocks keep the JSON path). (2) oxid's JSON wrote a dynamic value plain unless its type held
  a list, set or map (0003, 5.5), so an unknown or null lost its type and plain JSON was
  guessed again; now every value in a dynamic position whose type is not dynamic is written
  with its type (`{TYPED_KEY: [type, value]}`; still decided by the type, so a value is written
  alike known or not). Rows, plans and journals so keep the types; the plan display, plan JSON
  and `state show` strip the wrapper (`drift` too, before comparing). Equality
  (`cty::json::same_json`, behind `same_values`, `replace_paths`, `replace_triggered_by` and
  `terraform_data`'s plan) is cty's `RawEquals`: values written with different types differ
  (`tolist` to `toset` updates, or replaces through `triggers_replace`, as `tofu plan` shows),
  and a value a row of an earlier version holds plain equals it with any type, so such rows
  plan no change (rather than an update, or a replacement through `replace_triggered_by`).
  The approved-plan check (`known_values_match`) compares inside dynamic values (with their
  types where the approved one is wholly typed), and `unknown_paths` names their parts.
  `replace_triggered_by` attributes look into dynamic values and compare the part with its
  type (`typed_part`); an `ignore_changes` path into one, at any depth (`body.properties.a`),
  replaces that part as a typed value and writes the value again with the type that gives
  (`ignore_in_dynamic`), so a prior part with more or fewer attributes, or a longer list, is
  kept as stored, as OpenTofu keeps it. A string index follows OpenTofu's
  `processIgnoreChangesIndividual` (checked with `tofu plan`): into a map it names the
  element; as the last step into an object it ignores the whole object; in the middle into an
  object it ignores nothing. A typed null in a dynamic position is null to ProposedNew
  (`objchange`, `cty::json::is_null_json`), so an optional and computed attribute keeps its
  prior value. The parts `ignore_changes` keeps (`kept_parts`/`leaf_marks`) are named inside
  the value, so a mark inside it stays on its part: `nonsensitive` of the whole value is still
  refused, as in OpenTofu.
- **`terraform_data`** follows `resource_data.go`: `output` of a new or replaced object is an
  unknown of `input`'s type (`input` itself when null), of an updated one an unknown of
  `input`'s type (also when null); `input` and `triggers_replace` compare with their types
  (`RawEquals`: `tolist(["a"])` to `toset(["a"])` updates).
- **Display and plan JSON.** An attribute holding a dynamic value shows its maps and objects as
  objects (unquoted keys), as OpenTofu shows dynamic values; `after_sensitive` and
  `sensitive_values` of a dynamic value follow its type (`SensitiveAsBool`: an unknown list,
  set or tuple `[]`, map or object `{}`). The configuration of
  `tests/dynamic_type_test.rs` (objects, `tolist`, `toset`, `tomap`, a string, null,
  `triggers_replace`) plans byte for byte as `tofu plan` from "will perform the following
  actions" to the summary, and its plan JSON equals `tofu show -json`'s but for the known
  deliberate differences (0002 4.5, T7).
- **State export** writes every value at a dynamic position of the schema in cty's form, as
  Terraform state holds it, also one an earlier version stored plain (with its JSON's type;
  `protocol::dynamic_values_as_cty`, shared with `old_version_state_json`); the built-in
  provider's schema is now found by `state export` and `state show` (it warned that it could
  not load it). Exported, the fixture plans no changes with `tofu plan` and Terraform 1.5.7.
- **`count` to `for_each`** (found in T7): the implied move of `x[N]` to `x["N"]` (added for
  rows imported by oxid before 0.5, stored with unquoted numeric keys, which migration 4 could
  not tell from `count` indexes) is gone. As OpenTofu, `x[0]` is deleted
  (`# (because resource does not use count)`) and `x["0"]` created, byte for byte as `tofu plan`;
  a `moved` block keeps the object. Plan warns of the possible move (`warn_possible_moves` also
  pairs `x[N]` with `x["N"]`), naming `oxid state mv`. A row `x[N]` whose first history entry
  is an import, with `x["N"]` configured, is not deleted: plan refuses
  (`refuse_imported_numeric_keys`, as `refuse_collapsed_rows` does), naming a `moved` block,
  `state mv` and a targeted apply (`-target` exactly the row's address); such a row may be an
  old import of that very instance.
- **Apply** prints `Apply complete! Resources: 0 added, 0 changed, 0 destroyed.` also when
  nothing changed, and lists outputs by name, as OpenTofu.
- **Deliberate differences.** A mark inside a dynamic value marks the whole attribute (in the
  plan, plan JSON and export's `sensitive_attributes`; more, never less, as for maps since T7).
  Apply's `Outputs:` show values untyped (`[` where OpenTofu writes `tolist([`), and output
  types are still not stored (`state export` warns; 0003 7.3). Rows an earlier version stored
  plain keep their guessed type until they change (`terraform_data` is unreleased, so only
  providers' dynamic attributes have such rows), and compare equal to any type meanwhile.
  `drift` compares dynamic values by their values, so a type-only drift is not reported.
  Dynamic attributes of nested attributes
  (`nested_type`) are decoded from JSON, so `tolist`/`toset`/`tomap` there still read as
  tuples and objects (azapi has none). The wrapper shows in `state history --json` and
  `oxid query`, which show what is stored.
- **Bench** (`bench/run.sh`, oxid only, release builds of main at e202b6e and of T9 after both
  reviews, runs interleaved, destroy left out by the session's policy; the machine was loaded,
  load average about 9); seconds, the median of three, main / T9:

  | step | N=1000 | N=5000 |
  | --- | --- | --- |
  | init (providers cached) | 0.11 / 0.10 | 0.88 / 0.90 |
  | first apply | 1.01 / 1.03 | 3.93 / 3.80 |
  | no-op plan (refresh on) | 0.39 / 0.38 | 1.77 / 1.78 |
  | no-op plan (refresh off) | 0.31 / 0.29 | 1.28 / 1.34 |

  `tests/e2e/provider_matrix.sh` with the local cases (random, noblock, indexed, null, time,
  tls, local, external, archive, shell): all pass, the destroy step skipped
  (`E2E_SKIP_DESTROY`).
- **Left for T10.** Write-only attributes (`write_only` in the schema, azapi's
  `sensitive_body`) are not recognized: oxid shows nothing where OpenTofu shows `(write-only
  attribute)`, and has not been checked to keep them out of plans and state. (Done in T10, 4.9.)

### 4.9 Integration (T10)

As built in T10 (checked against `tofu init`, `tofu validate`, `tofu plan` and `tofu show -json`
of OpenTofu 1.11.5 on the configurations below; nothing was applied to a cloud):

- **Modules run.** `load_workspace` loads the tree (`load_tree` is gone: one loader); only YAML
  configurations with modules stay refused. The `OXID_TEST_FAULT=allow-modules:load` switch is
  deleted and every test that set it runs without it; `cmd_init` no longer falls back to the
  refusal after installing. `oxid validate` counts providers, resources, data sources and module
  calls over the whole tree. The `provider_meta` warning is printed once per run, naming the
  first module that has one and how many others do (most AWS and Google registry modules have
  one; it was one line per module). `oxid init` prints why a provider could not be installed
  (the error's whole chain, as `no available releases match the given constraints`).
- **`tests/e2e/08-modules`**: a `for_each` call whose module calls another with `count`, a
  direct call of the inner module, `terraform_data`, outputs read through both levels. Run by
  `tests/e2e_test.rs` (on a copy: `init` writes `.terraform/modules/modules.json` beside the
  configuration), by `fixture_eval_test` (it loads every `tests/e2e/*`) and by
  `provider_matrix.sh` as the `modules` case.
- **`tests/e2e/modules_compat.sh`** (section 10) runs the cases in
  `tests/fixtures/modules/compat/` in two copies, tofu's and oxid's, and compares
  `modules.json` (Key, Source, Version, Dir), whether `validate` succeeds, the human plan from
  "will perform the following actions" to the end of "Changes to Outputs" (ids written `ID`) and
  the whole plan JSON, normalized for the deliberate differences below. Offline: fake AWS
  credentials with the `skip_*` settings, and the STS and SSM endpoints pointed at a local stub
  the script runs (`GetCallerIdentity`, `GetParameter`), so `aws_caller_identity`, iam-role,
  s3-bucket and eks plan without LocalStack; Google with a fake `access_token`. After init both tools
  run with `HTTPS_PROXY` pointing at a closed local port (the stub excepted), so a request to
  any other cloud API fails rather than leaves the machine. Both tools read an
  empty CLI configuration (never `~/.tofurc`); `TOFU_CLI_CONFIG` gives tofu's init another (a
  provider mirror, when the network is slow). eks, the known gap below, does not fail the run.
  CI runs the provider-free cases (`null-label`, `dir-template`) after the tests; the AWS and
  Google cases download about 1.5 GB of providers and run by hand. All AWS cases
  pin hashicorp/aws 6.75.0 (s3-bucket 5.18.0 needs `>= 6.44`, eks 21.30.2 `>= 6.59`); Google
  6.50.0 and google-beta 8.12.0. security-group 6.0.0 has a new interface (`ingress_rules` is a
  map of rule objects; `http-80` takes `ingress_cidr_ipv4`), so its case is written for it.

  | Case (version) | init (`modules.json`) | validate | plan | plan JSON |
  | --- | --- | --- | --- | --- |
  | hashicorp/dir/template 1.0.2 | match | match | match | match |
  | cloudposse/label/null 0.25.0 (two calls, `context` chained) | match | match | match | match |
  | terraform-aws-modules/vpc 6.9.0 (public, private, database subnets, one NAT gateway) | match | match | match | match |
  | security-group 6.0.0, root and `//modules/http-80` | match | match | match | match |
  | iam 6.12.0 `//modules/iam-user` | match | match | match | match |
  | iam 6.12.0 `//modules/iam-role` (instance profile, policies) | match | match | match | match |
  | s3-bucket 5.18.0 (versioning, SSE, lifecycle, TLS and transport policies) | match | match | match | match |
  | terraform-google-modules/network 18.4.0 (subnets, secondary ranges, route, firewall) | match | match | match | match |
  | eks 21.30.2 (one managed node group) | match | match | oxid refuses (below; plans in 0.7.2) | — |

  Azure (avm-res-network-virtualnetwork) was not compared: it needs real Azure or azapi
  offline settings, which T9 checked for azapi alone.
- **Fixed on the way** (each a difference the comparison showed):
  - `dynamic` blocks that make no blocks for an attribute written as blocks (blocktoattr)
    leave it null, as OpenTofu's `fixupBlocksExpr` does; oxid sent `[]` (vpc's
    `aws_default_route_table.route`, `aws_default_security_group.ingress`/`egress`,
    `aws_nat_gateway.availability_zone_address`), which asks the provider to remove every route
    or rule where OpenTofu leaves them computed.
  - `depends_on = [var.x]` / `[local.y]` link what the value reads (`dep_nodes`), as
    OpenTofu's edge to the variable or local; it was refused as an undeclared resource `var.x`
    (google network's `routes` and `firewall_rules` modules). `var.x.y` is refused, as
    OpenTofu refuses a reference to an attribute there.
  - The human plan shows the schema's nested blocks as blocks for creates, reads and deletes
    (`PlannedChange::blocks`, a `BlockShape` tree from the schema; `block_groups` in the
    formatter): attributes first, then blocks by name, a blank line before each group when the
    block shows attributes, `name "key" {` for map blocks, `name (known after apply)` for an
    unknown one, `name {}` for one with nothing to show, empty strings left out inside, as
    `renderers/block.go` does. This lifts T7's
    shortcut for those actions.
  - Plan JSON's `configuration`: single and group blocks are objects (`BlockShapes`, from the
    schemas planning loaded, by mode and type), `dynamic` blocks are left out, providers carry
    `version_constraint` (`json_version_constraint`, OpenTofu's `VersionConstraintsString`:
    padded versions, `~> 6.2` kept to two parts, deduplicated, sorted by version, prerelease
    first, then by `versionSelectionsBoundaryPriority`; a provider block's legacy `version` too), and a module variable's
    `default` is converted to its type (an object with optional attributes gets them null).
- **Write-only attributes** (T9's leftover). The schema's `write_only` is read (protocol 5 and
  6); oxid sends `ClientCapabilities { write_only_attributes_allowed: true }` on the RPCs
  OpenTofu sends it on (Configure, ValidateResourceConfig, PlanResourceChange, ReadResource,
  ImportResourceState, ReadDataSource), so framework providers accept a configured value.
  `normalize_state` (every managed object a provider returns: plan, apply, read, upgrade, move,
  import) nulls the write-only paths (`objchange::take_write_only`, OpenTofu's `WriteOnlyPaths`:
  nested blocks and nested attributes too) and, as `validation.WriteOnlyAttributes`, fails with
  "Invalid provider response: Resource type ... returned an actual value for the write-only
  attribute ..." when one held a value (not for import, which OpenTofu does not check; at apply
  the error goes with the object, saved without the value). The plan's `user_config` (saved
  plans, plan JSON's deferred reads) has them nulled too (also in a list or set block written
  once, which a configuration holds as a bare object), so neither state, a plan, a saved plan
  nor plan JSON's values hold them; plan JSON's `configuration` still writes a literal as
  `constant_value` and `variables` their values, as `tofu show -json` does. The plan shows
  `+ value_wo = (write-only attribute)` (`- ... -> null` in a delete, `~` in an update that
  changes something), as OpenTofu does. Checked with hashicorp/aws 6.32.1's
  `aws_ssm_parameter.value_wo` (offline plan): the human plan matches `tofu plan` byte for byte
  but for oxid's name, and plan JSON's `after.value_wo` is null with `after_sensitive.value_wo`
  true, as OpenTofu's.
- **`refuse_collapsed_rows`** skips a row only when a `-target` is exactly its address, as
  T9's `refuse_imported_numeric_keys` does: `-target=x` selected `x[0]` and deleted such a row
  unseen.
- **Deliberate differences** (and gaps), beyond those of 4.5 and 4.8:
  - plan JSON has no `checks` (the results of variable validations and conditions); the
    conditions are still evaluated and fail the plan as in OpenTofu;
  - `child_modules` are ordered by address; OpenTofu lists them in the order its walk planned
    them, which varies with the graph;
  - `schema_version` 0 and the empty `[]`/`{}` markers of `after_sensitive` and
    `sensitive_values` (4.5, unchanged);
  - an update or replacement still shows nested blocks as attributes (no schema-aware diff of
    blocks yet); a nested block marked sensitive as a whole shows as an attribute
    `(sensitive value)` where OpenTofu prints its "At least one attribute in this block is (or
    was) sensitive" form;
  - write-only attributes show only at the top level of an object (OpenTofu also inside nested
    blocks), and in an update with `~` whenever something else shows a change (OpenTofu counts
    them as unchanged when only nested blocks change); one that alone forces a replacement
    shows, as OpenTofu shows it;
  - a provider returning values for several write-only attributes gets one error, for the
    first; a path into a set names the element by its position (`[0]`), OpenTofu by its value;
  - plan JSON's `configuration` writes provider blocks' nested blocks as lists (no provider
    schema there), map blocks as lists (oxid refuses labelled nested blocks anyway), and takes a
    resource type's block shapes by mode, provider and type;
  - `oxid validate` does not convert module arguments to the variables' types; `plan` does,
    with OpenTofu's message (a string given for google network's `routes[*].tags`, a
    `list(string)`, passes `oxid validate` and fails `tofu validate`);
  - a missing local module directory is "`module.x: source "./m": no module directory at m`",
    where OpenTofu says the module is not installed;
  - **eks 21.30.2 does not plan**: its node group sizes `data.aws_eks_cluster_versions` with
    `count = var.create && var.kubernetes_version == null ? 1 : 0`, where `kubernetes_version`
    is `time_sleep.this[0].triggers["kubernetes_version"]`: a managed resource's attribute that
    its configuration makes known at plan. oxid expands `count` before managed resources are
    planned, so it refuses (`count depends on values that are not known until apply`);
    OpenTofu expands after `time_sleep` is planned. The same holds at the root
    (`count = null_resource.a.triggers["v"] == null ? 1 : 0`). Planning such expansions after
    their resources is a graph change (T5's expansion waits only for data sources); eks is the
    design's stretch goal. **0.7.2** plans it (design 0005): expansions wait for the planned
    values of managed resources too; eks's plan then differs from OpenTofu's only in how two
    data sources read at apply are shown (0005, "Comparison").
- **Gates** (after both cold reviews): `cargo fmt`, `cargo clippy --all-targets --all-features
  -D warnings`, `cargo test --all-features` with `OXID_TEST_PG_URL`: 751 passed, 0 failed, 26
  ignored (one test failed once on a provider download reset by the network and passed when
  run again). `modules_compat.sh` with the release build: every case matches but eks.
  `tests/e2e/provider_matrix.sh` with the local cases (random, noblock, indexed, null, time,
  tls, local, external, archive, shell) and `modules`: all pass, the destroy step skipped
  (`E2E_SKIP_DESTROY`; the session's policy refuses destroy commands, so the
  `e2e_08_modules_full_cycle` test, which destroys, was not run either; `e2e_08_modules_validate`
  passes).
- **Bench** (`bench/run.sh`, oxid only, release builds of main at 7d633ae and of T10 after both
  reviews, runs interleaved, destroy left out by the session's policy); seconds, N=1000 the
  median of three, N=5000 once, main / T10:

  | step | N=1000 | N=5000 |
  | --- | --- | --- |
  | init (providers cached) | 0.10 / 0.10 | 0.86 / 0.87 |
  | first apply | 0.96 / 0.94 | 3.82 / 3.60 |
  | no-op plan (refresh on) | 0.37 / 0.37 | 1.70 / 1.72 |
  | no-op plan (refresh off) | 0.28 / 0.27 | 1.25 / 1.25 |
- **Live checks** (`tests/e2e/live/`, run by hand): a VPC, security group, S3 bucket and IAM
  role from these modules on AWS eu-central-1 (availability zones from a data source), and a
  network with subnets and a firewall rule and a bucket on GCP, every name prefixed with a run
  id and every AWS resource tagged with it; `run.sh <aws|gcp> up` applies, plans again
  expecting no changes and writes an inventory of the state and of what the cloud holds with
  the run id; `down` destroys and checks nothing is left. Not run in T10.

## 5. Scope decisions

| Edge | Decision | Why |
| --- | --- | --- |
| Local, registry, git, https sources | In | Product owner. |
| `s3::`, `gcs::`, `hg::`, Bitbucket shorthand, `git://`, `http://`, `file::` | Out, refused with an alternative | 4.7. |
| Default module registry | registry.opentofu.org | 4.7. |
| Private registry credentials | In: `TF_TOKEN_*`, CLI config `credentials` blocks, `credentials.tfrc.json`; helpers out | Needed for private registries, little code. |
| `.terraform/modules` and `modules.json` | Same layout and format as Terraform; pins in Oxid's `modules.lock.json` (`.oxid/` by default) | 4.7. |
| `moved`, `removed`, including cross-type moves through `MoveResourceState` | In | Used by eks, iam, Azure and google; Azure moves across types. |
| `provider` blocks in children | In, with OpenTofu's restrictions | Legacy, but OpenTofu runs them. |
| `-target=module.x` | In | Operators rely on it. |
| `dynamic`, data `count`/`for_each`, pre/postconditions, `replace_triggered_by`, nested `ignore_changes`, template directives, argument expansion, `terraform_data`, `provider_meta` | In | Used by the target modules (argument expansion by null-label). |
| All 71 missing functions | In, P1 to P3 | "No partial support"; most are small. |
| `check`, `import` blocks, `terraform_remote_state`, `ephemeral` | Out, still refused | Used by none of the targets; separate features. |
| Provider-defined functions (`provider::`) | Out, "unknown function" | Only in the Azure module's tests. |
| Data source read at plan when it depends on an unchanged managed resource | Out; such an expansion errors | 4.3. |
| YAML modules, override files | Out, refused | Unchanged. |
| `provider_meta` values | Accepted, not sent | 4.1. |

## 6. Fail-closed rules

Each case errors with the feature and the module address (`module.net: dynamic block "x": labels
are not supported`):

- anything section 5 marks out, in a call or in a child;
- an undeclared or missing input, an undeclared output, an unknown `count`/`for_each` after the
  data-source pass;
- a cycle between modules or nesting deeper than 64;
- a local path leaving a remote package; a refused source form; a module not installed, or whose
  tree no longer matches its pin;
- `count`, `for_each` or `depends_on` on a call whose subtree has `provider` blocks; an alias in
  `configuration_aliases` that the caller does not pass;
- invalid `moved`/`removed` blocks (4.4); a cross-type move the provider cannot do;
- a root orphan that looks like a row imported at a root address by an earlier oxid (4.4).

## 7. Data-loss safety

- **Moves are explicit.** Moving `aws_s3_bucket.b` into `module.s3` without a `moved` block plans
  a destroy and a create and shows them that way, with the possible-move warning.
- **Existing state** needs no migration: root rows keep `module_path = ""`. Every release up to
  v0.5.1 imported module resources at root addresses, where copies collapsed into one row; the
  refusal (`src/state/models.rs:696-712`, commit 53ecaa0) is in the unreleased changes
  (`CHANGELOG.md:35`). Those rows cannot be repaired; the user re-imports into a new workspace
  (`oxid workspace new`, then `oxid import tfstate`). The CHANGELOG says so, and plan refuses to
  delete a root row that looks like one (4.4, Orphans) rather than only warning.
- **Atomic module moves** (4.6).
- **Installed modules are pinned** by hash, and no command loads a remote module whose tree no
  longer matches its pin (4.7).

## 8. Tracks

One heavy build at a time, so the tracks run one after another in this order. Each track lands on
`main` with its tests and the gates of AGENTS.md (`cargo fmt`, `cargo clippy --all-targets
--all-features -- -D warnings`, `cargo test --all-features`, the Postgres tests with
`OXID_TEST_PG_URL`), with the loader still refusing modules. So that CLI-level tests (saved plans,
`-target`, installed-tree checks) run before T10, T2 adds a debug-build-only switch in the style
of `OXID_TEST_FAULT` (`crate::executor::test_fault`): `OXID_TEST_FAULT=allow-modules:load` (it
matches `kind:target` pairs, `src/executor/mod.rs:15-24`) makes `load_workspace` skip the
refusal. Release builds ignore it; T10 deletes it.

Constructs that also work at the root keep failing closed until they are executed: T2 parses
`dynamic`, template directives, argument expansion, `moved`, `removed`, pre- and postconditions,
`replace_triggered_by` and nested `ignore_changes` paths, but refuses each at load, as today; T4
lifts the refusals of the first three and T6 of the rest. Otherwise `main` would, between T2 and
T6, ignore a root `moved` block (and plan a destroy and create), skip preconditions, and overwrite
a nested `ignore_changes` field (`apply_ignore_changes`, `src/executor/engine.rs:4248`, matches
top-level keys only).

| Track | Owns | After | Size |
| --- | --- | --- | --- |
| T1 State addresses | new `src/config/address.rs`, `src/config/mod.rs`, `src/state/models.rs`, `src/state/sqlite.rs`, `src/state/postgres.rs`, `src/state/backend.rs`, `src/main.rs` (state commands, `export_tfstate`, `parse_instance_address`), new `tests/state_modules_test.rs`; `tests/state_backend_test.rs` (`check_tfstate_refusals`, :216-257); `tests/common/mod.rs` and `tests/state_export_test.rs` (moves `plans_no_changes`, :188, into `tests/common/` to reuse it; as built, into `tests/common/tofu.rs`, which the two test files that use it include with `#[path]`, so the others do not compile it as dead code); `CHANGELOG.md`, and the two `docs/commands.md` lines on `state rm`/`mv` and the export refusals that T1 makes wrong | — | 4 d |
| T2 Config tree and syntax | `src/config/mod.rs`, new `src/config/module_source.rs` (local paths only), `src/hcl/parser.rs`, `src/hcl/mod.rs`, `src/hcl/json_parser.rs`, `src/config/types.rs`, `src/config/loader.rs` (`load_workspace` keeps the refusal; a public `load_tree` without it, and the `allow-modules` test switch), `src/config/yaml_converter.rs` (the `ModuleRef` literal, :31); match arms for the new `Expression` and `TemplatePart` variants wherever a `match` must be exhaustive (`src/executor/eval.rs`, `src/executor/marks.rs` (deleted in 0003 step 5), `src/dag/resource_graph.rs`, `src/dag/validation.rs`), which refuse them until T4 or walk them for references; `tests/eval_test.rs` (the refusal tests at :42-51, :63, :103 and :706 now check the load-time refusals, and the `LifecycleConfig` literal at :522); `tests/tf_json_test.rs` (the `provider_meta` refusal at :679-684, now accepted); new `tests/modules_config_test.rs`, `tests/fixtures/modules/config/**` | T1 | 6 d |
| T3 Functions | new `src/executor/functions.rs`, `src/executor/mod.rs`, `Cargo.toml`, `Cargo.lock`; in `src/executor/eval.rs` the `BUILTINS` list, the fallback in `builtin()` and the CIDR code it moves out; `tests/fixture_eval_test.rs` (expects `md5()` to be unknown, :51-52); new `tests/functions_test.rs` | T2 | 6 d |
| T4 Module evaluation | `src/executor/eval.rs`, `src/executor/unknown.rs` (marks: on values since 0003 step 5, which deleted `src/executor/marks.rs`), `src/main.rs` (`configured_marks_of` in `state export`, which replaced the one `Marks::config_of` call), the load-time refusals of `dynamic`, directives and argument expansion in `src/config/loader.rs`, new `tests/modules_eval_test.rs` | T2, T3 | 6 d |
| T5 Graph and expansion | `src/dag/resource_graph.rs` (keeping the old entry points as wrappers), `src/dag/validation.rs`, the `DagNode` literal in `add_orphans` (`src/executor/engine.rs:4101`), new `tests/modules_graph_test.rs` | T4 | 5 d |
| T6 Engine | `src/executor/engine.rs`, `src/executor/mod.rs`, new `src/executor/builtin_provider.rs`, `src/provider/manager.rs`, `src/provider/protocol.rs` (the `MoveResourceState` call), `src/state/models.rs` (`tfstate_provider` and `provider_instance` for the built-in provider), the `Forget` arms in `src/output/formatter.rs` (:166-174, :176-183, :746-750), the remaining load-time refusals in `src/config/loader.rs`, `src/main.rs` (plan, apply, destroy, graph, drift, blast-radius, `import resource`, `store_outputs`, `config_digest`, `configured_providers`), new `tests/modules_engine_test.rs`, `tests/fixtures/modules/engine/**` | T1, T5 | 9 d |
| T7 Plan output | `src/output/formatter.rs`, new `tests/modules_plan_json_test.rs` | T6 | 2 d |
| T8 Installer | `src/config/mod.rs`, `src/config/module_source.rs` (every source form), new `src/config/module_install.rs` (registry, git, https, extraction, manifest, pins, credentials), `src/provider/registry.rs` (recursive `h1`, `fetch` made crate-visible), `src/main.rs` (`cmd_init`), new `tests/module_install_test.rs` | T2 | 6 d |
| T9 Dynamic types | `src/provider/protocol.rs`, `coerce_value_to_cty_type` in `src/executor/engine.rs` (:3528-3637), new `tests/dynamic_type_test.rs` | T6 | 2 d |
| T10 Integration | `src/config/loader.rs` (lift the refusal, keep one for YAML modules, delete the test switch), `tests/cli_regressions_test.rs` (`module_blocks_are_refused`, :96, becomes a passing module run), `tests/tf_json_test.rs` (`module_blocks_fail_at_load`, :606-612), `tests/fixture_eval_test.rs` (expects the module refusal, :51, for `tests/fixtures/tf-json/modules/cdk.tf.json`, whose `./modules/app`, `./modules/network` and registry `hashicorp/dir/template` are absent: the expectation becomes the missing-module error; the test also loads every `tests/e2e/*` directory, so `08-modules` must evaluate there), `tests/e2e_test.rs` (runs the numbered `tests/e2e/NN-*` directories, :70, :205), `CHANGELOG.md`, `README.md`, `docs/commands.md`, new `tests/e2e/08-modules/`, `tests/e2e/modules_compat.sh`, `tests/e2e/provider_matrix.sh` (a new named `modules` case, since it runs named cases, :29), `tests/fixtures/modules/compat/**` | all | 5 d |

About 51 engineer-days. Shared files fix the order: `src/main.rs` (T1, T6, T8, T10),
`src/config/mod.rs` (T1, T2, T8), `src/config/module_source.rs` (T2, T8), `src/executor/eval.rs`
(T2, T3, T4), `src/executor/mod.rs` (T3, T6), `src/executor/engine.rs` (T6, T9),
`src/provider/protocol.rs` (T6, T9), `src/config/loader.rs` (T2, T4, T6, T10), `src/main.rs` also T4,
`src/output/formatter.rs` (T6, T7), `src/state/models.rs` (T1, T6),
`tests/fixture_eval_test.rs` (T3, T10). No two tracks can run in parallel without merging one
into the other.

### Regression tests per track

- **T1:** import and sync of a tfstate with `module.a.x`, `module.b.x`, `module.a[0].x`,
  `module.a["k"].module.b.x` and data sources in modules: one row each, `module_path` set, both
  backends; sync removes a module row missing from the file; export round-trips those rows and
  `tofu plan` on the exported state shows no changes (`plans_no_changes`, moved to `tests/common/`);
 a `module.x.provider["…"]` provider string is stored and exported verbatim; `state mv` root to module, module to root,
  instance to instance, `module.a` to `module.b` (all rows, one transaction; a fault injected in
  the middle leaves every row where it was); `state list --filter module=`; `state recover` of a
  module row; the deposed and version refusals still hold.
- **T2:** each construct in 4.1 parses in HCL and tf.json, and each refusal in section 6 that
  is syntactic; nested local modules and a cycle; `../` leaving a package root; tfvars read by the
  root only; strip markers on interpolations; argument expansion; the module-block refusal still
  holds through `load_workspace`, and the new variants are refused where T4 has not landed.
- **T3:** each function (except `templatefile`, `templatestring`, `issensitive`) against values captured from `tofu console` for the same inputs
  (committed as a table, so the test does not need tofu), including errors, unknown arguments
  (an unknown result) and `core::` names; IPv6 CIDR cases.
- **T4:** inputs with defaults, `nullable = false` with null, `optional()` defaults, type
  conversion with unknowns, validation known at plan and deferred to apply; outputs by
  index, key, splat and as an object; `path.module`; marks through inputs and outputs;
  templates with every directive and strip marker; `templatefile` relative to `path.module`;
  argument expansion; `issensitive`; `FnEnv` reaches the functions.
- **T5:** expansion of nested `count`/`for_each` modules; data `count`/`for_each`; an expansion
  that waits for a data source; edges through inputs and outputs; `depends_on` both ways; provider
  resolution (default, passed alias, child block, missing alias); (`terraform_data` resolving to
  the built-in provider is T6's, per 4.4); a module whose subtree has a `provider` block refuses
  `count`; a 53-call
  fixture shaped like security-group builds in a bounded time; the old entry points still give
  today's graphs.
- **T6:** with null, random, local and time providers: plan, apply, re-plan with no changes,
  destroy of nested modules; `moved` (resource into a module, `module.x` to `module.x[0]`, inside a
  child, explicit over implied, `to` already in state, a cross-type move with `from` absent and
  with `from` present against a fake provider with and without `MoveResourceState`) and
  `removed`; the root-orphan refusal; pre- and postconditions; `replace_triggered_by` with `terraform_data`;
  nested `ignore_changes`; orphans in a removed module; `-target=module.x` and
  `-target=module.x[0]`; the possible-move warning; a saved plan refused before any change after a
  child module file, or a file read by `file()`, changes; apply expands the instances plan
  expanded; `configuration.module_calls` in plan JSON; `moved`/`removed` addresses add no provider
  to install; the `removed` default without `lifecycle` matches `tofu plan`; the built-in
provider's refusal is replaced by `terraform_data` working at the root; a child-configured
provider runs and its address round-trips through export; the files read by functions during
plan are saved and checked. CLI cases run with `OXID_TEST_FAULT=allow-modules:load`.
- **T7:** golden plan JSON for a nested fixture, compared with `tofu show -json` output captured
  for it and committed; the human plan's headers.
- **T8:** against a local https test server and local git repositories: registry discovery with
  absolute and relative `modules.v1`, `204` and `200` downloads, relative locations, subdirs,
  version selection, pins, `-upgrade`; tokens sent only to the registry host; every refused source
  form, also when a registry location or `X-Terraform-Get` returns it; `ext::`, `file::` and
  `git://` refused, also through a submodule and with `protocol.file.allow=always` in the user's
  git config; a ref starting with `-`; an annotated-tag ref peeled to its commit; a SHA fetched by
  the fallback; a changed `version` constraint reinstalls without `-upgrade`; an escaping symlink
  in a git checkout;
  zip-slip, absolute paths, escaping symlinks, hard links, device entries, a bomb over the caps;
  a modified installed tree refused by plan; `git` missing from `PATH`.
- **T9:** round-trip of dynamic values through the msgpack codec; a fake provider schema with a
  dynamic attribute.
- **T10:** sections 9 and 10; the full gate set including `tests/e2e/provider_matrix.sh` and
  `bench/run.sh 1000 oxid terraform tofu` with no regression for configurations without modules.

## 9. Interface contracts

- **T1:** `config::address::Address { module: String, mode: Mode, type_: String, name: String,
  key: Option<Key> }` with `parse`, `Display`, `module_of(&str)`, and
  `ModuleInstance::parse("module.a[0].module.b")`. `StateBackend::move_resources(ws, &[Move])`
  where `Move { from, to, expected_version }`, one transaction, the `StaleResource` errors of
  `move_resource`; the moved row's `module_path`, `resource_name` and `index_key` derive from `to`.
- **T2 to T4, T5:** `ModuleRef` (`src/config/types.rs:197-205`) gains `count`, `for_each`
  (`Option<Expression>`), `dir: PathBuf` and `child: Option<Box<WorkspaceConfig>>`; its
  `variables` are the inputs. `WorkspaceConfig` gains `moved`, `removed`, `provider_meta` (parsed,
  unused; as built, no `provider_meta` field). `LifecycleConfig` gains `preconditions`, `postconditions` (`Vec<ValidationRule>`),
  `replace_triggered_by: Vec<Expression>` (replacing the unused `Vec<String>`); `ignore_changes`
  stays `Vec<String>` and now holds paths as written (`scaling_config[0].desired_size`), which T6
  parses. `Expression::DynamicBlocks { for_each, iterator, content }`; `TemplatePart::{If, For}`
  and a `strip` flag on interpolations (as built: strip markers are applied at parse and there is
  no flag, see 4.1); `Expression::FunctionCall` gains `expand_last: bool`. `load_tree(path)` loads the whole tree and `load_workspace` calls it (refusing modules until T10); children load through
  `resolve_source(source, version, caller_dir, manifest) -> Result<PathBuf>`, in `src/config/module_source.rs`, which T2 creates
  for local paths and T8 extends (as built in T2, the last parameter is `package_root:
  Option<&Path>`, see 4.1; T8 adds the manifest).
- **T3 to T4:** `functions::call(name, &[Json], &FnEnv) -> Result<Json>` where `FnEnv` holds the
  plan timestamp, the phase (plan or apply) and a log of files read; `functions::is_function(name)`.
- **T4 to T5, T6:** `ConfigScopes::new(root: &WorkspaceConfig)`, one configuration scope per
  module path; `EvalScope::instance(config_scope, caller: Arc<EvalScope>, key: Option<ResourceIndex>)`,
  which T5's builder calls as it expands each call (instance keys can wait on data sources);
  nodes keep their instance scope; `EvalContext` keeps one
  `resource_states` map keyed by full address.
- **T5 to T6:** `DagNode::{Resource, DataSource}` gain `module: String`; a new builder (the old
  `build_resource_dag`, `build_destroy_dag` and `statically_empty` stay as wrappers until T6 moves
  their callers) takes an `Expansion` input: either the data source
  values known so far (`HashMap<String, Json>`, plan and apply) or the stored rows (every other
  caller, 4.3). With data values, it also returns the expansions still waiting
  and the data sources they wait for.
- **T8 to T2:** `resolve_source` reads `.terraform/modules/modules.json` and Oxid's
  `modules.lock.json` and never fetches; `module_install::install(root, upgrade)` parses the root,
  installs, and parses each installed child in turn (4.7); it is called
  by `cmd_init` only.

## 10. Compatibility test plan

`tests/e2e/modules_compat.sh` (T10). Each case is a directory with a `main.tf` that calls one
module at its pinned version. For each case, in two copies of the directory:

1. `tofu init && tofu plan -out p && tofu show -json p > tofu.json` (OpenTofu 1.11.5 is on
   `PATH` locally and in CI, `.github/workflows/ci.yml:122-125`; the local `terraform` is 1.5.7,
   which the Azure module's `required_version = ">= 1.9, < 2.0"` refuses, so Terraform is a
   secondary check where the module allows it);
2. `oxid init && oxid plan --json > oxid.json`;
3. compare with `jq`, after sorting by address: `resource_changes[]` `address`,
   `module_address`, `mode`, `type`, `name`, `index`, `change.actions`, and `change.after` with the
   `after_unknown` paths removed; `output_changes` known values; `provider_name` compared without
   its host (Oxid writes registry.terraform.io, `src/output/formatter.rs:803-811`);
4. compare the two `.terraform/modules/modules.json` files (`Key`, `Source`, `Version`, `Dir`).

Cases and where they can run (nothing here was run while writing this design):

| Case | Plan | Apply, re-plan, destroy |
| --- | --- | --- |
| cloudposse/label/null 0.25.0, hashicorp/dir/template 1.0.2 (pure computation, null and local only) | offline, in CI | offline, in CI |
| Local fixtures with null, random, local, time and `terraform_data` covering section 2.1 | offline, in CI | offline, in CI |
| vpc 6.9.0, default inputs (no data sources) | offline with fake AWS credentials and the provider's `skip_*` settings | LocalStack (EC2) |
| security-group 6.0.0 and `//modules/http-80` | offline, `vpc_id` given as a string | LocalStack (EC2) |
| iam-user 6.12.0 | offline (only `aws_iam_policy_document`, computed by the provider) | LocalStack (IAM) |
| iam-role 6.12.0, s3-bucket 5.18.0 | LocalStack (`aws_caller_identity` calls STS) | LocalStack (IAM, S3) |
| vpc with `azs` from `data.aws_availability_zones` (the data-source expansion) | LocalStack | LocalStack |
| google network 18.4.0 | expected offline with a fake `access_token` (creates do not call the API); real GCP if not | real GCP |
| Azure vnet 0.23.0 with `enable_telemetry = false` | real Azure, unless azapi plans offline (to confirm in T10) | real Azure |
| eks 21.30.2 (stretch) | LocalStack for plan | real AWS (EKS is not in LocalStack's free edition) |

"Offline" means no cloud API: `tofu init` and `oxid init` still download modules and providers
from the registries and GitHub, so the CI job caches provider downloads (as `E2E_PROVIDER_CACHE`
does in `provider_matrix.sh`) and retries a failed init once. The CI job runs the
offline cases. LocalStack and cloud cases are opt-in, like `E2E_LOCALSTACK=1`,
`E2E_AWS=1` and `E2E_GCP=1` in `tests/e2e/provider_matrix.sh`, plus `E2E_AZURE=1`.

`tests/e2e/08-modules/` (run by `tests/e2e_test.rs`, and by `provider_matrix.sh` as its named
`modules` case) applies a nested local-provider fixture,
re-plans expecting no changes and destroys.

## 11. Complexity tracking

| Complexity | Why it is needed | Simpler alternative rejected because |
| --- | --- | --- |
| Data sources read before expansion (4.3) | vpc's own examples size `count` from `data.aws_availability_zones` | Expanding before any read, as today, refuses that configuration |
| Scope tree instead of flattening | Inputs, `count.index` and `each` differ per module instance | Rewriting expressions into the root loses per-instance scoping and error locations |
| Installing into `.terraform/modules` plus Oxid's own pins | `path.module` values and manifest readers must match OpenTofu; Terraform keeps no module hashes | `.oxid/modules` changes planned values built from `path.module` |
| `MoveResourceState` client | The Azure module moves between resource types | Refusing cross-type moves breaks upgrades of that module's existing users |
| An in-process `terraform_data` provider | Azure and avm-utl-interfaces use it; there is no plugin to download | None |
| 71 functions, P3 included | The product owner asked for no partial support | Only P1 would leave common root configurations failing; P3 is about 1 day and lands last in T3 |
| One release of about 51 days with no smaller viable slice (constitution I) | The product owner's decision: a release that runs only some modules is not shipped | Phase 1 local-only modules, as the earlier draft planned: registry modules are what users run |

## 12. Out of scope

Everything section 5 marks out, plus: storing module outputs in `resource_outputs` (OpenTofu keeps
only root outputs in state); a shared download cache across projects; sending `provider_meta`
values.

## 13. Risks

- **The engine track is large** (9 d). If it slips, split moves and removed blocks into their own
  track after T6.
- **Data-source expansion** changes when apply builds its graph; the regression test that apply
  expands the plan's instances guards it.
- **Evaluation cost** in deep module trees (4.2).
- **azapi** behavior is unconfirmed until T9 reads its schema.
