# Terraform / OpenTofu compatibility audit

Status: Phase 0 audit (no engine changes). Date: 2026-12-14.
Scope: which Terraform-language and execution semantics Oxid supports, measured by running the
same tiny configurations through Oxid, Terraform and OpenTofu and comparing plan actions.

## Method

- **Binaries:** Oxid `target/debug/oxid` (built from main around 2247f09; line numbers cited against 42209aa), Terraform 1.5.7
  (Homebrew's last MPL build), OpenTofu 1.11.5 (the release Oxid follows, `OPENTOFU_LANGUAGE_VERSION`
  in `src/config/loader.rs`).
- **Providers (offline, pinned):** hashicorp/null 3.2.3, random 3.6.3, local 2.5.2, time 0.12.1,
  tls 4.0.6. Terraform/OpenTofu install them from a local `filesystem_mirror`. Oxid gets a pre-seeded
  copy of its `.oxid/providers` cache.
- **Probe:** each probe is a directory with `main.tf` and an optional `step2.tf`. With no `step2.tf`,
  each tool runs `init` and `plan`. With one, each tool applies `main.tf`, then `step2.tf` replaces
  it and the tool plans again. Actions are compared after normalising to
  `"<address> <actions joined by ,>"`, sorted, from `terraform show -json` / `tofu show -json` and
  from `oxid plan --json`, which writes the same `resource_changes[].change.actions` shape.
- **State probes:** Terraform writes a real `terraform.tfstate`. Oxid imports it (`oxid import tfstate`
  or `oxid sync`), and all tools plan against the same objects.
- **Artifacts (scratchpad, not in the repo):**
  `/private/tmp/claude-501/-Users-chaitanyasistla-oxide/be6daae3-c2d6-4ea8-b322-6ae7abb8f772/scratchpad/compat/`
  holds `probes/<NN-name>/` (configs), `state-probes/` + `state-probes.sh` → `state-probes.out` (A, B import, C, C2, D, E) + `state-probes-sync.sh` → `state-probes-sync.out` (B/C3 `oxid sync` cases), `apply-order-37.txt`, `run.sh` (per-probe
  runner), `driver.sh`, `matrix.sh` → `matrix.json`, `results/<probe>/{terraform,tofu,oxid}.{txt,log,plan.json}`,
  `versions.tf`, `tofurc` (mirror config), `missing_funcs.txt`.

Legend: **S** supported (same plan actions as Terraform and OpenTofu). **P** partially supported.
**U** unsupported (Oxid stops with an explicit error; nothing is guessed). **B** behaviourally
incompatible (Oxid runs but does something different). B rows are the ones that matter for safety.

## Classification

### Language

| Feature | Class | Probe | Terraform 1.5.7 | OpenTofu 1.11.5 | Oxid | Evidence / notes |
|---|---|---|---|---|---|---|
| Variables (types, defaults, `optional()` with defaults), locals, `merge` | S | 01-vars-locals | 2× create | 2× create | 2× create | `variable` parse `src/hcl/parser.rs:443`; `optional(` in `eval.rs` type constraints |
| `nullable = false`, `null` default passed to a provider | S | 35-nullable-null | create | create | create | |
| Variable `validation` blocks | S | 29-var-validation | error "Invalid value for variable" | same | error "Invalid value for variable `v`" | |
| Sensitive variable leaking into unmarked output | S | 25-sensitive-output-unmarked | error | error | error (same text) | |
| Sensitive / unknown values in plan JSON | P | 10-unknown-sensitive | create ×2 | create ×2 | create ×2 | Same actions and same `after_unknown`. Two differences: Oxid's `after` includes unknown keys as `null` (Terraform leaves them out), and `after_sensitive` marks the whole `triggers` map instead of `triggers.pw`/`triggers.s`. Output masking (`pw = <sensitive>`) matches. In `output_changes.pw`, `before_sensitive` is `true` in Terraform and `false` in Oxid. |
| Collections: list/set/map/object, `for` exprs, `flatten`, `toset`, `jsonencode`, `coalesce` | S | 11-collections | 2× create | 2× create | 2× create | |
| Conditionals (`?:`, `count = cond ? 1 : 0`, `null` output) | S | 09-conditional | create | create | create | |
| `terraform.workspace`, `path.module`, `path.root` | S | 33-workspace-path | create | create | create | `path.cwd` too; `self.*`, `terraform.*` (other than `workspace`) and `module.*` refused (`eval.rs:582`) |
| `.tf.json` syntax | S | 36-tfjson | 2× create | 2× create | 2× create | `src/hcl/json_parser.rs` |
| Splat `x[*].attr`, legacy `x.*.attr` on references | S (by source) | 06-count output | — | — | works on resource references | `eval.rs:712` |
| Splat on a non-reference expression (`[for …][*].a`) | U | 22b-splat | create ×2 | create ×2 | refused: "splat on a non-reference expression is not supported yet" | `parser.rs:837`. `Expression::Splat` is refused in `eval.rs:397` too. |
| Template directives `%{for}` / `%{if}` | U | 22a-template-directive | create | create | refused | `parser.rs:687`, `eval.rs:506` |
| Argument expansion `f(list...)` | U | (source) | — | — | refused | `parser.rs:715` |
| `dynamic` blocks | U | 08-dynamic | 2× create | 2× create | refused: "dynamic blocks are not supported yet" | `parser.rs:307,847`. Very common in real modules (security groups, IAM). |
| Built-in functions | P | 30-missing-functions | create | create | refused: "call to unknown function `base64encode()`" | Oxid has 50 of the 121 functions in Terraform 1.5.7 ∪ OpenTofu 1.11.5. The 71 missing ones are listed below. Provider-defined functions (`provider::x::f`) are not supported: no GetFunctions/CallFunction RPC. |
| Modules (`module` blocks, local or registry) | U | 02-module | `module.m.null_resource.x` create | same | refused at load: "modules are not supported yet" | `src/config/loader.rs:38`. Design in progress: `docs/design/0002-modules.md`. |
| `check` blocks | U | 21-check | create | create | refused | `parser.rs:84` |
| `terraform { cloud {} }`, `encryption {}`, other `terraform.*` settings | U | (source) | — | — | refused | `parser.rs:135-142`. Refusing them is correct: ignoring them would plan against an empty state. |
| Backends | P | (source) | — | — | `s3` and `local` are read for import/sync. Any other backend: "not yet supported for remote state import" | `src/state/remote.rs` |

### Providers and graph

| Feature | Class | Probe | Terraform | OpenTofu | Oxid | Evidence / notes |
|---|---|---|---|---|---|---|
| Provider aliases / several configs of one provider | S | 03-provider-alias | 2× create | 2× create | 2× create | Instance key `source.alias` (`provider/manager.rs:19`). An orphan needs its aliased `provider` block to be destroyed (`engine.rs:1944`), the same as Terraform. |
| A resource on an aliased provider whose config references another resource | S | 32-unknown-provider-config | 2× create | 2× create | 2× create | |
| `terraform_data` / `terraform_remote_state` (built-in provider) | U | 24-terraform-data | create | create | refused at plan | `engine.rs:2051` |
| Data sources, including ones that depend on managed resources | S | 04-data-source | read + 2× create | same | same | |
| Data source deferred to apply when its config is unknown | S | 28-data-unknown | read + replace | read + replace | read + replace | `engine.rs:2422` |
| Implicit and explicit (`depends_on`) dependencies | S | 05-deps | 3× create | same | same | |
| `count`, including shrinking it | S | 06-count (step2 n 3→2) | `[2]` delete, `[0..1]` no-op | same | same | |
| Adding `count` to an existing resource (`x` → `x[0]`) | S | 27-add-count | `[0]` no-op (implicit move) | same | same | |
| `for_each` (set and map), key added/removed/changed | S | 07-for-each | per-key create/delete/replace | same | same | |
| `for_each` over values unknown until apply | S | 26-for-each-unknown | error | error | error | |
| Unknown values in plan (`after_unknown`) for managed resources | S | 10 | | | identical `after_unknown` | |
| `after_unknown` for a data source read deferred to apply | P | 28-data-unknown | `content`, `content_*`, `id` marked unknown | same | `after_unknown = {}` | Actions match. A plan-JSON consumer cannot tell the data source's attributes are unknown. |
| Time-based resources (`time_static`, `time_offset`) | S | 23-time-sleep | 2× create | 2× create | 2× create | |

### Lifecycle and meta-blocks

| Feature | Class | Probe | Terraform | OpenTofu | Oxid | Evidence / notes |
|---|---|---|---|---|---|---|
| `prevent_destroy` on replace | S | 13-prevent-destroy | error "Instance cannot be destroyed" | same | error | `engine.rs:4060` |
| `prevent_destroy` after the resource block is removed | S | 13b | delete | delete | delete | The same footgun in all three: prevent_destroy leaves with the block. |
| `ignore_changes = [attr]`, `ignore_changes = all` | S | 14, 31 | no-op | no-op | no-op | |
| `ignore_changes` with nested paths (`triggers["a"]`, `tags.Name`) | U | 14b | accepted | accepted | refused: "only top-level attribute names are supported yet" | `parser.rs:431` |
| `create_before_destroy` on the resource itself | **B** (reporting) | 12-cbd | `["create","delete"]` | `["create","delete"]` | `["delete","create"]`; the human plan says "-/+ destroy and then create replacement" (seen in `oxid apply` output for probe 34; `output/formatter.rs:74`) | Apply does create first (`engine.rs:1293`), but the plan reports it the wrong way round (`output/formatter.rs:738` maps every Replace to delete,create). Anything that reads plan JSON (policy checks, OPA/conftest, review bots) sees a destroy-first replacement. |
| CBD resource with a non-CBD dependent | B (reporting only) | 34-cbd-dependency | a `create,delete`, b `delete,create` | same | a `delete,create`, b `delete,create` | Terraform does not push CBD onto dependents. Oxid's only difference is the CBD reporting bug in the row above. |
| `create_before_destroy` inherited by dependencies | **B** (execution) | 37-cbd-inherited | a and b both `create,delete`. Apply: create a, create b, destroy old b, destroy old a | same | a `delete,create`, b `delete,create`. Apply: **destroys old a first**, creates a, then CBD-replaces b. Apply order observed by hand: `terraform apply` in the step-2 work dir, and `oxid apply -v` (INFO "destroying old, creating new" for a). The transcript is in `apply-order-37.txt`. | Terraform forces CBD onto every dependency of a CBD resource, so the old dependency outlives whatever still uses it. Oxid does not. With real resources (launch template → ASG, certificate → listener, subnet/SG → instance) the old dependency is deleted while a live object still references it. That is downtime, or a failed apply halfway through a replacement. |
| `replace_triggered_by` | U | 15 | a and b replace | same | refused | `parser.rs:394` |
| Resource `precondition` / `postcondition` | U | 16-pre-postcondition | create | create | refused: "lifecycle `precondition` blocks are not supported yet" | `parser.rs:400` |
| Output `precondition` | S | 16b-output-precondition | create | create | create | `parser.rs:556` |
| `moved` blocks | U | 17-moved | `null_resource.new` no-op | same | refused | `parser.rs:84`. Refusing is the safe choice: without `moved` the rename becomes delete+create (17b, all three agree). |
| `import` blocks | U | 18-import-block | no-op import | same | refused | CLI `oxid import resource` exists (ImportResourceState). |
| `removed` blocks | U | 19-removed | unsupported (TF ≥1.7 only) | `forget` | refused | |
| Provisioners / `connection` | U | 20-provisioner | create | create | refused | `parser.rs:308` |

### State and provider protocol

| Feature | Class | Probe | Terraform | OpenTofu | Oxid | Evidence / notes |
|---|---|---|---|---|---|---|
| tfstate v4 import (count, for_each, sensitive, private, schema_version) | S | state A-roundtrip | apply → plan: 8 no-op | — | `import tfstate` → plan: the same 8 no-op | Sensitive output stays masked. `oxid init` already imports a `terraform.tfstate` it finds, so a second explicit `import tfstate` reports "Skipped (already exists)". |
| tfstate with **module** resources | **B** | state B-module-collision | `module.m.random_id.x` and `random_id.x` are separate objects | — | `TfStateResource` has no `module` field (`state/sqlite.rs:1586`, `postgres.rs:2472`), so both map to `random_id.x`. `import tfstate` keeps the first (the module object becomes untracked). **`oxid sync` keeps the last: the module's object overwrites the root row, and the next plan shows `random_id.x` delete,create of the module's object** (byte_length 8). | Data-loss path. Today it needs the module block removed from config, because module configs are refused, but a later Oxid release with modules, or a user working around the refusal, will hit it. |
| tfstate with **deposed** objects | **B** | state C2/C3 | plans to destroy the deposed object | — | `deposed` is not parsed. No count: `instances.len() > 1`, so both instances get positional keys. The current object becomes `a[0]` (then auto-moved to `a`) and the deposed one `a[1]`, which is planned for delete. That matches Terraform by luck, and only because Terraform writes the current object first. With `count`/`for_each`: current and deposed share `index_key`. `import` keeps the first. **`sync` keeps the last, so the deposed object replaces the live one in state** (`id = 222-deposed`). | `sync` makes Oxid track an object Terraform was about to delete and lose the live one. A later destroy then misses the live resource. |
| Legacy tfstate v3 (pre-0.12 `modules` array) | **B** (silent) | state C | — | — | "Imported: 0", no error. The plan then creates everything again | `TfState` only reads `resources` (`sqlite.rs:1578`). It should refuse `version < 4`. |
| OpenTofu encrypted state | S (refused) | (source) | | | refused with a how-to | `state/remote.rs:44` |
| tfstate **export** (back to Terraform) | U | (CLI) | | | no command. `oxid state` has no `pull`/`push`, and nothing writes tfstate | No way back. After an Oxid apply, the old `terraform.tfstate` is stale, so returning to Terraform with it plans against objects that have changed (recreates and duplicates). |
| `state rm` / `state mv` per instance | S | state D | | | `state rm 'random_id.c[1]'` works | |
| `state rm` / `state mv` on a whole resource (`random_id.c`) | P | state D | removes both instances | | "Resource 'random_id.c' not found in state" | Safe divergence: an error, not a different action. |
| UpgradeResourceState (stored schema_version < provider's) | S | state E (random_password v3 stored as v2) | no-op | — | no-op. The stored version stays 2 after `plan` (plan does not write), and apply records the new version | `engine.rs:4307 upgrade_stored`. A newer stored version is refused. |
| Private state round-trip | S (by test) | — | | | imported from tfstate base64 `private`, sent to Read/Plan/Apply, saved after them | `state/sqlite.rs:1610`, `engine.rs:1107-1475`, tests `state_backend_test.rs: sqlite_private_and_schema_version`. Offline providers don't use private data, so no live probe was possible. |
| Provider RPCs | P | (source) | | | GetSchema, Configure, ValidateResourceConfig, Plan/Apply/ReadResource, UpgradeResourceState, ReadDataSource, ImportResourceState, Stop | Missing: ValidateProviderConfig, ValidateDataResourceConfig, MoveResourceState (cross-type `moved`), GetFunctions/CallFunction, ephemeral resources, write-only attributes, resource identity, deferred actions. |

### Built-in functions missing (71)

Computed by diffing `terraform metadata functions -json` ∪ `tofu metadata functions -json` against
`BUILTINS` in `src/executor/eval.rs:1304` (plus `try`/`can`). The list is in `missing_funcs.txt`.

- **Encoding/hash:** base64encode base64decode base64gzip base64gunzip base64sha256 base64sha512 md5 sha1 sha256 sha512 bcrypt textencodebase64 textdecodebase64 urlencode urldecode csvdecode yamlencode yamldecode
- **Files/templates:** file filebase64 filebase64sha256 filebase64sha512 fileexists filemd5 fileset filesha1 filesha256 filesha512 templatefile templatestring abspath dirname basename pathexpand
- **Strings:** chomp formatlist indent title strrev trimprefix trimsuffix
- **Collections:** chunklist coalescelist index matchkeys range setintersection setproduct setsubtract setunion sort transpose
- **Numbers:** abs ceil floor log parseint pow signum
- **Network:** cidrsubnets cidrcontains (cidr* are IPv4-only: `eval.rs:1892`)
- **Time/uuid:** timestamp timeadd timecmp formatdate plantimestamp uuid uuidv5
- **Other:** rsadecrypt issensitive ephemeralasnull

Highest-impact gaps in real code: `templatefile`, `file`, `base64encode`, `formatlist`, `range`,
`sort`, `setunion`/`setsubtract`, `trimprefix`/`trimsuffix`, `timestamp`, `index`, `yamldecode`.
A missing function stops the plan, so it is never silently wrong.

## Divergences that can lose data or availability (priority order)

1. **`oxid sync` collapses module-scoped and deposed objects onto root addresses, last write wins**
   (state B, C3). The next plan replaces or destroys an object other than the one the config
   describes, and the real one drops out of state. Fix: parse `module` and `deposed`, and refuse
   (do not drop) anything that cannot be represented yet: module resources until 0002 lands, and
   deposed objects. Use the same parser for `import tfstate` and `sync`.
2. **`create_before_destroy` is not propagated to dependencies** (37). An old dependency is destroyed
   while a live dependent still references it. Fix: during graph build, mark every resource that a
   CBD resource depends on, transitively, as CBD, as Terraform does.
3. **CBD replacements are reported as `["delete","create"]`** (12, 34, 37). Policy and review tools
   see the wrong order and the wrong blast window. Fix: emit `["create","delete"]` and `+/-` when CBD.
4. **Legacy v3 tfstate imports zero resources without an error** (C), so a full re-create follows.
   Fix: refuse `version < 4`.
5. **No tfstate export**, so moving back to Terraform after an Oxid apply means using a stale state file.

Everything else either matches action for action or is refused explicitly (fails closed).

## Automated differential test harness (design)

Goal: every Terraform-language feature Oxid claims gets a probe. CI runs it against pinned
Terraform, OpenTofu and Oxid builds and publishes the table above from data instead of by hand.

### Layout

```
tests/compat/
  README.md                     how to run, how to add a probe
  versions.toml                 pinned tool + provider versions (single source of truth)
  providers.tf                  required_providers generated from versions.toml
  run.sh                        one probe x one tool -> results/<probe>/<tool>.json
  matrix.py                     results/*  -> matrix.json + COMPATIBILITY_TABLE.md
  probes/
    <area>/<NN-name>/
      main.tf                   step 1 config
      step2.tf                  optional: applied after step 1 (update/replace/remove scenarios)
      hook.sh                   optional: run between steps (state mv, sync, hand-edited tfstate)
      probe.toml                feature id, class claim, expected verdict, compare mode, notes
      fixtures/*.tfstate        optional: input state for state-import probes
  expected/
    <area>/<NN-name>.json       checked-in normalised Oxid output (golden), for offline CI
  results/                      gitignored
```

The `area` folders are `language/`, `graph/`, `lifecycle/`, `state/` and `protocol/`. The scratchpad
`run.sh`, `driver.sh` and `matrix.sh` are working prototypes of `run.sh` and `matrix.py`.

`probe.toml`:

```toml
feature   = "lifecycle.create_before_destroy.inherited"
claim     = "known-divergence"    # supported | partial | unsupported | known-divergence
expected  = "diverge"             # last accepted verdict; CI fails on any change from it
compare   = ["actions", "order"]  # actions | before | values | unknown | sensitive | order | error
reference = "tofu"                # tofu (default) or terraform; both are always recorded
ignore_paths   = ["id", "hex", "b64_std", "b64_url", "dec"]  # volatile leaves for `values`/`before`
error_keywords = []               # for `error` mode: words both diagnostics must contain
issue     = "oxid#NNN"            # required when claim = known-divergence
```

### Pinning

- `versions.toml` pins `terraform = "1.5.7"` (last MPL release, which is what Homebrew ships),
  `tofu = "1.11.5"` (must equal `OPENTOFU_LANGUAGE_VERSION`), and each provider by exact version
  and SHA-256.
- CI downloads the pinned CLIs by checksum into `~/.cache/oxid-compat/bin`, never from PATH.
- Providers are installed once into a filesystem mirror and served through a generated
  `TF_CLI_CONFIG_FILE` with `provider_installation { filesystem_mirror { … } }`, so `init` runs offline
  and takes under a second. With a plain plugin cache, OpenTofu's init took about 3 minutes per probe
  and stuck on cache-directory locks when two runs overlapped. Oxid's `.oxid/providers` is seeded from
  the same files. Default tier: offline providers only (null, random, local, time, tls, archive,
  external). AWS/LocalStack is an opt-in tier that reuses `tests/e2e/provider_matrix.sh` env flags.
- Every probe's `.terraform.lock.hcl` is generated from the mirror and checked in, so a provider bump
  shows up as a diff.

### Execution

For each probe and each tool, in a fresh directory: `init`, then (if `step2.tf` exists) `apply`, swap
in `step2.tf`, run `hook.sh`, and finally `plan -out` + `show -json`. Oxid uses `oxid plan --json`.
Optional `order` mode: apply step 2 too and record the begin/complete event order. Use
`terraform apply -json` / `tofu apply -json` (`apply_start`, `apply_complete` with `action` and
`deposed`). Oxid has no equivalent today: `--log-file` holds tracing messages, and the
"destroying old / creating new" lines only appear at INFO (`-v`). Prerequisite: Oxid writes structured
`apply_start`/`apply_complete` events (address, action, deposed/old-object flag) to `--log-file`. Until
then, order mode parses those `-v` INFO messages and is marked `fragile`. Without order mode, probe 37's
destroy-before-create could not be caught.
Retry once on the known plugin-handshake flake (`Unrecognized remote plugin message` under load).
Run sequentially with `nice` by default. `-j N` gives each probe its own directory and never shares
a cache directory with writers.

### Normalisation of plan JSON

Compare per `resource_changes[]` entry keyed by `address` (plus `deposed`):

1. `actions` as written. Never canonicalise `["create","delete"]` and `["delete","create"]` to the
   same value: that ordering is the CBD signal.
2. `values` mode: `change.after` with (a) keys removed only where *both* sides mark them unknown in
   `after_unknown` (Oxid writes `null` for them, Terraform leaves them out). A key unknown on one side
   and known on the other is a diff, (b) provider-generated volatile values removed
   (`id`, timestamps, random output), listed per probe in `probe.toml` `ignore_paths`, and (c) object
   keys sorted and numbers canonicalised (`1` == `1.0`).
3. `unknown` mode: `after_unknown` with `false` leaves pruned.
4. `sensitive` mode: compare the set of sensitive leaf paths from `after_sensitive`. Oxid marking a
   parent (`triggers: true`) where Terraform marks children counts as `coarser`. That is a warning,
   not a failure (it over-masks).
5. `error` mode: both tools must fail. The diagnostic summary is compared only by a keyword set in
   `probe.toml` (wording differs on purpose).
6. Drop `format_version`, `terraform_version`, `timestamp`, `configuration` and
   `relevant_attributes` before diffing. Keep `prior_state`.
7. `output_changes`: actions plus `after_sensitive`.
8. `before` mode, which is on by default for every `state/` probe: compare `change.before` minus
   `ignore_paths`. Matching actions are not enough. The `sync` last-write-wins bug (state B) has the
   same actions as a correct import, and only `before` (byte_length 8 vs 4) exposes it.

Verdicts: `match` (same as reference), `diverge` (both ran, different result), `oxid-refused`
(reference ran, Oxid failed closed), `reference-error`, `reference-split` (Terraform and OpenTofu
disagree, e.g. probe 19 `removed`: Oxid is then compared with each and both results are recorded),
`flaky` (differs between two runs). Table class **S** requires `match` against both references, or
`reference-split` with a match against `reference`.

### Outputs

- `matrix.json`, machine-readable, one record per probe and tool:

```json
{"generated":"…","versions":{"terraform":"1.5.7","tofu":"1.11.5","oxid":"<git sha>",
  "providers":{"hashicorp/null":"3.2.3"}},
 "probes":[{"probe":"lifecycle/37-cbd-inherited","feature":"lifecycle.create_before_destroy.inherited",
   "claim":"known-divergence","expected":"diverge","verdict":"diverge","modes":{"actions":"diverge","order":"diverge"},
   "terraform":["random_id.a create,delete","random_id.b create,delete"],
   "tofu":["random_id.a create,delete","random_id.b create,delete"],
   "oxid":["random_id.a delete,create","random_id.b delete,create"]}]}
```

- `COMPATIBILITY_TABLE.md`, generated from `matrix.json` and grouped by `feature`, in the format of
  the tables above. It is published into `docs/` by a release job, never edited by hand.
- CI gate: fail whenever a probe's verdict differs from its checked-in `expected`. In particular, fail
  when a probe whose `claim` is `supported` comes back as anything other than `match`, or when an
  `oxid-refused` probe starts to `diverge`. That catches the dangerous direction, a
  refusal turning into silent wrong behaviour. A new `match` on a probe claimed `unsupported` is a
  notice to update the claim.
- Offline unit tier: `expected/<probe>.json` lets `cargo test` replay Oxid-only runs against goldens
  without the Terraform/OpenTofu binaries. The three-tool run is a nightly job.

### First probes to add beyond this audit

All of today's probes, plus: CBD order mode (37), `sync` with module/deposed fixtures (state B/C3),
v3 tfstate refusal, nested `ignore_changes` once supported, a probe per missing function as each one
lands, `moved` once 0002 adds it, and the S3 backend `sync` with LocalStack (opt-in tier).
