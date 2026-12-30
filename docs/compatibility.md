# Compatibility with Terraform and OpenTofu

oxid follows the language of OpenTofu 1.11.5 (`oxid version` says so). Run `oxid plan` on a
configuration before relying on it: anything unsupported stops the run with an error naming it.
Known differences from OpenTofu are listed under "Known limits" in the
[CHANGELOG](../CHANGELOG.md#known-limits).

The [capability matrix](capability-matrix.md) lists each language feature and setting as
`tested` (with the tests that prove it), `partial`, `rejected` (refused by name) or `untested`.
It is generated from `tests/capabilities.csv`, and a test fails when it falls out of date or
when a construct the parser reads is in neither `tested` nor `rejected`.

To compare oxid with OpenTofu on your own workspace, run `oxid migration verify`: it plans the
same state with both, with refresh, and lists every difference
([migrating](migrating.md#6-the-guided-migration-oxid-migration)).

## Files, variables and providers

oxid reads `.tf`, `.tf.json`, `.tofu` and `.tofu.json` files, `.tfvars`, `-var`, `-var-file` and
`TF_VAR_*`. It uses providers from `registry.terraform.io`, `registry.opentofu.org` or any other registry
over plugin protocols 5 and 6, and talks to them directly over gRPC: there is no `terraform` or `tofu` binary
underneath. Providers tested live: AWS and Google Cloud. Azure has not been tested live.

Override files (`override.tf`, `*_override.tf` and their `.tf.json`, `.tofu` and `.tofu.json`
forms) are merged into the blocks they override, in every module, by OpenTofu's rules: arguments
replace arguments, nested blocks replace every block of their type, `lifecycle` merges
`create_before_destroy`, `prevent_destroy` and `ignore_changes` one by one, and each
`required_providers` entry replaces its own. As in OpenTofu, an override file may not set
`depends_on` or hold `moved`, `import`, `removed`, `check`, condition or validation blocks.
From 0.11.4 an `encryption` block in an override file is merged too (#37): key providers and
methods of the same type and name take the override's arguments, a `state` or `plan` target
takes the override's `method` and `fallback` and stays `enforced` if either sets it, and
anything new is added. Not supported yet in an override file: a variable `type` override where
either type has `optional()` defaults; keep it in a primary file.

`-refresh=false` reads data sources, as OpenTofu does (from 0.11.4, #199; before, oxid skipped
those without cached state). A destroy plan with `-refresh=false` reads none and uses cached
state, as OpenTofu's.

The built-in functions are checked against `tofu console` on 1,928 cases. The 9 known differences
(number literals, and one refinement) are listed in
[`tests/fixtures/functions/gaps.txt`](../tests/fixtures/functions/gaps.txt).

`oxid init` imports existing Terraform state (the `default` workspace; others with
`TF_WORKSPACE=<name> oxid init`) from a local file or the `s3`, `gcs`, `azurerm`, `http`, `pg`,
`remote` and `cloud` backends; `tofu state pull | oxid import tfstate -` imports from any other
backend. State read from a remote backend is a read-only mirror until a person runs `oxid apply
-take-over` ([migrating](migrating.md)). State that OpenTofu encrypted (`aes_gcm` with a
`pbkdf2`, `aws_kms`, `gcp_kms`, `openbao` or `external` key provider) is decrypted on import
([how](state-and-safety.md#reading-opentofu-encrypted-state)).
`oxid state export -out=terraform.tfstate` writes oxid's state back out as a Terraform state file.

Providers install from registries (private ones through service discovery, with
`TF_TOKEN_<host>` or `credentials` blocks), local directories, `filesystem_mirror` and `network_mirror`, and a shared
`plugin_cache_dir` or `TF_PLUGIN_CACHE_DIR` that tofu can use too; see
[installing providers](commands.md#installing-providers).

## Modules and language features

Modules run as in OpenTofu: local paths, registry modules (registry.opentofu.org by default, or any
registry host), `git::` and `https://` archives, with `count`, `for_each`, `depends_on`,
`providers` and nested modules. `oxid init` installs them into `.terraform/modules` and pins each
by hash. `dynamic` blocks, template directives, `moved` and `removed` blocks, preconditions and
postconditions, `replace_triggered_by`, `lifecycle { destroy = false }`, `terraform_data` and
`terraform_remote_state` (the backends `oxid init` reads; [below](#terraform_remote_state))
all run. Since 0.8.0, `count` and `for_each` can
read a managed resource's planned value, as in OpenTofu.

New in 0.10.0, as in OpenTofu 1.11:

- `local-exec` provisioners, with `when = destroy`, `on_failure`, `quiet` and `self`, also in
  `removed` blocks. They run the commands the configuration names: see
  [state and safety](state-and-safety.md#provisioners-run-what-the-configuration-names).
- `ephemeral = true` on variables and on child module outputs, `ephemeralasnull()`, and
  `terraform.applying`. Ephemeral values reach write-only attributes, provider configuration and
  `local-exec`, and never state, plans or logs.
- `check` blocks (failed assertions are warnings), `import` blocks (with `for_each`),
  `lifecycle { enabled }` on resources, data sources and module calls, and `deprecated` on
  variables and outputs.
- The built-in `terraform` provider's functions: `provider::terraform::encode_tfvars`,
  `decode_tfvars` and `encode_expr`.
- `terraform { encryption { ... } }`, used to read encrypted state and, from 0.11, to encrypt
  oxid's own state; `enforced = true` refuses a write to a workspace that is not encrypted
  ([encryption at rest](encryption.md)).

Provider `for_each` (OpenTofu 1.9) works as in OpenTofu: `provider "aws" { alias = "by_region"
for_each = var.regions; region = each.value }` starts and configures one provider instance per
key, selected with `provider = aws.by_region[each.key]` and passed to modules with `providers = {
aws = aws.by_region["eu"] }` (or `[each.key]` on a module call with `for_each`). The
`for_each` may read variables and locals only. State records each instance's provider
(`provider["registry.opentofu.org/hashicorp/aws"].by_region["eu"]`) on the instance, as
OpenTofu writes it, and `import tfstate` and `state export` keep it. Removing a key that
resources still use is refused, with OpenTofu's "Provider instance not present".

New in 0.11.1: `remote-exec` (`inline`, `script`, `scripts`) and `file` (`source` file or
directory, with OpenTofu's trailing-slash rule, or `content`) provisioners over SSH, with the
`connection` block's arguments (`host`, `port`, `user`, `password`, `private_key`,
`certificate`, `agent`, `agent_identity`, `host_key`, `target_platform`, `script_path`,
`timeout` and the `bastion_*` settings), uploading with SCP as OpenTofu does. The bastion is
checked with `bastion_host_key` when it is set, and with `host_key` otherwise, as OpenTofu checks
it. Where oxid differs from OpenTofu 1.11 to 1.13: `script_path` is passed as one quoted
argument, `host_key` matches whatever key type it names (OpenTofu matches it only when it is the
server's preferred type), a host certificate is not accepted as a `host_key` match, and the SSH
agent is not forwarded (see [migrating](migrating.md#ssh-provisioners-and-the-ssh-agent)). See
[state and safety](state-and-safety.md#provisioners-run-what-the-configuration-names).

Provider-defined functions (`provider::<name>::<function>`, also with an alias) call the provider
that `required_providers` names in the calling module, as OpenTofu does: `oxid init` installs and
locks a provider used only for its functions. A provider configuration passed to a child module
through `providers` is not used for its functions.

### `terraform_remote_state`

The data source reads the backends `oxid init` reads: `local`, `s3`, `gcs`, `azurerm`, `http`,
`pg`, `remote` and `cloud`, with the same settings. A backend or setting it does not read stops
the plan naming it, and `oxid validate` lists it beforehand.

When the state it names was imported into an oxid workspace of the same database, and oxid has
written that workspace since (it was taken over, or imported from a local file and applied), the
outputs come from oxid's copy, with no read of the old backend, whose state stopped changing at
the import. oxid notes once per workspace that it read them there. A local state file is matched
by its lineage, a remote one by its backend settings. Two such workspaces for one state stop the
plan, naming both; a sensitive output stored with a key this run does not have stops it, naming
the workspace. A mirror (`oxid sync`) still reads the backend, which Terraform still writes; a
workspace not written since its import reads it too, with a warning that outputs oxid changes
from then on will not be in that state.

## Not supported yet

Some of these parse, and oxid refuses them only when a plan would run them: a configuration that
has them behind `count = 0`, or on an instance that already exists, plans and applies. The others
stop the run when the configuration is loaded. Either way the error names them, and nothing is
changed.

| Not supported | When oxid refuses it |
|---|---|
| WinRM connections (`connection { type = "winrm" }`) for `remote-exec` and `file` | when a plan would run one: a create, or with `when = destroy` a delete (at apply when `type` is not the literal `"winrm"`, a variable for example) |
| `connection` through an HTTP proxy (`proxy_host`) | apply |
| `for_each` on a child module's own `provider` block (declare the instances in the root module and pass each one in `providers`) | load |
| variables and locals in a module's `source` or `version` (early evaluation) | load |
| variables and locals in `backend` settings | when oxid reads that backend to import state (leave them out of the block and pass them with `-backend-config`; `init` warns for a local `path` and imports nothing) |
| state import from backends not listed in [migrating](migrating.md#2-import-the-state-with-oxid-init) | `init`, `sync`, `import tfstate` without a path; use `tofu state pull \| oxid import tfstate -` |
| Terragrunt (it reads `oxid -version` as a Terraform version and stops) | n/a |
| modules in YAML configurations | load |
| module sources other than local, registry, git and https (`s3::`, `gcs::`, `hg::`) | `init` |

From 0.11, these work: the `cloud` block and `backend "remote"` (state import from HCP Terraform,
read only), state import from `gcs`, `http`, `pg`, `azurerm` (from 0.11.1) and an `s3` backend with `role_arn`,
`assume_role` or `assume_role_with_web_identity`, `-backend-config`, and encrypting oxid's own
state with a `pbkdf2`, `aws_kms`, `gcp_kms`, `openbao` or `external` key ([encryption at rest](encryption.md)). From
0.11.1, oxid runs natively on Windows ([Windows](windows.md)).

From 0.11.1, `ephemeral` resource blocks work, as in OpenTofu 1.11: with `count`, `for_each`,
`enabled`, `depends_on`, `provider` and conditions. Plan opens every instance (one whose
configuration is not known yet, or whose dependencies have changes pending, is unknown until
apply) and apply opens them again (a saved plan's apply too), each closed when the run ends,
also after an error or Ctrl-C, and renewed when the provider asks. Their results are
ephemeral: allowed in provider configuration, other ephemeral resources, write-only
attributes, locals, ephemeral outputs and `local-exec`, and refused elsewhere with OpenTofu's
error. A provider configuration in the root module may read one: it is opened before that
provider is configured (from variables, locals and other ephemeral resources, not from
managed resources or data sources), kept open until the providers stop, and opened again,
with the provider configured again, for the apply. A destroy opens only what provider
configuration reads. From 0.11.4, `-json` writes OpenTofu 1.11.5's
`ephemeral_action_started` and `ephemeral_action_complete` messages for each open, renew and
close, and a `planned_change` with action `open` per opened instance (#38). Not yet: child
module provider configurations that read an ephemeral resource.

Azure (`azurerm`, `azapi`) has not been tested live. The `azurerm` backend reader is tested
against the Azurite storage emulator and local stand-ins for Azure AD.

## OpenTofu 1.12

From 0.11.4, OpenTofu 1.12.16 is a second reference beside 1.11.5: `oxid migration verify
-reference-version 1.12.16` compares with it, and the module corpus runs against both every
week. oxid still follows 1.11's language and plan output. The corpus cases whose result differs
between the two references, and why (`tests/e2e/corpus-baseline-1.12-changes.csv`):

| Difference | Cases |
|---|---|
| OpenTofu 1.12 no longer lists ephemeral resources in `planned_values` and `resource_changes` (actions `open` and `close`); oxid does, as 1.11 | 4 ephemeral cases |
| OpenTofu 1.12's human plan adds `# (imported from "<id>")` under an imported resource; oxid prints 1.11's text | 7 import cases |
| OpenTofu 1.12 names `action_reason` `replace_by_triggers` in the `terraform-data-replace` case; oxid names none | 1 |
| Resource identity (`identity`, `identity_schema_version`, `before_identity`, `after_identity`), which 1.12 writes: oxid does not store it until 0.11.5 (#137), so the corpus leaves it out of the comparison and `verify` does not compare it | every case with identity |

## Module corpus results

The latest compatibility run, an internal QA run whose full report is not published, used oxid
**0.10.0** (2026-12-22) and compared plans only: 201 example configurations from widely used
registry modules, planned offline and compared with OpenTofu 1.11.5. Nothing was created.

| Result | Configurations |
|---|---|
| Same plan as OpenTofu | 129 (0.9.1 on the same corpus: 67) |
| Planned, with differences | 12 (all differ in display only: 6 in `path.cwd`, because the two tools ran in different directories, and 6 in `plantimestamp()`, because the plans ran seconds apart; 4 of the 12 also show an object in azapi's `retry` attribute with quoted keys) |
| Refused by oxid where OpenTofu got further | 1 (an `ephemeral` resource) |
| Failed in both (an API the offline run did not answer, or a bug in the example) | 59 |

No configuration crashed, and none that planned the same on 0.9.1 differs on 0.10.0.
