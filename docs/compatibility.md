# Compatibility with Terraform and OpenTofu

oxid follows the language of OpenTofu 1.11.5 (`oxid version` says so). Run `oxid plan` on a
configuration before relying on it: anything unsupported stops the run with an error naming it.
Known differences from OpenTofu are listed under "Known limits" in the
[CHANGELOG](../CHANGELOG.md#known-limits).

## Files, variables and providers

oxid reads `.tf`, `.tf.json`, `.tofu` and `.tofu.json` files, `.tfvars`, `-var`, `-var-file` and
`TF_VAR_*`. It uses providers from `registry.terraform.io`, `registry.opentofu.org` or any other registry
over plugin protocols 5 and 6, and talks to them directly over gRPC: there is no `terraform` or `tofu` binary
underneath. Providers tested live: AWS and Google Cloud. Azure has not been tested live.

The built-in functions are checked against `tofu console` on 1,928 cases. The 9 known differences
(number literals, and one refinement) are listed in
[`tests/fixtures/functions/gaps.txt`](../tests/fixtures/functions/gaps.txt).

`oxid init` imports existing Terraform state (the `default` workspace; others with
`oxid import tfstate`), from a local file or an S3 backend; `tofu state pull | oxid import
tfstate -` imports from any other backend. State that OpenTofu encrypted with `pbkdf2` and
`aes_gcm` is decrypted on import ([how](state-and-safety.md#reading-opentofu-encrypted-state)).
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
`terraform_remote_state` (local and s3 backends) all run. Since 0.8.0, `count` and `for_each` can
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
- `terraform { encryption { ... } }`, accepted with a warning and used to read encrypted state;
  `enforced = true` refuses the commands that write oxid's state, which oxid does not encrypt.

Provider-defined functions (`provider::<name>::<function>`, also with an alias) call the provider
that `required_providers` names in the calling module, as OpenTofu does: `oxid init` installs and
locks a provider used only for its functions. A provider configuration passed to a child module
through `providers` is not used for its functions.

## Not supported yet

Some of these parse, and oxid refuses them only when a plan would run them: a configuration that
has them behind `count = 0`, or on an instance that already exists, plans and applies. The others
stop the run when the configuration is loaded. Either way the error names them, and nothing is
changed.

| Not supported | When oxid refuses it | Planned |
|---|---|---|
| `remote-exec` and `file` provisioners, and `connection` blocks that use them (WinRM included) | when a plan would run one: a create, or with `when = destroy` a delete | 0.11 (over SSH; WinRM stays refused, as OpenTofu 1.13 removed it) |
| `ephemeral` resources | when a plan expands one to instances, or cannot tell how many | 0.11 |
| override files (`override.tf`, `*_override.tf`) | load | 0.11 |
| the `cloud` block | load | 0.11 (state import only) |
| provider `for_each` | plan, when the provider is configured (not by name) | 0.11 |
| variables and locals in a module's `source` or `version` (early evaluation) | load | 0.11 |
| variables and locals in `backend` settings | when oxid reads that backend to import state (`init` warns for a local `path` and imports nothing) | 0.11 |
| state import from backends other than local and S3 (`remote`, gcs, azurerm, http, ...) | `init`, `sync`, `import tfstate` without a path; use `tofu state pull \| oxid import tfstate -` | 0.11 |
| an S3 backend with `role_arn` or `assume_role` | `init`, `sync` | 0.11 |
| key providers other than `pbkdf2` (`aws_kms`, `gcp_kms`, `openbao`, `external`) for encrypted state | import | 0.11 (KMS) |
| encrypting oxid's own state database and plan files | `enforced = true` refuses writes | 0.11 |
| Windows (WSL works) | n/a | 0.11 |
| Terragrunt (it reads `oxid -version` as a Terraform version and stops, and its `remote_state` passes `-backend-config`, which oxid refuses) | n/a | 0.11 |
| modules in YAML configurations | load | no release planned |
| module sources other than local, registry, git and https (`s3::`, `gcs::`, `hg::`) | `init` | on demand |

Azure (`azurerm`, `azapi`) has not been tested live. "Planned" means a release that is designed,
not one with a date.

## Module corpus results

The latest compatibility run, an internal QA run whose full report is not published, used oxid
**0.7.1** (2026-12-18) and compared plans only: 74 example configurations from 42
widely used registry modules, planned offline and compared with OpenTofu 1.11.5. Nothing was
created.

| Result | Configurations |
|---|---|
| Same plan as OpenTofu | 20 |
| Planned, with differences | 14 (4 of them planned something different, or installed a different module version, without an error; the other 10 differ in display or plan JSON only) |
| Refused by oxid where OpenTofu got further | 27 |
| Failed in both (an API the offline run did not answer, or a bug in the example) | 13 |

0.8.0 fixed the causes of the 4 wrong plans and five of the causes of the refusals (see the
[CHANGELOG](../CHANGELOG.md)). The two biggest blockers in that run, provisioners (8 of the 42
modules) and ephemeral values (4 to 5 of them), are supported from 0.10.0. The results of a
corpus run on 0.10 will replace this table when it is published.
