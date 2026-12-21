# Compatibility with Terraform and OpenTofu

oxid follows the language of OpenTofu 1.11.5 (`oxid version` says so). Run `oxid plan` on a
configuration before relying on it: anything unsupported stops the run with an error naming it.
Known differences from OpenTofu are listed under "Known limits" in the
[CHANGELOG](../CHANGELOG.md#known-limits).

## Files, variables and providers

oxid reads `.tf`, `.tf.json`, `.tofu` and `.tofu.json` files, `.tfvars`, `-var`, `-var-file` and
`TF_VAR_*`. It uses providers from `registry.terraform.io` or `registry.opentofu.org` over plugin
protocols 5 and 6, and talks to them directly over gRPC: there is no `terraform` or `tofu` binary
underneath. Providers tested live: AWS and Google Cloud. Azure has not been tested live.

The built-in functions are checked against `tofu console` on 1,928 cases. The 9 known differences
(number literals, and one refinement) are listed in
[`tests/fixtures/functions/gaps.txt`](../tests/fixtures/functions/gaps.txt).

`oxid init` imports existing Terraform state (the `default` workspace; others with
`oxid import tfstate`). `oxid state export -out=terraform.tfstate` writes oxid's state back out as a
Terraform state file.

## Modules and language features

Modules run as in OpenTofu: local paths, registry modules (registry.opentofu.org by default, or any
registry host), `git::` and `https://` archives, with `count`, `for_each`, `depends_on`,
`providers` and nested modules. `oxid init` installs them into `.terraform/modules` and pins each
by hash. `dynamic` blocks, template directives, `moved` and `removed` blocks, preconditions and
postconditions, `replace_triggered_by`, `lifecycle { destroy = false }`, `terraform_data` and
`terraform_remote_state` (local and s3 backends) all run. Since 0.8.0, `count` and `for_each` can
read a managed resource's planned value, as in OpenTofu.

Provider-defined functions (`provider::<name>::<function>`, also with an alias) call the provider
that `required_providers` names in the calling module, as OpenTofu does: `oxid init` installs and
locks a provider used only for its functions. A provider configuration passed to a child module
through `providers` is not used for its functions.

## Not supported yet

oxid stops with an error naming them:

- provisioners (`local-exec`, `remote-exec`, `file`)
- `ephemeral` blocks, and `ephemeral` variables and outputs
- `check` and `import` blocks
- override files
- the built-in `terraform` provider's functions
- modules in YAML configurations
- module sources other than local, registry, git and https (`s3::`, `gcs::`, `hg::`)
- variables in a module's `source` or `version`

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
[CHANGELOG](../CHANGELOG.md)). The corpus has not been re-run on 0.8 or 0.9 yet. The biggest
remaining blockers are provisioners (8 of the 42 modules) and ephemeral values (4 to 5 of them).
