# FAQ

**Can Oxid run my existing Terraform configuration?** If it uses only what Oxid supports: it reads the same `.tf` and `.tofu` files and runs the same providers, and `oxid init` imports existing Terraform state. Modules work, from local paths, registries, git and https. From 0.10.0, `local-exec` provisioners, ephemeral variables, and `check` and `import` blocks run too. From 0.11, `oxid init` also imports from HCP Terraform (the `cloud` block), gcs, http, pg and S3 with an assumed role. From 0.11.1, ephemeral resources, override files and provider `for_each` work, `remote-exec` and `file` provisioners run over SSH, and state imports from `azurerm`. From 0.11.3, state imported from a remote backend is a read-only mirror until you take it over, and `terraform_remote_state` reads every backend `oxid init` reads ([migrating](migrating.md)). WinRM connections are not supported yet: Oxid stops with an error naming them before it changes anything (see [compatibility](compatibility.md#not-supported-yet)).

**Does it work with OpenTofu providers and registries?** Yes. Providers from `registry.terraform.io`, `registry.opentofu.org` and, from 0.10.0, private registries and network mirrors, in any namespace, over plugin protocols 5 and 6.

**How is this different from the `pg` backend in Terraform or OpenTofu?** That backend stores the whole state as one document in one row behind one lock. Oxid stores one row per resource with a version, so runs that touch different resources proceed in parallel and stale plans are refused.

**Is it open source?** Yes, Apache-2.0.
