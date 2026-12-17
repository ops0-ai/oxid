# FAQ

**Can Oxid run my existing Terraform configuration?** If it uses only what Oxid supports: it reads the same `.tf` and `.tofu` files and runs the same providers, and `oxid init` imports existing Terraform state. Modules are coming in 0.7; until then a configuration with `module` blocks is refused. `dynamic` blocks, `moved`/`import`/`removed`/`check` blocks and provisioners are not supported yet; Oxid stops with an error naming them.

**Does it work with OpenTofu providers and registries?** Yes. Providers from `registry.terraform.io` and `registry.opentofu.org`, in any namespace, over plugin protocols 5 and 6.

**How is this different from the `pg` backend in Terraform or OpenTofu?** That backend stores the whole state as one document in one row behind one lock. Oxid stores one row per resource with a version, so runs that touch different resources proceed in parallel and stale plans are refused.

**Is it open source?** Yes, Apache-2.0.
