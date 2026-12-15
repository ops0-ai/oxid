# FAQ



### FAQ

**Can Oxid run my existing Terraform configuration?** If it uses only what Oxid supports: it reads the same `.tf` and `.tofu` files and runs the same providers, and `oxid init` imports existing Terraform state. Modules, `dynamic` blocks, `moved`/`import`/`removed`/`check` blocks and provisioners are not supported yet; Oxid stops with an error naming them.

**Does it work with OpenTofu providers and registries?** Yes. Providers from `registry.terraform.io` and `registry.opentofu.org`, in any namespace, over plugin protocols 5 and 6.

**How is this different from the `pg` backend in Terraform or OpenTofu?** That backend stores the whole state as one document in one row behind one lock. Oxid stores one row per resource with a version, so runs that touch different resources proceed in parallel and stale plans are refused.

**Is it faster than OpenTofu?** A little, per command. On real AWS (eu-central-1, same provider binary, same API calls) Oxid 0.5.1 saved a roughly fixed 0.5–4 s on refresh-off plans, in-place changes and destroys, and tied OpenTofu and Terraform on first applies and full plans, where AWS's own time dominates. Small samples; see [Speed](../README.md#speed) and [benchmarks](benchmarks.md).

**Is it open source?** Yes, Apache-2.0.
