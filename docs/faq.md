# FAQ



### FAQ

**Can Oxid run my existing Terraform configuration?** If it uses only what Oxid supports: it reads the same `.tf` and `.tofu` files and runs the same providers, and `oxid init` imports existing Terraform state. Modules, `dynamic` blocks, `moved`/`import`/`removed`/`check` blocks and provisioners are not supported yet; Oxid stops with an error naming them.

**Does it work with OpenTofu providers and registries?** Yes. Providers from `registry.terraform.io` and `registry.opentofu.org`, in any namespace, over plugin protocols 5 and 6.

**How is this different from the `pg` backend in Terraform or OpenTofu?** That backend stores the whole state as one document in one row behind one lock. Oxid stores one row per resource with a version, so runs that touch different resources proceed in parallel and stale plans are refused.

**Is it faster than OpenTofu?** Somewhat. At 1,000 resources, first apply is 1.3×, a no-op plan 2.5× and destroy 6.3× faster; init is 0.01s slower. Against Terraform 1.17.3 the gap is larger (10× on first apply, 67× on destroy). See [Speed](benchmarks.md).

**Is it open source?** Yes, Apache-2.0.
