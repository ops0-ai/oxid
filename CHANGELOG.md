# Changelog

## v0.5.0 (unreleased)

Oxid 0.5 makes state a real database, checks everything it downloads, refuses to guess, and plans in parallel.

### Breaking changes

- **Oxid fails closed.** Configs that 0.4 planned with silent nulls now stop with an error naming the cause: unknown functions, undeclared variables or locals, unsupported blocks (`moved`, `removed`, `import`, `check`, `dynamic`, provisioners, `replace_triggered_by`), failed provider plan, refresh or data source calls, and modules.
- **Provider downloads are verified.** Downloads must match the registry SHA-256, the signed `SHA256SUMS` and `.terraform.lock.hcl`. `OXID_INSECURE_SKIP_PROVIDER_SIGNATURE=1` is the only bypass and prints a warning.
- **Provider config is stricter.** Two `provider` blocks with the same name and no distinct `alias`, a resource using an undeclared alias, and unknown provider arguments are errors.
- **Lifecycle rules are enforced.** `prevent_destroy` blocks `destroy`, `plan --destroy` and replacements; `ignore_changes` and `create_before_destroy` behave as in Terraform.

### State as a database

- Versioned, additive migrations for SQLite and PostgreSQL; existing v0.4 databases upgrade in place. The PostgreSQL backend no longer drops tables on a schema mismatch.
- Every resource row has a version number. `apply` locks only the resources it changes, so applies on different resources run concurrently against one state, and refuses if any of them changed between plan and lock.
- `destroy` takes a whole-workspace lock; `state rm` and `state mv` lock their addresses. New `oxid state unlock <address>` for locks left by a crashed run; locks also expire after 2 hours.
- Workspaces carry a lineage ID and a serial.
- `oxid query` is read-only on both backends.
- `plan` never writes state.

### Security

- SHA-256 and GPG verification of provider downloads, Terraform-compatible `.terraform.lock.hcl` (`zh:` and `h1:` hashes), zip-slip protection when extracting providers, validated provider source names.
- `install.sh` verifies the release checksum.
- Database URLs are redacted in output.

### Speed

- `plan` and `drift` run in parallel within `--parallelism`, in dependency order, with identical results to a serial run.
- Providers start and configure concurrently.
- Provider schemas are cached on disk, keyed by the verified provider hash; only the resource types a config uses are converted.
- State is read once per run instead of once per resource.

### Providers

- Any registry namespace and host (`registry.terraform.io`, `registry.opentofu.org`, `host/ns/type`) via `required_providers`, including providers without a `provider` block.
- Provider aliases: each `(source, alias)` gets its own provider process and configuration.
- Unknown values ("known after apply") are kept distinct from null through evaluation, plan output and provider calls.
- `locals` are evaluated; indexed, keyed and splat references (`x[0].id`, `x["k"].id`, `x[*].id`) work.
- Plans send Terraform's proposed new state, which removes perpetual diffs on computed attributes and empty blocks.
- Config values are converted to the provider schema's types.

### Fixed

- Parallel walker started a node once per duplicate edge and could count a skipped node twice.
- Failed applies printed success counts and exited 0.
