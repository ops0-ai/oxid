# Changelog

## v0.5.0 (unreleased)

Oxid 0.5 makes state a real database, checks everything it downloads, refuses to guess, and plans in parallel.

### Breaking changes

- **Oxid fails closed.** Configs that 0.4 planned with silent nulls now stop with an error naming the cause: unknown functions, undeclared variables or locals, unsupported blocks (`moved`, `removed`, `import`, `check`, `dynamic`, provisioners, `replace_triggered_by`), failed provider plan, refresh or data source calls, and modules.
- **Provider downloads are verified.** Downloads must match the registry SHA-256, the signed `SHA256SUMS` and `.terraform.lock.hcl`. `OXID_INSECURE_SKIP_PROVIDER_SIGNATURE=1` is the only bypass and prints a warning.
- **Cached providers are re-verified on every run.** The extracted package is hashed (Terraform `h1:`) and must match a hash in `.terraform.lock.hcl` (read from the directory oxid runs in), so a binary planted in `.oxid/providers` never runs. Without locked hashes for it, a cached package is not used: it is downloaded and verified again, which records them. Packages cached by earlier versions are downloaded once more.
- **Locked provider versions stick.** A configuration that needs a provider version other than the one in `.terraform.lock.hcl` fails with an error until you run `oxid init -upgrade` (`--upgrade` works too), as in Terraform.
- **Modules fail loudly.** A configuration with `module` blocks fails at load (`validate`, `init`, `plan`, `apply`, `destroy`) instead of planning without them.
- **Unknown arguments are errors.** Resource and data source arguments or nested blocks the provider schema does not define fail the plan with `Unsupported argument` / `Unsupported block type`.
- **Provider config is stricter.** Two `provider` blocks with the same name and no distinct `alias`, a resource using an undeclared alias, and unknown provider arguments are errors.
- **Lifecycle rules are enforced.** `prevent_destroy` blocks `destroy`, `plan --destroy` and replacements; `ignore_changes` and `create_before_destroy` behave as in Terraform.

### State as a database

- Versioned, additive migrations for SQLite and PostgreSQL; existing v0.4 databases upgrade in place. The PostgreSQL backend no longer drops tables on a schema mismatch.
- Every resource row has a version number. `apply` locks only the resources it changes, so applies on different resources run concurrently against one state, and refuses if any of them changed between plan and lock.
- `destroy` takes a whole-workspace lock; `destroy --target` destroys the targets and everything that depends on them, in reverse dependency order, locking only those addresses (and refusing if they changed since it listed them, like apply). Targets and dependents come from the configuration: resources only in state are not found, and a dependent created by a concurrent apply after the check is not destroyed with its target. `state rm` and `state mv` lock their addresses. New `oxid state unlock <address>` for locks left by a crashed run.
- Run locks expire after 2 hours, so a crashed run cannot block others forever; a running command renews its locks every 30 minutes, so long applies keep them. If they are lost anyway, no new operation starts and the run fails.
- Ctrl-C or SIGTERM during `apply` or `destroy` starts nothing new, lets operations in progress finish and save their state, releases the run's locks, stops the providers and exits with status 130. A second Ctrl-C stops at once, which can leave resources that exist but are not in state. After the locked part of a command (writing outputs, stopping providers) Ctrl-C is ignored until it exits.
- Sensitive outputs are encrypted with pgcrypto installed in `public` and called schema-qualified, so every `OXID_DATABASE_SCHEMA` on a database can store them. A failure to store an output fails the apply.
- Workspaces carry a lineage ID and a serial.
- `oxid query` is read-only on both backends. On PostgreSQL, `oxid state setup-query-role` creates `oxid_query_<database>_<schema>`, a role that can read that schema's oxid tables only. With `OXID_QUERY_ROLE_PASSWORD` it can log in, and `OXID_QUERY_DATABASE_URL` makes `oxid query` run under that login: the strong setup. Otherwise queries switch to the role with `SET ROLE`, which a query can undo (oxid then refuses the results, after the query ran); without the role, a denylist of server functions (`pg_terminate_backend`, `pg_read_file`, `set_config`, `ts_stat`, ...) is the only guard, which is weak. See the README.
- `plan` never writes state.

### Security

- SHA-256 and GPG verification of provider downloads, Terraform-compatible `.terraform.lock.hcl` (`zh:` and `h1:` hashes), zip-slip protection when extracting providers, validated provider source names and versions (from configuration, lock file and registry; no path traversal through a version string).
- The GPG keys that verify `SHA256SUMS` come from the registry's own download response, as in Terraform. This protects against a compromised mirror or CDN serving the files, not against a compromised registry.
- Known limits: a package is hashed and then started from the cache directory, so someone who can write there between the two could still swap it; the on-disk schema cache (`.oxid-schema-p*`) in that directory is keyed by the package hash but not otherwise authenticated.
- Cached packages are re-hashed before every start (~0.35 s for the 733 MB AWS provider on Apple Silicon, using the ARMv8 SHA-256 instructions; providers are verified concurrently and alongside state loading).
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

### Output

- Plans show known output values, and `old -> new` for changed attributes (per key for maps) with `# forces replacement` where it applies.
- A replacement counts as one add and one destroy in the plan and apply summaries, as in Terraform.
- Data sources read during the plan are no longer listed as "will be read during apply".
- Values of `sensitive = true` variables, and attributes the provider schema marks sensitive, show as `(sensitive value)` in plan and apply output, and `state show` masks schema-sensitive attributes; outputs showing either are masked and stored as sensitive. `oxid drift` still prints changed values in full.
- `init` says "Using cached provider" for providers it did not download.

### Fixed

- Parallel walker started a node once per duplicate edge and could count a skipped node twice.
- Failed applies printed success counts and exited 0.
- `oxid query` on SQLite silently dropped rows that failed to evaluate; the error is now returned.
