# Changelog

## v0.5.0 (unreleased)

Oxid 0.5 makes state a real database, checks everything it downloads, refuses to guess, and plans in parallel.

### Breaking changes

- **Oxid fails closed.** Configs that 0.4 planned with silent nulls now stop with an error naming the cause: unknown functions, undeclared variables, locals, resources and data sources (also inside `try()` and `can()`, which only catch errors that depend on values), `depends_on` naming something undeclared, unsupported blocks (`moved`, `removed`, `import`, `check`, `dynamic`, provisioners, `replace_triggered_by`), template directives, failed provider plan, refresh or data source calls, and modules.
- **Variables are checked.** `type` constraints are enforced and values converted (`string`, `number`, `bool`, `list`/`set`/`map`/`object`/`tuple` of these, `optional(...)` attributes with defaults, `any`); `nullable = false` refuses null (an explicit null in a `.tfvars` file takes the variable's default, as in Terraform); `set(string)` and `set(number)` values are sorted, as Terraform orders them; `validation` blocks run and fail with their `error_message`. `TF_VAR_*` values of a collection, structural or `any` type are parsed as HCL, as in Terraform.
- **Removed resources are destroyed.** Instances in state that the configuration no longer declares (a lowered `count`, a removed block or `for_each` key) are planned as deletions by `plan` and `apply` and included in a full `destroy`, as in Terraform. They are locked and version-checked like other changes, use the provider recorded in state (an aliased provider still needs its `provider` block), ignore `prevent_destroy` (their configuration is gone), and are destroyed in the same walk as the configured changes. State keeps no dependencies, so their order is inferred from the IDs they hold: an orphan is destroyed before another orphan, or a configured resource being replaced, whose ID it holds (a removed subnet before its VPC is replaced), and after a changed configured resource that holds its ID. The plan shows each one's attributes. Not refreshed during plan.
- **PostgreSQL: sensitive outputs need `OXID_STATE_ENCRYPTION_KEY`.** They are encrypted with that passphrase (pgcrypto, AES-256) instead of a key derived from the database URL; without it they are not stored and the apply fails after saving its resources. Values earlier versions encrypted with the URL-derived key still decrypt and are re-encrypted when next written. A missing pgcrypto, or a key that does not decrypt, never shows the ciphertext: `oxid output --json` fails if it would include such a value, while `oxid output` warns and still shows the other outputs.
- **`lifecycle.ignore_changes` must name attributes the resource has.**
- **`path.module` and `path.root`** are the configuration directory (`-c`), not `.`.
- **Provider downloads are verified.** Downloads must match the registry SHA-256, the signed `SHA256SUMS` and `.terraform.lock.hcl`. `OXID_INSECURE_SKIP_PROVIDER_SIGNATURE=1` is the only bypass and prints a warning.
- **Cached providers are re-verified on every run.** The extracted package is hashed (Terraform `h1:`) and must match a hash in `.terraform.lock.hcl` (read from the directory oxid runs in), so a binary planted in `.oxid/providers` never runs. Without locked hashes for it, a cached package is not used: it is downloaded and verified again, which records them. Packages cached by earlier versions are downloaded once more.
- **Locked provider versions stick.** A configuration that needs a provider version other than the one in `.terraform.lock.hcl` fails with an error until you run `oxid init -upgrade` (`--upgrade` works too), as in Terraform.
- **Modules fail loudly.** A configuration with `module` blocks fails at load (`validate`, `init`, `plan`, `apply`, `destroy`) instead of planning without them.
- **Unknown arguments are errors.** Resource and data source arguments or nested blocks the provider schema does not define fail the plan with `Unsupported argument` / `Unsupported block type`.
- **Provider config is stricter.** Two `provider` blocks with the same name and no distinct `alias`, a resource using an undeclared alias, and unknown provider arguments are errors.
- **Lifecycle rules are enforced.** `prevent_destroy` blocks `destroy`, `plan --destroy` and replacements; `ignore_changes` and `create_before_destroy` behave as in Terraform.

### State as a database

- Versioned, additive migrations for SQLite and PostgreSQL; existing v0.4 databases upgrade in place. The PostgreSQL backend no longer drops tables on a schema mismatch.
- Every resource row has a version number, which never repeats for an address (a row written again after a delete, as in a destroy-first replacement, starts above the workspace serial). `apply` locks only the resources it changes, so applies on different resources run concurrently against one state, and refuses if any of them changed between plan and lock, or if the object in state is not the one the approved plan was made from. Every state write during apply and destroy is version-checked, so a run that lost its locks cannot overwrite another run's write.
- `destroy` takes a whole-workspace lock and destroys everything in state, including resources the configuration no longer declares (first). `destroy --target` destroys the targets and everything that depends on them, in reverse dependency order, locking only those addresses (and refusing if they changed since it listed them, like apply). Dependents come from the configuration: a target only in state is destroyed alone, and a dependent created by a concurrent apply after the check is not destroyed with its target. `state rm` and `state mv` lock their addresses; `state mv` reads under the locks, moves the row (name, index and history) in one version-checked write and refuses a different resource type. New `oxid state unlock <address>` for locks left by a crashed run.
- Run locks expire after 2 hours, so a crashed run cannot block others forever; a running command renews its locks every 30 minutes, so long applies keep them. If they are lost anyway, no new operation starts and the run fails.
- Ctrl-C or SIGTERM during `apply` or `destroy` starts nothing new, lets operations in progress finish and save their state, releases the run's locks, stops the providers and exits with status 130. A second Ctrl-C stops at once, which can leave resources that exist but are not in state. After the locked part of a command (writing outputs, stopping providers) Ctrl-C is ignored until it exits.
- Sensitive outputs (PostgreSQL) are encrypted with pgcrypto, created in `public` if the database does not have it yet and otherwise used from the schema it is in (never moved), called schema-qualified, so every `OXID_DATABASE_SCHEMA` on a database can store them. A failure to store an output fails the apply. Only outputs are encrypted: resource attributes are plain JSON on both backends, as in Terraform state, and SQLite stores sensitive outputs in plain text.
- Outputs removed from the configuration are removed from state after a successful apply.
- Workspaces carry a lineage ID and a serial.
- Adding or removing `count` moves the instance (`x` ↔ `x[0]`) instead of destroying and recreating it, as Terraform's implied moves (1.1+) do: the plan shows `x has moved to x[0]` and apply rewrites the stored address in one write (an interrupted apply never leaves the object at both addresses), locked and version-checked, before any other change.
- Imported Terraform state (`import tfstate`, sync) is stored at the addresses the configuration uses: `for_each` keys quoted (`x["a"]`, was `x[a]`, which the configuration never matched, so every imported `for_each` instance was destroyed and recreated) and data sources prefixed with `data.`. Migration 4 moves rows imported by earlier versions, with their history and locks. It cannot tell a numeric `for_each` key from a `count` index, so such rows stay at `x[1]`: a resource using `for_each` moves `x[1]` to `x["1"]` when nothing is stored there (an implied move, shown in the plan); this also keeps the objects when `count` is switched to `for_each` over numeric strings, where Terraform would replace them, and re-running `oxid sync --state-file <file>` also fixes them. `destroy` leaves data sources in state alone.
- `oxid query` runs in a read-only transaction on both backends; on PostgreSQL that alone does not stop server functions with side effects. Results decode floats, `numeric`, binary columns (as lowercase hex) and timestamps instead of returning `null`; a PostgreSQL column of a type oxid cannot show is an error. On PostgreSQL, `oxid state setup-query-role` creates `oxid_query_<database>_<schema>`, a role that can read that schema's oxid tables only. With `OXID_QUERY_ROLE_PASSWORD` it can log in, and `OXID_QUERY_DATABASE_URL` makes `oxid query` run under that login: the strong setup. Otherwise queries switch to the role with `SET ROLE`, which a query can undo (oxid then refuses the results, after the query ran); without the role, a denylist of server functions (`pg_terminate_backend`, `pg_read_file`, `set_config`, `ts_stat`, ...) is the only guard, which is weak. See the README.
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

- Any registry namespace via `required_providers`, from `registry.terraform.io`, `registry.opentofu.org` or another host (`host/ns/type`) that serves the provider registry API at `https://<host>/v1/providers/`, including providers without a `provider` block. There is no service discovery (`/.well-known/terraform.json`) or registry authentication yet, so private registries that need either do not work.
- Pre-release provider versions (`4.0.0-beta1`) are selected only when the constraint names that exact version, as in Terraform.
- A provider named `null` can be aliased (`provider = null.west` no longer resolves to `hashicorp/west`).
- Provider aliases: each `(source, alias)` gets its own provider process and configuration.
- Unknown values ("known after apply") are kept distinct from null through evaluation, plan output and provider calls.
- Functions `regex`, `regexall`, `contains`, `alltrue`, `anytrue`, `startswith`, `endswith`, `strcontains`, `min`, `max`, `substr`, `one` and `sum`, with Terraform's results, so validations such as `can(regex(...))` and `contains([...], var.x)` work.
- `||` and `&&` short-circuit, as in Terraform 1.12+ and OpenTofu 1.11: `var.x == null || length(var.x) > 0` no longer fails when `var.x` is null. A skipped right operand must still be a bool (`true || 1` is an error); `null || true` is true and `x && null` false; `alltrue` and `anytrue` take null as false; `toset` sorts bools (`[false, true]`) and puts null last (`[false, true, null]`); `toset` and `tolist` convert mixed strings, numbers and bools to strings (`toset(["b", 1, null])` is `["1", "b", null]`).
- `locals` are evaluated; indexed, keyed and splat references (`x[0].id`, `x["k"].id`, `x[*].id`) work.
- Plans send Terraform's proposed new state, which removes perpetual diffs on computed attributes and empty blocks.
- Config values are converted to the provider schema's types.

### Output

- Plans show known output values, and `old -> new` for changed attributes (per key for maps) with `# forces replacement` where it applies.
- A replacement counts as one add and one destroy in the plan and apply summaries, as in Terraform.
- Data sources read during the plan are no longer listed as "will be read during apply".
- Sensitive values are marked by reference, as in OpenTofu. A top-level attribute is marked when the provider schema marks it sensitive, or when its expression (through functions, templates, conditionals, `for` expressions and locals) references a `sensitive = true` variable or a marked attribute of another resource or data source: `content = random_password.p.result` and `triggers = { x = upper(random_password.p.result) }` are marked, `filename = "out-${random_pet.x.id}.txt"` next to them is not, and neither is a computed attribute such as `id` of a resource whose `prefix` is a secret, nor what uses that id. `sensitive()` adds a mark and `nonsensitive()` removes one. Marks come from the configuration and schemas only, so they are the same whether values are known or not, and the plan right after an apply has no changes. Marks are per top-level attribute (`triggers` as a whole, where OpenTofu marks `triggers["x"]`).
- Marked attributes show as `(sensitive value)` in plan and apply output, saved plan files and `state show`. Apply saves the marks the plan worked out (plus schema-sensitive attributes) with the resource, so a removed resource stays masked after the sensitive variable it showed is gone (its destroyed attributes, maps included, show as `-` lines). An unchanged resource whose marks differ from its saved ones (a variable made `sensitive`, or no longer) plans an in-place update that saves them without calling the provider, as in OpenTofu; a removed resource's secrets do not hold back that update of the resources that stay. Values showing a secret (a `sensitive` variable's value, a schema-sensitive value, or what a removed resource's marks masked) are also masked wherever they show, as a display safety net that never marks or plans anything; it finds a secret only unchanged (not `base64encode`d, for example). `oxid drift` still prints changed values in full.
- An output whose value references a sensitive value must be declared `sensitive = true`: plan and apply fail with OpenTofu's "Output refers to sensitive values" otherwise (wrap the value in `nonsensitive()` to export it on purpose). Sensitive outputs show as `(sensitive value)` in plans and `<sensitive>` after apply and in the `oxid output` listing; `oxid output NAME`, `oxid output -raw NAME` (new, as `tofu output -raw`) and `--json` show the value, as OpenTofu does.
- Masking matches all secrets in one pass (exact values, plus one Aho-Corasick automaton for those of 4+ characters), and `plan` and `apply` skip masking unchanged resources they do not show (they only check whether their marks changed): a no-op plan of 3000 `random_password` and 3000 resources using them, right after apply, says "No changes", and reference marks cost no measurable time over the value matching they replace.
- `plan --out` writes the file readable by its owner only (0600) and leaves sensitive values out of it (marked `"redacted": true`). Its help no longer says `oxid apply` can use it: apply always makes a new plan.
- `init` says "Using cached provider" for providers it did not download.

### Fixed

- Parallel walker started a node once per duplicate edge and could count a skipped node twice.
- Failed applies printed success counts and exited 0.
- `oxid query` on SQLite silently dropped rows that failed to evaluate; the error is now returned.
