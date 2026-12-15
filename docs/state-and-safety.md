# State, guardrails and crash safety

How Oxid stores state, what it refuses, and what happens when a run is interrupted.

### Your Terraform configs, with state in a real database

Oxid runs the same `.tf` files and the same providers as Terraform and OpenTofu. What changes is underneath: every resource is a versioned row, every run locks only what it touches, every download is verified, and anything Oxid can't evaluate stops the run instead of becoming a guess.

```console
$ oxid apply -t aws_instance.api        # agent A
$ oxid apply -t aws_s3_bucket.logs      # agent B, same state, same time
# both run: they lock different rows

$ oxid apply                             # agent C, answered "yes" after A changed it
Error: aws_instance.api changed in state after this plan was made (another run?). Plan again: run `oxid apply` (it plans anew), or `oxid plan -out` again for a saved plan.
```

### State as a database

One row per resource instead of one JSON file. Terraform and OpenTofu keep a workspace's state as one document behind one lock. Oxid keeps it in SQLite locally or PostgreSQL for teams, with a version on every row.

- **Terraform / OpenTofu:** run A locks the whole state. Run B is refused at once (or waits, with `-lock-timeout`), even if it changes something else.
- **Oxid:** A and B lock only their own rows and run together. Run C wants a row A holds, so C is refused with the holder's name.

| | Terraform / OpenTofu | Oxid |
|---|---|---|
| Stale plans | One lock covers the whole run, so other runs are refused (or wait, with `-lock-timeout`) while you review the plan. A saved plan is refused if the state changed since. | Other runs keep working while you review. At lock time, apply refuses if any resource it will change has a newer version than the plan saw, including after another run replaced it. A saved plan (`oxid apply tfplan`) is also refused if the configuration, a variable value, the lock file or the workspace changed since. |
| Crashed runs | A lock left by a crashed run blocks the whole workspace until it is released (force-unlock, or the database session ending for the pg backend). Objects created just before a crash may never reach state. | A dead run's locks are taken back by the next command on the same host, with a warning; elsewhere they expire after 10 minutes (a live run renews them). `oxid state unlock --run <id>` frees all of a run's locks, `oxid state unlock <address>` one. Every create, update and delete is journaled first, so after `kill -9` the next run lists what may exist but is not in state (or may have changed) and won't create it twice. A failed state write stops the run and saves what it could not write to `.oxid/errored-<run>.json` for `oxid state recover`. The first Ctrl-C starts nothing new and, as in Terraform, asks providers to stop the operations in progress, which usually cancels them; it saves what they report (an object a create left half-made is kept as `tainted`) and releases the locks. A second Ctrl-C exits at once. |
| Asking questions | `terraform show` and `jq`. | `oxid query` runs read-only SQL: SELECT and WITH only, inside a read-only transaction on PostgreSQL, where it can also run as its own reader role. Sensitive values read `(sensitive value)`. |
| Upgrades | State format versions inside the file. | Versioned, additive migrations. 0.4 databases upgrade in place; an older Oxid refuses a newer schema instead of damaging it. |
| History | Only what your backend keeps. | Every change adds a history row with the attributes after it, plus a workspace lineage and serial. |

### Guardrails

Built for runs nobody is watching. When agents and pipelines apply changes, a wrong guess costs more than a stopped run. Each of these was checked against OpenTofu's behaviour.

- **Verified providers.** Every download is checked against the registry's SHA-256, the GPG-signed `SHA256SUMS` and `.terraform.lock.hcl`. Official `hashicorp/*` providers from registry.terraform.io must be signed with HashiCorp's release key, which is built into oxid (fingerprint `C874 011F 0AB4 0511 0D02 1055 3436 5D94 72D7 468F`), never a key the registry sends. Every other provider (partner, community, other registries) is checked against the signing keys its registry sends, as in Terraform and OpenTofu, so a compromised registry could serve a malicious one on first install; oxid prints a note when it installs one. Only the key's current signing subkey is accepted. The archive must be the one asked for (`terraform-provider-<type>_<version>_<os>_<arch>.zip` for this platform). Official providers cached by versions before the key was pinned are downloaded and verified again once, which needs network access. Cached providers are hashed again on every run, so a swapped binary is caught. Zip entries can't escape the cache, and a version string can't become a path.
- **No open provider port.** Oxid connects to each provider over its own Unix socket, as OpenTofu does. Earlier versions relayed through a localhost TCP port that any user on the machine could reach.
- **Fails closed.** Unknown functions, undeclared variables, unsupported blocks, unknown arguments, failed validation rules and wrong variable types stop the plan. `try()` and `can()` don't hide typos.
  ```
  Error: null_resource.a: Unsupported argument: An argument named "trigers" is not expected here.
  ```
- **Secrets tracked by reference.** A value is sensitive when it comes from a sensitive variable or attribute, through any function, local or loop. It's masked in plans, `oxid show`, `state show` and logs (saved plan files hold it in plain text, as Terraform's do, and are written 0600), and an output that exposes one must say `sensitive = true`.
- **Removed means destroyed.** Resources dropped from config, or a lowered `count`, are planned as deletes and destroyed before anything they depend on is replaced. Adding or removing `count` moves the resource instead of recreating it.
- **A crash is an error, not a hang.** If a provider dies mid-apply, the run fails within seconds and keeps what finished. Integers up to 64 bits reach providers exactly.
