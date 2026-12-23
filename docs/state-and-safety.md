# State, guardrails and crash safety

How Oxid stores state, what it refuses, and what happens when a run is interrupted.

### Your Terraform configs, with state in a real database

Oxid runs the same `.tf` files and the same providers as Terraform and OpenTofu. What changes is underneath: every resource is a versioned row, every run locks only what it touches, every download is verified, and anything Oxid can't evaluate stops the run instead of becoming a guess.

```console
$ oxid apply -t aws_instance.api        # agent A
$ oxid apply -t aws_s3_bucket.logs      # agent B, same state, same time
# both run: they lock different rows

$ oxid apply                             # agent C, answered "yes" after A changed it
Error: aws_instance.api changed in state after this plan was made (another run?). Plan again: run `oxid apply`, with the same -var, -var-file, -c and -w options as before. Pull first if your checkout may be older than the change that made this plan stale: a plan made from it would revert that change.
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

### Branches and stale configurations

New in 0.11. Per-resource locks let two applies run at once, but locks alone cannot stop this:
A applies from one branch and adds a resource; B applies later from a branch that never had A's
change, so B's plan deletes A's resource (a workspace lock would not stop it either). Oxid now
records, on every resource it writes, the configuration revision that wrote it: the git commit
and tree of the configuration directory, whether it had uncommitted changes, which checkout it
was, a hash of the configuration files and the run (`resources.config_commit`, `config_dirty`,
`config_tree`, `config_worktree`, `config_hash`, `config_run_id`; the same on `runs`).

At plan, and again at apply under the resource locks, oxid refuses to update, replace or delete
a resource whose last writer's configuration this one does not contain, and to re-create one a
newer configuration deleted, with code `stale_config`:

```console
$ oxid apply      # on branch B, which does not have A's commit
Error: Refusing to change resources last written from a configuration this one does not contain:
  - terraform_data.from_a (delete): last written by commit 1a2b3c4d5e6f (run 0f3e8a…); this configuration is at 9a8b7c6d5e4f: it is not in this configuration's history
Merge or rebase onto those commits and plan again (or fetch the full history). To apply this configuration over them anyway, pass -allow-stale (recorded in the run).
```

"Contains" means the writer's commit is this commit, its parent, or an ancestor, or a commit of
this history has exactly the writer's tree (so squash merges, rebases and Atlantis-style merge
checkouts are recognized when the main line had not moved in between). Creating new resources is
never refused, so two branches that each add a resource apply concurrently. When oxid cannot
tell:

| Case | Update | Replace, delete, re-create |
|---|---|---|
| The resource has no recorded commit (written before 0.11, imported from Terraform state, or from outside a git repository) | allowed | allowed |
| The writer's history is missing here (shallow or partial clone; more than 2000 commits) | warned (so an older depth-1 clone can still revert an attribute: use `fetch-depth: 0`); the row keeps its writer | **refused**: fetch the full history |
| This configuration is not in a git repository (a tarball in CI), or git fails | **refused** | **refused** |
| The writer applied uncommitted changes from another checkout | **refused** | **refused** |

Outside a git repository no commit is recorded (only `config_hash` and the run), and nothing is
refused unless a resource was last written from a git checkout. `-allow-stale` applies anyway;
the run records `allow_stale` and `provenance_json.stale_overridden` (the addresses). Not checked:
`destroy`, `-refresh-only`, `state rm` and `state mv` (a `moved` block is checked as an update
of the row it moves, and a resource with `lifecycle { destroy = false }` that would be forgotten
because its block is gone, as a delete).

Not covered (yet): variable values given outside the repository (`-var`, `TF_VAR_*`, a
`-var-file` elsewhere), so two runs of one commit with different values can still undo each
other; files read by `file()` or `templatefile()` and local modules outside the configuration
and module directories, whose uncommitted changes do not mark a run dirty; root outputs, which
every apply rewrites from its own configuration, as before; and reused CI runners that check out
different branches into the same path on the same host, which oxid takes for one checkout when
it trusts a writer's own uncommitted work.

**Pinned workspaces.** `oxid workspace pin <commit-or-ref>` makes plans and applies refuse
(`pin_not_satisfied`) a configuration whose commit does not contain the pin, and applies from
uncommitted changes. With `-advance`, each apply that wholly applies a commit (not `-target` or
`-exclude`) moves the pin to it, and applies to that workspace run one at a time, so the
infrastructure always corresponds to a known commit and applies form a linear history. `oxid
workspace unpin` removes it; `workspace show` prints it on stderr, `workspace show -json` and
`oxid query "SELECT name, pin_commit, pin_advance FROM workspaces"` show it.

The schema change (migration 11) is applied when 0.11 first opens a database: from then on oxid
0.10 refuses that database ("newer schema"), so upgrade every runner that shares it together.

### Guardrails

Built for runs nobody is watching. When agents and pipelines apply changes, a wrong guess costs more than a stopped run. Each of these was checked against OpenTofu's behaviour.

- **Verified providers.** Every download is checked against the registry's SHA-256, the GPG-signed `SHA256SUMS` and `.terraform.lock.hcl`. Official `hashicorp/*` providers from registry.terraform.io must be signed with HashiCorp's release key, which is built into oxid (fingerprint `C874 011F 0AB4 0511 0D02 1055 3436 5D94 72D7 468F`), never a key the registry sends. Every other provider (partner, community, other registries) is checked against the signing keys its registry sends, as in Terraform and OpenTofu, so a compromised registry could serve a malicious one on first install; oxid prints a note when it installs one. Only the key's current signing subkey is accepted. The archive must be the one asked for (`terraform-provider-<type>_<version>_<os>_<arch>.zip` for this platform). Official providers cached by versions before the key was pinned are downloaded and verified again once, which needs network access. Cached providers are hashed again on every run, so a swapped binary is caught. Zip entries can't escape the cache, and a version string can't become a path.
- **No open provider port.** Oxid connects to each provider over its own Unix socket, as OpenTofu does. Earlier versions relayed through a localhost TCP port that any user on the machine could reach.
- **Fails closed.** Unknown functions, undeclared variables, unsupported blocks, unknown arguments, failed validation rules and wrong variable types stop the plan. `try()` and `can()` don't hide typos.
  ```
  Error: null_resource.a: Unsupported argument: An argument named "trigers" is not expected here.
  ```
- **Secrets tracked by reference.** A value is sensitive when it comes from a sensitive variable or attribute, through any function, local or loop. It's masked in plans, `oxid show`, `state show` and logs (saved plan files hold it in plain text, as Terraform's do, and are written 0600), and an output that exposes one must say `sensitive = true`. Marks follow the configuration and the provider's schema, as in OpenTofu: a value a provider computes from a sensitive input (`terraform_data.output`, a `random_pet.id` with a sensitive `prefix`) is not marked unless the schema calls that attribute sensitive, so it shows in plain text in `state show`, `oxid query` and history, and an output of it needs no `sensitive = true`. Wrap it in `sensitive()` where you use it.
- **Removed means destroyed.** Resources dropped from config, or a lowered `count`, are planned as deletes and destroyed before anything they depend on is replaced. A resource with `lifecycle { destroy = false }` (kept in state with each instance) is only forgotten, there and on destroy. Adding or removing `count` moves the resource instead of recreating it.
- **A crash is an error, not a hang.** If a provider dies mid-apply, the run fails within seconds and keeps what finished. Integers past 64 bits reach providers exactly, as in OpenTofu.

### Provisioners run what the configuration names

From 0.10.0, oxid runs `local-exec` provisioners. Applying a configuration runs the programs its
provisioners name, as the user running oxid, as `external` data sources and the provider
binaries a configuration names already do. **Only apply configurations you trust.** Review a
configuration from an untrusted source, or one an agent wrote, before it is applied.

- **Agents run them too.** In 0.10, `local-exec` runs whoever starts oxid, an AI agent included:
  an agent that can write a configuration and apply it can run any program through it. Give
  agent setups their own review step (plan to a file, a human reads `oxid show`, then `oxid apply`
  of that file). Guardrails that refuse provisioners and deletes without a human are planned for
  0.11.
- **The environment is oxid's, without oxid's secrets.** A provisioner inherits oxid's
  environment, with the changes providers get (no OpenTelemetry collector headers;
  `TF_APPEND_USER_AGENT` tagged), plus its own `environment`. From 0.11, neither providers nor
  provisioners receive oxid's own secrets: every `OXID_STATE_*` variable (passphrases, the
  encryption block, 0.10's `OXID_STATE_ENCRYPTION_KEY`), `TF_ENCRYPTION`, `OXID_DATABASE_URL`,
  `OXID_QUERY_DATABASE_URL` and every `OXID_*PASSWORD*`. `PG*` variables and your cloud
  credentials are passed on (the `postgresql` provider reads `PG*`: give oxid its login in
  `OXID_DATABASE_URL`, not in `PG*`). A provisioner that runs a nested `oxid` names what it needs
  in its own `environment` (`OXID_DATABASE_URL = var.db_url`), so it is explicit in the
  configuration. This removes the easy path, not a boundary: code running as the same user can
  still read `.oxid/oxid.db` or oxid's memory. What fences a nested `oxid` is the run's locks: a
  nested run that touches an address this run holds is refused (`lock_held`).
- **What it prints.** Output is printed as `<address> (local-exec): ...` and masked with the
  run's secrets. When the provisioner's configuration holds a sensitive value, every line, the
  `Executing:` line included, is replaced by "(output suppressed due to sensitive value in
  config)"; with an ephemeral value, by "(output suppressed due to ephemeral value in config)".
  `quiet = true` hides the command. Log events mark a provisioner's start and end without its
  command or output, but a failure's error ("Error running command '...' ... Output: ...",
  masked, and without the command or output when they are suppressed) is shown and reaches
  `--log-file`, `TF_LOG_PATH` and OpenTelemetry as any apply error does.
- **Crash safety.** A new object with create-time provisioners is saved `tainted` before they
  run, so a crash or a kill before they finish leaves it tainted, and the next plan replaces it
  and runs them again. A failure with `on_failure = fail` (the default) leaves it tainted too.
- **Destroy-time provisioners** run before the delete while the resource block (or a `removed`
  block naming it) is in the configuration. As in OpenTofu, none run for a tainted object or for
  the old object of a `create_before_destroy` replacement, and none run once the block is gone.
- **Waiting.** Apply waits until the command exits and every program holding its output open
  has closed it, as OpenTofu does: a command that leaves a background process attached to its
  output (`sleep 600 &`) keeps the apply waiting. Redirect a background process's output
  (`nohup cmd >/dev/null 2>&1 &`). Ctrl-C kills the command's whole process group.
- `remote-exec` and `file` provisioners are not supported yet: a plan that would run one is
  refused before any change (code `unsupported`).

### Ephemeral values

From 0.10.0, `ephemeral = true` variables (and child module outputs) carry values that are used
during a run and never stored: not in state, history, the outputs table, the journal, plan files,
plan JSON, `show -json`, the errored-objects file, `--log-file`, `TF_LOG_PATH`, OpenTelemetry or
`runs.error_message`. They can reach write-only attributes (`password_wo`), provider
configuration and `local-exec`; anywhere they would be stored the plan fails with OpenTofu's
error. A saved plan keeps only their names, so `apply tfplan` needs them set again.

Two checks keep them out. Every value carries an ephemeral mark through every expression, and the
sinks refuse a marked value before anything is sent to a provider. Behind that, every writer
scans what it writes for the run's ephemeral strings (8 bytes or longer, as shown or JSON-escaped)
and refuses to write a match. **The limit:** that scan knows only the values given to root
ephemeral variables (`-var`, `-var-file`, `TF_VAR_*`), not their declared defaults, so a default
or a value derived from one without containing it (`upper(var.secret)`, a hash of it) is caught
by its mark alone. A provider that returns an ephemeral value in its new state
fails the write: the object goes to the errored-objects file with the value replaced by
`(ephemeral value removed)`, and `oxid state recover` will not save it (adopt the real object
with `oxid import resource`).

### Reading OpenTofu-encrypted state

From 0.10.0, `oxid init`, `sync`, `import tfstate` (a path, or `-` for standard input) and
`terraform_remote_state` read state that OpenTofu encrypted, decrypting it in memory:

```hcl
terraform {
  encryption {
    key_provider "pbkdf2" "main" {
      passphrase = var.state_passphrase
    }
    method "aes_gcm" "main" {
      keys = key_provider.pbkdf2.main
    }
    state {
      method = method.aes_gcm.main
    }
  }
}
```

- Key provider `pbkdf2` (sha256 or sha512, any key length AES accepts) with method `aes_gcm`
  (with `aad`), plus `unencrypted` and `fallback` blocks for migrations, tried in OpenTofu's
  order. Other key providers (`aws_kms`, `gcp_kms`, `openbao`, `external`) and `chain` are refused
  by name; export the state decrypted with tofu (`tofu state pull > plain.tfstate`) and import
  that.
- The passphrase is a literal or a root variable (`var.NAME`, from `-var`, `-var-file`,
  `TF_VAR_NAME` or its default). Other expressions (locals, functions) are refused naming the
  argument: pass it as a variable, or in `TF_ENCRYPTION`.
- `TF_ENCRYPTION` holds an `encryption` block in HCL or JSON, as OpenTofu reads it, merged with
  the configuration's block as OpenTofu merges them, so CI can pass the passphrase without a
  variable.
- A wrong passphrase, or a state changed since it was encrypted, is refused; nothing is imported
  as empty. Parse errors never quote the block's text, which may hold a passphrase.
- `terraform_remote_state` reads an encrypted state only with `TF_ENCRYPTION`'s
  `remote_state_data_sources { default { ... } }` and a literal passphrase there: the
  configuration's `encryption` block, and `remote_state_data_source "name"` blocks, are not read
  for it yet.

The same `encryption` block (its `state` target's `pbkdf2`, `aws_kms` or `gcp_kms` key) also
encrypts oxid's own state: see [Encryption at rest](#encryption-at-rest). `oxid state export`
writes the state back encrypted as the block's `state` target says (pbkdf2 with aes_gcm, which
`tofu` reads with the same configuration); `-unencrypted` writes plain text. A KMS-encrypted
export is refused, naming `-unencrypted`.

### Encryption at rest

From 0.11, oxid encrypts the secrets in its state, client side, on SQLite and PostgreSQL, as
soon as a key is configured. A copy of `.oxid/oxid.db`, a `pg_dump`, a replica or a backup made
after that holds ciphertext for them; the key never reaches the database server.

**Configure a key** (every runner names the same key and mode itself; the database's key table
is never trusted for them):

```bash
# One variable: a passphrase of 16 characters or more (keep it in your secret manager)
export OXID_STATE_PASSPHRASE="$(openssl rand -base64 32)"
oxid init && oxid apply
```

or, for AWS KMS or Cloud KMS, OpenTofu's own `encryption` block in the configuration (or in
`TF_ENCRYPTION`, or in `OXID_STATE_ENCRYPTION`, which wins over both):

```hcl
terraform {
  encryption {
    key_provider "aws_kms" "main" {
      kms_key_id = "arn:aws:kms:eu-central-1:111122223333:key/..."
      region     = "eu-central-1"
      key_spec   = "AES_256"
    }
    method "aes_gcm" "main" { keys = key_provider.aws_kms.main }
    state { method = method.aes_gcm.main }
  }
}
```

`gcp_kms` takes `kms_encryption_key` (`projects/../cryptoKeys/..`) and Google credentials:
`access_token` (or `GOOGLE_OAUTH_ACCESS_TOKEN`), `credentials` (a service-account key or a
gcloud user file), `impersonate_service_account`, or else Application Default Credentials.
`pbkdf2` takes `passphrase` (a literal or `var.NAME`).

- **What is encrypted.** Mode `sensitive` (the default): each attribute the provider schema or
  the configuration marks sensitive, and **any other attribute, history value or output that
  contains one of the run's secrets** (8 bytes or longer: a sensitive variable copied into
  `terraform_data.output`, a connection string built from a password), provider private data,
  the crash journal's planned objects, sensitive outputs, saved plan files and errored-objects
  files. Addresses, types, ids and the other attributes stay plain JSON, so `oxid query` keeps
  working. Mode `full` (`OXID_STATE_ENCRYPTION_MODE=full` on every runner) encrypts every
  attribute and output value, ids included. What `plan`, `state show`, `output -json`, `show
  -json` and `state export` display does not change.
- **How.** A random 256-bit data key per workspace, wrapped by the key provider (PBKDF2-HMAC-SHA512,
  600,000 rounds, for a passphrase; `Encrypt`/`Decrypt` with the encryption context
  `{"oxid_workspace": "<workspace id>", "oxid_kid": "<key id>"}` on AWS; `<workspace id>\n<key
  id>` as additional authenticated data on Cloud KMS). Values are sealed with AES-256-GCM, each bound to its workspace, row address,
  column and attribute, so a value copied to another row does not open. The workspace id is
  `oxid query "SELECT id, name FROM workspaces"`: an AWS key policy can limit which role
  unwraps which workspace (`kms:EncryptionContext:oxid_workspace`), and every unwrap is in
  CloudTrail.
- **When.** A new workspace (a new database, `workspace new`, or `init` importing into an empty
  one) is encrypted on first use once a key is configured, including a Terraform state imported
  from an OpenTofu-encrypted file: its values are never written in plain text. A workspace that
  already has state is never rewritten implicitly: every command warns once ("encryption is
  configured but not enabled"), and `oxid state encryption enable` encrypts it. With the block's
  `state { enforced = true }`, writing to a workspace that is not encrypted is refused
  (`encryption_enforced`); an encrypted one is written normally (`TF_ENCRYPTION`'s `enforced`
  counts the same).
- **Fail closed.** An encrypted workspace without its key fails every command that reads it
  with `encryption_key_missing`, also when its key row was deleted while encrypted values remain;
  a wrong passphrase is `encryption_key_invalid`; a key row that names another KMS key or mode
  than this runner's, or a second current key, is `encryption_key_mismatch`; a value changed or
  copied to another row by hand, plain provider private data, a plain errored file (a plain plan file is `plan_file_invalid`), or
  (mode `full`) a plain attribute or output value written over a ciphertext, is
  `encryption_value_invalid` (in mode `sensitive` a plain value replacing a ciphertext is not
  detected). Nothing falls back to plain text, and nothing is written. Known
  gap: deleting the key row of a workspace that holds no encrypted value yet makes it a plain
  workspace (warned about); `enforced = true` refuses its writes.
- **The same key on every command.** The key in the `encryption` block (or `TF_ENCRYPTION`)
  also encrypts oxid's own state, so a key given only for one `import tfstate` is needed by every
  later command on that workspace. A passphrase from `var.NAME` that a command cannot read is a
  warning on a workspace that is not encrypted yet, and an error on one that is.

**Commands** (each acts on the selected workspace; `rotate-key`, `rekey` and `disable` are for
humans only in agent mode):

| Command | Does |
|---|---|
| `oxid state encryption status [-json]` | Mode, key provider, key id, when it was created and last re-wrapped, rows not yet encrypted, whether `OXID_STATE_ENCRYPTION_KEY` is still needed |
| `oxid state encryption enable [-mode sensitive\|full] [-auto-approve]` | Encrypts a workspace that has state, in batches (a killed run resumes), then compacts the database (`VACUUM`; PostgreSQL `VACUUM FULL`, which locks the tables while it runs). Refused while a run holds a lock in the workspace |
| `oxid state encryption rotate-key` | Re-wraps the data key with a new key (`OXID_STATE_OLD_PASSPHRASE` or `OXID_STATE_OLD_ENCRYPTION` names the current one). No value changes. Scheduled hygiene: whoever could unwrap the data key before may have kept it |
| `oxid state encryption rekey [-auto-approve]` | A new data key under a new key (it refuses the current one), every value encrypted again, the old data key deleted after the last row. For "someone with the key left" or a suspected leak. Resumes after a kill |
| `oxid state encryption disable [-auto-approve]` | Decrypts everything and deletes the key. Refused under `enforced = true` |
| `oxid state encryption disable -lost-key` | The key is gone for good: drops every value no key opens (null; sensitive outputs are removed), lists each address, and deletes the key row, or, with a new key configured, keeps the workspace encrypted under it (resumes after a kill). Refused while the configured key still opens the workspace (use `disable` or `rekey`), and in `full` mode, where every id is encrypted. Asks for the workspace name typed back. A later `apply` re-creates what providers cannot read back |

**Without `-lost-key` there is no recovery from a lost passphrase.** Prefer KMS (deleting a KMS
key has a 7 to 30 day waiting period, undone with `aws kms cancel-key-deletion`), or keep the
passphrase in your team's secret manager.

**Upgrading a 0.10 database:** upgrade every runner first (0.11 migrates the schema on first
open, and 0.10 then refuses it; SQLite keeps a copy of the old file at
`.oxid/oxid.db.pre-0.11`). Then, per workspace, `OXID_STATE_PASSPHRASE=... oxid state
encryption enable`, with `OXID_STATE_ENCRYPTION_KEY` still set on PostgreSQL so the outputs
0.10 encrypted with pgcrypto move to the new key; `status` then says the old key can be removed
from CI. Backups, snapshots, replicas and WAL archives taken before `enable` keep their plain
text: rotate the secrets themselves if those may leak.

**Limits.** Secrets shorter than 8 bytes, and secrets a provider transforms itself (hashes,
encodes, re-cases) before returning them, are not found in unmarked values; transforms in the
configuration (`upper(var.x)`) are, since their result is marked; `full` mode covers the rest.
Anyone holding the key (or the KMS permission) reads every secret of the workspaces it opens:
separate workspaces for teams that must not read each other's secrets. Code running as the same
user during a run (a provider, a provisioner) sees the plain values it is sent. Rolling back or
deleting rows is not detected. History values are bound to their resource's address, not to the
history row: one can be swapped with another of the same resource. Saved plan and errored files
carry the workspace's wrapped data key, so they open with the key provider alone; they are bound
to their workspace and kind (a plan, an errored file), not to the run, and the ones made before a
`rotate-key` or `rekey` open only with the old key. A plain plan file is refused for an encrypted
workspace. A plain-text attribute that happens to start with `oxenc:1:` makes a workspace that is
not encrypted refuse to open (`encryption_key_missing`). oxid's AES-GCM and PBKDF2 come from the
RustCrypto crates, which are not FIPS 140 validated; nonces are random (96 bits) per value.

### The state schema

What `oxid query` reads, table by table. `oxid query --schema` lists the tables and columns of your
state (`-f json` for `{table: [column, ...]}`); a query naming a column or table that does not exist
is answered with the real ones. On SQLite, `SELECT name FROM sqlite_master` lists the tables too.

| Table | One row per | Columns worth knowing |
|---|---|---|
| `workspaces` | workspace | `name`; `serial` goes up with every state change; `lineage`; from 0.11 `pin_commit`, `pin_tree`, `pin_advance` ([pinned workspaces](#branches-and-stale-configurations)) |
| `resources` | resource instance in state | `address`, `resource_type`, `module_path`, `status` (`created`, `tainted`); `attributes_json` (sensitive attributes read `(sensitive value)`); `version` (below); `skip_destroy` (`lifecycle { destroy = false }` when last applied); from 0.11 the revision that last wrote it, `config_commit`, `config_dirty`, `config_tree`, `config_worktree`, `config_hash`, `config_run_id` ([branches](#branches-and-stale-configurations); NULL before) |
| `resource_history` | change to a resource | `address`, `action` (`create`, `update`, `delete`, `replace`, `move`, `import`; from 0.10.0 `taint`, `untaint`, `refresh` and `replace-provider`, whose `attributes_json` is `{"from", "to"}`; a create with create-time provisioners also writes an `untaint` row when they succeed, as the object was saved tainted first), `attributes_json` after the change (stored masked), `captured_at`, `run_id`; `stored_masked` is 1 for rows recorded as masked when written (NULL: written by an earlier version, redacted when queried) |
| `runs` | `apply`, `destroy`, `sync`, `import` (`import tfstate`), `import resource`, `state rm` or `plan` (`plan -out`, or a refused plan), and from 0.10.0 `refresh`, `taint`, `untaint` and `state replace-provider`, including refused runs | `operation`, `status` (below), `started_at`, `completed_at`, `holder` (the process), `agent_id` (`OXID_AGENT_ID` when set), `error_code`, `error_message`; who and what started it: `invocation_id`, `initiator_kind`, `actor`, `actor_source`, `os_user`, `hostname`, `agent`, `agent_session`, `ci_system`, `ci_run_url`, `vcs_commit`, `reason`, `plan_sha256`, `trace_id`, `oxid_version`, `db_user` (PostgreSQL), `provenance_json`, `cloud_identities` ([run provenance](commands.md#run-provenance-who-and-what-ran-it); NULL in rows written before 0.9); from 0.11 the configuration revision it applied (`config_commit`, `config_dirty`, `config_tree`, `config_worktree`, `config_hash`) and `allow_stale` |
| `run_resources` | resource a run changed | `run_id`, `resource_address`, `action`, `status`, `error_message` |
| `resource_locks` | lock held | `resource_address`, `locked_by`, `locked_at`, `expires_at` |
| `pending_ops` | operation started but never saved (the crash journal) | `address`, `action`, `run_id`, `created_at` |
| `resource_outputs` | output | `output_name`, `output_value` (sensitive ones read `(sensitive value)`), `sensitive` |

**`resources.version`** is the row's version for optimistic concurrency, not a count of changes to
the resource. A new row (a create, the new object of a replacement, a move) starts at the
workspace's `serial + 1`, which goes up with every state change, and an in-place update adds 1, so
it never repeats for an address: three resources created together read 1, 2 and 3, and a resource
replaced twice can read 12.

**`runs.status`** is `running`, `succeeded`, `failed`, `crashed` (its process died; `completed_at`
stays empty, since when it stopped is unknown) or `refused` (an apply, destroy or `state rm` refused
before it changed anything, or an `import ADDRESS ID` refused before it saved, with `error_code`
`lock_held`, `state_busy`, `plan_stale`, `saved_plan_mismatch` or `pending_operations`, and from
0.11 `stale_config` or `pin_not_satisfied` (a plan too); a plan
or destroy refused for what oxid cannot run yet, `unsupported`). A failed
apply or destroy has `error_code` `apply_failed` (and, from 0.10.0, each failed instance's error
in `error_message`, masked), or `state_write_failed` when saving state failed
(as a failed `state rm` or `import ADDRESS ID` does). A `plan` row is written already
`succeeded`. Which agent changed what is one join:

```sql
SELECT h.captured_at, h.address, h.action, r.agent_id, r.status
FROM resource_history h JOIN runs r ON r.id = h.run_id
ORDER BY h.captured_at DESC;
```

### Retention and tamper evidence

The run provenance columns and the user-agent tag described here are new in 0.9.0.

Runs are kept forever. To keep less, delete old rows yourself; their history rows keep their
`run_id` and lose the actor it led to:

```sql
DELETE FROM runs WHERE started_at < '2026-01-01';   -- run with your own database tools
```

(`oxid query` is read-only.) A deleted run takes its `run_resources` rows with it. Deleting a
workspace deletes its runs too, and with them its audit trail.

Whoever can write `.oxid/oxid.db` can rewrite its rows, and oxid's PostgreSQL user owns its
schema, so whoever holds that login can too. The records that hold up are: PostgreSQL's `db_user`
with one database login per person or pipeline; an OpenTelemetry collector the runner does not
control; and the cloud's own audit log, joined to a run through the
[user-agent tag](commands.md#run-provenance-who-and-what-ran-it).
