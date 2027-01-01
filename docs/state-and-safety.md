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
| Stale plans | One lock covers the whole run, so other runs are refused (or wait, with `-lock-timeout`) while you review the plan. A saved plan is refused if the state changed since. | Other runs keep working while you review. At lock time, apply refuses if any resource it will change has a newer version than the plan saw, including after another run replaced it. A saved plan (`oxid apply tfplan`) is also refused if the configuration, a variable value, the lock file or the workspace changed since, or if an `aws`, `google` or `azurerm` provider is configured for another account, project, subscription, tenant or region than when it was made (each compared only when known at plan and at apply; a human overrides with `-allow-other-identity`, recorded in the run). A plain (unencrypted) plan file is not authenticated: its revision and identity checks bind only what the file claims, and whoever can edit it can change or remove them; set an [encryption key](encryption.md) to seal plan files. |
| Crashed runs | A lock left by a crashed run blocks the whole workspace until it is released (force-unlock, or the database session ending for the pg backend). Objects created just before a crash may never reach state. | A dead run's locks are taken back by the next command on the same host once the dead process has missed a lock renewal (up to about 3 minutes after it died), with a warning; elsewhere they expire after 10 minutes (a live run renews them). `oxid state unlock --run <id>` frees all of a run's locks, `oxid state unlock <address>` one. Every create, update and delete is journaled first, so after `kill -9` the next run lists what may exist but is not in state (or may have changed) and won't create it twice. A failed state write stops the run and saves what it could not write to `.oxid/errored-<run>.json` for `oxid state recover`. The first Ctrl-C starts nothing new and, as in Terraform, asks providers to stop the operations in progress, which usually cancels them; it saves what they report (a partial object a create returns is kept as `tainted`; a create cancelled with no object returned stays listed by `oxid state pending inspect`, as the provider may have made it anyway) and releases the locks. A second Ctrl-C exits at once. |
| Asking questions | `terraform show` and `jq`. | `oxid query` runs read-only SQL: SELECT and WITH only, inside a read-only transaction on PostgreSQL, where it can also run as its own reader role. Sensitive values read `(sensitive value)`. |
| Upgrades | State format versions inside the file. | Versioned, additive migrations. 0.4 databases upgrade in place; an older Oxid refuses a newer schema instead of damaging it. |
| History | Only what your backend keeps. | Every change adds a history row with the attributes after it, plus a workspace lineage and serial. |

### Branches and stale configurations

New in 0.11. Locks protect rows; they cannot stop a branch that never had a coworker's commit from
deleting or reverting that coworker's resource. Oxid records, on every resource it writes, the
git commit that wrote it, and refuses (`stale_config`) to update, replace or delete a resource
whose last writer's commit this configuration does not contain, or to re-create one a newer
configuration deleted. Creating new resources is never refused. The refusal names the writer,
when, the commit and run, and the narrowest fix (merge or rebase, `-target` your new resources,
fetch the full history, or, for a human, `-allow-stale-for=ADDRESS`). `oxid workspace pin`
makes a workspace accept only configurations that contain a given commit.

How it works, what it refuses, how to move forward and how to set up CI and Atlantis:
[safe concurrency](concurrency.md).

### Guardrails

Built for runs nobody is watching. When agents and pipelines apply changes, a wrong guess costs more than a stopped run. Each of these was checked against OpenTofu's behaviour.

- **Verified providers.** Every download is checked against the registry's SHA-256, the GPG-signed `SHA256SUMS` and `.terraform.lock.hcl`. Official `hashicorp/*` providers from registry.terraform.io must be signed with HashiCorp's release key, which is built into oxid (fingerprint `C874 011F 0AB4 0511 0D02 1055 3436 5D94 72D7 468F`), never a key the registry sends. Every other provider (partner, community, other registries) is checked against the signing keys its registry sends, as in Terraform and OpenTofu, so a compromised registry could serve a malicious one on first install; oxid prints a note when it installs one. Only the key's current signing subkey is accepted. The archive must be the one asked for (`terraform-provider-<type>_<version>_<os>_<arch>.zip` for this platform). Official providers cached by versions before the key was pinned are downloaded and verified again once, which needs network access. Cached providers are hashed again on every run, so a swapped binary is caught. Zip entries can't escape the cache, and a version string can't become a path.
- **No open provider port.** Oxid connects to each provider over its own Unix socket, as OpenTofu does. Earlier versions relayed through a localhost TCP port that any user on the machine could reach.
- **Fails closed.** Unknown functions, undeclared variables, unsupported blocks, unknown arguments, failed validation rules and wrong variable types stop the plan. `try()` and `can()` don't hide typos.
  ```
  Error: null_resource.a: Unsupported argument: An argument named "trigers" is not expected here.
  ```
- **Secrets tracked by reference.** A value is sensitive when it comes from a sensitive variable or attribute, through any function, local or loop. It's masked in plans, `oxid show`, `state show` and logs (saved plan files hold it in plain text, as Terraform's do, and are written 0600, unless [encryption at rest](encryption.md) is on, which encrypts them), and an output that exposes one must say `sensitive = true`. Marks follow the configuration and the provider's schema, as in OpenTofu: a value a provider computes from a sensitive input (`terraform_data.output`, a `random_pet.id` with a sensitive `prefix`) is not marked unless the schema calls that attribute sensitive, so it can show in plain text in `state show`, and an output of it needs no `sensitive = true`. `oxid query` and history still mask an attribute that shows a sensitive value of the same resource (`terraform_data.output` copying its sensitive `input`), but not the `id` (`random_pet.id`), a copy in another resource or a non-sensitive root output, or a copy changed on the way (see [`oxid query`](commands.md)). Encryption at rest seals strings holding a secret of 8 bytes or more: a copy of a shorter one is masked by `oxid query` but stored in plain text. Wrap it in `sensitive()` where you use it.
- **Removed means destroyed.** Resources dropped from config, or a lowered `count`, are planned as deletes and destroyed before anything they depend on is replaced. A resource with `lifecycle { destroy = false }` (kept in state with each instance) is only forgotten, there and on destroy. Adding or removing `count` moves the resource instead of recreating it.
- **A crash is an error, not a hang.** If a provider dies mid-apply, the run fails within seconds and keeps what finished. Integers past 64 bits reach providers exactly, as in OpenTofu.

### When a run fails or dies

What is atomic: each resource's row, its history row and its journal entry are written together. What is not: a whole run, and a replacement that destroys before it creates. Nothing rolls back, as in Terraform, but nothing is created twice, and the next command tells you what may exist.

- **A provider error** fails that resource; what finished is kept, and resources that depend on the failed one are skipped. Run `oxid plan` again.
- **Ctrl-C (or SIGTERM, or SIGHUP from a closed terminal or SSH session)** starts nothing new and asks providers to stop the operations in progress. What they report is saved: a partial object a create returns is kept as tainted, and a create cancelled with no object returned stays an unfinished operation: `oxid state pending inspect` lists it, and plans warn about it and, like `apply`, refuse to create it again (`quarantined`) until it is resolved, once: `oxid import resource <address> <id>` if the object exists, else `oxid state pending reconcile <address> -absent`. A create the provider fails with an ordinary error after the Ctrl-C (it cannot tell the two apart) is kept the same way and resolved the same way. The command exits 130, releases its locks (or says so, with the unlock command, if it could not) and records the run with error code `interrupted`. A second Ctrl-C stops at once, which can leave resources that exist but are not in state; the run is still recorded as interrupted, and its last state calls wait at most a few seconds (a third Ctrl-C exits at once). While a command waits for a lock (`-lock-timeout`), an interrupt stops the wait at once: exit 130, nothing locked, no run recorded. Started with SIGHUP ignored (`nohup oxid apply &`), oxid leaves it ignored, so logging out does not interrupt the run.
- **Lost locks** (the state could not be reached to renew them, or the machine slept past the 10 minute lease) stop the run as a first Ctrl-C does, providers asked to stop included, since another run may take the locks. The command fails; run `oxid state pending inspect` to see what needs reconciling (a plan refuses a change at a quarantined address), then `oxid plan`.
- **A failed state write** (the database went away) keeps the objects the provider returned in `.oxid/errored-<run_id>.json`, written as soon as a write fails and again when the run ends, each time replaced whole (if the working directory cannot be written, an owner-only `oxid-errored-<run_id>.json` in the temp directory, which the error names; the objects are never printed in plain text). `oxid state recover .oxid/errored-<run_id>.json` saves them. Once PostgreSQL is unreachable, the remaining writes fail at once (a pool connection is waited for 30 s, `OXID_PG_ACQUIRE_TIMEOUT_SECS` to change it, and a write that gets no answer for 5.5 minutes is treated as of unknown outcome), so the run stops quickly.
- **A killed process** (`kill -9`, a lost machine) leaves its operations in the journal, and its `local-exec` command is killed with it. Plans warn about every unfinished operation that no live lock covers: not about those of a run still going (an apply in progress), nor, after `kill -9`, until its locks are released (below); `oxid state pending inspect` lists them all. Applies and destroys refuse any change at an address whose operation belongs to a run that may still be going: one still marked `running`, or one marked `crashed` with error code `lease_expired` (its locks expired without its process being seen to die, on another host or a machine asleep: the next command that takes a lock marks it so, and its process may still be running, with a provider call in flight). The refusal names the run; once its process is known to be gone, run `oxid state unlock --run <id>`, then `oxid state pending reconcile <address>`. From 0.11.4 an operation of any other crashed run (its process seen to die, or unlocked) **quarantines** its address: a plan, apply, destroy or refresh that would change it in any way (create, update, delete, replace, move, import, or destroy a deposed object there) is refused (`quarantined`) until `oxid state pending reconcile <address>` records what is true ([below](#unfinished-operations-inspect-and-reconcile)). A plan on a database it may only read cannot mark a dead run crashed, so until a writer does it only warns about that run's operations. In 0.11.3 only creates were refused there, and updates and deletes went ahead. A dead run's locks are released by the next command on the same host once the dead process has missed a lock renewal (up to about 3 minutes after it died), or expire 10 minutes after their last renewal elsewhere, and the run is marked `crashed`. A dead run that held no locks is marked `crashed` by the next command on the same host only once the run is 10 minutes old.

Run times (`started_at`, `completed_at`) come from PostgreSQL's clock on PostgreSQL (from
0.11.2, for every login), and from each runner's own clock on SQLite: runners that share one
SQLite file must keep their clocks in sync, since the stale-branch guard compares those times
with commit times.

### Provisioners run what the configuration names

From 0.10.0, oxid runs `local-exec` provisioners. Applying a configuration runs the programs its
provisioners name, as the user running oxid, as `external` data sources and the provider
binaries a configuration names already do. **Only apply configurations you trust.** Review a
configuration from an untrusted source, or one an agent wrote, before it is applied.

- **Agents run them too.** `local-exec` runs whoever starts oxid, an AI agent included:
  an agent that can write a configuration and apply it can run any program through it. Give
  agent setups their own review step (plan to a file, a human reads `oxid show`, then `oxid apply`
  of that file).
- **The environment is oxid's, without oxid's secrets.** A provisioner inherits oxid's
  environment, with the changes providers get (no OpenTelemetry collector headers;
  `TF_APPEND_USER_AGENT` tagged), plus its own `environment`. From 0.11, neither providers nor
  provisioners receive oxid's own secrets: every `OXID_STATE_*` variable (passphrases, the
  encryption block, 0.10's `OXID_STATE_ENCRYPTION_KEY`), `TF_ENCRYPTION`, `OXID_DATABASE_URL`,
  `OXID_QUERY_DATABASE_URL` and every `OXID_*PASSWORD*`. From 0.11.2 neither do the state
  backends' own credentials (`PG_CONN_STR`, `TF_HTTP_PASSWORD`, `TF_HTTP_USERNAME`,
  `ARM_ACCESS_KEY`, `ARM_SAS_TOKEN`, `GOOGLE_BACKEND_CREDENTIALS`), nor `BAO_TOKEN` when an
  `openbao` key provider is configured; the Azure CLI oxid runs gets the same environment.
  What providers share with the backends cannot be removed (`AWS_*`, `ARM_CLIENT_SECRET`,
  `GOOGLE_CREDENTIALS`, `TF_TOKEN_*`). `PG*` variables and your cloud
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
- **`remote-exec` and `file` over SSH** (from 0.11.1). They connect as their `connection` block
  says: the resource's block, with the provisioner's own arguments taking precedence one by one,
  as in OpenTofu. Password, private key, certificate and SSH agent logins work, through one
  bastion host. Without `host_key`, the server's key is accepted unchecked, as OpenTofu does,
  and from 0.11.2 oxid prints a warning naming the host (none when `host_key` or
  `bastion_host_key` is set): set `host_key` (and `bastion_host_key` for a bastion with another key; without it the
  bastion is checked against `host_key`, as in OpenTofu) to the server's public key
  (`ssh-ed25519 AAAA...`) to refuse any other server. A host key that does not match is retried
  until `timeout`, then fails ("knownhosts: key mismatch"), and nothing runs on the server.
  Scripts are uploaded to `/tmp/terraform_*.sh` and made `0700` (OpenTofu uses `0777`), so
  another user on the server cannot rewrite one before it runs.
  Output is printed as `<address> (remote-exec): ...` with the same masking and suppression as
  `local-exec`. `password`, `private_key` and their `bastion_` forms are run secrets, marked
  sensitive or not: masked in output, errors and logs as any secret of the run is (a value of
  under four characters is masked only where it shows quoted). A `connection` block is evaluated
  at apply only: its values are not written to state, history or the journal (a value written
  literally in a `.tf` file is still in that file). The SSH agent is never forwarded to the
  server. `script_path` is passed as one quoted argument, so it cannot add commands
  (for `target_platform = "windows"`, one holding a character `cmd.exe` treats specially is
  refused). Ctrl-C
  closes the connection; a command already running on the server is not stopped.
- **WinRM is not supported**: a plan that would run a provisioner whose `connection` has
  `type = "winrm"` is refused before any change (code `unsupported`); a `type` that is not the
  literal `"winrm"` (a variable) fails that provisioner when it is applied. Connecting through an HTTP proxy (`proxy_host`) is refused at apply.

### Ephemeral values

From 0.10.0, `ephemeral = true` variables (and child module outputs) carry values that are used
during a run and never stored: not in state, history, the outputs table, the journal, plan files,
plan JSON, `show -json`, the errored-objects file, `--log-file`, `TF_LOG_PATH`, OpenTelemetry or
`runs.error_message`. They can reach write-only attributes (`password_wo`), provider
configuration and `local-exec`; anywhere they would be stored the plan fails with OpenTofu's
error. A saved plan keeps only their names, so `apply tfplan` needs them set again.

Two checks keep them out. Every value carries an ephemeral mark through every expression, and the
sinks refuse a marked value before anything is sent to a provider. Behind that, what oxid writes
before a provider call (a plan file, plan JSON, a planned object, the configuration sent) is
scanned for the values given to root ephemeral variables (`-var`, `-var-file`, `TF_VAR_*`; 8
bytes or longer, as shown or JSON-escaped), and a match is refused, naming the attribute.
**The limits:** the scan knows only those values, not declared defaults or values derived from
them (`upper(var.secret)`), which their marks alone keep out; ephemeral resources' results are
kept out by their marks alone (as in OpenTofu; an account id they return may well be part of
every ARN in state); and what a provider returns after making or changing an object is saved
as it is, since refusing it then would leave the object out of state. An errored-objects file
never holds a scanned value: it is replaced by `(ephemeral value removed)`.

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

- Method `aes_gcm` (with `aad`) with key provider `pbkdf2` (sha256 or sha512, any key length
  AES accepts), `aws_kms`, `gcp_kms`, `openbao` or `external`, plus `unencrypted` and `fallback`
  blocks for migrations, tried in OpenTofu's order. Other key providers (`azure_vault`), pbkdf2
  `chain` and settings oxid does not use (aws_kms `assume_role`, `endpoints`) are refused by
  name; pipe the state in decrypted by tofu, never writing it to disk:
  `tofu state pull | oxid import tfstate -`.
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

The same `encryption` block (its `state` target's key) also encrypts oxid's own state: see
[encryption at rest](encryption.md). `oxid state export` writes the state back encrypted as the
block's `state` target says (aes_gcm with any of the key providers above, which `tofu` reads
with the same configuration); `-unencrypted` writes plain text.

### Encryption at rest

New in 0.11. With `OXID_STATE_PASSPHRASE`, or OpenTofu's `encryption` block with a `pbkdf2`,
`aws_kms`, `gcp_kms`, `openbao` or `external` key provider, oxid encrypts the secrets in its state on the client, on
SQLite and PostgreSQL, and fails closed when the key is missing or wrong. What it protects, the
commands (`oxid state encryption status|enable|rotate-key|rekey|disable`) and the limits:
[encryption at rest](encryption.md).

### Unfinished operations: inspect and reconcile

New in 0.11.4. When a run dies between starting a provider call and saving its outcome, oxid
does not know whether the object exists or what it holds. `oxid plan` warns about each such
operation, and every change at its address is refused until a person reconciles it. oxid never
unlocks or resolves one by itself.

```bash
oxid state pending inspect                 # every unfinished operation of the workspace (reads only)
oxid state pending inspect aws_instance.web
```

```text
Unfinished provider operations in workspace "default":
  - aws_instance.web (create, run 0b7e... crashed, started 2026-12-30T10:02:11Z) [unknown]: outcome unknown, changes there are refused: its id never came back: if it exists, `oxid import resource aws_instance.web <id>`; if not, `oxid state pending reconcile aws_instance.web -absent`
```

Each operation is one of:

| State | Means | Next step |
|---|---|---|
| `in_flight` | its run still renews a lock | wait for it |
| `unknown`, quarantined | its run is gone | `oxid state pending reconcile <address>`; for a create or replace-create (no id to read it by): `oxid state recover FILE` first when its run left an errored file, else `oxid import resource <address> <id>` if it exists, or `oxid state pending reconcile <address> -absent` |
| `unknown`, not quarantined | its run holds no live lock, but its process may be asleep or on another machine (`running`, or `crashed` with `lease_expired`) | once its process is known to be gone, `oxid state unlock --run <id>`, then reconcile |
| `deposed` | an old object of a replacement | none: the next apply destroys it |

`inspect` also lists the workspace's locks and errored files not yet recovered (`oxid state
recover FILE`), and on SQLite runs `PRAGMA integrity_check`. It exits 2 when any operation is
`unknown`, else 0. Agent mode allows it. `-json`:

```json
{"format_version": "1", "workspace": "default",
 "operations": [{"address": "aws_instance.web", "action": "create", "run_id": "0b7e...",
   "run_status": "crashed", "started_at": "...", "state": "unknown",
   "planned_id": null, "quarantined": true}],
 "locks": [], "errored_files": [], "integrity": []}
```

`oxid state pending reconcile ADDRESS` takes the address's lock, reads the object back from the
provider (read-only) when the operation has an id, and shows the stored row, the journaled plan
and the provider's read side by side, with sensitive values masked. Without a flag it only shows
(exit 2). Then a person chooses:

| Flag | Records | Allowed when |
|---|---|---|
| `-accept-read` | the provider's read becomes the row | the read found the object (the only choice when several operations are left at the address) |
| `-keep-state` | the stored row stays as it is | a row exists |
| `-absent` | the object does not exist: the row, if any, is removed | the read found nothing, and no errored file of that run exists |

The choice and the cleared journal row are committed in one transaction, and the run is
recorded as `state pending reconcile`. A create whose id never came back cannot be read:
reconcile says so, and names `oxid import resource <address> <id>` for an object that exists
(an `import` block is refused while the address is quarantined) and `-absent` for one that does
not. `-absent` then warns that oxid could not check: if the provider made the object, nothing
tracks it.

Reconcile is refused (`pending_operations`) while the operation's run may still be going, and in
agent mode (`approval_required`). A mirror refuses it: `oxid sync` resolves a mirror's journal.
`oxid state pending clear <address>` still forgets an operation without reading anything, for a
person who resolved it by hand.

### The state schema

What `oxid query` reads, table by table. `oxid query --schema` lists the tables and columns of your
state (`-f json` for `{table: [column, ...]}`); a query naming a column or table that does not exist
is answered with the real ones. On SQLite, `SELECT name FROM sqlite_master` lists the tables too.

| Table | One row per | Columns worth knowing |
|---|---|---|
| `workspaces` | workspace | `name`; `serial` goes up with every state change; `lineage`; from 0.11 `pin_commit`, `pin_tree`, `pin_advance` ([pinned workspaces](concurrency.md#pinned-workspaces)) |
| `resources` | resource instance in state | `address`, `resource_type`, `module_path`, `status` (`created`, `tainted`); `attributes_json` (sensitive attributes read `(sensitive value)`); `version` (below); `skip_destroy` (`lifecycle { destroy = false }` when last applied); from 0.11 the revision that last wrote it, `config_commit`, `config_dirty`, `config_tree`, `config_worktree`, `config_hash`, `config_run_id` ([safe concurrency](concurrency.md#what-oxid-records); NULL before) |
| `resource_history` | change to a resource | `address`, `action` (`create`, `update`, `delete`, `replace`, `move`, `import`; from 0.10.0 `taint`, `untaint`, `refresh` and `replace-provider`, whose `attributes_json` is `{"from", "to"}`; a create with create-time provisioners also writes an `untaint` row when they succeed, as the object was saved tainted first), `attributes_json` after the change (stored masked), `captured_at`, `run_id`; `stored_masked` is 1 for rows recorded as masked when written (NULL: written by an earlier version, redacted when queried) |
| `runs` | `apply`, `destroy`, `sync`, `import` (`import tfstate`), `import resource`, `state rm` or `plan` (`plan -out`, or a refused plan), from 0.10.0 `refresh`, `taint`, `untaint` and `state replace-provider`, and from 0.11 `state mv`, `state recover`, `state pending clear`, `state export`, `workspace pin` and `workspace unpin`, and from 0.11.3 `import -force` and `adopt-lineage`, and from 0.11.4 `state pending reconcile` and `plan` runs for each `oxid migration` step and `state encryption enable`, `rotate-key` and `rekey` (an import that makes a [mirror](migrating.md#2-import-the-state-with-oxid-init) records `sync`), including refused runs | `operation`, `status` (below), `started_at`, `completed_at`, `holder` (the process), `agent_id` (`OXID_AGENT_ID` when set), `error_code`, `error_message`; who and what started it: `invocation_id`, `initiator_kind`, `actor`, `actor_source`, `os_user`, `hostname`, `agent`, `agent_session`, `ci_system`, `ci_run_url`, `vcs_commit`, `reason`, `plan_sha256`, `trace_id`, `oxid_version`, `db_user` (PostgreSQL), `provenance_json`, `cloud_identities` ([run provenance](commands.md#run-provenance-who-and-what-ran-it); NULL in rows written before 0.9); from 0.11 the configuration revision it applied (`config_commit`, `config_dirty`, `config_tree`, `config_worktree`, `config_hash`) and `allow_stale` |
| `run_resources` | resource a run changed | `run_id`, `resource_address`, `action`, `status`, `error_message` |
| `resource_locks` | lock held | `resource_address`, `locked_by`, `locked_at`, `expires_at` |
| `pending_ops` | operation started but never saved (the crash journal) | `address`, `action`, `run_id`, `created_at` |
| `migration_records` | workspace migration (0.11.4; `oxid migration`) | `workspace_id`, `state`, `active`, `attestation_json`, `verify_json`, `last_event_at`, `state_changed_at`; on SQLite only (PostgreSQL has no query view of it in 0.11.4) |
| `resource_outputs` | output | `output_name`, `output_value` (sensitive ones read `(sensitive value)`), `sensitive` |

**`resources.version`** is the row's version for optimistic concurrency, not a count of changes to
the resource. A new row (a create, the new object of a replacement, a move) starts at the
workspace's `serial + 1`, which goes up with every state change, and an in-place update adds 1, so
it never repeats for an address: three resources created together read 1, 2 and 3, and a resource
replaced twice can read 12.

**`runs.status`** is `running`, `succeeded`, `failed`, `crashed` (its process died, seen on its
host or, from 0.11.2, when the next lock acquisition reclaims its expired locks; `completed_at`
stays empty, since when it stopped is unknown; a crashed or finished run is not finished again)
or `refused` (an apply, destroy or `state rm` refused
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
`run_id` and lose the actor it led to. Keep the runs that last wrote or deleted a resource: the
[stale-config guard](concurrency.md) reads them (without them, it warns and checks less):

```sql
-- run with your own database tools
DELETE FROM runs WHERE started_at < '2026-01-01'
  AND id NOT IN (SELECT config_run_id FROM resources WHERE config_run_id IS NOT NULL)
  AND id NOT IN (SELECT run_id FROM resource_history WHERE action = 'delete' AND run_id IS NOT NULL);
```

(`oxid query` is read-only.) A deleted run takes its `run_resources` rows with it. Deleting a
workspace deletes its runs too, and with them its audit trail.

Whoever can write `.oxid/oxid.db` can rewrite its rows, and oxid's PostgreSQL user owns its
schema, so whoever holds that login can too. The records that hold up are: PostgreSQL's `db_user`
with one database login per person or pipeline; an OpenTelemetry collector the runner does not
control; and the cloud's own audit log, joined to a run through the
[user-agent tag](commands.md#run-provenance-who-and-what-ran-it).

### Backup, restore and recovery

#### Backups

**What to back up.** The state (`.oxid/oxid.db`, or the PostgreSQL schema named by
`OXID_DATABASE_SCHEMA`) and, if [encryption at rest](encryption.md) is on, the key with it: the
passphrase (`OXID_STATE_PASSPHRASE` or the `pbkdf2` one), or access to the same KMS, OpenBao or
external key, plus the `encryption` block that names it. A backup restored without its key cannot
be read: oxid fails closed. A backup taken before `oxid state encryption enable` holds the secrets
in plain text. On SQLite without encryption, also the plan keys next to the database
(`.oxid/oxid.db.plan-keys/`, 0.11.4): restored without them, earlier saved plans are refused as
stale, and you plan again.

**SQLite.** oxid keeps the database in WAL mode, so recent writes can sit in `oxid.db-wal` and a
plain `cp` of `oxid.db` can miss them. Take a consistent copy with SQLite itself, while no run
holds locks (`oxid query "SELECT * FROM resource_locks"` returns nothing):

```bash
sqlite3 .oxid/oxid.db "VACUUM INTO '/backups/oxid-$(date +%Y%m%d%H%M).db'"
```

(`.backup` in the `sqlite3` shell, or the SQLite backup API, works too.) The copy is a whole
database oxid opens as it is.

**PostgreSQL.** Dump oxid's schema and its query views, with the database's own tools (a
`pg_dump` of the server's major version), as a login that can read them:

```bash
s="${OXID_DATABASE_SCHEMA:-public}"
pg_dump --format=custom --schema="$s" --schema="${s}_redacted" --file=oxid-state.dump "$OXID_DATABASE_URL"
```

Leave out `--schema="${s}_redacted"` when `oxid state setup-query-role` never ran (there are no
views). CI restores this dump into a schema that oxid wrote since and plans no changes
(`tests/backup_restore_test.rs`).

A dump is consistent on its own (one snapshot), runs alongside applies, and includes oxid's
write functions and its key table. Three things it leaves out or ties down:

- **The schema name.** oxid's write functions name their schema inside their bodies: restore
  into a schema of the same name (`OXID_DATABASE_SCHEMA` unchanged).
- **Roles.** Roles live outside the schema. Create them on the new server before restoring (the
  dump's owners and grants name them), or restore with `pg_restore --no-owner --no-privileges`
  and then run `oxid state setup-roles` as the database owner.
- **The query views and `pgcrypto`.** `--schema` dumps only the schemas named: without
  `<schema>_redacted` the query views are not in it, and the `pgcrypto` extension (in `public` by
  default) never is. After restoring, run `oxid state setup-query-role` to make missing views
  again, and `CREATE EXTENSION IF NOT EXISTS pgcrypto` if the server lacks it.

**What restoring an older copy means.** State goes back to the moment of the backup, and the
cloud does not:

- serials and row versions go back: discard every saved plan made after the backup, and do not
  apply one;
- runs, history, journal entries (`pending_ops`) and locks recorded after it are gone, so the
  crash journal no longer warns about operations that were in flight;
- objects created after it exist but are not in state (the next apply would create them again),
  and objects destroyed after it are in state but gone (the next plan's refresh finds them
  missing and, if the configuration still has them, plans to create them).

**Restore procedure.**

1. Stop every runner of the workspace (CI jobs, schedules, agents), so nothing writes while you
   restore.
2. Restore the copy: replace `.oxid/oxid.db` (and remove `oxid.db-wal` and `oxid.db-shm` next to
   it), or restore the dump: `pg_restore --clean --if-exists --no-owner
   --dbname="$OXID_DATABASE_URL" oxid-state.dump` (into the same schema name; add
   `--no-privileges` on a server without the dump's roles, then run `oxid state setup-roles`).
3. Run `oxid plan`. Objects created since the backup show as to be created; objects destroyed
   since then are found missing on refresh.
4. For each object that exists but shows as to be created, `oxid import <address> <id>`, until
   `oxid plan` shows only the changes you expect.
5. Discard saved plans made after the backup was taken, then start the runners again.

**A damaged SQLite file.** From 0.11.4, the first read-write open after a run that ended
uncleanly (crashed, or `running` with no live lock) runs `PRAGMA integrity_check`, once per such
run (the checked run ids are kept in `.oxid/oxid.db.integrity-checked`), so that open is slower
once. Any answer but `ok`, and a "file is not a database" or "malformed" error from any command,
is refused with `state_corrupt`: restore the latest `VACUUM INTO` copy as above. Do not restore
`oxid.db.pre-0.11` unless nothing newer exists: it is older than 0.11 and lacks every later
change, so plans would create objects that exist. `oxid state pending inspect` runs the check on
demand.

**Incident checklist.** When a run failed, died or was cut off:

1. Find the run: `oxid query "SELECT id, operation, status, error_code, holder, started_at FROM runs ORDER BY started_at DESC LIMIT 10"`.
   A run still `running` whose process is gone keeps its locks until they expire (10 minutes
   after the last renewal) or are released.
2. Once its process is known to be gone, release its locks: `oxid state unlock --run <id>`.
3. If it wrote `.oxid/errored-<run_id>.json` (a failed state write), save those objects:
   `oxid state recover .oxid/errored-<run_id>.json`.
4. Run `oxid state pending inspect`. It lists the operations the run left unfinished (the
   journal). For each address, `oxid state pending reconcile <address>` reads the object back;
   then record what is true with `-accept-read`, `-keep-state` or `-absent`
   ([above](#unfinished-operations-inspect-and-reconcile)).
5. Run `oxid plan` again and apply once it shows what you expect.

### Limits and sizing

What to plan for. The numbers below were measured with the 0.11.1 release binary on macOS arm64,
with `terraform_data` resources and SQLite state; real providers and larger attributes need more.

- **Memory.** About 35 KB per resource instance, held for the whole run: 10,000 instances took
  about 400 MB on apply and 375 MB on a no-change plan, 50,000 about 1.7 GB on apply.
  `oxid show -json` of a saved plan of 10,000 instances took about 490 MB and wrote 24 MB of
  JSON; the plan file was 10 MB. Size CI runners for the largest workspace.
- **Database growth.** Every change adds a `resource_history` row and every command a `runs`
  row, and neither is pruned: 10,000 instances made a 23 MB database, 33 MB after destroying
  them all; 50,000 made 128 MB. Old runs can be deleted as [Retention](#retention-and-tamper-evidence)
  shows; history is kept, so plan disk for it.
- **SQLite on a local disk.** SQLite state must be on a local filesystem. WAL mode needs shared
  memory between processes, which network filesystems do not give reliably, and a hung network
  mount blocks the run with it. Share state between machines with [PostgreSQL](postgresql.md).
- **PostgreSQL connections.** Each oxid process opens up to `OXID_PG_POOL_MAX` connections
  (default 10), plus one for `oxid query` with `OXID_QUERY_DATABASE_URL`. Keep runners times
  that below `max_connections`; 8 concurrent applies were measured using 24.
  [Connections, poolers and migrations](postgresql.md#connections-poolers-and-migrations) has the
  settings.
- **Telemetry spans.** With OpenTelemetry on, spans are queued for export, 2048 at most by default
  (`OTEL_BSP_MAX_QUEUE_SIZE`); a run with more resource instances than the exporter drains in time
  can drop spans, and a warning at exit counts them. See [OpenTelemetry](commands.md#opentelemetry).
- **Provider calls.** An ApplyResourceChange waits for the resource's `timeouts` plus 10 minutes,
  or 24 hours without one; other provider calls wait 20 minutes
  ([`OXID_PROVIDER_RPC_TIMEOUT`](commands.md#oxid_provider_rpc_timeout)).
- **Locks.** A run's locks last 10 minutes and are renewed every 2.5 minutes; a run that cannot
  reach its state for 7.5 minutes (or a machine that sleeps longer) loses them and stops. Locks
  of a process that died on another host are taken over 10 minutes after their last renewal.
  On PostgreSQL, a pool connection is waited for 30 seconds (`OXID_PG_ACQUIRE_TIMEOUT_SECS`).
