# Security: what protects your state

One page for a security review: what oxid stores, who can read it, who can write it, and what to
show an auditor. Each section links to the details.

## Who can read secrets

- **With a key configured, secrets are encrypted before they reach the database**, on SQLite and
  PostgreSQL: sensitive attributes, any value that holds one of the run's secrets, provider
  private data, the crash journal, sensitive outputs, saved plan files and errored-objects files.
  The key stays on the machine that runs oxid, so a database dump, a backup or a database
  administrator sees ciphertext. Keys come from a passphrase, AWS KMS or GCP KMS, or OpenTofu's
  `encryption` block. See [Encryption at rest](encryption.md).
- **The read boundary is the key.** Anyone who holds the key (or can use the KMS key) reads every
  secret of the workspaces it encrypts. With AWS KMS and a key policy per workspace, each team's
  runners read only their own.
- **Ids and other attributes stay readable**, so `oxid query` works. `full` mode encrypts every
  value. `oxid query` never shows the key table.
- **Without a key**, state is stored as Terraform stores it: in plain text. Backups and copies
  taken before you turn encryption on keep their plain text, including the
  `.oxid/oxid.db.pre-0.11` copy made when a 0.10 database is upgraded.

## Who can write state

- **SQLite** is a file: whoever can write the file can write the state.
- **PostgreSQL with enforced writes** (`oxid state setup-roles`): writer logins have no direct
  `INSERT`, `UPDATE` or `DELETE` on oxid's tables. They write only through functions that check,
  in the database, that the write belongs to their own running run, under a lock their login holds,
  and inside the workspaces, modules and resource types they were granted. History is
  append-only for them. See [Enforced writes](postgresql.md#enforced-writes-setup-roles-and-writer-logins).
- **Not covered:** the schema owner, superusers and (PostgreSQL 15 and older) logins with
  `CREATEROLE` can still do anything; logins that share one scope trust each other; a shared
  login, or a pooler that uses one login, makes everyone one identity; and anything with cloud
  credentials can change infrastructure without touching state.

## Who did what

- Every run records who or what started it. On PostgreSQL, `runs.db_user` and
  `resource_history.db_user` come from the database login, set by the server. Agent and actor
  names (`OXID_AGENT_ID`, `USER`) are attribution, not authentication: they are what the client
  reports.
- Refused runs are recorded with their error code, so "who was blocked, and why" is a query.
- Which commit wrote each resource is recorded, and an apply from a branch that lacks a
  coworker's commit is refused instead of undoing their work. See
  [Safe concurrency](concurrency.md).

## Secrets outside the database

- Providers and provisioners do not receive oxid's own secrets: `OXID_STATE_*`,
  `TF_ENCRYPTION`, the database URLs, `OXID_*PASSWORD*` and the variables a key provider reads
  are removed from their environment. A `local-exec` that needs one names it in its own
  `environment`.
- `remote-exec` and `file` connect over SSH. A `connection` block's `password`, `private_key`
  and `bastion_` forms are masked in output, errors and logs as run secrets, even when not marked sensitive, and
  are never written to state or the journal. Without `host_key` the server's key is not
  checked (as in OpenTofu); pin it with `host_key` and `bastion_host_key`. The SSH agent is
  never forwarded to the server. See
  [state and safety](state-and-safety.md#provisioners-run-what-the-configuration-names).
- Logs, `TF_LOG` output and error messages mask sensitive values. Plans show what Terraform and
  OpenTofu show: a value the provider does not mark as sensitive appears in a plan diff. That
  includes the old value of an unmarked copy of a secret: after `terraform_data`'s `input` gets
  a sensitive variable, its `output` is stored unmarked, so changing the variable shows the old
  secret in `output`'s diff (`- p = "old" ... -> (known after apply)`), as OpenTofu 1.11.5 does.
  Rotating a secret through such a copy prints the old one in the plan: keep plans of such
  changes out of shared CI logs.
- `oxid migration verify` runs OpenTofu and oxid plans with refresh: data sources, provider reads
  and provider functions run with this environment's credentials, so run it with read-only cloud
  credentials and on a checkout you trust. It works in an owner-only temporary directory
  (`$TMPDIR/oxid-verify-<random>`, removed at the end unless `-keep`, and by a later verify after
  24 hours when a verify is killed; a `-keep` directory is never removed: delete it yourself)
  holding a copy of the
  configuration and the state; the reference gets oxid's environment without oxid's secrets
  (`OXID_STATE_*`, database URLs), without `TF_CLI_ARGS*`, `TF_DATA_DIR` and `TF_LOG*`, and with
  its backend replaced by a local one in that directory, so it never reads or writes the old
  backend. The downloaded reference is checked against a SHA-256 built into oxid; agent mode
  accepts only that download. Reports mask sensitive values.
- Saved plans (0.11.4) hold no plain hash of a variable value: values are committed with
  HMAC-SHA-256 under a key per workspace, derived from the data key with encryption on, or kept
  in `<database>.plan-keys/` (SQLite, owner-only) or the private table `plan_keys` (PostgreSQL).
  Whoever holds that key file, or a CI artifact of `.oxid/`, can make plan files this workspace
  accepts: keep it as private as the database. See [saved plans](commands.md#saved-plans).
- Modules are trusted code, as in OpenTofu: a module's `terraform_remote_state` can name its own
  endpoints (an `azurerm` `metadata_host`, an `s3` endpoint), and the credentials in the
  environment (`ARM_*`, AWS's) are sent there. Review modules before you use them.
- Releases are signed, with provenance and an SBOM: see [Verifying a release](verifying-a-release.md).

## Evidence for an auditor

```sql
-- PostgreSQL
-- Who applied to prod last week, from which login and commit
SELECT started_at, operation, status, db_user, agent_id, config_commit
FROM runs WHERE started_at > now() - interval '7 days' ORDER BY started_at;

-- Refused runs and why
SELECT started_at, db_user, error_code FROM runs WHERE status = 'refused';
```

`oxid state encryption status` shows whether a workspace is encrypted, its mode, key provider
and key, and whether any row is not yet encrypted. `oxid state writers` lists the writer logins
and their scopes, and the logins that bypass enforcement.
