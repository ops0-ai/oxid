# Encryption at rest

New in 0.11. Once a key is configured, oxid encrypts the secrets in its state on the client, on
SQLite and PostgreSQL. A copy of `.oxid/oxid.db`, a `pg_dump`, a replica or a backup made after
that holds ciphertext for them. The key never reaches the database server.

## Configure a key

Every runner names the same key and mode itself. The key table in the database is never trusted
to say which key or mode to use.

**A passphrase**, 16 characters or more. Keep it in your secret manager:

```bash
export OXID_STATE_PASSPHRASE="$(openssl rand -base64 32)"
oxid init && oxid apply
```

**AWS KMS or Google Cloud KMS**, with OpenTofu's own `encryption` block in the configuration:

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

- `gcp_kms` takes `kms_encryption_key` (`projects/../cryptoKeys/..`) and Google credentials:
  `access_token` (or `GOOGLE_OAUTH_ACCESS_TOKEN`), `credentials` (a service-account key or a
  gcloud user file), `impersonate_service_account`, or else Application Default Credentials.
- `pbkdf2` takes `passphrase`: a literal or a root variable (`var.NAME`).
- `openbao` takes `key_name` (a transit key), `address` (or `BAO_ADDR`), `token` (or
  `BAO_TOKEN`), `key_length` (16, 32 or 64) and `transit_engine_path` (default `/transit`).
  Each data key comes from the transit engine's `datakey` endpoint, as in OpenTofu.
  `BAO_CACERT`, `BAO_SKIP_VERIFY` and `BAO_NAMESPACE` are read, and a standby node's redirect
  is followed; `BAO_CAPATH`, `BAO_CLIENT_CERT`, `BAO_CLIENT_KEY` and `BAO_TLS_SERVER_NAME` are
  refused by name.
- `external` takes `command`, a program that speaks OpenTofu's external key provider protocol
  (version 1). It runs on every key unwrap that is not cached, with a one minute timeout, and
  gets the environment providers get: no `OXID_STATE_*`, `TF_ENCRYPTION`, database URLs or
  variables a key provider reads.
- An `aws_kms` alias and the key's ARN (or the alias ARN) name the same key: when the
  configured key and the one a workspace was encrypted with differ as text, oxid asks KMS
  (`DescribeKey`) whether they are one key, so that runner needs `kms:DescribeKey`.
- A key provider setting oxid does not use (an `aws_kms` `assume_role` or `endpoints` block, say)
  is refused by name. `init` of a new workspace checks the whole key setup before it imports,
  creates or downloads anything; a workspace that already holds plain state is warned about and
  stays plain, and a variable the key reads that has no value is left to the first state access.
- The block can also come from `TF_ENCRYPTION` (merged with the configuration's block, as
  OpenTofu merges them), or from `OXID_STATE_ENCRYPTION`, which wins over both. Without a block, or when its `state` target names no key Oxid uses (`unencrypted`, say), `OXID_STATE_PASSPHRASE` is used.
- Only the `state` target's key provider is used for oxid's own state.

**The mode**: `OXID_STATE_ENCRYPTION_MODE` is `sensitive` (the default) or `full`. Set the same
mode on every runner.

## What is protected

| Mode | Encrypted | Stays plain JSON |
|---|---|---|
| `sensitive` (default) | each attribute the provider schema or the configuration marks sensitive; **any other attribute, history value or output that contains one of the run's secrets** (8 bytes or longer: a sensitive variable copied into `terraform_data.output`, a connection string built from a password); provider private data; the crash journal's planned objects; sensitive outputs; saved plan files; errored-objects files | addresses, types, ids and every other attribute, so `oxid query` keeps working |
| `full` | all of the above, and every attribute and output value, ids included | addresses, types, module paths, run records |

What `plan`, `state show`, `output -json`, `show -json` and `state export` display does not
change: they decrypt with the key.

**Not protected:**

- Secrets shorter than 8 bytes, and secrets a provider transforms itself (hashes, encodes,
  re-cases) before returning them, are not found in unmarked values in `sensitive` mode.
  Transforms in the configuration (`upper(var.x)`) are found, since their result is marked.
  `full` mode covers the rest.
- Anyone holding the key (or the KMS permission) reads every secret of the workspaces it opens.
  Use separate workspaces for teams that must not read each other's secrets.
- Code running as the same user during a run (a provider, a provisioner) sees the plain values
  it is sent.
- Rolling back or deleting rows is not detected. Values are bound to their slot (workspace,
  row address, column, attribute), not to a row version: someone who can write the database can
  put back an older ciphertext of the same attribute. History values are bound to their
  resource's address, not to the history row: one can be swapped with another of the same
  resource.
- Someone who can write the database and may only **encrypt** with the KMS key (AWS `Encrypt`,
  OpenBao transit `encrypt` or `datakey`, an external key provider's encrypt side) can add a key
  row wrapping a data key they know and make it current: later writes are then sealed with it.
  Grant encrypt rights on the key as carefully as decrypt rights. Passphrase mode is not
  affected.
- Backups, snapshots, replicas and WAL archives taken before a workspace was encrypted keep
  their plain text.
- Run records (`runs`), lock rows and the attribution columns are not encrypted.

## How it works

- Each workspace has a random 256-bit data key. The key provider wraps it: PBKDF2-HMAC-SHA512
  with 600,000 rounds for a passphrase; KMS `Encrypt` and `Decrypt` with the encryption context
  `{"oxid_workspace": "<workspace id>", "oxid_kid": "<key id>"}` on AWS; `<workspace id>\n<key
  id>` as additional authenticated data on Cloud KMS.
- Values are sealed with AES-256-GCM, each bound to its workspace, row address, column and
  attribute, so a value copied to another row does not open. Nonces are random (96 bits) per
  value.
- The workspace id is `oxid query "SELECT id, name FROM workspaces"`. An AWS key policy can limit
  which role unwraps which workspace (`kms:EncryptionContext:oxid_workspace`), and every unwrap
  is in CloudTrail.
- oxid's AES-GCM and PBKDF2 come from the RustCrypto crates, which are not FIPS 140 validated.

## When a workspace is encrypted

- **New workspaces** (a new database, `workspace new`, or `init` importing into an empty one) are
  encrypted on first use once a key is configured. That includes Terraform state imported from
  an OpenTofu-encrypted file: its values are never written in plain text.
- **A workspace that already has state** is never rewritten implicitly. Every command warns once
  ("encryption is configured but not enabled") until you run `oxid state encryption enable`.
- **`state { enforced = true }`** in the block (or in `TF_ENCRYPTION`) refuses a write to a
  workspace that is not encrypted (`encryption_enforced`). An encrypted one is written normally.
- **The same key for every command.** The key in the `encryption` block also encrypts oxid's own
  state, so a key given for one `import tfstate` is needed by every later command on that
  workspace. A passphrase from `var.NAME` that a command cannot read is only a warning on a workspace that already has state, is not encrypted and is not `enforced`, when no `OXID_STATE_*` key or mode variable is set; in every other case it is an error.

## Fail closed

Nothing falls back to plain text, and nothing is written, when a key is wrong or missing:

| Code | When |
|---|---|
| `encryption_key_missing` | the workspace is encrypted and no configured key opens it (also when its key row was deleted while encrypted values remain) |
| `encryption_key_invalid` | the configured key is not the one it was encrypted with (a wrong passphrase) |
| `encryption_key_mismatch` | the database's key table names another KMS key or mode than this runner's, or has a second current key |
| `encryption_value_invalid` | a stored value was changed or copied to another row by hand; plain provider private data or a plain errored file in an encrypted workspace; in `full` mode, a plain value written over a ciphertext, also in history or a pending operation (0.11.2) |
| `encryption_enforced` | `enforced = true` and the workspace is not encrypted |

A plain plan file for an encrypted workspace is refused as `plan_file_invalid`. In `sensitive`
mode, a plain value written by hand over a ciphertext is not detected.

Known gap: deleting the key rows of a workspace and the encrypted values it holds (in its rows,
history, journal and outputs) makes it a plain workspace: oxid warns and stores new secrets in
plain text. Anyone who can write the database can remove any sign kept there, so set
`enforced = true` (in the block, or `TF_ENCRYPTION`) on every runner of an encrypted
workspace: its writes are then refused instead.

## Commands

Each acts on the selected workspace. In agent mode, `rotate-key`, `rekey` and `disable` are
refused (`human_only_command`).

| Command | Does |
|---|---|
| `oxid state encryption status [-json]` | Mode, key provider, key id, when it was created and last re-wrapped, rows not yet encrypted, and whether 0.10's `OXID_STATE_ENCRYPTION_KEY` is still needed |
| `oxid state encryption enable [-mode sensitive\|full] [-accept-plain] [-auto-approve]` | `-mode` must match `OXID_STATE_ENCRYPTION_MODE`. Encrypts a workspace that has state, in batches (a killed run resumes), then compacts the database (`VACUUM`; PostgreSQL `VACUUM FULL`, which locks the tables while it runs). Until the compaction is done, the plain copies stay in the SQLite file's free pages or in PostgreSQL's old row versions: an `enable` stopped before it (from 0.11.2) is reported by `status` and warned by every command, and running `enable` again finishes it. On PostgreSQL, a `VACUUM FULL` that failed (not the tables' owner) leaves them until autovacuum reuses the space: run `VACUUM FULL` on oxid's tables as their owner. Refused while a run holds a lock in the workspace. In mode full, a plain value in an encrypted workspace that no unfinished `enable` explains (written outside oxid: changed by hand, or a restored plain backup) stops it, and `rekey` too, with nothing changed; `-accept-plain` seals such values as they are, recorded in the key row (`plain_accepted_at`), and is refused in agent mode |
| `oxid state encryption rotate-key` | Re-wraps the data key with a new key. `OXID_STATE_OLD_PASSPHRASE` or `OXID_STATE_OLD_ENCRYPTION` names the current one. No value changes. Scheduled hygiene: whoever could unwrap the data key before may have kept it |
| `oxid state encryption rekey [-drop-unreadable] [-auto-approve]` | A new data key under a new key (it refuses the current one), every value encrypted again, the old data key deleted after the last row. For "someone with the key left" or a suspected leak. Resumes after a kill (until it finishes, the workspace opens with the new key only). A value no key opens (changed or copied by hand) stops it before it writes anything, naming the row, and the workspace still opens with the current key; `-drop-unreadable` drops each such value (null), lists its row, and finishes |
| `oxid state encryption disable [-auto-approve]` | Decrypts everything and deletes the key. Refused under `enforced = true` |
| `oxid state encryption disable -lost-key [-auto-approve]` | The key is gone for good: drops every value no key opens (null; sensitive outputs are removed), lists each address, and deletes the key row, or, with a new key configured, keeps the workspace encrypted under it. For a lost passphrase only: refused for a KMS key, while the configured key still opens the workspace, and in `full` mode. Asks for the workspace name typed back (unless `-auto-approve`). Dropped values stay null and a plan may show no change for them (a `random_password`, a `tls_private_key`): replace those resources with `oxid apply -replace=ADDRESS` |

Rotate a passphrase:

```bash
OXID_STATE_OLD_PASSPHRASE="$OLD" OXID_STATE_PASSPHRASE="$NEW" oxid state encryption rotate-key
```

**Without `-lost-key` there is no recovery from a lost passphrase.** Prefer KMS (deleting a KMS key
has a 7 to 30 day waiting period, undone with `aws kms cancel-key-deletion`), or keep the
passphrase in your team's secret manager.

## On PostgreSQL

- An encrypted workspace's sensitive outputs are sealed on the client like everything else: no
  pgcrypto, and no key sent to the server.
- A workspace that is not encrypted keeps 0.10's behaviour: sensitive outputs are encrypted with
  pgcrypto under `OXID_STATE_ENCRYPTION_KEY` (see [PostgreSQL](postgresql.md)).
- With [enforced writes](postgresql.md#enforced-writes-setup-roles-and-writer-logins), the
  encryption commands, and making a new workspace's key, are for administrators. A scoped writer
  reads and writes an encrypted workspace with the key.

## Saved plans and errored files

They carry the workspace's wrapped data key, so they open with the key provider alone. They are
bound to their workspace and kind (a plan, an errored file), not to the run. Ones made before a
`rotate-key` or `rekey` open only with the old key.

## Exporting

`oxid state export` writes the state back for Terraform or OpenTofu. When the configuration's
`encryption` block has a `state` target with aes_gcm and a `pbkdf2`, `aws_kms`, `gcp_kms`,
`openbao` or `external` key, the export is encrypted as OpenTofu writes it, and `tofu` reads it
with the same configuration. `-unencrypted` writes plain text. `tofu state push`
does not read an encrypted file; push with `oxid state export -unencrypted | tofu state push -`,
which writes no plain copy to disk.

## Encrypting an existing 0.10 database

1. Upgrade every runner to 0.11 first (0.11 migrates the schema on first open, and 0.10 then
   refuses the database).
2. Per workspace: `OXID_STATE_PASSPHRASE=... oxid state encryption enable`. On PostgreSQL keep
   `OXID_STATE_ENCRYPTION_KEY` set, so the outputs 0.10 encrypted with pgcrypto move to the new
   key. `status` then says when the old key can be removed from CI.
3. On SQLite, delete `.oxid/oxid.db.pre-0.11` once you no longer need to go back to 0.10: it is
   the copy from before the upgrade, in plain text.
4. Rotate the secrets themselves if backups taken before `enable` may leak.

## Reading OpenTofu-encrypted state

Importing state that OpenTofu encrypted is separate: `init`, `sync`, `import tfstate` and
`terraform_remote_state` decrypt `aes_gcm` with the `pbkdf2`, `aws_kms`, `gcp_kms`, `openbao` and
`external` key providers, reading each one's metadata as OpenTofu 1.11 stores it (see
[state and safety](state-and-safety.md#reading-opentofu-encrypted-state)). A key provider or
setting oxid does not support (`azure_vault`, pbkdf2 `chain`, aws_kms `assume_role`) is refused
by name, naming the way around it: pipe the state in decrypted by tofu, never writing it to disk,
with `tofu state pull | oxid import tfstate -`.

As in OpenTofu, state in plain text is refused where an encryption target applies (`state` for
`init`, `sync` and `import tfstate`; `remote_state_data_sources` for `terraform_remote_state`),
unless that target's method or one of its fallbacks is `unencrypted`, and always with
`enforced = true`. A configuration without that target reads plain state as it is.

To adopt plain state under such a block, migrate as in OpenTofu:

1. Declare `method "unencrypted" "migrate" {}` and add
   `fallback { method = method.unencrypted.migrate }` to the target, without `enforced = true`.
2. Run the import (`oxid init`, `oxid sync` or `oxid import tfstate`).
3. Remove the fallback, and set `enforced = true` if you want it. With `enforced`, run
   `oxid state encryption enable` if oxid's own state is not encrypted yet.

Alternatively, import before adding the block.
