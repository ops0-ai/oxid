# Migrating to oxid, and upgrading

How to bring an existing Terraform or OpenTofu project to oxid, run both side by side for a
while, hand the state back, and upgrade oxid itself from 0.10 to 0.11.

## Where your state goes

`oxid init` copies the Terraform state into oxid's state database and never writes the Terraform
backend (S3, GCS and the others) again. That database is `.oxid/oxid.db` in the working directory,
unless `OXID_DATABASE_URL` names a PostgreSQL database (any value, even an empty one, selects
PostgreSQL). For a team or CI, set `OXID_DATABASE_URL` (and `OXID_DATABASE_SCHEMA`) **before the
first `oxid init`**, so every runner sees the same state; on PostgreSQL, sensitive outputs need a
key ([PostgreSQL](postgresql.md), [encryption at rest](encryption.md)). Add `.oxid/` to
`.gitignore`: it holds the state.

## 1. Check the configuration

Copy the project, and in the copy run `oxid init`, then `oxid plan` (with `OXID_DATABASE_URL`
unset, so the copy's state stays in its own `.oxid/oxid.db`). `oxid plan` needs `init` first, and
`oxid validate` does too for a configuration with registry or git modules. oxid stops with an
error naming anything it does not run yet, before it changes anything. See
[compatibility](compatibility.md#not-supported-yet). `remote-exec`, `file` and `ephemeral`
resources are refused only when a plan would run them. `oxid plan` never writes resource state.
Delete the copy afterwards: its `.oxid/oxid.db` holds the state's secrets in plain text.

## 2. Import the state with `oxid init`

`oxid init` installs providers and modules and imports the configuration's Terraform state into
oxid's state database. It reads the state; it never writes or locks the Terraform backend.

| Where the state is | What oxid reads |
|---|---|
| no backend, or `backend "local"` | `terraform.tfstate` (or `path`) for `default`, and `terraform.tfstate.d/<workspace>/terraform.tfstate` (or `workspace_dir`) for the others |
| `backend "s3"` | `bucket`, `key`, `region`, `profile`, `endpoint`, `workspace_key_prefix`, with the AWS credential chain; `role_arn` or `assume_role { role_arn, external_id, session_name, duration, policy, tags }` through STS; `assume_role_with_web_identity` with `web_identity_token_file` |
| `backend "gcs"` | `bucket` and `prefix`, with `credentials`, `access_token`, `impersonate_service_account` or Application Default Credentials (and their environment variables) |
| `backend "azurerm"` | `storage_account_name`, `container_name`, `key`, `environment` or `metadata_host`, with `access_key` or `sas_token` (or `ARM_ACCESS_KEY`, `ARM_SAS_TOKEN`); otherwise an Azure AD credential (client secret, `use_oidc`, `use_msi`, `use_aks_workload_identity`, or the Azure CLI), used for the blob with `use_azuread_auth = true` or, as OpenTofu, to list the account key with `resource_group_name` and `subscription_id`. Reads take no blob lease. A client certificate is refused |
| `backend "http"` | `address`, with `username` and `password` (or `TF_HTTP_ADDRESS`, `TF_HTTP_USERNAME`, `TF_HTTP_PASSWORD`). A password sent over `http://` to another machine is warned about |
| `backend "pg"` | `conn_str` and `schema_name` (or `PG_CONN_STR`, `PG_SCHEMA_NAME`). From 0.11.2, without an `sslmode` (in `conn_str` or `PGSSLMODE`), a server on another machine must present a certificate for its host name signed by a public CA (the Mozilla roots, not the system's; `verify-full`); a local one keeps `require`. Behaviour change: Amazon RDS, Cloud SQL and self-signed servers fail to connect until you add `sslrootcert=<CA bundle file>` to `conn_str` (RDS's `global-bundle.pem`, Cloud SQL's server CA), or go back to 0.11.1's unchecked TLS with `sslmode=require` |
| `cloud` block, or `backend "remote"` (HCP Terraform, Terraform Enterprise) | the workspace's current state version, read only (below) |

```bash
oxid init
oxid plan          # expect: No changes.
```

- `-backend-config=FILE` and `-backend-config=key=value` work as in `tofu init`: they are merged into the backend's settings, and used only to read the Terraform state. Only `init` takes them: a later `oxid sync`, or `oxid import tfstate` without a path, reads the block alone.
- Backend settings in the block must be literals. An expression (`bucket = var.bucket`) is refused: in a setting oxid reads for `s3`, in any setting for the other backends. Leave it out of the block and pass it with `-backend-config` (a partial configuration), or pipe the state in. A `backend "local"` whose `path` is an expression is a warning: nothing is imported.
- Settings that change what is read or how oxid authenticates, and that oxid does not implement
  (`sse_customer_key`, static `access_key`, `source_identity`, ...), are refused by name, never
  ignored.
- Not read yet: other backends (`kubernetes`, `consul`, ...). Pipe the state in instead:
  `tofu state pull | oxid import tfstate -`.
- State that OpenTofu encrypted with `pbkdf2` and `aes_gcm` is decrypted with the configuration's
  `encryption` block (or `TF_ENCRYPTION`) and stored encrypted with the same key
  ([encryption at rest](encryption.md)).
- If the state cannot be read, `init` fails and creates nothing. If the backend holds no state yet,
  nothing is imported and planning starts empty.
- `oxid import tfstate [path|-]` imports into the selected workspace by hand: a file, standard
  input, or with no path, the configured backend.
- Behaviour change (0.11.2): `oxid import tfstate` into a workspace imported before is refused
  (`mirror_workspace`) once oxid has written to it since (an apply, a destroy, a `state` edit):
  an import only adds rows, so objects oxid destroyed since would be tracked again and the
  outputs reverted. Keep a workspace that follows Terraform state current with `oxid sync`
  instead; `-force` imports anyway, and is refused in agent mode.

The import keeps the state's lineage and serial, and records where it came from.

### HCP Terraform and Terraform Enterprise

With a `cloud` block (or `backend "remote"`), `oxid init` reads the workspace's current state
version with GET requests only. It never locks or writes HCP.

```bash
export TF_TOKEN_app_terraform_io="..."     # or `tofu login`: oxid reads credentials.tfrc.json
oxid init
```

- The workspace is `workspaces { name }` (a different `TF_WORKSPACE` is refused), `prefix` plus the workspace name, or with `workspaces { tags }` or `project`, the one `TF_WORKSPACE` names (without it, the one named like the oxid workspace).
- `organization` and `hostname` may come from `TF_CLOUD_ORGANIZATION` and `TF_CLOUD_HOSTNAME`.
  The token goes only to the configured host: API requests follow no redirects, and the state download, which may be redirected once over https, is sent without it.
- When the HCP workspace runs plans and applies in HCP (execution mode `remote` or `agent`),
  `init` says so: runs started there afterwards will not see oxid's changes. Lock the workspace
  in HCP once oxid manages it.
- Variables and credentials that HCP held for the workspace are not in the state: set them where
  oxid runs (`.tfvars`, `TF_VAR_*`, the providers' usual environment variables).

## 3. Workspaces

Each Terraform workspace becomes its own oxid workspace. Two variables decide which state is read
and where it lands:

- `TF_WORKSPACE` names the **Terraform workspace to read**.
- `OXID_WORKSPACE` names the **oxid workspace it lands in** (and the workspace every later command uses). Without it, `TF_WORKSPACE` names both, as in OpenTofu. Without `TF_WORKSPACE`, the Terraform workspace read is the one named like the oxid workspace in use (`OXID_WORKSPACE`, or the one selected with `oxid workspace select`, `default` at first).

```bash
oxid init                                        # Terraform's default into oxid's default
TF_WORKSPACE=staging oxid init                   # Terraform's staging into oxid's staging
TF_WORKSPACE=prod OXID_WORKSPACE=prod-eu oxid init   # Terraform's prod into oxid's prod-eu
```

`init` creates the workspace when it does not exist, and after importing `default` it names the
other Terraform workspaces a local, `s3`, `gcs`, `azurerm` or `pg` backend has (not `http` or
HCP). When tofu has another workspace selected (`.terraform/environment`) and neither variable is
set, `init` refuses and asks which one you mean.

### One state, one workspace

A workspace holds one Terraform state. oxid refuses, with `state_mismatch`, to import a state into
a workspace that holds another one (another lineage, or backend settings that name another
state), and to import the same state into a second workspace. Nothing is imported or changed.
Import it into a workspace of its own:

```bash
TF_WORKSPACE=prod OXID_WORKSPACE=<name> oxid init
```

`tofu init -migrate-state` gives a state a new lineage. If that is why the lineage changed, pass
`-adopt-lineage` to `oxid sync` or `oxid import tfstate` (recorded in the run).

## 4. Running side by side: `oxid sync`

While Terraform or OpenTofu still applies, keep oxid's copy current with `oxid sync`. It makes
the workspace match the Terraform state: rows are added, updated or removed, each in history.

```bash
oxid sync                          # from the configured backend
oxid sync terraform.tfstate        # from a file
tofu state pull | oxid sync -      # from standard input
```

A workspace kept current by `sync` is a mirror: Terraform still owns it. oxid refuses to apply
to it (`mirror_workspace`), so the two never write over each other. `sync` refuses a state that is another one (`state_mismatch`), or older than the last one it synced (`-adopt-lineage` lets both through).

A workspace imported by `oxid init` (or `oxid import tfstate`) is not a mirror: oxid may apply to
it at once. If Terraform or OpenTofu still applies to the same state, run `oxid sync` once after
the import so the workspace becomes a mirror, or stop Terraform's writers before the first
`oxid apply`.

When you are ready to move, stop Terraform's writers, sync once more, then take the workspace
over:

```bash
oxid sync
oxid apply -take-over
```

How to stop the writers depends on the backend: on S3, a bucket policy that denies `s3:PutObject`
on the state keys; on GCS, IAM without write access to the state objects; on `pg`, a role without
write access to the states table; on HCP Terraform, lock the workspace and turn off its VCS-driven
runs and run triggers (recreate its variable sets as `.tfvars` or environment variables). Also
turn off the CI jobs that run `terraform apply`.

`-take-over` first reads the Terraform state the configuration's backend holds now, and refuses
(`backend_changed`) unless it is one oxid has seen, with the same rules as `oxid state export`
(below): sync again to bring in a newer one. `-force` takes it over anyway. The check is one
read just before the take-over, so stop Terraform's writers first: a write after it is not seen.

From then on oxid owns the workspace, and `sync` refuses to overwrite it (`mirror_workspace`), as it does after any oxid write to a workspace (an apply, a `state` edit).
`oxid state export` is not such a write: a mirror stays a mirror after it.
`-take-over` is recorded in the run, and refused in agent mode (`approval_required`): a person
runs it.

Keep the `backend` block after the move. With it, a CI job whose `OXID_DATABASE_URL` is missing or
wrong is refused instead of planning every resource as new, and a rollback can still be checked
against the backend. `oxid init` still lists the backend's other workspaces, so it needs that
backend's credentials and network access.

## 5. Going back

`oxid state export` writes the selected workspace's state as a Terraform state file. A workspace
imported from Terraform state keeps that state's lineage, and the export's serial is one above
the serial the backend holds when oxid checks it (below), so a plain push takes it, also right
after the import and after oxid applied. A Terraform apply between the export and the push
raises the backend's serial to the export's or above, so `tofu state push` refuses the export.
With no backend state to go by (`-force`, or nothing there yet), the serial is one above every
serial oxid imported, synced or wrote.

```bash
oxid state export -out=oxid.tfstate
tofu init
tofu state push oxid.tfstate       # no -force needed
tofu plan                          # No changes.
```

- **Nothing written since?** A push replaces whatever the backend holds, so `oxid state export`
  first reads the Terraform state the configuration's backend holds now (where `tofu state push`
  writes) and refuses (`backend_changed`, naming both serials) unless:
  - it has the lineage oxid read, and the serial oxid last imported or synced (a lower one, such
    as a restored backup, is refused too); or
  - its resources and outputs are exactly what this export writes (an export already pushed).

  It refuses, failing closed, when it cannot tell:
  - the backend cannot be read (no credentials, unreachable, the block removed);
  - the workspace was imported with `-backend-config` settings, which oxid does not keep;
  - the backend settings changed since the import;
  - another Terraform workspace is selected (`TF_WORKSPACE`, or `tofu workspace select` in
    `.terraform/environment`) than the one oxid imported, since that is where the push writes;
  - the backend holds no state while oxid holds one it imported from a file or standard input
    (`oxid sync FILE`, `tofu state pull | oxid sync -` with a backend oxid cannot read): oxid
    cannot see the live state, so compare `tofu state pull | jq .serial` with the serial oxid
    recorded (the `state_source` in `oxid query "SELECT operation, provenance_json FROM runs"`).

  On a mirror, `oxid sync` brings in a newer state; otherwise compare the two (`tofu state
  pull`, `oxid state list`) before you pass `-force`, which exports anyway. **After you pushed an
  export and oxid changed the state again, the next export needs `-force`:** oxid cannot tell its
  own earlier push from a teammate's apply. `-force` is for a human: it is refused in agent mode.
- An empty workspace that was never imported or applied is not exported (its empty state pushed
  over Terraform's would remove every resource): `--allow-empty-state` writes it anyway.
- When the configuration's `encryption` block has a `state` target with pbkdf2 and aes_gcm, the
  export is encrypted as OpenTofu writes it, and `tofu state push` does not read an encrypted
  file. Push with a pipe, so no plain copy is written to disk:
  `oxid state export -unencrypted | tofu state push -` (tofu encrypts it again as its
  configuration says).
- A workspace imported by oxid 0.10 has its own random lineage: its first push needs `-force`.
- Details and limits: [moving back to Terraform or OpenTofu](commands.md#moving-back-to-terraform-or-opentofu).

## SSH provisioners and the SSH agent

From 0.11.1 oxid runs `remote-exec` and `file` over SSH, and logs in with your SSH agent as
OpenTofu does (`agent`, or `SSH_AUTH_SOCK` set). Unlike OpenTofu, it never forwards the agent to
the server: a remote script that uses your keys from there (`git clone git@...` over SSH, `ssh`
to a third host) fails under oxid. Give the server its own credential instead: a deploy key
uploaded with `file`, an HTTPS clone with a token, or a key the machine image already has.

## Upgrading from oxid 0.10

1. **Upgrade every runner that shares a database at once.** The first 0.11 command applies the
   new schema migrations (11, 12 and 13) and says so on stderr. From then on oxid 0.10 refuses that
   database ("newer schema"). Nothing is rewritten: rows from 0.10 have no recorded commit until
   they are next written.
2. **SQLite keeps a copy.** Before migrating, 0.11 saves the file as it was at
   `.oxid/oxid.db.pre-0.11` (owner-only), which 0.10 still opens. Delete it once you no longer
   need to go back: it holds the state in plain text.
3. **CI needs the full git history.** Plans and applies can now be refused with `stale_config`.
   With a depth-1 clone, in-place updates still apply (with a warning), but deletes and replaces of
   resources written before the previous commit need the full history (`actions/checkout` with
   `fetch-depth: 0`). See [safe concurrency](concurrency.md).
4. **Encrypt existing workspaces** if you configure a key: new workspaces are encrypted on first
   use, existing ones warn until `oxid state encryption enable`. See
   [encryption at rest](encryption.md#encrypting-an-existing-010-database).
5. **Providers and provisioners no longer receive oxid's secrets**: every `OXID_STATE_*`
   variable, `TF_ENCRYPTION`, `OXID_DATABASE_URL`, `OXID_QUERY_DATABASE_URL`, `OXID_*PASSWORD*`
   and the `TF_VAR_` of a variable a key provider reads are removed from their environment (`PG*`
   stays). A `local-exec` that runs a nested `oxid` names what it needs in its own `environment`
   (`OXID_DATABASE_URL = var.db_url`).
6. **The `encryption` block's key now also encrypts oxid's own state.** A workspace imported with
   it is encrypted, and every later command on it needs the same key.
7. **`oxid state export`** writes a serial one above the Terraform state it checks, and refuses
   an empty workspace that was never imported or applied (`--allow-empty-state`).
8. **PostgreSQL:** every state write now goes through oxid's write functions; nothing is enforced
   until `oxid state setup-roles` ([enforced writes](postgresql.md#enforced-writes-setup-roles-and-writer-logins)).
   A login granted `INSERT`, `UPDATE` and `DELETE` on oxid's tables after the first 0.11 open also
   needs `GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA <schema> TO <login>` and
   `GRANT SELECT ON <schema>.enforcement TO <login>`. 
9. **No container image.** Releases no longer publish `ghcr.io/ops0-ai/oxid`; use the release
   binaries or Homebrew.

`oxid state migrate --dry-run` lists the pending migrations without applying them.
