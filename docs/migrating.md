# Migrating to oxid, and upgrading

How to bring an existing Terraform or OpenTofu project to oxid, run both side by side for a
while, hand the state back, and upgrade oxid itself.

## The flow

Until a person takes a Terraform workspace over, oxid only reads it. Going back is an export, a
push and one `oxid sync`.

1. **Upgrade every oxid runner first** (laptops, CI, Atlantis) to the same release, 0.11.3 or
   later: an older runner on the same database keeps its own, weaker rules.
2. **Preflight**, changing nothing: `oxid init -backend=false && oxid validate`
   ([below](#1-preflight)).
3. **Choose the state database**: for a team or CI, set `OXID_DATABASE_URL` before the first
   `oxid init` ([where your state goes](#where-your-state-goes)).
4. **One `oxid init` per Terraform workspace** ([workspaces](#3-workspaces)). State read from a
   remote backend becomes a read-only mirror: `oxid plan`, `oxid query` (on PostgreSQL after
   `oxid state setup-query-role`), `oxid output` and `oxid drift` work, and every write is
   refused (`mirror_workspace`).
5. **The take-over, by a person**: stop Terraform's writers, then

   ```bash
   oxid sync
   oxid plan -detailed-exitcode     # exit 0: oxid plans no changes
   oxid apply -take-over
   ```

Steps 2 to 4 are safe for an agent, except `oxid state setup-query-role`, which a person runs.
Step 5 and the rollback ([going back](#5-going-back)) need a person, and oxid refuses them in
agent mode. Agent mode is a convenience, not a control: the
control that holds is encrypting the state and withholding the key
([encryption at rest](encryption.md), [agents](agents.md)).

Run every pipe below with `set -o pipefail` (bash), so a failed `tofu state pull` or `oxid state
export` stops the pipe instead of feeding the next command nothing.

## Where your state goes

`oxid init` copies the Terraform state into oxid's state database and never writes the Terraform
backend (S3, GCS and the others) again. That database is `.oxid/oxid.db` in the working directory,
unless `OXID_DATABASE_URL` names a PostgreSQL database (any value, even an empty one, selects
PostgreSQL). For a team or CI, set `OXID_DATABASE_URL` (and `OXID_DATABASE_SCHEMA`) **before the
first `oxid init`**, so every runner sees the same state; on PostgreSQL, sensitive outputs need a
key ([PostgreSQL](postgresql.md), [encryption at rest](encryption.md)). Add `.oxid/` to
`.gitignore`: it holds the state.

A SQLite file keeps the state on that machine only. `init` warns when it makes a mirror there,
and `oxid apply -take-over` of a remote backend's state into SQLite is refused in CI (`CI` set to
anything but `0` or `false`, or a CI system oxid detects, such as GitHub Actions, GitLab CI or
Atlantis), naming `OXID_DATABASE_URL`: two jobs with a SQLite copy each could both take the same
backend over. Take over from the shared database.

## 1. Preflight

```bash
oxid init -backend=false     # install modules and providers only
oxid validate                # errors, and warnings for what plan or apply would refuse
```

`-backend=false` opens no state database: nothing is imported, no workspace is created, no backend
is read, and on PostgreSQL no connection is made (`-backend-config` is said to be ignored with
it). `oxid validate` then lists, from the configuration alone and through every module, what a
later plan or apply would refuse: WinRM provisioners, connection types other than SSH,
`proxy_host`, an unknown `target_platform`, ephemeral values where they are not allowed (outputs,
module variables, `for_each`, import IDs), `try` and `can` with `...`, `base64gzip`, and
`terraform_remote_state` backends and settings oxid does not read. `oxid validate -json` reports
them as warnings (`warning_count`); the exit status stays 0 without errors. Anything else oxid
does not run yet stops the run with an error naming it, before it changes anything. See
[compatibility](compatibility.md#not-supported-yet).

`oxid plan`, `apply`, `refresh` and `destroy` before `oxid init` are refused (`not_initialized`,
after any configuration error) and create nothing. On PostgreSQL they create oxid's tables in an
empty schema and fail with "No default workspace" ([commands](commands.md)). `-backend=false` still rewrites
`.terraform/modules/modules.json`: see [side by side](#4-running-side-by-side-oxid-sync).

## 2. Import the state with `oxid init`

`oxid init` installs providers and modules and imports the configuration's Terraform state into
oxid's state database. It reads the state; it never writes or locks the Terraform backend. Every
backend read gives up after 60 seconds, naming the backend and its endpoint, never credentials
([`OXID_BACKEND_READ_TIMEOUT`](commands.md#oxid_backend_read_timeout) raises it for a large state).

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

What the import makes of the workspace:

| The configuration and the state | The workspace is | What oxid may do |
|---|---|---|
| a backend other than `local` names a state that exists | a **mirror** of it | plan, query (on PostgreSQL after `oxid state setup-query-role`), output, drift and `oxid sync`; every write is refused (`mirror_workspace`) until `oxid apply -take-over` |
| `oxid import tfstate FILE` or `-` while the configuration has such a backend block | a **mirror** | the same |
| a local state file, no backend block or `backend "local"` | a **copy**, oxid's | apply at once (stop Terraform's writers first, or run `oxid sync` to make it a mirror) |
| the backend holds no state yet | **new**, oxid's | apply at once: there is nothing to take over |
| oxid applied, took it over or edited its state | **owned** by oxid | everything; `oxid sync` is refused (except the [rollback](#5-going-back)), and `oxid import tfstate` needs `-force` |

`init` ends by naming the take-over steps when it made a mirror. A workspace oxid 0.11.2 imported
from a remote backend stays writable until `oxid sync` or a take-over.

- `-backend-config=FILE` and `-backend-config=key=value` work as in `tofu init`: they are merged
  into the backend's settings, and used only to read the Terraform state. Pass the same flags to
  `oxid sync`, `oxid apply -take-over` and `oxid state export` (`state pull`): without them those
  are refused, naming them (`backend_changed` for the take-over and the export, `state_mismatch`
  for sync), and flags that name another state are refused with `state_mismatch`.
- Backend settings in the block must be literals. An expression (`bucket = var.bucket`) is refused: in a setting oxid reads for `s3`, in any setting for the other backends. Leave it out of the block and pass it with `-backend-config` (a partial configuration), or pipe the state in. A `backend "local"` whose `path` is an expression is a warning: nothing is imported.
- Settings that change what is read or how oxid authenticates, and that oxid does not implement
  (`sse_customer_key`, static `access_key`, `source_identity`, ...), are refused by name, never
  ignored.
- Not read yet: other backends (`kubernetes`, `consul`, ...). Pipe the state in instead:
  `tofu state pull | oxid import tfstate -`. With the backend block in place, that makes a
  mirror too.
- State that OpenTofu encrypted with `pbkdf2` and `aes_gcm` is decrypted with the configuration's
  `encryption` block (or `TF_ENCRYPTION`) and stored encrypted with the same key
  ([encryption at rest](encryption.md)).
- If the state cannot be read, `init` fails and creates nothing. If the backend holds no state yet,
  nothing is imported and planning starts empty.
- A re-run of `oxid init` on a workspace already imported or written makes no backend call.
- `oxid import tfstate [path|-]` imports into the selected workspace by hand: a file, standard
  input, or with no path, the configured backend. Into a workspace oxid owns it is refused
  (`mirror_workspace`), also when no source is recorded if the configuration names a remote
  backend: an import only adds rows, so objects removed since would be tracked again and the
  outputs reverted. `-force` imports anyway and the workspace stays oxid's (`oxid sync` stays
  refused); `-force` is refused in agent mode. An import into a copy that makes it a mirror
  replaces its rows, as `sync` does.

The import keeps the state's lineage and serial, and records where it came from.

### HCP Terraform and Terraform Enterprise

With a `cloud` block (or `backend "remote"`), `oxid init` reads the workspace's current state
version with GET requests only. It never locks or writes HCP.

```bash
export TF_TOKEN_app_terraform_io="..."     # or `tofu login`: oxid reads credentials.tfrc.json
oxid init
```

- The workspace is `workspaces { name }` (a different `TF_WORKSPACE` is refused), `prefix` plus the workspace name, or with `workspaces { tags }` or `project`, the one `TF_WORKSPACE` names (without it, the one named like the oxid workspace; for the oxid workspace `default`, `TF_WORKSPACE` is required and `init` is refused without it, as in `TF_WORKSPACE=app-prod oxid init`).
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
- Once a workspace holds a Terraform state, `oxid sync`, `oxid apply -take-over`, a re-run of
  `oxid init` and `oxid import tfstate` read the Terraform workspace it was imported from,
  unless `TF_WORKSPACE` names one; a state that is another one is refused (`state_mismatch`).

```bash
oxid init                                        # Terraform's default into oxid's default
TF_WORKSPACE=staging oxid init                   # Terraform's staging into oxid's staging
TF_WORKSPACE=prod OXID_WORKSPACE=prod-eu oxid init   # Terraform's prod into oxid's prod-eu
```

Every Terraform workspace, one `init` each:

```bash
set -euo pipefail
tofu workspace list | tr -d '* ' | while read -r ws; do
  [ -n "$ws" ] || continue
  TF_WORKSPACE="$ws" oxid init
done
```

`init` creates the workspace when it does not exist. When it has just read `default` from the
backend, it names the other Terraform workspaces that hold state and that no workspace of this
database holds yet, for a local, `s3`, `gcs`, `azurerm` or `pg` backend (not `http` or HCP), and
prints one warning when the listing fails. When tofu has another workspace selected
(`.terraform/environment`) and neither variable is set, `init` refuses and asks which one you
mean.

### One state, one workspace

A workspace holds one Terraform state. oxid refuses, with `state_mismatch`, to import a state into
a workspace that holds another one (another lineage, or backend settings that name another
state), and to import the same state into a second workspace. Nothing is imported or changed.
Import it into a workspace of its own:

```bash
TF_WORKSPACE=prod OXID_WORKSPACE=<name> oxid init
```

`tofu init -migrate-state` gives a state a new lineage. If that is why the lineage changed:

- on a mirror, `oxid sync -adopt-lineage` reads the new state and takes its lineage
  (`oxid init -adopt-lineage` is refused there, naming it);
- on a copy or a workspace oxid owns, `oxid init -adopt-lineage` takes the lineage only when the
  backend holds exactly what `oxid state export` writes now. Otherwise it is refused
  (`backend_changed`): compare `tofu state pull` with `oxid state list`, and when Terraform wrote
  nothing, pass `oxid init -adopt-lineage -force`. The workspace keeps its ownership.

Both need the providers' schemas, so run `oxid init` once first. `-adopt-lineage` and `-force`
are for a person: agent mode refuses them.

### Several roots on one database

On a shared database, give each configuration root its own workspaces, named for the root
(`net-prod`, `app-prod`). `OXID_WORKSPACE` names the oxid workspace and `TF_WORKSPACE` the
Terraform workspace `init` reads; without `TF_WORKSPACE`, `OXID_WORKSPACE=app-prod oxid init`
reads a Terraform workspace named `app-prod`. Import each root's `default`, then set
`OXID_WORKSPACE` for every later command in that root:

```bash
cd net && TF_WORKSPACE=default OXID_WORKSPACE=net-prod oxid init
cd ../app && TF_WORKSPACE=default OXID_WORKSPACE=app-prod oxid init
OXID_WORKSPACE=app-prod oxid plan
```

Or, instead, every Terraform workspace of a root, each into a workspace named for the root
(`app-default`, `app-staging`; one state goes into one workspace only):

```bash
set -euo pipefail
tofu workspace list | tr -d '* ' | while read -r ws; do
  [ -n "$ws" ] || continue
  TF_WORKSPACE="$ws" OXID_WORKSPACE="app-$ws" oxid init
done
```

Later commands read the Terraform workspace the import recorded (`OXID_WORKSPACE=app-prod oxid
sync` reads `default`). oxid guards against one root writing another's workspace by
mistake. Each run records its root: the repository (its normalised `origin`, or its first commit
without one) and the directory in it, never the remote's URL as given. Plan, apply, refresh,
destroy, taint, untaint, `import ADDRESS ID` and the state edits compare, before anything is
written:

1. the state source, offline: the backend settings as written (without the environment or URL
   queries), or a local state file's lineage. Another state is refused (`state_mismatch`);
2. where that cannot tell, the root that wrote last. From a different root, any apply that
   changes something is refused, a plan only when it deletes, replaces or forgets, and every
   other command at once (`state_mismatch`, naming both roots and `OXID_WORKSPACE`).

The first comparison, and the second for commands other than plan and apply, come before any
provider call. Plan and apply decide the second one on the plan, so their data sources are read
and their changes planned first; nothing is applied or written before the refusal.

A root moved with `git mv` and committed is accepted by a whole apply from its new place, which
records it there, also with no changes once oxid owns the workspace. On a copy imported from
Terraform and not applied since, an apply with no changes is accepted but records nothing (it
would make the copy oxid's): the first apply that changes something records the new place, so
apply a change before moving the root again. Outside git, and for workspaces only 0.11.2 or older wrote, nothing is
compared: there, and for roots with no backend block, `OXID_WORKSPACE` is what keeps roots apart.
This guards against accidents; it is not a security control.

Move the consumers of `terraform_remote_state` first, then their producers. Once a producer is
oxid's, an oxid consumer on the same database reads its outputs from oxid's copy
([compatibility](compatibility.md#terraform_remote_state)). A consumer still on Terraform, and an
oxid consumer with a database of its own (a SQLite file per root), read the producer's old
backend, whose state stopped changing at the import. To keep such a consumer current, push the
producer's state back after each oxid apply of the producer, with the producer's Terraform
writers still stopped:

```bash
set -o pipefail
oxid state export -force | tofu state push -      # in the producer's directory
```

`-force` turns off the export's check that Terraform wrote nothing since, which is why the
writers must stay stopped.

## 4. Running side by side: `oxid sync`

While Terraform or OpenTofu still applies, keep oxid's copy current with `oxid sync`. It makes
the workspace match the Terraform state: rows are added, updated or removed, each in history.

```bash
oxid sync                          # from the configured backend
oxid sync terraform.tfstate        # from a file
tofu state pull | oxid sync -      # from standard input
```

A workspace kept current by `sync` is a mirror: Terraform still owns it. oxid refuses to apply
to it (`mirror_workspace`), so the two never write over each other. `sync` refuses a state that
is another one (`state_mismatch`), also when the backend block now names another state than the
one the workspace holds, and one older than the last one it synced (`-adopt-lineage` lets a new
lineage and an older serial through; a backend block that names another state stays refused).
In agent mode, `oxid sync` without a file is allowed into a new workspace or a mirror.

`oxid init` and `tofu init` share `.terraform/`: `oxid init` (also with `-backend=false`) rewrites
`.terraform/modules/modules.json`, so run `tofu init` (or `terraform init`) again before using
tofu in that checkout, and commit `.terraform.lock.hcl` first.

When you are ready to move, stop Terraform's writers, sync once more, check the plan, then take
the workspace over:

```bash
oxid sync
oxid plan -detailed-exitcode       # exit 0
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

From then on oxid owns the workspace, and `sync` refuses to overwrite it (`mirror_workspace`), as
it does after any oxid write to a workspace (an apply, a `state` edit), also when the take-over
changed nothing. Only the rollback hands it back ([going back](#5-going-back)): an `oxid state
export` after oxid's last write, and a backend holding a pushed oxid export. Neither a take-over
that changed nothing nor an export never pushed (a backup) moves the backend, so neither hands
it back alone. Run the export with a login that can write the state database, since that is
what records it. `oxid state export` is not a write: a mirror stays a mirror after it.
`-take-over` is recorded in the run, and refused in agent mode (`approval_required`): a person
runs it.

### In CI

A job that applied on merge right after `init` stops at `mirror_workspace` until the take-over,
which a person runs once against the shared database. Until then, a scheduled job running `oxid
sync` keeps the mirrors current (CI is not agent mode). Remove it at the take-over: after it,
that sync is refused (`mirror_workspace`).

With the GitHub Action ([`integrations/github-actions`](../integrations/github-actions)):

```yaml
      - uses: actions/checkout@<full commit SHA>
        with:
          fetch-depth: 0                   # oxid checks each resource's last writer
      - uses: ops0-ai/oxid/integrations/github-actions@<full commit SHA>
        with:
          version: 0.11.3
          working-directory: infra
        env:
          OXID_DATABASE_URL: ${{ secrets.OXID_DATABASE_URL }}
          OXID_STALE_GUARD: strict
          TF_CLI_ARGS_plan: -var-file=prod.tfvars
```

The action runs `oxid init` and `oxid plan -detailed-exitcode -out`; `-var-file` and other plan
flags go through `TF_CLI_ARGS_plan`, as in OpenTofu. `OXID_STALE_GUARD=strict` is recommended in
CI: it refuses an update over a writer the history cannot check
([safe concurrency](concurrency.md)). Without `OXID_DATABASE_URL` the job imports into a new
SQLite file on the runner (a mirror for remote state), which is gone when the job ends, and
warns.

With Atlantis ([`integrations/atlantis`](../integrations/atlantis)): oxid detects Atlantis as CI
without `CI` set. A server-side `run` step gets none of the project's `extra_args`, so write
`-backend-config` flags into the `oxid init` step, and with several projects on one database set
`OXID_WORKSPACE` and `TF_WORKSPACE` per project (the README shows how).

With GitLab CI:

```yaml
oxid-plan:
  image: debian:12
  variables:
    OXID_VERSION: v0.11.3
    GIT_DEPTH: "0"                     # the full history
    OXID_STALE_GUARD: strict
  script:
    - apt-get update -qq && apt-get install -y -qq curl ca-certificates git
    - curl -fsSL https://raw.githubusercontent.com/ops0-ai/oxid/main/install.sh | bash
    - cd infra
    - oxid init -input=false
    - oxid plan -input=false -detailed-exitcode -out=oxid.tfplan || [ $? -eq 2 ]
```

Set `OXID_DATABASE_URL` as a masked CI/CD variable.

### Keep the `backend` block

Keep the `backend` block after the move, as long as you may want a rollback. With it, a CI job
whose `OXID_DATABASE_URL` is missing imports into a fresh SQLite mirror and is warned, and its
`-take-over` is refused, instead of planning every resource as new; and a rollback, or
`-adopt-lineage`, can still be checked against the backend. Delete the block once the workspace
was taken over and no rollback is wanted.

## 5. Going back

`oxid state export` writes the selected workspace's state as a Terraform state file. A workspace
imported from Terraform state keeps that state's lineage, and the export's serial is one above
the serial the backend holds when oxid checks it (below), so a plain push takes it, also right
after the import and after oxid applied. A Terraform apply between the export and the push
raises the backend's serial to the export's or above, so `tofu state push` refuses the export.
With no backend state to go by (`-force`, or nothing there yet), the serial is one above every
serial oxid imported, synced or wrote.

A remote backend, by a person:

```bash
set -o pipefail
oxid state export | tofu state push -    # no -force needed
tofu plan -detailed-exitcode             # exit 0
oxid sync                                # the workspace is a mirror again
```

A local state file:

```bash
oxid state export -out=oxid.tfstate
mv terraform.tfstate terraform.tfstate.pre-oxid && mv oxid.tfstate terraform.tfstate
tofu plan -detailed-exitcode             # exit 0
oxid sync                                # the workspace is a mirror again
```

`oxid state export -out` never replaces a file: over an existing `terraform.tfstate` it is
refused, naming these two moves.

The last `oxid sync` (without a file) makes the workspace a mirror again when the backend holds
exactly oxid's state, pushed from an oxid export (so its serial is above the one oxid last
read), an `oxid state export` ran after oxid's last write, and oxid wrote nothing since; the run
records `rollback: true`. After any oxid write, even an apply that changed nothing, export
again (and push, unless the backend already holds that state). A Terraform
apply between the push and the sync keeps it refused, naming the serial the backend holds and
oxid's: since that state holds oxid's changes, `tofu state pull | oxid import tfstate -force -`,
then the push and the sync again, hand it back. It needs the providers' schemas (`oxid
init`), and agent mode refuses it.

Terraform 1.5 plans an in-place update after the push of each resource with a sensitive
attribute, changing no value, only which attributes are marked sensitive; `terraform apply` of
that plan settles it. OpenTofu plans no changes.

- **Nothing written since?** A push replaces whatever the backend holds, so `oxid state export`
  first reads the Terraform state the configuration's backend holds now (where `tofu state push`
  writes) and refuses (`backend_changed`, naming both serials) unless:
  - it has the lineage oxid read, and the serial oxid last imported or synced (a lower one, such
    as a restored backup, is refused too); or
  - its resources and outputs are exactly what this export writes (an export already pushed).

  It refuses, failing closed, when it cannot tell:
  - the backend cannot be read (no credentials, unreachable, the block removed);
  - the workspace was imported with `-backend-config` settings and the same flags are not given;
  - the backend settings changed since the import;
  - another Terraform workspace is selected (`TF_WORKSPACE`, or `tofu workspace select` in
    `.terraform/environment`) than the one oxid imported, since that is where the push writes;
  - the backend holds no state while oxid holds one it imported from a file or standard input
    (`oxid sync FILE`, `tofu state pull | oxid sync -` with a backend oxid cannot read): oxid
    cannot see the live state, so compare `tofu state pull | jq .serial` with the serial oxid
    recorded (the `state_source` in `oxid query "SELECT operation, provenance_json FROM runs"`; on
    PostgreSQL, run `oxid state setup-query-role` once first).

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

## Upgrading from oxid 0.11.2

Upgrade every runner that shares a database together. 0.11.3 needs no schema migration, and 0.11.2
and 0.11.3 runners can share one database: 0.11.2 reads 0.11.3's mirrors as mirrors and refuses to
apply to them. But 0.11.2 still imports a remote backend as a writable copy, and does not run the
cross-root guard, so a 0.11.2 runner left behind can write where 0.11.3 would refuse. A 0.11.2
run records no root either, so the guard compares the next 0.11.3 run with the last 0.11.3 one:
a workspace a 0.11.2 runner wrote from another root may be refused until that root applies with
0.11.3. The behaviour changes are listed in the [CHANGELOG](../CHANGELOG.md).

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
