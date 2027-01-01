# Migrating to oxid, and upgrading

How to bring an existing Terraform or OpenTofu project to oxid, run both side by side for a
while, hand the state back, and upgrade oxid itself.

From 0.11.4, `oxid migration` walks a workspace through the move and records each step: assess,
verify against OpenTofu, freeze, cut over, and hand back
([the guided migration](#6-the-guided-migration-oxid-migration)). The steps below still work on
their own, and the guided commands are built on them.

## The flow

Until a person takes a Terraform workspace over, oxid only reads it. Going back is an export, a
push and one `oxid sync`.

1. **Upgrade every oxid runner first** (laptops, CI, Atlantis) to the same release, 0.11.4 or
   later: an older runner on the same database keeps its own, weaker rules, and the guided
   commands refuse to freeze, cut over or hand back while one has run recently
   ([mixed versions](#upgrading-from-oxid-0113)).
2. **Preflight**, changing nothing: `oxid init -backend=false && oxid validate`
   ([below](#1-preflight)).
3. **Choose the state database**: for a team or CI, set `OXID_DATABASE_URL` before the first
   `oxid init` ([where your state goes](#where-your-state-goes)).
4. **One `oxid init` per Terraform workspace** ([workspaces](#3-workspaces)). State read from a
   remote backend becomes a read-only mirror: `oxid plan`, `oxid query` (on PostgreSQL after
   `oxid state setup-query-role`), `oxid output` and `oxid drift` work, and every write is
   refused (`mirror_workspace`).
5. **The take-over, by a person**: after `oxid migration assess` and a passing
   `oxid migration verify -reference-version 1.11.5`
   ([section 6](#6-the-guided-migration-oxid-migration)), stop Terraform's writers, then

   ```bash
   oxid migration freeze -paused "what was stopped, in words"
   oxid migration cutover -reference-version 1.11.5
   ```

   or, as in 0.11.3, by hand:

   ```bash
   oxid sync
   oxid plan -detailed-exitcode     # exit 0: oxid plans no changes
   oxid apply -take-over
   ```

Steps 2 to 4 are safe for an agent, except `oxid state setup-query-role`, which a person runs;
so are `oxid migration assess`, `verify` and `status`.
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
          version: 0.11.4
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
    OXID_VERSION: v0.11.4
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

A workspace cut over with `oxid migration cutover` goes back with
[`oxid migration handback`](#handing-back), which records the handback and refuses oxid writes
until the push is synced. The steps below are the manual way, for any other workspace.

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

## 6. The guided migration: `oxid migration`

New in 0.11.4. `oxid migration` is a workspace migration: it moves a Terraform or OpenTofu
workspace to oxid, and back. It is not `oxid state migrate`, which applies a schema migration to
oxid's own database.

Each step checks its preconditions and refuses, naming the one that failed. Every refusal but
the late ones of `cutover` comes before the step changes anything. `cutover` commits its final
sync before its last checks (the verify at that serial, oxid's plan with refresh, the source
unchanged when the take-over starts): a refusal or failure there leaves the synced state and the
record at `final_sync` or `cutover_verified`, takes nothing over, and running `cutover` again
resumes from there ([the worked example](#a-worked-example-an-s3-backend-into-postgresql)). Each step is recorded in a migration record (one active record per workspace, in the
table `migration_records`) and as a `plan` run with `migration_event` in its provenance, so
`oxid migration status` and `oxid query` show who did what and when. oxid never writes, locks or
pushes to the old backend.

| Command | Does | Agent mode |
|---|---|---|
| `oxid migration assess` | Report whether each workspace is ready to move: `ready`, `degraded` or `blocked`. Reads only: no provider, no backend write | allowed |
| `oxid migration verify` | Plan with OpenTofu and oxid on a copy of the state, with refresh, and compare | allowed (pinned reference only, no `-keep`) |
| `oxid migration freeze -paused TEXT` | Record that Terraform's writers are stopped (a person's statement) | refused |
| `oxid migration cutover` | Final sync, verify, and take the workspace over | refused |
| `oxid migration status` | Show the record, check the old backend, list recent events and verifies | allowed |
| `oxid migration reconfirm` | Accept a Terraform write made after the cut-over, with a fresh verify | refused |
| `oxid migration handback` | Hand the workspace back: refuse oxid writes, export the current state | refused |
| `oxid migration retire -attest TEXT` | Stop watching the old backend once it is decommissioned or archived | refused |
| `oxid migration abort` | Abandon the migration before the cut-over | refused |
| `oxid migration bulk assess\|verify\|cutover` | Run one step for many workspaces, canary first | `assess` and `verify` allowed, `cutover` refused |

Agent mode refuses with `approval_required`. Every command takes `-json`, which prints one
document on standard output (`{"format_version": "1", ...}`; an error is the usual error
document). Exit codes: 0 done, 1 error or refusal, 2 needs attention (`assess`: a workspace is
degraded or blocked; `verify`: the plans differ or the result is inconclusive; `status`: the
source was written after the cut-over, or the record is invalidated).

### The migration record

| State | Reached by | What it refuses |
|---|---|---|
| `assessed` | `assess` on a workspace oxid already holds | nothing |
| `snapshotted` | `verify` took a copy of the state | a bare `apply -take-over`, `init -adopt-lineage`, `workspace delete` |
| `shadow_verified` | a passing `verify` (`equal` or `accepted`) | the same |
| `source_frozen` | `freeze` | the same |
| `final_sync` | `cutover`: the final sync committed and the source has not moved since the freeze | the same |
| `cutover_verified` | `cutover`: the verify at that serial passed | the same |
| `oxid_owned` | `cutover`: the take-over committed | a bare `apply -take-over`, `init -adopt-lineage`, `workspace delete` (`retire` ends it; `handback` starts the way back); the old backend is watched |
| `source_written` | the watch saw Terraform or OpenTofu write the old backend | every oxid write but `oxid sync`, `oxid state export`, `state recover` and `state pending reconcile` (`source_written`) |
| `hand_back_pending` | `handback` | every oxid write but `oxid sync` and `oxid state export` (`migration_in_progress`) |
| `source_owned` | the `oxid sync` of the pushed export | nothing (ended) |
| `aborted` | `abort` | nothing (ended) |
| `retired` | `retire` | nothing (ended); the watch stops |

`assess` only notes that an assessment ran: nothing is refused until `verify` snapshots the
workspace. A bare `apply -take-over` or `init -adopt-lineage` over an `assessed` record moves it
to `aborted`. After an ended state a new migration may start, with a new id.

A record before `oxid_owned`, or in `hand_back_pending`, is **invalidated** when something other
than the migration wrote the workspace after its last event (a `sync`, an apply). `freeze` and
`cutover` then refuse (`record_current`). A passing `verify` brings the record up to date again,
before or after the freeze; after the freeze, a failing one drops the freeze (back to
`shadow_verified`).

### A worked example: an s3 backend into PostgreSQL

The configuration keeps its `backend "s3"` block. oxid's state goes to a shared PostgreSQL
database, so every runner sees the same record.

```bash
export OXID_DATABASE_URL=postgres://oxid@db.internal/oxid   # every runner, before the first init
oxid init                                      # imports the s3 state as a read-only mirror
oxid migration assess -check-credentials       # one HeadObject on the state key; no body read
```

```text
default  ready     0 findings
```

`assess` checks, without a provider or a state download: what `oxid validate` would warn of, the
backend and its settings, the lock file (versions, `h1:` and `zh:` hashes, constraints met),
installed modules, the `encryption` block, and oxid's own copy. `-check-credentials` adds one
metadata call per backend (s3 `HeadObject`, gcs object metadata, azurerm blob `HEAD`, http
`HEAD`, pg `SELECT 1`, HCP workspace `GET`) and, for HCP Terraform, the workspace's execution
mode, agent pool, variable names, variable sets and run triggers, all with GET and never a
variable's value: these are listed to move by hand. `-bundle FILE` writes an owner-only tar of the
report, the versions and this run's log, with secrets masked, for a support request.
`-all-workspaces` assesses every workspace oxid holds and, with `-check-credentials`, every one
the backend lists; `-workspace NAME` picks some.

**Shadow period.** Terraform still applies; oxid follows and compares.

```bash
oxid migration verify -reference-version 1.11.5
```

```text
verify default against OpenTofu 1.11.5: equal (42 addresses: 42 equal, 0 differ, 0 oxid only, 0 reference only, 0 drift, 0 accepted, 0 inconclusive; 0 destructive)
```

`verify` copies the configuration (the root and its local modules, without `.terraform`, `.oxid`
and `.git`) and an export of oxid's state into a new owner-only directory,
`$TMPDIR/oxid-verify-<16 hex>`. There it runs `tofu init`, `tofu plan -refresh=true` and oxid's
own plan on an import of the same state, then compares the two plan JSON documents after
normalizing what may differ (timestamps, versions, ordering, registry host names). The backend
is replaced by a local one inside that directory, so neither engine reads or writes the old
backend. The directory is removed at the end, unless `-keep` (it holds a copy of the state): a
kept directory is never removed by oxid, so delete it when done. A verify that is killed leaves
it behind until a later verify removes this user's `oxid-verify-*` directories older than 24
hours (never kept ones): delete it by hand if the state is sensitive.
Pass this run's `-var` and `-var-file`, as for `oxid plan`.

The reference is OpenTofu 1.11 or 1.12. Name it every time:

- `-reference-version 1.11.5` or `1.12.16`: downloaded from OpenTofu's GitHub release into
  `.oxid/reference/<version>/` and checked against a SHA-256 built into oxid (linux and darwin on
  amd64 and arm64, and windows amd64; on another platform use `-reference`);
- `-reference PATH`, or `OXID_REFERENCE_BIN`: a binary you trust, which must print
  `OpenTofu v1.11.x` or `v1.12.x`. Agent mode refuses both.

Without one, `verify` is refused (`verify_reference`). Verify runs data sources, provider reads
and provider functions with this environment's credentials: run it with read-only cloud
credentials, on a checkout you trust. The state copy is exported under the workspace lock, so on
PostgreSQL the login needs lock rights (a writer login).

Results: `equal`, `accepted` (every difference is listed in `-accepted FILE`), `differs`, or
`inconclusive` (a refreshed value moved between two runs). Exit 0 for the first two, 2 for the
others. A difference is destructive when one engine deletes or creates where the other does not.
Accepted differences are a JSON list kept in the repository:

```json
[{"address": "aws_s3_bucket.logs", "path": ["tags", "Owner"],
  "reason": "set by a tag policy after apply", "accepted_by": "alice",
  "accepted_at": "2026-12-30", "reference": "1.11.5"}]
```

An entry without `path` covers the whole address; `reference` (optional) limits it to that
OpenTofu version, so leave it out to accept a difference against any. An entry that matches nothing is warned about
as stale. In CI, keep the mirror current and verify on each run:

```bash
oxid sync && oxid migration verify -reference-version 1.11.5 -accepted accepted.json
```

The first passing verify moves the record to `shadow_verified`. A `verify` on a workspace with no
record records nothing.

**Freeze**, by a person, after stopping every Terraform writer (for s3: a bucket policy that
denies `s3:PutObject` on the state key, and the CI jobs that run `terraform apply` turned off):

```bash
oxid migration freeze -paused "deploy-prod pipeline disabled; bucket policy denies PutObject"
```

```text
  note: A later `oxid sync` needs `oxid migration verify` again before `oxid migration cutover`.

  ✓ Frozen: workspace migration 6f0c... is source_frozen.
```

`-paused` says in words what was stopped; `-by NAME` says who did (default: the run's actor). The
freeze records the source's version (for s3, the object's version id or ETag). A verify after the
freeze that does not pass drops the freeze (back to `shadow_verified`): fix the difference,
verify, and freeze again.

**Cut over**, by a person:

```bash
oxid migration cutover -reference-version 1.11.5
```

In order, refusing at the first step that fails: the record is frozen and current; no oxid older
than 0.11.4 ran on the workspace recently; the database is not a SQLite file in CI; the final
sync reads the same source version the freeze recorded; the verify at that serial passes; oxid's
plan with refresh has no changes; the source is still at that version when the take-over starts.
The take-over is an `apply -take-over` with no changes.

```text
  ✓ Cut over: oxid owns the workspace: workspace migration 6f0c... is oxid_owned.
```

A cutover that fails after the final sync leaves the record at `final_sync` or
`cutover_verified`: run it again and it resumes, also after a crash once the take-over committed
(it finds its own take-over run and records `oxid_owned`). Or `oxid migration abort`.

**After the cut-over**, keep the `backend "s3"` block. oxid watches the old backend on every
write, `plan`, `drift` and `status`: a metadata call (s3 `HeadObject`, gcs object metadata,
azurerm blob `HEAD`, HCP's current state version) or, for http, pg and local, a read of the body.
The watch gives up after 10 seconds (`OXID_SOURCE_WATCH_TIMEOUT`). It detects a stray Terraform
write; it does not prevent one.

| The watch finds | oxid does |
|---|---|
| the same version | nothing |
| another version | the record moves to `source_written`; writes are refused (`source_written`); `plan` and `drift` warn and go on |
| no state there | warns `source_gone`, naming `oxid migration retire` |
| it cannot read it (deadline, credentials) | warns and goes on |
| not enough settings to find it | warns that the watch is blind for the workspace |

A runner without the old backend's credentials warns on every run. Once the old backend is
decommissioned or archived, end the watch:

```bash
oxid migration retire -attest "state bucket archived, Terraform writers removed"
oxid migration status            # the record, the watch, the last 10 events and verifies
```

### After a Terraform write: `reconfirm`

When the record is `source_written`, look at what Terraform wrote (`tofu state pull`), then one of:

- `oxid migration reconfirm -reference-version 1.11.5`: the new source state holds the same
  resources and outputs as oxid's, a verify on it passes, and oxid's plan has no changes. The
  record goes back to `oxid_owned` with the new version. Otherwise it is refused (`noop_plan`),
  naming `-adopt-source`.
- `oxid migration reconfirm -adopt-source -reference-version 1.11.5`: Terraform's write is taken
  as the truth. The source must have oxid's lineage and a higher serial. It is written into the
  workspace (which stays oxid's), verified, and the record goes back to `oxid_owned`; the plan
  summary shows what oxid would change back. When the source lacks resources oxid holds, or
  holds them otherwise, it is refused (`source_differs`, listing them) unless `-accept-source`.
- `oxid migration handback`, to give the workspace back to Terraform; or `retire`, only when the
  source is gone or cannot be read.

### Handing back

From `oxid_owned` or `source_written`, by a person:

```bash
oxid migration handback -out=oxid.tfstate
tofu state push oxid.tfstate
oxid sync
```

`handback` refuses while an oxid older than 0.11.4 ran recently; takes the workspace lock (so it
is refused, `lock_held`, while an apply runs; `-lock-timeout` waits); refuses while operations
are unfinished (`pending_operations`); records `hand_back_pending`; and exports the current state
as `oxid state export` does (encrypted for the `encryption` block unless `-unencrypted`). From
`source_written` the export's own check refuses, since Terraform wrote: pass `-force` once you
have decided oxid's state is the one to hand back. With `-json`, `-out` is required. Always give
`-out`: without it the export goes to standard output with the closing line after it.

From `hand_back_pending` every oxid write is refused until the push is synced. The `oxid sync`
that ends it must read the configured backend (not a file or standard input) and find oxid's
export as pushed, or a higher serial of its lineage (Terraform wrote on top of the push). In the
second case, when the source lacks objects oxid holds or holds them otherwise, the sync stops
(`source_differs`, listing them in `details.missing` and `details.differing`) until a person
compares the two and runs `oxid sync -accept-source`. Then the record is `source_owned` and the
workspace is a mirror again.

- An interrupted export (a write error, a killed process): run `oxid migration handback -out=...`
  again. It exports again and moves nothing.
- A change of mind before the push: `oxid migration handback -cancel` goes back to `oxid_owned`.
  It is refused when the source moved from what oxid took over (the push may have landed: push
  and sync instead), when the source cannot be checked, and when the handback began in
  `source_written`, and when the source holds no state (Terraform may be writing to another
  backend): a person who checked passes `-source-gone-ok` (refused in agent mode).
- A 0.11.3 `oxid sync` after the push mirrors the state but cannot end the record: the next 0.11.4
  `oxid sync` or `oxid migration status` records `source_owned`.

### Refusals and how to recover

Every refusal says what failed and what was left: nothing was changed, except after a
`cutover`'s final sync, which stays committed (the record at `final_sync` or `cutover_verified`;
run `cutover` again to resume, or `abort`). `migration_precondition` names the step in
`details.precondition`:

| Precondition | Means | Recover |
|---|---|---|
| `state` | the record is not in the state this command needs (or there is none) | follow the order assess, verify, freeze, cutover; `status` shows where it is |
| `record_current` | the workspace was written after the record's last event (a sync, an apply) | `verify` again; a passing verify makes the record current |
| `attestation` | no freeze attestation | `oxid migration freeze -paused TEXT` |
| `old_runner` | an oxid older than 0.11.4 ran on the workspace recently (run history; on PostgreSQL also a write the database saw from it) | upgrade every runner, then wait until the date the message gives (below) |
| `sqlite_ci` | the cutover runs in CI on a SQLite file | cut over from the shared PostgreSQL database |
| `fingerprint` | the source moved since the freeze or the final sync, cannot be read, or these settings name another state | stop the writer, then `abort`, `assess`, `verify`, `freeze`; pass the same `-backend-config` flags as `init` |
| `verify` | the verify did not pass | fix the difference, or accept it with a reason in `-accepted FILE` |
| `noop_plan` | oxid's plan with refresh has changes | apply them first; for `reconfirm`, `-adopt-source` |
| `pending_operations` | unfinished provider operations or errored files | `oxid state pending inspect`, `reconcile`, `oxid state recover` ([recovery](state-and-safety.md#unfinished-operations-inspect-and-reconcile)) |
| `source_differs` | Terraform's state lacks or changes objects oxid holds | compare `tofu state pull` with `oxid state list`; a person passes `-accept-source` |
| `transition` | the record may not move between those two states (`details.from`, `details.to`) | `status`, then the step the record is at |

Other codes:

| Code | Means | Recover |
|---|---|---|
| `migration_in_progress` | a write during `hand_back_pending`, or a bare `-take-over`, `init -adopt-lineage` or `workspace delete` during a migration | push and `oxid sync`, or `handback -cancel`; `cutover` or `abort` |
| `source_written` | Terraform wrote the old backend after the cut-over | `reconfirm`, `reconfirm -adopt-source`, `handback`, or `retire` when the source is gone |
| `verify_reference` | no usable OpenTofu reference | `-reference-version 1.11.5` or `1.12.16` |
| `record_changed` | another command moved the record meanwhile | run the command again |

`state recover` and `state pending reconcile` are allowed in `source_written`, so recovery is
never blocked.

**The old-runner window.** `freeze`, `cutover` and a first `handback` look at the workspace's
runs: a run by an oxid older than 0.11.4 (or with no version recorded) refuses until 7 days after
its last run or, for a workspace that runs less often, twice the longest gap between its runs in
the last 90 days (at most 180 days). The message gives the date. On PostgreSQL, a write by an
older oxid that the database saw in the last 7 days refuses too, naming the login. Do not delete
runs to get past it: runs decide whether a workspace is a mirror.

### Many workspaces: `bulk`

An inventory is JSON lines:

```json
{"name": "net-prod", "dir": "envs/prod/net", "workspace": "net-prod"}
{"name": "app-prod", "dir": "envs/prod/app", "workspace": "app-prod"}
```

```bash
oxid migration bulk assess -inventory inventory.jsonl
oxid migration bulk verify -inventory inventory.jsonl -reference-version 1.11.5
oxid migration bulk cutover -inventory inventory.jsonl -canary net-prod -reference-version 1.11.5
```

Each entry runs as `oxid -chdir <dir> migration <step> -json` with `OXID_WORKSPACE` set to its
`workspace` (an oxid workspace; a relative `dir` is relative to the inventory file), at most
`-concurrency N` at a time (default 4). `-canary NAME` (default: the first entry) runs alone
first. A failure stops the rest: nothing new starts, running ones finish. For `cutover` an entry
that needs attention (exit 2) counts as a failure; for `assess` and `verify` it is reported and
the run goes on. `-backend-config`, `-reference`, `-reference-version` and `-accepted` are given
to every entry. Exit 0 when every entry succeeded, 2 when any needs attention, 1 when any failed.

### Known limits

- Only OpenTofu 1.11 and 1.12 are references; Terraform is not.
- The watch detects a Terraform write after the cut-over on the next oxid run; it cannot stop
  one. Keep the writers stopped.
- On SQLite, the guard inside each commit compares times from each runner's clock: a SQLite file
  shared between machines with skewed clocks can misorder them. Use PostgreSQL for a team.
- `terraform_remote_state` data sources read what they name in both engines during `verify`;
  one that names the workspace's own backend is a read of it, and the report notes it.

## SSH provisioners and the SSH agent

From 0.11.1 oxid runs `remote-exec` and `file` over SSH, and logs in with your SSH agent as
OpenTofu does (`agent`, or `SSH_AUTH_SOCK` set). Unlike OpenTofu, it never forwards the agent to
the server: a remote script that uses your keys from there (`git clone git@...` over SSH, `ssh`
to a third host) fails under oxid. Give the server its own credential instead: a deploy key
uploaded with `file`, an HTTPS clone with a token, or a key the machine image already has.

## Upgrading from oxid 0.11.3

0.11.4 needs no numbered schema migration (the schema stays at 13), and 0.11.3 and 0.11.4
runners can share one database. Upgrade every runner that shares a database anyway, before the
first `oxid migration` command: the guided commands refuse to freeze, cut over or hand back
while a 0.11.3 runner has run on the workspace recently, and 0.11.3 does not honour what they
record.

What 0.11.4 adds to a database: the tables `migration_records` (both backends), `plan_keys` and
`client_sightings` (PostgreSQL), created when a 0.11.4 writer opens it; on SQLite, a
`<database>.plan-keys/` directory and a `<database>.integrity-checked` file next to the database;
on PostgreSQL, write functions version 4, which keep every version 3 function 0.11.3 calls.

**PostgreSQL: run `oxid state migrate` with 0.11.4 first**, as the owner of oxid's tables, at a
quiet time (creating the tables briefly blocks writes to `workspaces`). Until then:

- after `setup-roles`, every writer login that is not a member of the owner role is refused its
  first 0.11.4 write (`migration_required`, naming `oxid state migrate`); before `setup-roles`,
  every login that does not own oxid's tables is;
- `plan -out` is refused (`migration_required`): the plan key function does not exist yet;
- read-only commands (`plan`, `show`, `query`, `output`, ...) still read; from 0.11.4 they never
  change the schema, and refuse a pending numbered migration instead of applying it.

Then run `oxid state setup-roles` with 0.11.4 again if you use enforced writes: 0.11.3's
`setup-roles` refuses a version 4 schema (it finds functions it did not make), and a plan-only
group that 0.11.3's `grant-writer -plan-only` makes cannot run `plan -out` until
`grant-writer -plan-only` runs with 0.11.4.

**Mixed versions on one database.**

| | 0.11.3 does | 0.11.4 does |
|---|---|---|
| Migration records | ignores them; `oxid query` on SQLite shows the table | follows them |
| A write during `hand_back_pending` or `source_written` | on SQLite it goes through (SQLite has no server-side guard); on PostgreSQL the version 4 functions refuse it (`OXW10`); a sync or export goes through on both | refuses it, except a sync or export |
| `workspace delete` of a workspace with a migration record | fails on the record and deletes nothing | refuses during a migration; deletes an `assessed` or ended record with the workspace |
| Saved plans | refuses 0.11.4's `oxid-plan-v2` files | refuses 0.11.3's `oxid-plan-v1` files |
| Key rows | ignores `successor` on retired rows; its `rotate-key` drops it | accepts 0.11.3's steady-state rows |
| `oxid sync` after a handback's push | mirrors it, but cannot end the record | ends it on the next `oxid sync` or `oxid migration status` |
| Quarantine, the downgrade refusal, the watch | not applied | applied |

Plans never cross versions: an `oxid plan -out` made by one version is refused by the other.
Plan again after the upgrade. Rotate encryption keys with 0.11.4 only: after a 0.11.3
`rotate-key`, a workspace whose key comes from a key service (KMS, OpenBao, external) and has a
retired key row is refused at the next unlock (`key_succession_unverified`) until
`oxid state encryption rekey` ([encryption](encryption.md#key-succession)).

**Saved plans (`oxid-plan-v2`).** A saved plan now binds the configuration and each variable value
with keyed commitments (HMAC-SHA-256) instead of plain SHA-256 digests, so a plan file no longer
reveals a short or guessable variable value, and the whole file carries a MAC. The key is derived
from the workspace's data key when encryption is on (any login that opens the key can `plan -out`).
Without encryption it is a random key per workspace: on SQLite in
`<database>.plan-keys/<workspace id>` (owner-only; for `.oxid/oxid.db`,
`.oxid/oxid.db.plan-keys/`), on PostgreSQL in the private table `plan_keys`, made by the first
`plan -out` of a writer or planner login. Back up the `.plan-keys` directory with the database: restored without it,
earlier plans are refused as stale (`saved_plan_mismatch`); plan again. A CI job that carries
only the database file between plan and apply must carry `.oxid/oxid.db.plan-keys/` too, and
anyone who can download that artifact holds the plan key: in CI prefer PostgreSQL or encryption
at rest. A key file that others can read is made private with a warning (if others could read
it, delete it and plan again); one others can write is refused. On PostgreSQL a planner login
needs `oxid_plan_key`, which 0.11.4's `setup-roles` and `grant-writer -plan-only` grant.

Other behaviour changes are listed in the [CHANGELOG](../CHANGELOG.md).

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
