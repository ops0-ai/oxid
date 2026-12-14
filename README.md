<p align="center">
  <h1 align="center">Oxid</h1>
  <p align="center">
    <strong>Infrastructure as a Database (IaaD): run your existing Terraform configs with state kept safely in a real database. The fastest Terraform-compatible engine we've measured.</strong>
  </p>
  <p align="center">
    <a href="https://oxid.sh/docs">Documentation</a> |
    <a href="https://oxid.sh/docs/quickstart">Quick Start</a> |
    <a href="https://oxid.sh/docs/blast-radius">Blast Radius</a> |
    <a href="https://oxid.sh/docs/history">Resource History</a> |
    <a href="https://oxid.sh/docs/logging">Observability</a>
  </p>
  <p align="center">
    <a href="https://github.com/ops0-ai/oxid/releases"><img src="https://img.shields.io/github/v/release/ops0-ai/oxid?style=flat-square&color=blue" alt="Release"></a>
    <a href="https://github.com/ops0-ai/oxid/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-Apache--2.0-green?style=flat-square" alt="License"></a>
    <a href="https://github.com/ops0-ai/oxid/stargazers"><img src="https://img.shields.io/github/stars/ops0-ai/oxid?style=flat-square" alt="Stars"></a>
  </p>
</p>

---

Oxid reads your existing `.tf` files, talks directly to any Terraform provider via gRPC, and stores state in SQLite or PostgreSQL. No Terraform or OpenTofu binary required.

- **State as a database:** one versioned row per resource in SQLite or PostgreSQL, per-resource locks, stale plans refused, every create and delete journaled first so after a crash the next run lists what may exist but isn't in state, secrets masked in output (sensitive outputs encrypted at rest on PostgreSQL), and a read-only role for SQL queries.
- **Speed:** faster than Terraform 1.17.3 and OpenTofu 1.13.11 on every step we measured except init at 1,000 resources, where OpenTofu was 0.01s ahead. A 1,000-resource destroy took 0.21s, against 14.00s and 1.32s (providers making no network calls; against real AWS the gap is mostly in plans). See [Speed](#speed).

```bash
curl -fsSL https://raw.githubusercontent.com/ops0-ai/oxid/main/install.sh | bash
```

## Your Terraform configs, with state in a real database

Oxid runs the same `.tf` files and the same providers as Terraform and OpenTofu. What changes is underneath: every resource is a versioned row, every run locks only what it touches, every download is verified, and anything Oxid can't evaluate stops the run instead of becoming a guess.

```console
$ oxid apply -t aws_instance.api        # agent A
$ oxid apply -t aws_s3_bucket.logs      # agent B, same state, same time
# both run: they lock different rows

$ oxid apply                             # agent C, answered "yes" after A changed it
Error: aws_instance.api changed in state after this plan was made (another run?). Re-run apply.
```

## Speed

Measured against current releases: Oxid 0.5.0, Terraform 1.17.3 and OpenTofu 1.13.11 on an Apple M3 Max (16 cores). Wall-clock seconds on the same generated configuration, providers already cached. 1,000 resources is the median of 5 runs; 5,000 and the dense configuration are one run each. Raw results are in [`bench/results/`](bench/results/).

**1,000 resources**

| step | Oxid | Terraform | OpenTofu | Oxid vs Terraform | Oxid vs OpenTofu |
|---|---:|---:|---:|---:|---:|
| init | 0.07s | 0.62s | 0.06s | 8.9× | 0.9× (OpenTofu 0.01s ahead) |
| first apply | 1.05s | 10.92s | 1.38s | 10× | 1.3× |
| no-op plan | 0.36s | 0.93s | 0.89s | 2.6× | 2.5× |
| no-op plan, refresh off | 0.26s | 0.81s | 0.76s | 3.1× | 2.9× |
| destroy | 0.21s | 14.00s | 1.32s | 67× | 6.3× |

**5,000 resources**

| step | Oxid | Terraform | OpenTofu | Oxid vs Terraform | Oxid vs OpenTofu |
|---|---:|---:|---:|---:|---:|
| init | 0.08s | 1.09s | 0.13s | 14× | 1.6× |
| first apply | 3.51s | 148s | 5.68s | 42× | 1.6× |
| no-op plan | 1.46s | 3.39s | 3.38s | 2.3× | 2.3× |
| no-op plan, refresh off | 0.98s | 2.76s | 2.74s | 2.8× | 2.8× |
| destroy | 0.99s | 238s | 5.11s | 241× | 5.2× |

**1,000 resources, dense `count`/`for_each` cross-references** (`bench/gen.py --dense`)

| step | Oxid | Terraform | OpenTofu | Oxid vs Terraform | Oxid vs OpenTofu |
|---|---:|---:|---:|---:|---:|
| first apply | 1.00s | 9.54s | 2.25s | 9.5× | 2.3× |
| no-op plan | 0.38s | 0.90s | 0.90s | 2.4× | 2.4× |
| no-op plan, refresh off | 0.28s | 0.80s | 0.79s | 2.9× | 2.8× |
| no-op plan, `-target=null_resource.b[0]` | 0.05s | 0.42s | 0.41s | 8.4× | 8.2× |
| destroy | 0.23s | 12.18s | 2.15s | 53× | 9.3× |

The provider here (`null_resource` chains from `bench/gen.py`) makes no network calls, so these numbers measure the engine: parsing, graph walking, provider calls and state writes. Against a real cloud the API calls take most of the time, and the gap narrows. Reproduce with `bench/run.sh 1000 oxid terraform tofu` (add `BENCH_GEN_FLAGS=--dense BENCH_TARGET='null_resource.b[0]'` for the dense run). Every destroy was checked to leave no resources in state.

`-target=b[0]` plans only `a[0]` where Terraform and OpenTofu plan every instance of `a`, so part of the `-target` gap is doing less work.

**Against a real cloud: 50 SSM parameters in AWS Frankfurt (eu-central-1)**

Range over three runs (OpenTofu: two; its third `init` hung downloading the provider). Uses [`bench/aws`](bench/aws/main.tf): `BENCH_SRC=bench/aws bench/run.sh 50 oxid terraform tofu`.

| step | Oxid | Terraform | OpenTofu |
|---|---:|---:|---:|
| init | 0.53–0.56s | 1.17–1.27s | 0.35s |
| first apply | 10.3–30.6s | 12.2–14.2s | 9.4–13.4s |
| no-op plan | 4.67–4.83s | 5.44–5.62s | 5.79–5.85s |
| no-op plan, refresh off | 1.14–1.26s | 2.14–2.31s | 2.09–2.22s |
| destroy | 3.0–14.4s | 12.2–19.8s | 13.4–31.2s |

Here AWS's own API time dominates: apply and destroy wait for AWS to confirm each change, and the three engines overlap from run to run (Oxid's 30.6s apply came from a run where individual creates took 1–5s each). Oxid's no-op plans stay ahead because their engine-side work is smaller. Expect a real-cloud speed-up mainly on plans and large states, not on single slow resources.

## State as a database

One row per resource instead of one JSON file. Terraform and OpenTofu keep a workspace's state as one document behind one lock. Oxid keeps it in SQLite locally or PostgreSQL for teams, with a version on every row.

- **Terraform / OpenTofu:** run A locks the whole state. Run B waits, even if it changes something else.
- **Oxid:** A and B lock only their own rows and run together. Run C wants a row A holds, so C is refused with the holder's name.

| | Terraform / OpenTofu | Oxid |
|---|---|---|
| Stale plans | One lock covers the whole run, so other runs wait while you review the plan. A saved plan is refused if the state changed since. | Other runs keep working while you review. At lock time, apply refuses if any resource it will change has a newer version than the plan saw, including after another run replaced it. |
| Crashed runs | A lock left by a crashed run blocks the whole workspace until it is released (force-unlock, or the database session ending for the pg backend). Objects created just before a crash may never reach state. | A dead run's locks are taken back by the next command on the same host, with a warning; elsewhere they expire after 10 minutes (a live run renews them). `oxid state unlock --run <id>` frees all of a run's locks, `oxid state unlock <address>` one. Every create and delete is journaled first, so after `kill -9` the next run lists what may exist but is not in state and won't create it twice. A failed state write stops the run and saves what it could not write to `.oxid/errored-<run>.json` for `oxid state recover`. Ctrl-C finishes in-flight work, saves it and releases the locks. |
| Asking questions | `terraform show` and `jq`. | `oxid query` runs read-only SQL: SELECT and WITH only, inside a read-only transaction on PostgreSQL, where it can also run as its own reader role. |
| Upgrades | State format versions inside the file. | Versioned, additive migrations. 0.4 databases upgrade in place; an older Oxid refuses a newer schema instead of damaging it. |
| History | Only what your backend keeps. | Every change adds a history row with the attributes after it, plus a workspace lineage and serial. |

## Guardrails

Built for runs nobody is watching. When agents and pipelines apply changes, a wrong guess costs more than a stopped run. Each of these was checked against OpenTofu's behaviour.

- **Verified providers.** Every download is checked against the registry's SHA-256, the GPG-signed `SHA256SUMS` and `.terraform.lock.hcl`. Cached providers are hashed again on every run, so a swapped binary is caught. Zip entries can't escape the cache, and a version string can't become a path.
- **No open provider port.** Oxid connects to each provider over its own Unix socket, as OpenTofu does. Earlier versions relayed through a localhost TCP port that any user on the machine could reach.
- **Fails closed.** Unknown functions, undeclared variables, unsupported blocks, unknown arguments, failed validation rules and wrong variable types stop the plan. `try()` and `can()` don't hide typos.
  ```
  Error: null_resource.a: Unsupported argument: An argument named "trigers" is not expected here.
  ```
- **Secrets tracked by reference.** A value is sensitive when it comes from a sensitive variable or attribute, through any function, local or loop. It's masked in plans, saved plan files, `state show` and logs, and an output that exposes one must say `sensitive = true`.
- **Removed means destroyed.** Resources dropped from config, or a lowered `count`, are planned as deletes and destroyed before anything they depend on is replaced. Adding or removing `count` moves the resource instead of recreating it.
- **A crash is an error, not a hang.** If a provider dies mid-apply, the run fails within seconds and keeps what finished. Integers up to 64 bits reach providers exactly.

## What stays the same

Nothing to rewrite. Oxid reads your `.tf` and `.tf.json` files, `.tfvars` and `TF_VAR_*` variables, and talks to the same providers over tfplugin5 and tfplugin6: any namespace, `registry.terraform.io` or `registry.opentofu.org`, with aliases. `oxid init` imports existing Terraform state. There's no Terraform binary involved, and the license is Apache-2.0.

## Not yet

Where Oxid stops with an error today:

- Modules, `dynamic` blocks and provisioners
- `moved`, `import`, `removed` and `check` blocks
- Some outputs OpenTofu accepts, where Oxid can't tell exactly which part holds a secret

Other limits:

- No registry service discovery or private registry auth
- Integers past 64 bits are approximated
- `oxid init` imports only Terraform's `default` workspace. For each other one, run `terraform workspace select <ws> && terraform state pull > <ws>.tfstate`, then `oxid workspace new <ws> && oxid import tfstate <ws>.tfstate`
- macOS and Linux only

PostgreSQL users with sensitive outputs must set `OXID_STATE_ENCRYPTION_KEY` before their first 0.5 apply.

## Using Oxid from a coding agent

Oxid is built for runs nobody is watching. An agent can:

- install it with `curl -fsSL https://raw.githubusercontent.com/ops0-ai/oxid/main/install.sh | bash`
- apply without a prompt: `oxid apply --auto-approve`
- read machine output: `oxid plan --json`, `oxid output --json`, `oxid query --format json "SELECT ..."` (stdout holds only the JSON; progress goes to stderr)
- branch on exit codes: `oxid plan --detailed-exitcode` and `oxid drift` exit 0 for no changes or drift, 1 for an error, 2 when there are changes or drift; a declined apply prompt exits 1
- name itself in lock messages: set `OXID_AGENT_ID=<name>`, and a blocked run reports which agent holds the lock
- work alongside other agents on one state: runs lock only the resources they change, and an apply whose plan went stale is refused instead of overwriting newer work

## FAQ

**Can Oxid run my existing Terraform configuration?** If it uses only what Oxid supports: it reads the same `.tf` and `.tofu` files and runs the same providers, and `oxid init` imports existing Terraform state. Modules, `dynamic` blocks, `moved`/`import`/`removed`/`check` blocks and provisioners are not supported yet; Oxid stops with an error naming them.

**Does it work with OpenTofu providers and registries?** Yes. Providers from `registry.terraform.io` and `registry.opentofu.org`, in any namespace, over plugin protocols 5 and 6.

**How is this different from the `pg` backend in Terraform or OpenTofu?** That backend stores the whole state as one document in one row behind one lock. Oxid stores one row per resource with a version, so runs that touch different resources proceed in parallel and stale plans are refused.

**Is it faster than OpenTofu?** Somewhat. At 1,000 resources, first apply is 1.3×, a no-op plan 2.5× and destroy 6.3× faster; init is 0.01s slower. Against Terraform 1.17.3 the gap is larger (10× on first apply, 67× on destroy). See [Speed](#speed).

**Is it open source?** Yes, Apache-2.0.

## Get Started

```bash
cd your-terraform-project/
oxid init       # download providers, import existing state
oxid plan       # preview changes
oxid apply      # apply infrastructure
```

Oxid reads your existing `.tf` files, `.tfvars` and `TF_VAR_*` environment variables as they are. Not everything Terraform supports is implemented yet: modules, `dynamic` blocks, `moved`/`import`/`removed`/`check` blocks, provisioners, `replace_triggered_by`, template directives, splat expressions outside references and many built-in functions. Oxid stops with an error naming what it cannot handle rather than planning something wrong, so try `oxid plan` on a configuration before relying on it.

**[Full documentation at oxid.sh/docs](https://oxid.sh/docs)**

## Key Features

The example output below comes from a small configuration of `null`, `random` and `time`
resources.

### Blast Radius Analysis

See which resources depend on one before you change it:

```bash
$ oxid blast-radius random_pet.vpc

💥  Blast radius for random_pet.vpc

  Severity: MEDIUM  (5 resources, 3 levels deep)

  Types: 1 null_resource, 1 output, 2 random_id, 1 time_static

  ▸ Depth 1 — direct dependent (3 resources):
    ~ pet (output)
    ~ random_id.subnet[0]
    ~ random_id.subnet[1]

  ▸ Depth 2 — transitive dependent (1 resources):
    ~ null_resource.cluster

  ▸ Depth 3 — transitive dependent (1 resources):
    ~ time_static.created

  ⚠ Changing random_pet.vpc may affect 5 other resource(s) across 3 level(s).
```

`--reverse` shows upstream dependencies instead:

```bash
$ oxid blast-radius time_static.created --reverse

🔍  Dependencies of time_static.created

  4 upstream dependencies, 3 levels deep
  ...
```

It also takes a resource type (`oxid blast-radius random_id`), `--state` to show only
resources that exist in state, and `--plan` to run it for each resource the current plan
changes.

### Resource Change History

Every change Oxid makes to a resource is recorded. Creates and updates keep the attributes
after the change. A replace is recorded as two entries: a `replace-destroy` (shown as
`-/+ replace`) and a `replace-create` with the new object (shown as `+  replace`). Deletes,
imports and syncs are recorded too, and `state mv` carries a resource's history to its new
address. Sensitive values are stored and shown as `(sensitive value)`, as in `state show`.

```bash
$ oxid history time_sleep.wait

📋  Change history for time_sleep.wait

  2026-12-13T19:28:36.948055+00:00 ~  update (6m ago)
    id: 2026-12-13T19:26:33Z

  2026-12-13T19:26:46.730405+00:00 ~  update (8m ago)
    id: 2026-12-13T19:26:33Z

  2026-12-13T19:26:33.964392+00:00 ~  update (8m ago)
    id: 2026-12-13T19:26:33Z

  2026-12-13T19:26:33.913136+00:00 +  create (8m ago)
    id: 2026-12-13T19:26:33Z


  4 entries shown (use -n 50 for more)
```

For resources that have them, it also prints `tags` and common sizing attributes
(`instance_type`, `cidr_block`, `desired_size`, ...) and the tag and size changes between
entries. `-n` sets how many entries to show and `--json` prints the full records (sensitive
values masked).

Query history with SQL:

```sql
oxid query "SELECT address, action, captured_at FROM resource_history ORDER BY captured_at DESC"
```

### Structured JSON Logging

Write structured logs for Datadog, Splunk, ELK, or OpenTelemetry:

```bash
oxid apply --log-file ./oxid.log
```

Each line is one JSON event. A `resource.apply.complete` event carries the address, type,
resource ID, action and provider; the `apply.summary` event carries the counts and elapsed time:

```json
{"timestamp":"2026-12-13T19:26:46.730509Z","level":"INFO","fields":{"message":"Resource applied successfully","event":"resource.apply.complete","address":"time_sleep.wait","resource_type":"time_sleep","resource_id":"2026-12-13T19:26:33Z","provider":"hashicorp/time","action":"update","workspace":"ec509a73-0c3a-4aa8-b8e3-9b71e3ff73fd"},"target":"oxid::executor::engine"}
{"timestamp":"2026-12-13T19:26:46.730552Z","level":"INFO","fields":{"message":"Apply complete","event":"apply.summary","added":0,"changed":1,"destroyed":0,"failed":0,"skipped":0,"elapsed_secs":0},"target":"oxid::executor::engine"}
```

### Terraform/OpenTofu Log Bridge

Already using Terraform or OpenTofu? Pipe their JSON output through `oxid watch` to get structured logs without changing your workflow:

```bash
terraform apply -auto-approve -json | oxid watch --log-file ./tf.log
tofu apply -auto-approve -json | oxid watch --log-file ./tf.log
```

### SQL-Queryable State

```sql
-- Find all t3.micro instances
oxid query "SELECT address FROM resources WHERE attributes_json->>'instance_type' = 't3.micro'"

-- Resources with an empty tags map
oxid query "SELECT address FROM resources WHERE attributes_json->'tags' = '{}'"

-- Count by resource type
oxid query "SELECT resource_type, COUNT(*) FROM resources GROUP BY resource_type"
```

Columns keep their `SELECT` order, and `WITH ... SELECT` works. Results are JSON values: numbers (PostgreSQL `numeric` as the nearest floating-point number
unless it is an integer), binary columns (`bytea`, SQLite blobs) as lowercase hex, timestamps as
text. A PostgreSQL column of a type oxid cannot show is an error; cast it (`col::text`).

### Smart Apply

Every resource is refreshed and planned, but only resources whose plan has changes are sent
to the provider to apply. Unchanged resources get a `Refreshing state...` line but no apply
call and no apply line. The end of an apply where one of seven resources changed (the
`[7/7]` counter counts every resource in the plan):

```
...
Plan: 0 to add, 1 to change, 0 to destroy.

time_sleep.wait: Updating...
time_sleep.wait: Update complete after 0s [7/7] [id=2026-12-13T19:26:33Z]

Apply complete! Resources: 0 added, 1 changed, 0 destroyed. Total time: 0s.
```

## All Commands

```bash
oxid init                              # download providers, create state, import existing state
oxid init -upgrade                     # allow provider versions other than the locked ones
oxid plan                              # preview changes
oxid plan --detailed-exitcode          # exit 0: no changes, 1: error, 2: changes
oxid plan -out=tfplan                  # save the plan to inspect (apply cannot use it)
oxid show tfplan                       # show a saved plan
oxid apply                             # apply changes (exit 1 if you decline)
oxid destroy                           # tear down infrastructure
oxid state list                        # list managed resources
oxid state list --filter aws_vpc       # by type (or type=, status=, module=)
oxid state show <address>              # show resource details
oxid state rm <address>                # forget a resource without destroying it
oxid state mv <from> <to>              # move a resource to a new address
oxid state unlock <address>            # release a lock left by a crashed run
oxid state unlock --run <id>           # release every lock of a run (`oxid query "SELECT id, status, holder FROM runs"`)
oxid state recover <file>              # save the objects of .oxid/errored-<run>.json
oxid state pending clear <address>     # forget a journaled create that never happened
oxid state setup-query-role            # PostgreSQL: read-only role for `oxid query`
oxid import tfstate [path]             # import a .tfstate file or the configured backend
oxid import resource <address> <id>    # import one existing resource by its provider ID
oxid query "SQL"                       # query state with SQL (--format table|json|csv; raw values)
oxid blast-radius <resource>           # downstream impact analysis
oxid blast-radius <resource> --reverse # upstream dependency chain
oxid blast-radius --plan               # blast radius for planned changes
oxid history <resource>                # resource change audit trail
oxid drift                             # detect drift (exit 2 when found)
oxid sync                              # sync from an S3 Terraform backend or a local .tfstate
oxid output --json                     # show outputs (Terraform-compatible)
oxid watch                             # watch Terraform/OpenTofu JSON output
oxid graph                             # dependency graph (DOT format)
oxid providers                         # required providers, source and locked version
oxid workspace new|select|list|delete  # workspaces; the selected one applies to other commands
                                       # (`new` switches to it; `delete -force` if it has resources)
oxid validate                          # validate configuration
```

Terraform-style single-dash flags work too: `-auto-approve`, `-out=tfplan`, `-detailed-exitcode`,
`-lock-timeout=30s`, `-input=false`.
The global options `-c`, `-w`, `-p`/`-parallelism=N`, `-lock-timeout=<duration>` (retry a held lock
that long; default `0s`, fail at once) and `-input=false` (never prompt: `apply` and `destroy` then
need `-auto-approve`) go before or after the subcommand.

The workspace a command uses is, in order: `OXID_WORKSPACE`, `TF_WORKSPACE` (both for one process,
checked like `workspace select`, which refuses while either is set), the one `oxid workspace
select` wrote to `.oxid/.workspace`, then `default`.

### Locks and crashes

Runs lock the resources they change, held by `user@hostname pid=N host=<host id> id=<random>`
(plus `agent=` with `OXID_AGENT_ID`) and renewed every 2.5 minutes. A lock whose holder is a dead
process on the same host is released by the next command there, with a warning, and that run is
marked `crashed`; locks held from other hosts expire 10 minutes after their last renewal.
`oxid state unlock --run <id>` releases all of a run's locks.

Before a create or delete is sent to a provider, a `pending_ops` row records it; saving the result
removes it in the same transaction. If oxid is killed in between, the next `plan`/`apply`/`destroy`
lists the address ("it may exist in reality but is not in state"), and `apply` will not create it
again until you `oxid import resource <address> <id>` it or run `oxid state pending clear
<address>`.

If saving state fails mid-apply, the run starts nothing new, lets what is running finish, writes
the objects it could not save to `.oxid/errored-<run_id>.json` (mode 0600), releases its locks and
exits 1 (after Ctrl-C or lost locks it exits as those do, still printing the error). Fix the
cause and run `oxid state recover .oxid/errored-<run_id>.json`, which writes over a row only if
it is still at `expected_version`. The file is JSON:

```jsonc
{
  "format_version": 1,
  "oxid_version": "0.5.0",
  "run_id": "…", "workspace": "default", "workspace_id": "…",
  "error": "the first state write that failed",
  "objects": [{
    "address": "aws_s3_bucket.logs",
    "write": "upsert",            // upsert: save as below; delete: remove the row; none: no row change
    "action": "create",           // the history action
    "resource_type": "aws_s3_bucket", "resource_name": "logs", "provider_source": "hashicorp/aws",
    "index_key": null, "status": "created",   // or "tainted"
    "attributes": { "id": "…" }, "sensitive_attrs": [], "schema_version": 0,
    "private": "<base64>",
    "expected_version": 12,       // the row version the write was checked against (null: no row)
    "old_object": null,           // a create_before_destroy's old object, still to destroy
    "error": "why it was not saved"
  }]
}
```

A provider error that comes with a new object (a create that failed half way) keeps the object
in state as `tainted`; the next plan replaces it.

`oxid query` returns what is stored, unmasked: `resources.attributes_json` holds sensitive
values in plain text, as Terraform state does. Columns sharing a name are kept, the later ones
renamed `name_2`, `name_3`, ... in every format.

Two commands ignore the selected workspace: `oxid query` sees every workspace's rows (filter on
`workspace_id`), and `oxid init` imports existing Terraform state into `default` (only while
`default` is empty and has never run).

## PostgreSQL for Teams

```bash
export OXID_DATABASE_URL="postgres://user:pass@host:5432/dbname"
oxid init   # tables created automatically
```

Tables go in the `public` schema unless `OXID_DATABASE_SCHEMA` names another, so several states
can share one database.

Sensitive outputs are stored encrypted with pgcrypto (`pgp_sym_encrypt`, AES-256) under the
passphrase in `OXID_STATE_ENCRYPTION_KEY`. Set it to a long random secret (e.g.
`openssl rand -hex 32`), the same for everyone who applies to this state, and keep it out of the
database URL. Without it, an apply that has a sensitive output fails at the end (its resources
are saved) and the output is not stored; oxid never stores one in clear text on PostgreSQL. The
key is sent to the database server with each statement that encrypts or decrypts, so whoever can
read the server's statement logs can see it. If the database does not have pgcrypto yet, oxid
creates it in `public` (run `CREATE EXTENSION pgcrypto WITH SCHEMA public` yourself if oxid's
user may not); if it already exists in another schema, oxid uses it there.
Outputs that earlier versions encrypted with a key derived from `OXID_DATABASE_URL` still read, and are
re-encrypted with the new key when next written.

Only outputs are encrypted. Resource attributes (`attributes_json`, including values the provider
marks sensitive such as passwords) are stored as plain JSON on both backends, as in Terraform
state: protect the database (or `.oxid/oxid.db`) accordingly. On SQLite, sensitive outputs are
plain text too.

`oxid query` only runs read-only statements (on PostgreSQL, inside a read-only transaction, with a
statement timeout of 30s, or `OXID_QUERY_TIMEOUT` such as `2min`; the timeout is reliably
enforced only with the login setup below, since under `SET ROLE` a query that switches back to
oxid's user can lift it). `OXID_QUERY_DATABASE_URL` must not log in as oxid's own user. On PostgreSQL it runs only as its
own role, which can read oxid's tables and nothing else: create it once per schema. The strong setup gives the role a
login, so a query runs with no way back to oxid's own database user:

```bash
OXID_QUERY_ROLE_PASSWORD='...' oxid state setup-query-role
export OXID_QUERY_DATABASE_URL='postgres://oxid_query_<database>_<schema>:...@host:5432/dbname'
```

`setup-query-role` creates `oxid_query_<database>_<schema>` (lowercase, other characters as `_`, e.g.
`oxid_query_infra_public`) with `USAGE` on the schema and `SELECT` on oxid's tables in it (not
on other tables in the schema), and lets oxid's user switch to it. With
`OXID_QUERY_DATABASE_URL` set, `oxid query` logs in as that role. The password is sent in an
`ALTER ROLE` statement: if your server logs DDL (`log_statement`), set it with your own tools
instead.

Without a password the role is `NOLOGIN` and `oxid query` switches to it with `SET ROLE`. That
is weaker: a query can switch back to oxid's user through functions that run SQL text, and
although oxid refuses the results when that happens, the query has already run. Without the
role at all, `oxid query` refuses to run on PostgreSQL: oxid's own user can read other schemas
and server catalogs. A name-based denylist of server functions (`pg_terminate_backend`,
`pg_read_file`, `pg_create_physical_replication_slot`, `pg_stat_reset`, `set_config`, ...) is
applied in every case as a backstop. For any database other people can query through oxid, use
the login setup. The SQL, if you prefer to run it yourself:

```sql
CREATE ROLE oxid_query_<database>_<schema> LOGIN PASSWORD '...';   -- or NOLOGIN
GRANT oxid_query_<database>_<schema> TO <oxid user>;
GRANT USAGE ON SCHEMA <schema> TO oxid_query_<database>_<schema>;
GRANT SELECT ON <schema>.resources, <schema>.workspaces, ... TO oxid_query_<database>_<schema>;
```

Re-run it after upgrading oxid, so tables added by new versions are readable. Set
`OXID_QUERY_ROLE_PASSWORD` again when you do: a re-run without it turns the role back to
`NOLOGIN`.

## Contributing

We welcome contributions! Here's how:

- **Try it** - Run `oxid plan` against your Terraform projects and report what works
- **Report bugs** - [Open an issue](https://github.com/ops0-ai/oxid/issues)
- **Test providers** - Try AWS, GCP, Azure, Kubernetes, Cloudflare
- **Submit PRs** - Code contributions welcome

### Build from Source

```bash
# Prerequisites: Rust 1.93+, protoc
git clone https://github.com/ops0-ai/oxid.git
cd oxid
cargo build --release
```

## License

Apache-2.0. See [LICENSE](LICENSE).

---

<p align="center">
  <a href="https://oxid.sh">oxid.sh</a> | Built by <a href="https://ops0.com">ops0.com</a>
</p>
