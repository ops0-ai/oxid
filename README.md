# oxid

**Infrastructure as code for AI agents.** Every change is locked per resource, attributed to the
agent that made it (`OXID_AGENT_ID`; from 0.9.0-rc.1 also detected, plus the person or CI job), and queryable in SQL.

[![CI](https://github.com/ops0-ai/oxid/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/ops0-ai/oxid/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/ops0-ai/oxid?style=flat-square&color=blue)](https://github.com/ops0-ai/oxid/releases)
[![License](https://img.shields.io/badge/license-Apache--2.0-green?style=flat-square)](LICENSE)

Docs: [oxid.sh/docs](https://oxid.sh/docs) (0.8.0; the 0.9.0 release candidate's docs are at
[oxid.sh/docs/0.9.0-rc.2](https://oxid.sh/docs/0.9.0-rc.2))

![Two AI agents share one oxid workspace: both apply at once to different resources, the second agent is refused on the same resource and told who holds it, a stale saved plan is refused, and oxid query shows who did what and why](examples/agents/demo.gif)

*Real runs of oxid 0.9.0-rc.2 ([examples/agents/demo.tape](examples/agents/demo.tape)); output is
filtered to the key lines, and the lock holder's pid and host id are masked.*

oxid is an open-source (Apache-2.0) engine that runs Terraform and OpenTofu configurations with the
same providers, from one binary, and keeps state in SQLite or PostgreSQL instead of a state file. It
is for teams where AI agents, CI jobs and people change the same infrastructure. Database state is
the reason it works: each resource is a versioned row, so a run locks only the rows it changes, and
every run is recorded in a table you can query. oxid is pre-1.0. The stable release, 0.8.0, runs
many Terraform and OpenTofu configurations unchanged (check yours with `oxid plan`), and oxid has
been tested live with the AWS and Google Cloud providers. Provisioners and ephemeral values are not
supported yet. Run provenance (`--reason`, agent and CI detection) is new in the 0.9.0-rc.1 release
candidate.

Two agents share one workspace in [examples/agents](examples/agents) (oxid 0.9.0-rc.1, no cloud
account). This is real output, shortened (`...` marks cut lines; the host name and host id are
replaced with `<host>` and `<host-id>`):

```text
$ ./examples/agents/demo.sh
...
=== 1. agent-a rotates the token while agent-b adds a cache, at the same time
...
  [agent-a] Apply complete! Resources: 2 added, 0 changed, 2 destroyed. Total time: 5s.
...
  [agent-b] Apply complete! Resources: 2 added, 0 changed, 0 destroyed. Total time: 5s.
Both succeeded. Their runs, from the state database:
AGENT_ID | STATUS    | STARTED_AT                       | COMPLETED_AT
---------+-----------+----------------------------------+---------------------------------
agent-b  | succeeded | 2026-12-21T04:22:43.244899+00:00 | 2026-12-21T04:22:48.250148+00:00
agent-a  | succeeded | 2026-12-21T04:22:43.253984+00:00 | 2026-12-21T04:22:48.339542+00:00

(2 rows)
The two runs overlapped for 5.0s.

=== 2. both agents rotate the token: the second is refused
...
  [agent-b] Error: Error acquiring the state lock: random_password.api_token is locked by demo@<host> pid=68251 host=<host-id> id=68a79f4e agent=agent-a since 2026-12-21T04:22:48.415741+00:00. ...
...
=== 4. who did what: oxid query
AGENT_ID | OPERATION | STATUS    | ERROR_CODE | REASON                              | HOSTNAME
---------+-----------+-----------+------------+-------------------------------------+---------
setup    | apply     | succeeded | NULL       | first token                         | <host>
agent-b  | apply     | succeeded | NULL       | add a cache                         | <host>
agent-a  | apply     | succeeded | NULL       | rotate the api token                | <host>
agent-a  | apply     | succeeded | NULL       | rotate the api token again          | <host>
agent-b  | apply     | refused   | lock_held  | rotate the api token after an alert | <host>
agent-a  | plan      | succeeded | NULL       | publish the app config              | <host>
agent-b  | apply     | succeeded | NULL       | grow the cache                      | <host>
agent-a  | apply     | refused   | plan_stale | publish the app config              | <host>
agent-a  | plan      | succeeded | NULL       | publish the app config              | <host>
agent-a  | apply     | succeeded | NULL       | publish the app config              | <host>

(10 rows)
...
PASS: every expectation held (17s).
```

## What you get

### 1. Per-resource locks (0.8)

Each apply locks only the resources it changes, all at once or not at all. Agents changing different
resources don't block each other. An agent that needs a resource another run holds is refused at
once, and the error names the holder (the agent's `OXID_AGENT_ID`). With `-lock-timeout=5m` it waits
for the lock instead, and is then refused as `plan_stale` if the holder changed that resource: it
must plan again. An apply whose plan went stale, because another run changed a resource it changes
or reads, is refused, and the error gives the command to plan again. Refusals are recorded as runs
with `error_code` `lock_held` or `plan_stale`.

Limits: an apply that reads a resource another run is changing is refused. A full `oxid destroy`,
`sync`, `import tfstate` and some `state` commands lock the whole workspace. Plans take no locks. On
SQLite, the runs must be on one machine; agents on different machines need PostgreSQL. An apply
plans every resource in the configuration, so agents that each own a few resources should apply with
`-target` (as the demo does), or one agent's apply can undo another's change.

### 2. Every run attributed and queryable

A run row is written by an `apply` or `destroy` that changes something or is refused, by `sync`
and by `import tfstate`. 0.9.0-rc.1 adds `plan -out`, `import ADDRESS ID` and `state rm`. A plain
`plan`, and an apply with nothing to change, record no row.

- **0.8:** set `OXID_AGENT_ID` and it is written on every lock and in `runs.agent_id`, refused runs
  included, with `runs.error_code` saying why a run failed or was refused.
- **0.9.0-rc.1:** every run row also records who or what started it. `--reason "..."` (or
  `OXID_REASON`) is stored in `runs.reason`. The agent is taken from `OXID_AGENT_ID` or `AI_AGENT`,
  or detected from the variables Claude Code, Gemini CLI, Cursor and Codex set. CI systems are
  detected from their own variables (GitHub Actions, GitLab CI, Jenkins, CircleCI, Buildkite and
  others), with the run URL and commit. The OS user and host name are recorded too, and
  `initiator_kind` says `agent`, `ci`, `human` or `unknown`.
  [Every column](docs/commands.md#run-provenance-who-and-what-ran-it).
- **0.9.0-rc.1, AWS and Google providers only:** find a run's API calls by its tag. oxid gives
  providers `oxid-invocation/<invocation_id>` to add to their user agent, and `runs.invocation_id`
  holds the id. Search CloudTrail (`userAgent`) or GCP audit logs (`callerSuppliedUserAgent`) for
  that string. `OXID_NO_USER_AGENT_TAG=1` turns it off.

This is **attribution, not authentication**. Anyone who can start oxid can set these variables, and
anyone who can write the state database can change its rows. For records you can rely on, give
each agent its own PostgreSQL login (0.9.0-rc.1 records it in `runs.db_user`) and its own cloud
role, and check the cloud's audit log.

### 3. Your state in SQLite or PostgreSQL, with read-only SQL (0.8)

State lives in `.oxid/oxid.db` (SQLite) or in PostgreSQL (`OXID_DATABASE_URL`), with one versioned
row per resource, a history row for every change, and a row for every run and lock. `oxid query`
runs SQL over it: `SELECT` and `WITH` only, on a redacted copy (SQLite) or as a read-only role
(PostgreSQL, set up with `oxid state setup-query-role`). Sensitive values read
`(sensitive value)`. `oxid query --schema` lists the tables and columns. `oxid history <address>`
shows every change to one resource.

Not masked: `plan --json`, `show --json`, saved plan files, error messages and the database file
itself. Keep them out of chat transcripts and commits. As in OpenTofu, a value a
provider computes from a secret (such as `terraform_data.output`) is masked only when the provider's
schema marks it sensitive, so it can show in `oxid query`, `oxid state show` and history.

## Quickstart (no cloud account)

Prerequisites: macOS or Linux (x86-64 or ARM64), and network access to registry.terraform.io for
the provider download. This uses the `random` provider, so nothing is created outside the
directory. Windows is not supported.

### Install

```bash
curl -fsSL https://raw.githubusercontent.com/ops0-ai/oxid/main/install.sh | bash
```

This installs the latest stable release (0.8.0) to `/usr/local/bin`, or `~/.local/bin` when that is
not writable, after checking the archive against the release's `.sha256` file. Set
`INSTALL_DIR=...` to choose the directory, or `OXID_VERSION=v0.9.0-rc.1` for the release candidate:

```bash
curl -fsSL https://raw.githubusercontent.com/ops0-ai/oxid/main/install.sh | OXID_VERSION=v0.9.0-rc.1 bash
```

Or with Homebrew (stable releases only):

```bash
brew install ops0-ai/tap/oxid
```

Or download a binary and its `.sha256` from the [releases page](https://github.com/ops0-ai/oxid/releases).
Releases are checksummed, not signed. To build from source you need Rust 1.93+ and `protoc`, then
`cargo build --release`. (`cargo install oxid` installs an unrelated crate.)

### Plan, apply, query (0.8.0 and later)

```bash
mkdir oxid-quickstart && cd oxid-quickstart
cat > main.tf <<'EOF'
variable "prefix" {
  default = "web"
}

resource "random_pet" "server" {
  prefix = var.prefix
}

resource "random_password" "db" {
  length = 20
}
EOF

oxid init
oxid plan
OXID_AGENT_ID=my-agent oxid apply -auto-approve
oxid query "SELECT agent_id, operation, status FROM runs"
oxid query "SELECT address, attributes_json->>'result' AS result FROM resources"
oxid plan -detailed-exitcode; echo "exit $?"
```

Output from oxid v0.8.0 (the pet name will differ, and newer `random` provider versions may be
installed):

```text
$ oxid init
  → Using SQLite backend (.oxid/oxid.db)
  + hashicorp/random (.oxid/providers/registry.terraform.io/hashicorp/random/3.9.1/terraform-provider-random_v3.9.1_x5)

✓ Downloaded 1 provider(s).
✓ Project initialized successfully.

$ OXID_AGENT_ID=my-agent oxid apply -auto-approve
...
Plan: 2 to add, 0 to change, 0 to destroy.

random_pet.server: Creating...
random_password.db: Creating...
random_pet.server: Creation complete after 0s [1/2] [id=web-easy-redbird]
random_password.db: Creation complete after 0s [2/2] [id=none]

Apply complete! Resources: 2 added, 0 changed, 0 destroyed. Total time: 0s.

$ oxid query "SELECT agent_id, operation, status FROM runs"
  → Using SQLite backend (.oxid/oxid.db)
AGENT_ID | OPERATION | STATUS
---------+-----------+----------
my-agent | apply     | succeeded

(1 rows)

$ oxid query "SELECT address, attributes_json->>'result' AS result FROM resources"
  → Using SQLite backend (.oxid/oxid.db)
ADDRESS            | RESULT
-------------------+------------------
random_pet.server  | NULL
random_password.db | (sensitive value)

(2 rows)

$ oxid plan -detailed-exitcode; echo "exit $?"
  → Using SQLite backend (.oxid/oxid.db)
random_pet.server: Refreshing state... [id=web-easy-redbird]
random_password.db: Refreshing state... [id=none]

No changes.

exit 0
```

`oxid plan` prints the plan that `apply` shows at `...` above, and changes nothing.

### Say why (0.9.0-rc.1)

`--reason` and the provenance columns need 0.9.0-rc.1. On 0.8.0, `--reason` is refused as an
unknown argument. The output below comes from running the whole quickstart above on 0.9.0-rc.1. If
you ran it on 0.8.0, the first row shows `NULL` in `initiator_kind`, because 0.8.0 did not record
it. Running 0.9.0-rc.1 upgrades the state database, and 0.8.0 can no longer open it.

```bash
OXID_AGENT_ID=my-agent oxid apply -auto-approve -var prefix=api --reason "rename the server"
oxid query "SELECT agent_id, initiator_kind, operation, status, reason FROM runs ORDER BY started_at"
```

```text
$ OXID_AGENT_ID=my-agent oxid apply -auto-approve -var prefix=api --reason "rename the server"
...
Plan: 1 to add, 0 to change, 1 to destroy.

random_pet.server: Replacing...
random_pet.server: Replacement complete after 0s [1/1] [id=api-alive-dodo]

Apply complete! Resources: 1 added, 0 changed, 1 destroyed. Total time: 0s.

$ oxid query "SELECT agent_id, initiator_kind, operation, status, reason FROM runs ORDER BY started_at"
  → Using SQLite backend (.oxid/oxid.db)
AGENT_ID | INITIATOR_KIND | OPERATION | STATUS    | REASON
---------+----------------+-----------+-----------+------------------
my-agent | agent          | apply     | succeeded | NULL
my-agent | agent          | apply     | succeeded | rename the server

(2 rows)
```

### Clean up

Everything is in the directory: the state in `.oxid/oxid.db`, the provider in `.oxid/providers/`,
and `.terraform.lock.hcl`. Nothing was created in a cloud, so there is nothing to destroy.

```bash
cd .. && rm -rf oxid-quickstart
```

### On your own project

```bash
cd your-terraform-project/
oxid init      # download and verify providers, import existing Terraform state
oxid plan      # preview changes
oxid apply     # apply them
```

`oxid init` imports existing Terraform state into the `default` workspace (other workspaces with
`oxid import tfstate`). For a team, point oxid at PostgreSQL:
`export OXID_DATABASE_URL=postgres://...` ([details](docs/postgresql.md)). For agents and CI:
[flags, JSON output and exit codes](docs/agents.md).

## Run the agents demo

[examples/agents](examples/agents) runs two agents against one SQLite workspace: changes to
different resources at the same time, a conflicting change refused with the holder's name, a stale
saved plan refused, and an `oxid query` of who did what. It needs oxid 0.9.0-rc.1 and no cloud
account, takes about 17 seconds once the providers are cached, and exits non-zero if any
expectation fails. Run it from a clone of this repository, with 0.9.0-rc.1 installed:

```bash
curl -fsSL https://raw.githubusercontent.com/ops0-ai/oxid/main/install.sh | OXID_VERSION=v0.9.0-rc.1 bash
git clone https://github.com/ops0-ai/oxid.git && cd oxid
./examples/agents/demo.sh
```

## How it works

```mermaid
flowchart LR
  cfg[".tf / .tofu files"] --> eval["Parser and evaluator"]
  eval --> planner["Planner: resource graph"]
  planner <-->|"gRPC, plugin protocol 5 or 6"| prov["Terraform providers"]
  planner --> apply["Apply: lock the resources it changes, check the versions of what it changes and reads"]
  apply <-->|gRPC| prov
  apply <--> db[("State database: SQLite or PostgreSQL. Resources with versions, history, runs, locks")]
  db --> query["oxid query: read-only SQL"]
```

1. oxid parses the configuration itself and starts each provider as a plugin, talking to it over
   gRPC. There is no `terraform` or `tofu` binary underneath.
2. The planner reads each resource's row, and its version, from the state database.
3. Apply takes a lock row for each resource it will change, in one transaction: all or none. A
   resource another run holds refuses the run (`lock_held`). Then it checks that nothing it changes
   or reads has a newer version than the plan saw (`plan_stale`). The resources a change reads are
   not locked, so they are checked again just before that change is made.
4. Each change is written to a journal before the provider call, then saved as the resource's new
   row with a history row, under the run's id. After a crash, the next run lists what may exist
   but is not in state.
5. Locks are released when the run ends. A running apply renews them. A crashed run's locks are
   taken back by the next run on the same host, and expire after 10 minutes on other hosts.

More: [state, guardrails and crash safety](docs/state-and-safety.md).

## Workspace lock vs per-resource lock

Terraform and OpenTofu backends lock a workspace's whole state for a run. oxid locks resources.

| | Workspace lock | oxid per-resource lock |
|---|---|---|
| What an apply locks | The whole state | The resources it changes |
| Two applies on different resources | The second waits or is refused | Both run |
| Two applies on the same resource | The second waits or is refused | The second is refused with the holder's name, or waits with `-lock-timeout` and then must plan again if the resource changed |
| An apply that reads a resource another run is changing | The second waits or is refused | Refused |
| Full destroy, `sync`, `import tfstate`, some `state` commands | Whole state | Whole workspace |

Per-resource locks help only when runs change different resources. Agents that change the same
resources still take turns.

## Compatibility

What works: `.tf`, `.tf.json`, `.tofu` and `.tofu.json` files, `.tfvars`, modules (local,
registry, git, https), Terraform providers over plugin protocols 5 and 6 from registry.terraform.io
or registry.opentofu.org, and import of existing Terraform state. oxid follows OpenTofu 1.11.5's
language.

Our latest internal module corpus run (not published) used oxid 0.7.1 and plans only: of 74
example configurations from 42 widely used registry modules, planned offline, 20 gave the same plan
as OpenTofu 1.11.5, 14 planned with differences, 27 were refused by oxid, and 13 failed in both. 0.8.0 fixed the causes of the wrong
plans and of five kinds of refusal; the corpus has not been re-run on 0.8 or 0.9 yet.

What doesn't work yet (oxid stops with an error naming it): provisioners, `ephemeral` blocks,
variables and outputs, `check` and `import` blocks, override files, and a few module sources. The
known differences from OpenTofu are under "Known limits" in the [CHANGELOG](CHANGELOG.md#known-limits).
Run `oxid plan` on your configuration before relying on it.

Full list: [docs/compatibility.md](docs/compatibility.md).

## Status and limits

- **Pre-1.0.** Expect changes between minor versions; read the [CHANGELOG](CHANGELOG.md) before
  upgrading. 0.9.0-rc.1 moves the state schema to version 10, which 0.8 refuses to open, so upgrade
  every runner that shares a state together.
- **Run provenance and the audit-log tag are in a release candidate** (0.9.0-rc.1), not in stable
  0.8.0.
- **OpenTelemetry export is experimental** (0.9.0-rc.1): names may change.
- **Providers tested live: AWS and Google Cloud.** Azure has not been tested live.
- **Identity is attribution, not authentication**, as above.
- **No Windows build.** Release binaries are checksummed, not signed.
- **Across machines, use PostgreSQL.** SQLite state is for runs on one machine.

## Documentation

- [oxid.sh/docs](https://oxid.sh/docs)
- [Using oxid from an agent](docs/agents.md)
- [Commands and features](docs/commands.md)
- [State, guardrails and crash safety](docs/state-and-safety.md)
- [PostgreSQL for teams](docs/postgresql.md)
- [Compatibility](docs/compatibility.md)
- [FAQ](docs/faq.md) and [CHANGELOG](CHANGELOG.md)

## Contributing

Run `oxid plan` against your projects and [open an issue](https://github.com/ops0-ai/oxid/issues)
with what works and what doesn't. Pull requests are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md)
and [AGENTS.md](AGENTS.md).

## License

Apache-2.0. See [LICENSE](LICENSE).

If oxid is useful to you, a star helps other people find it.
