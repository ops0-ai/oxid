# Design: run provenance and telemetry (0.9.0)

Status: proposed. References are to `main` at b18dfad (0.7.2 unreleased). Ships as 0.9.0, a
minor release, through rc.1, rc.2 and rc.3. The research behind it is the eight 0006 reports
(threat model, audit model, OTEL, initiator, cloud identity, Terraform and OpenTofu parity, run
lifecycle, workflows). Section 12 lists where this design departs from them and why.

The guiding rule comes from the owner: **very stable and reliable, not more features**. Every
part below is the smallest version that does the job. Anything that could fail or slow a run
does not ship.

## 1. Goals and non-goals

**Goal.** Every oxid run records, end to end, who or what started it and which identities it
used:

- the human, AI agent, CI job (with its PR and commit) or machine that started it;
- the OS user and host;
- the cloud accounts, roles and regions its providers were configured with.

The record goes into a `runs` row on SQLite and PostgreSQL, where `oxid query` can read it, as
a CloudTrail-style view of changes. The same fields go to OpenTelemetry (traces and logs) when
a collector is configured, and into the structured log file.

Done means:

1. Every `runs` row written by 0.9.0 carries the provenance columns of section 3. That covers
   apply, destroy, sync, `import tfstate`, refusals, `plan -out` (new), `state rm` (new) and
   `import ADDR ID` (new).
2. `oxid apply plan.bin` records the plan's SHA-256 and who made the plan. This holds even when
   the plan was made in another directory, on another machine, or by another person.
3. Provider processes get a user-agent tag. A run can then be found in CloudTrail and GCP audit
   logs from its `invocation_id`.
4. With `OTEL_TRACES_EXPORTER=otlp` and/or `OTEL_LOGS_EXPORTER=otlp`, oxid exports spans named
   as OpenTofu names them, plus two audit log events, over OTLP http/protobuf.
5. With OTEL off, run time does not measurably change (the bench gate of 10.6.2). Behaviour
   changes in only these stated ways:
   - `--log-file` lines gain `span`/`spans` keys and two audit events (7.5);
   - `plan -out` writes a run row (3.4);
   - a saved-plan apply and `destroy -refresh=false` configure providers before taking the
     locks (5.1).

   With a dead or hanging collector, a run takes at most 2 s longer (the flush cap). No
   collector failure changes an exit code.
6. Canary secrets planted in the environment, flags, variables and provider configuration never
   reach state, `--log-file`, spans or OTEL logs (section 10.4). Collector headers never reach a
   provider's environment.
   - Providers still inherit the rest of oxid's environment, cloud credentials included. They
     need them.
   - Provider stderr shown under `--verbose` or `TF_LOG` is the provider's own output. It is
     unmasked today and stays out of scope.
7. A database from any earlier release (schema 9 or older) upgrades in place on both backends.
   Old rows read NULL in the new columns.

**Non-goals (0.9.0).**

- OTEL metrics.
- Hash chains or signed run records.
- One DB row per provider RPC.
- A prune command. Retention is documented as SQL (section 9).
- Tracing inside providers: no `TRACEPARENT` injected, no gRPC metadata.
- Rewriting user configuration, for example AWS `session_name`/`source_identity`, `default_tags`
  or GCP `request_reason`.
- Caller-identity probes (`aws_caller_identity` and similar). These are future work (section 13).
- OIDC token verification.
- Reading git: no `git` subprocess and no reading `.git/`.
- Parent-process walking.
- Recording argv or the command line.
- A PII-minimizing mode (section 14, Q2).
- Changing the `-json` UI stream.
- Changing `oxid history`, `oxid show` or the text output.

## 2. What is there today (verified on b18dfad)

- **Identity today.** `process_holder()` returns `$USER@hostname pid= host= id=[ agent=]`, and
  `agent_id()` reads `OXID_AGENT_ID` (`src/state/lock.rs:115-144`). Both go into `runs.holder`
  and `runs.agent_id` (migrations 7 and 8, `src/state/migration.rs:73-95`). Lock recovery
  parses `holder` (`holder_is_dead_here`, `lock.rs:212`). It stays unchanged.
- **Runs are written** at these call sites:
  - `record_import`: `main.rs:1536`
  - apply: `main.rs:2346`
  - refusals: `record_refusal`, `main.rs:2505`
  - sync: `main.rs:3181`
  - destroy: `main.rs:3411`

  All go through `StateBackend::start_run` / `record_refused_run` (`src/state/backend.rs:277-306`).
  These are one INSERT each (`sqlite.rs:875-892`, `postgres.rs:1645-1669`).
- **Runs are not written by:**
  - `plan`, including `plan -out` (`cmd_plan`, `main.rs:1721-1817`);
  - `state rm`, whose history rows have `run_id: None` (`main.rs:3843`);
  - `import ADDR ID`, also `run_id: None` (`main.rs:4497`).
- **Saved plans.** `PlanFile { format, sha256, body }` and `SavedPlan` are at `main.rs:1852-1883`.
  `read_plan_file` checks the SHA-256 and then discards it (`main.rs:2012-2062`). A plan from
  another oxid version is refused (`main.rs:2041-2060`).
- **"Has this workspace run" checks.** `list_runs` excludes `refused` runs
  (`sqlite.rs:986-1000`; on PostgreSQL `get_latest_run` has its own query at `postgres.rs:1787-1792`, and `list_runs` is at `:1807`). Init's auto-import (`main.rs:1390`) and
  `check_state_imported` (`main.rs:1563`) treat any listed run as "the workspace has run".
  **A plan run must not count** (section 3.4).
- **Query views.** `oxid query` on PostgreSQL reads views that are rebuilt from
  `information_schema` (`postgres.rs:139-185`). Migrations that add columns call `refresh_views`
  (`postgres.rs:946-955`). Each PostgreSQL migration is split on `;` (`postgres.rs:934`). On
  SQLite, the query copies the tables it names into an isolated database
  (`sqlite.rs:1058-1102`). New columns appear on both with no further change.
- **Logging.**
  - It is set up once, in `main.rs:713-769`. The console filter is `warn`, or `debug` with
    `--verbose`. `--log-file` adds a JSON layer at `info`, written owner-only through
    `private_fs`.
  - There are no spans in `src/`. Structured events carry an `event = "..."` field
    (`docs/commands.md:92-104`). Some of their fields are free text or attribute values:
    `resource.apply.failed` has `error`, and `resource.apply.complete` has `resource_id`.
  - Provider stderr that is not warn/error is logged unmasked at `debug!(target:
    "provider_stderr")` (`src/provider/protocol.rs:542`).
  - `TF_LOG*` is not read anywhere.
- **Process exits.** There are ten `std::process::exit` sites in `main.rs`: 19, 554, 689, 699,
  739, 800, 876, 883, 5993 and 6346, and none anywhere else in `src/`. `main` returns
  `Result<()>` (`main.rs:651`). Three of the exits happen inside a running command: 800 (`plan
  -detailed-exitcode`), 5993 (drift) and 6346 (validate).
- **Providers** inherit oxid's whole environment, plus the go-plugin variables
  (`protocol.rs:455-466`). YAML mode spawns `terraform` the same way (`executor/terraform.rs:144`).
  Configure gets the evaluated provider configuration as JSON (`provider/manager.rs:572-577`).
- **`TF_CLI_ARGS` and `TF_CLI_ARGS_<cmd>` are supported** on main (`main.rs:604-648`). The words
  are spliced into argv. Report tf-3 says they are not supported. That was true of older main
  and is no longer.
- **Dependencies** (Cargo.lock): reqwest 0.12.28 (`rustls-tls`), tonic 0.12.3, prost 0.13.5,
  tracing-subscriber 0.3.23. There is no OpenTelemetry.

## 3. Data model

### 3.1 Migration 10 (both backends, additive, every column nullable)

SQLite: `migration.rs`, a new `V10_SQL`, added to `SQLITE_MIGRATIONS` as `(10, &[V10_SQL])`.
`LATEST_VERSION` becomes 10.

```sql
ALTER TABLE runs ADD COLUMN invocation_id TEXT;
ALTER TABLE runs ADD COLUMN initiator_kind TEXT;
ALTER TABLE runs ADD COLUMN actor TEXT;
ALTER TABLE runs ADD COLUMN actor_source TEXT;
ALTER TABLE runs ADD COLUMN os_user TEXT;
ALTER TABLE runs ADD COLUMN hostname TEXT;
ALTER TABLE runs ADD COLUMN agent TEXT;
ALTER TABLE runs ADD COLUMN agent_session TEXT;
ALTER TABLE runs ADD COLUMN ci_system TEXT;
ALTER TABLE runs ADD COLUMN ci_run_url TEXT;
ALTER TABLE runs ADD COLUMN vcs_commit TEXT;
ALTER TABLE runs ADD COLUMN reason TEXT;
ALTER TABLE runs ADD COLUMN plan_sha256 TEXT;
ALTER TABLE runs ADD COLUMN trace_id TEXT;
ALTER TABLE runs ADD COLUMN oxid_version TEXT;
ALTER TABLE runs ADD COLUMN db_user TEXT;
ALTER TABLE runs ADD COLUMN provenance_json TEXT;
ALTER TABLE runs ADD COLUMN cloud_identities TEXT
```

PostgreSQL: `postgres_schema.rs`, a new `PG_V10_SQL`, added to `PG_MIGRATIONS` as `(10,
&[PG_V10_SQL])`. The statements are `;`-separated, as the runner splits them.

```sql
ALTER TABLE runs ADD COLUMN IF NOT EXISTS invocation_id TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS initiator_kind TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS actor TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS actor_source TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS os_user TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS hostname TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS agent TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS agent_session TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS ci_system TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS ci_run_url TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS vcs_commit TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS reason TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS plan_sha256 TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS trace_id TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS oxid_version TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS db_user TEXT;
ALTER TABLE runs ALTER COLUMN db_user SET DEFAULT session_user;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS provenance_json JSONB;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS cloud_identities JSONB
```

The PostgreSQL runner calls `refresh_views(&mut tx, &self.schema, &["runs"])` at version 10, as
it does at versions 8 and 9 (`postgres.rs:946-955`).

Notes:

- **`db_user`.** The column is added without a default, and the default is set in a second
  statement. Old rows therefore stay NULL instead of taking the name of the user who ran the
  migration. New rows get the PostgreSQL login automatically from every INSERT, because no
  INSERT names the column. That includes refused and plan runs. `session_user` is used, not
  `current_user`: the query path's `SET LOCAL ROLE` changes the latter (`postgres.rs:1958`).
  `db_user` is the one field the server sets rather than the oxid client: the login that
  wrote the row through oxid. It is only as good as that login's rights. oxid's database user
  owns the schema (it runs migrations on every command, `postgres.rs:881-960`), so whoever holds
  that login's credentials can write any `runs` row by hand. Separate logins per person or
  pipeline make `db_user` meaningful. A tighter role layout (column-level grants) is not designed
  or tested here; section 13 lists it. On SQLite the column stays NULL.
- **No new table and no new index.**
  - A `run_identities` table (reports security-2 and identity-2) would need its own write path
    and its own view and grant in `setup-query-role`. It would also need a second write per
    run. A JSON column on the same row is written by the same INSERT.
  - `runs` is small, and every lookup below goes through `resource_history.address` (indexed)
    or `runs.id`.
- **JSON types.** `provenance_json` and `cloud_identities` are TEXT holding JSON on SQLite and
  JSONB on PostgreSQL. This follows the existing split (`pending_ops.planned_json`). Queries
  that look inside them differ by dialect (section 8).
- **Downgrade.** A 0.8 binary refuses a version-10 database (`ensure_not_newer`,
  `migration.rs:158`), as with every migration. The CHANGELOG says this for rc testers.
- **Workspace deletion.** It still cascades to `runs` (`schema.rs:107`). Section 9 documents
  that.

### 3.2 The contract type

`RunProvenance` lives in `src/state/models.rs`. It derives Serialize, Deserialize and Default.
It replaces the `holder, agent_id` parameters of `start_run` and `record_refused_run`, and is
what the plan file embeds.

```rust
pub struct RunProvenance {
    pub holder: String,                 // as today: process_holder()
    pub agent_id: Option<String>,       // as today: OXID_AGENT_ID
    pub invocation_id: Option<String>,
    pub initiator_kind: Option<String>, // human | agent | ci | unknown
    pub actor: Option<String>,
    pub actor_source: Option<String>,
    pub os_user: Option<String>,
    pub hostname: Option<String>,
    pub agent: Option<String>,
    pub agent_session: Option<String>,
    pub ci_system: Option<String>,
    pub ci_run_url: Option<String>,
    pub vcs_commit: Option<String>,
    pub reason: Option<String>,
    pub plan_sha256: Option<String>,
    pub trace_id: Option<String>,
    pub oxid_version: Option<String>,
    pub details: Option<serde_json::Value>,          // -> provenance_json
    pub cloud_identities: Option<serde_json::Value>, // -> cloud_identities
}
```

The backend changes in `src/state/backend.rs`:

- `start_run(workspace_id, operation, resources_planned, provenance: &RunProvenance)`
- `record_refused_run(workspace_id, operation, provenance, error_code, message)`
- New: `record_plan_run(workspace_id, provenance, resources_planned) -> Result<String>`. It
  inserts one row that is already complete: `operation='plan'`, `status='succeeded'`, and
  `started_at = completed_at = now`. It never leaves a `running` row for `reap_dead_runs` to
  find.

Every provenance column is written **only by the INSERT**. No UPDATE touches them:
`complete_run` (`sqlite.rs:905`, `postgres.rs:1681`) and `release_holder` (`sqlite.rs:507`,
`postgres.rs:1331`) set status columns only. Review checks this. Section 6 lists it as a MUST.

### 3.3 `provenance_json` and `cloud_identities`

`provenance_json` holds everything that is not a column, and the source of every field.

```json
{
  "v": 1,
  "sources": {"actor": "env:OXID_ACTOR", "os_user": "env:USER", "hostname": "os",
              "agent": "env:CLAUDECODE", "agent_session": "env:CLAUDE_CODE_SESSION_ID",
              "ci_system": "env:GITHUB_ACTIONS", "reason": "flag:--reason"},
  "os": "macos", "arch": "aarch64", "uid": 501, "tty": false, "sudo_user": null,
  "request_id": "OPS-123",
  "ci": {"run_id": "123", "run_attempt": "1", "job": "apply", "workflow": "deploy",
         "repo": "o/r", "ref": "refs/pull/7/merge", "pr": "7", "event": "pull_request",
         "actor": "alice", "triggering_actor": "bob"},
  "ci_generic": false,
  "run_context": {"ticket": "OPS-123"},
  "plan": {"sha256": "…", "made_by": {"invocation_id": "…", "initiator_kind": "ci",
           "actor": "pr-author", "actor_source": "env:GITHUB_ACTOR", "agent": null,
           "ci_system": "github_actions", "ci_run_url": "…", "vcs_commit": "…",
           "reason": null, "trace_id": null}},
  "rejected": ["reason"]
}
```

- `plan` appears on an apply of a saved plan. Its `made_by` is copied from the plan file, and
  its sources are labelled `plan`.
- `rejected` names the fields whose values the sanitizer refused (section 4.4).

`cloud_identities` has one entry per configured provider instance (section 5):

```json
[{"provider": "registry.terraform.io/hashicorp/aws", "config": "registry.terraform.io/hashicorp/aws.west",
  "region": "us-west-2", "account": "123456789012",
  "principal": "arn:aws:iam::123456789012:role/deploy",
  "sources": {"region": "config", "principal": "config", "account": "derived"}}]
```

### 3.4 Run rows: what changes per command

| Command | Today | 0.9.0 |
|---|---|---|
| apply, destroy, sync, `import tfstate`, refusals | row with holder and agent_id | the same row, plus provenance |
| apply `plan.bin` | row | plus `plan_sha256`, and `provenance_json.plan.made_by` from the file |
| `plan -out FILE` | nothing | best-effort `record_plan_run` after the file is written |
| `plan` without `-out`, and every read-only command | nothing | nothing (plan stays read-only) |
| `state rm` | history with `run_id: None` | a run (`operation='state rm'`) whose id goes into the history rows |
| `import ADDR ID` | history with `run_id: None` | a run (`operation='import resource'`) whose id goes into the history row |

Related changes:

- **`list_runs` excludes `operation = 'plan'`**, as it excludes refused runs. On PostgreSQL
  this means both queries: `get_latest_run` (`postgres.rs:1787-1792`) and `list_runs`
  (`:1807`). On SQLite, `get_latest_run` goes through `list_runs` (`sqlite.rs:986`).
  Otherwise a single `plan -out` on a fresh workspace would make init's auto-import
  (`main.rs:1390`) and `check_state_imported` (`main.rs:1563`) think the workspace had run.
- **`plan -out` writes the file first, then the row.** A failed row write gives one `warning:`
  line and never fails the plan, whether the cause is a lost connection, a busy SQLite or a
  role without INSERT. The plan file does not need the row: it carries `made_by` itself. On
  SQLite, `record_plan_run` uses a zero busy timeout, as `record_refused_run` does for
  `state_busy` (`sqlite.rs:928`). On PostgreSQL, `cmd_plan` wraps the call in a 5 s
  `tokio::time::timeout`, because the pool's acquire and statement timeouts are much longer
  (`postgres.rs:279, 294`). A busy database therefore costs at most 5 s, and never fails the
  plan. The plan row's `plan_sha256` is the
  file's `sha256`; the join in section 8 relies on it.
- **New operation names.** `state rm` and `import resource` are deliberately distinct from the
  existing `import` that `record_import` writes for `import tfstate` (`main.rs:1536-1540`).
  They count as "has run" in init's auto-import and `check_state_imported`. Take `import ADDR
  ID` followed by `state rm` down to an empty workspace: oxid no longer auto-imports a
  `terraform.tfstate` there, and plan no longer refuses it. That is accepted: the user has
  already worked on that state by hand. Test 10.3.6 covers it.
- **Lifecycle of the two new runs.**
  - `start_run` comes after `acquire_run_locks` (`main.rs:3826`, `main.rs:4482`).
  - A lock refusal is recorded through `record_refusal`, which takes the operation as a
    parameter instead of its hard-coded `"apply"` (`main.rs:2507`).
  - Success and failure (a failed `commit_batch` or `commit_change`) both end through
    `finish_run`, so no row is left `running` to be reaped later as crashed (`main.rs:2786`).
- **Other `list_runs` consumers** are `report_crashes` (`main.rs:2742`), `reap_dead_runs`
  (`:2775`) and `state unlock --run` (`:3906`). Excluding plan rows is safe for all three,
  because a plan row is never `running` and holds no locks.
- **`record_import`** is also called by init's auto-import (`main.rs:1407, 1426`). Those rows
  get provenance too.
- **`state mv`** writes no history (`move_resources`), so it gets no run. That is a known gap.

### 3.5 Plan file

`SavedPlan` (`main.rs:1866`) gains one field:

```rust
#[serde(default)]
made_by: Option<state::models::PlanMaker>,
```

`PlanMaker` (in `models.rs`) has exactly the ten fields of `made_by` in 3.3:
`invocation_id`, `initiator_kind`, `actor`, `actor_source`, `agent`, `ci_system`,
`ci_run_url`, `vcs_commit`, `reason` and `trace_id`, all `Option<String>`. These values are
sanitized when written, and `read_plan_file` runs every field through 4.4 **again**: the file's
SHA-256 can be recomputed by anyone who can write the file (`main.rs:1855`), so a crafted
`made_by` must not be able to make the apply's INSERT fail or plant rejected strings. It holds
no holder, no `details` and no cloud identities: the cloud
identities that matter are the ones the apply uses.
- `PLAN_FILE_FORMAT` stays `oxid-plan-v1`, and the SHA-256 still covers the body.
- `read_plan_file` returns `file.sha256` along with the plan. `cmd_apply` puts that value into
  `RunProvenance.plan_sha256`, and puts the `PlanMaker` into `details.plan.made_by`.

**Compatibility.**

- Plans from 0.8 or earlier are already refused because of their version (`main.rs:2041`). So
  are plans across release candidates, since rc.1 and rc.2 are different versions.
- `#[serde(default)]` only makes the code tolerant of a body without the field.
- An apply whose plan has no `made_by` records `plan_sha256` and no `details.plan`.

**Trust.** The SHA-256 gives integrity only (`main.rs:1855`). `made_by` is self-asserted by
whoever made, or could rewrite, the file. The plan run row, with its `db_user` on PostgreSQL,
is the stronger record.

## 4. Capture rules

All capture lives in `src/provenance.rs`.

- It runs once per process, as `process_holder()` already does, right after the CLI is parsed.
- It is a pure function, `capture(env: impl Fn(&str) -> Option<String>, os: OsFacts, reason:
  Option<&str>) -> Captured`. Tests feed it maps instead of mutating the process environment.
- It **cannot fail**. Every error leaves the field `None`. `Captured` carries `warnings:
  Vec<String>`, because no subscriber is installed yet when capture runs. `main` prints them
  through `tracing::warn!` right after `telemetry::init`.
- It reads only the names listed below. It never iterates the environment.
- It makes no network call, runs no subprocess, and reads no file.

### 4.1 Fields, sources and trust

| Field | Source, in precedence order | `sources` label | Trust |
|---|---|---|---|
| `invocation_id` | new UUID v4 (32 hex) per process | `os` | generated by oxid |
| `os_user` | `$USER`, else `$LOGNAME`, else `$USERNAME` (Windows), else `uid:<n>` | `env:<name>`, or `os` for `uid:<n>` | self-asserted name. `details.uid` (`geteuid()`, unix) is the kernel's. No `getpwuid`: with LDAP or SSSD it can make network calls and hang. |
| `hostname` | `gethostname` (the existing `lock::hostname`, made `pub(crate)`) | `os` | admin-set; in Kubernetes it is the pod name |
| `os`, `arch`, `tty` | `std::env::consts`; `std::io::stdin().is_terminal()` | `os` | kernel / build |
| `sudo_user` | `SUDO_USER` | `env:SUDO_USER` | self-asserted |
| `agent` | `OXID_AGENT_ID`, then `AI_AGENT`, then a marker (4.2) | `env:<name>` | self-asserted |
| `agent_session` | `OXID_AGENT_SESSION`, then `CLAUDE_CODE_SESSION_ID` | `env:<name>` | self-asserted |
| `ci_*` and `details.ci` | the CI table (4.3) | `env:<name>` | platform-set but forgeable |
| `actor` | `OXID_ACTOR`, then the CI actor (4.3), then `SUDO_USER`, then `os_user` | `actor_source` = `env:<name>` or `os` | self-asserted, except `os` |
| `reason` | `--reason`, then `OXID_REASON` | `flag:--reason` or `env:OXID_REASON` | self-asserted |
| `details.request_id` | `OXID_REQUEST_ID` | `env:OXID_REQUEST_ID` | self-asserted |
| `details.run_context` | `OXID_RUN_CONTEXT`: a JSON object of scalars, at most 2 KiB serialized and 32 keys. Every key must match `^[A-Za-z0-9_.-]{1,64}$`, and string values go through 4.4. Anything else drops the whole object with one warning. | `env:OXID_RUN_CONTEXT` | self-asserted |
| `trace_id` | `TRACEPARENT` (W3C `00-<32hex>-<16hex>-<2hex>`, ids not all zero; invalid values are ignored), else the root span's trace id when tracing is on, else NULL | `env:TRACEPARENT` or `otel` | self-asserted |
| `oxid_version` | `CARGO_PKG_VERSION` | — | — |
| `plan_sha256`, `details.plan` | the plan file (3.5) | `plan` | integrity-checked, self-asserted |
| `cloud_identities` | provider configuration, then the env allowlist (section 5) | `config`, `env:<name>` or `derived` | intended identity, not proven |
| `db_user` | PostgreSQL `session_user` (a column default) | — | **set by the server**: the login that wrote the row, only as good as who holds that login (3.1) |

`initiator_kind` is derived, first match wins:

1. `agent` when `agent` is set. A Copilot or Claude agent inside GitHub Actions is `agent`, and
   its `ci_*` fields are filled too.
2. `ci` when a CI system in 4.3 was detected.
3. `human` when stdin is a terminal.
4. `unknown` otherwise.

`CI=true` on its own sets only `details.ci_generic`. Cursor's agent shell sets `CI=1` (report
identity-1), so `CI` must never classify a run.

Docs and `oxid query --schema` help call these fields **attribution, not authentication**.
Anyone who can start oxid can set any `env` field. `db_user`, and the cloud provider's own
audit log joined through the user-agent tag (5.3), are what an auditor can rely on.

### 4.2 Agent markers

Only markers with evidence are used. Each maps to a fixed name.

| Marker | Name | Evidence |
|---|---|---|
| `OXID_AGENT_ID` | its value | oxid's own, existing contract |
| `AI_AGENT` | its value | observed: Claude Code 2.1 sets `AI_AGENT=claude-code_2-1-296_agent` (checked in the session that wrote this) |
| `CLAUDECODE=1` | `claude-code` | observed in the same session; also documented at code.claude.com/docs/en/env-vars (report tf-3) |
| `GEMINI_CLI=1` | `gemini-cli` | documented: "it sets the `GEMINI_CLI=1` environment variable in the subprocess's environment" (geminicli.com/docs/tools/shell) |
| `CURSOR_AGENT=1` | `cursor` | Cursor's terminal docs use it in a shell config example. Forum reports say the CLI does not always set it. |
| `CODEX_SANDBOX` (set) | `codex` | only from Codex issue titles and source cited by identity-1. It is absent under full access. **Weakest marker.** |

A marker the user did not expect costs nothing: it fills `agent` and `initiator_kind`, and
nothing else.

### 4.3 CI systems

The first row whose marker is set selects the system: **table order is precedence**, from
the most specific marker down. Values come from the vendor's documented
variables (report identity-1, with its doc links).

- **Never read:** email variables (`GITLAB_USER_EMAIL`, `BUILDKITE_BUILD_CREATOR_EMAIL`,
  `BUILD_REQUESTEDFOREMAIL`, `ENV0_*_EMAIL`) and every token.
- **The PR number** comes from the system's own variable, or from `refs/pull/N/merge` on GitHub.

| `ci_system` | Marker | `ci_run_url` (or run id) | `vcs_commit` | actor | `details.ci` |
|---|---|---|---|---|---|
| `github_actions` | `GITHUB_ACTIONS=true` | `$GITHUB_SERVER_URL/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID/attempts/$GITHUB_RUN_ATTEMPT`. NULL unless all four are set; a URL column never holds a partial URL. | `GITHUB_SHA` | `GITHUB_TRIGGERING_ACTOR`, else `GITHUB_ACTOR` | run_id, run_attempt, workflow (`GITHUB_WORKFLOW_REF`), job, repo, ref, pr, event (`GITHUB_EVENT_NAME`), actor, triggering_actor |
| `gitlab_ci` | `GITLAB_CI=true` | `CI_JOB_URL`, else `CI_PIPELINE_URL` | `CI_COMMIT_SHA` | `GITLAB_USER_LOGIN` | pipeline/job ids, job name, repo (`CI_PROJECT_PATH`), ref (`CI_COMMIT_REF_NAME`), pr (`CI_MERGE_REQUEST_IID`), event (`CI_PIPELINE_SOURCE`) |
| `jenkins` | `JENKINS_URL` | `BUILD_URL` | `GIT_COMMIT` | `BUILD_USER_ID` (plugin) | job (`JOB_NAME`), build number, ref (`GIT_BRANCH`), pr (`CHANGE_ID`) |
| `circleci` | `CIRCLECI=true` | `CIRCLE_BUILD_URL` | `CIRCLE_SHA1` | `CIRCLE_USERNAME` | job, workflow id, repo, branch, pr (`CIRCLE_PULL_REQUEST`) |
| `buildkite` | `BUILDKITE=true` | `BUILDKITE_BUILD_URL` | `BUILDKITE_COMMIT` | `BUILDKITE_BUILD_CREATOR` | pipeline, job id, branch, pr, event (`BUILDKITE_SOURCE`) |
| `azure_pipelines` | `TF_BUILD=True` | `$SYSTEM_COLLECTIONURI` + percent-encoded `$SYSTEM_TEAMPROJECT` + `/_build/results?buildId=$BUILD_BUILDID` | `BUILD_SOURCEVERSION` | `BUILD_REQUESTEDFOR` | definition, job, branch, pr, event (`BUILD_REASON`) |
| `bitbucket` | `BITBUCKET_BUILD_NUMBER` | run id `BITBUCKET_PIPELINE_UUID` | `BITBUCKET_COMMIT` | none (the triggerer is a UUID: `details.ci.actor_uuid`) | repo, branch, pr |
| `codebuild` | `CODEBUILD_BUILD_ID` | `CODEBUILD_BUILD_URL` | `CODEBUILD_RESOLVED_SOURCE_VERSION` | `CODEBUILD_INITIATOR` | project, event (`CODEBUILD_WEBHOOK_EVENT`), trigger |
| `atlantis` | all of `BASE_REPO_OWNER`, `BASE_REPO_NAME`, `PULL_NUM`, `HEAD_COMMIT` | `PULL_URL` | `HEAD_COMMIT` | `USER_NAME` | pr, project (`PROJECT_NAME`), pull_author. Present only in custom-workflow `run` steps; documented. |
| `spacelift` | `TF_VAR_spacelift_run_id` | run id (the same variable) | `TF_VAR_spacelift_commit_sha` | none documented | stack (`TF_VAR_spacelift_stack_id`), branch (`TF_VAR_spacelift_commit_branch`), trigger (`TF_VAR_spacelift_run_trigger`), run type (`TF_VAR_spacelift_run_type`). These six are the only `TF_VAR_*` names ever read, by exact name. |
| `env0` | `ENV0_ENVIRONMENT_ID` | run id `ENV0_DEPLOYMENT_LOG_ID` | `ENV0_COMMIT_HASH` | `ENV0_DEPLOYER_NAME` | deployment type |

The table is data: one static array in `provenance.rs`. Systems without automatic env (Cloud
Build, Argo, Tekton) are covered by `OXID_ACTOR` and `OXID_RUN_CONTEXT`.

### 4.4 Sanitizer (every string, before it is stored or exported)

1. Drop every control character: C0, including NUL (PostgreSQL TEXT rejects it), DEL and C1.
   Trim the result.
2. Cap the length at a char boundary: 256 bytes, or 512 for `reason`, or 2 KiB for the
   serialized `run_context`.
3. **Reject** values that look like secrets. The field becomes `None` and its name goes into
   `details.rejected`. Each pattern is anchored at a token boundary (`(^|[^A-Za-z0-9])`) and has
   the vendor's length, so ordinary values such as `task-runner` and `desk-01` pass. The
   patterns are:
   - AWS keys: `(AKIA|ASIA)[A-Z0-9]{16}`
   - GitHub tokens: `gh[pousr]_[A-Za-z0-9]{36}`, `github_pat_[A-Za-z0-9_]{22,}`
   - GitLab tokens: `glpat-[A-Za-z0-9_-]{20,}`
   - Slack tokens: `xox[abprs]-[A-Za-z0-9-]{10,}`
   - Google OAuth tokens: `ya29\.[A-Za-z0-9_-]{20,}`
   - API keys: `sk-(proj-)?[A-Za-z0-9_]{20,}` (no hyphens in the body, so `sk-production-cluster-eu`
     passes)
   - private keys: `-----BEGIN`
   - JWTs: `eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.`
   - URLs with userinfo: `://[^/@\s]+@`

   Under the allowlist these patterns matter mainly for free text (`reason`, `run_context`,
   actor names).
4. If the value is empty after these steps, store `None`.

**JSON.** The two JSON columns are built only from sanitized strings: every key and every
string value of `details` and `cloud_identities` passes through 4.4 (keys through the
`run_context` key rule). A NUL can therefore not arrive through a JSON escape such as
`{"a\u0000":1}` in `OXID_RUN_CONTEXT`, or `"\u0000"` in an HCL provider string. PostgreSQL
JSONB would reject it.

Because of this, the INSERT cannot fail because of provenance contents. The unit tests check
this with NUL bytes (raw and `\u0000`) and 1 MB values in every allowlisted variable (10.1).
Test 10.2.1 checks it with a PostgreSQL round trip.

## 5. Cloud identities

### 5.1 Recording (configuration and env only; no calls)

`provenance::record_cloud(instance, source, &config)` runs at `manager.rs:572-577`, after the
configuration is built and before Configure is sent. It reads the evaluated configuration
JSON through a per-provider allowlist. List blocks such as `assume_role` arrive as arrays of
objects; the first element is used. It then fills gaps from the env allowlist. Only string
values are used; unknowns and nulls are skipped. The result goes into an in-process list.

| Provider | From config | From env when config is null | Derived |
|---|---|---|---|
| `hashicorp/aws` | `region`, `profile`, `assume_role[0].role_arn` (principal), `assume_role_with_web_identity[0].role_arn`, `allowed_account_ids` when it has exactly one entry | `AWS_REGION`, `AWS_DEFAULT_REGION`, `AWS_PROFILE`, `AWS_ROLE_ARN` | `account` from the role ARN (`arn:<partition>:iam::<12 digits>:`) |
| `hashicorp/google`, `google-beta` | `project` (as account), `region`, `impersonate_service_account` (principal) | `GOOGLE_PROJECT`, `GOOGLE_CLOUD_PROJECT`, `CLOUDSDK_CORE_PROJECT`, `GOOGLE_REGION`, `GOOGLE_IMPERSONATE_SERVICE_ACCOUNT` | — |
| `hashicorp/azurerm` | `subscription_id` (account), `tenant_id`, `client_id` (principal) | `ARM_SUBSCRIPTION_ID`, `ARM_TENANT_ID`, `ARM_CLIENT_ID` | — |
| any other | provider source and configuration address only | — | — |

- No credential attribute is ever read: `access_key`, `secret_key`, `token`, `credentials`,
  `access_token`, `client_secret`, `client_certificate*`, `oidc_token*` and others. The
  allowlist names the attributes it reads, and the sanitizer (4.4) also applies.
- These values show the **intended** identity. With default credential chains (SSO, instance
  profiles, ADC), the effective principal is unknown without a call, and stays NULL.
- `cmd_*` copies `provenance::cloud_identities()` into the `RunProvenance` it passes to
  `start_run`. When the row is written, the run's providers have already been configured:
  - apply and `plan -out` plan first;
  - destroy refreshes first;
  - `import ADDR ID` imports before it commits.

  There are two exceptions: a saved-plan apply, and `destroy -refresh=false`. Both configure
  providers inside the engine, after `start_run`. In those two paths only, `cmd_apply` and
  `cmd_destroy` call `engine.initialize_providers(&workspace)` (`engine.rs:2945`; idempotent per
  `start_instance`, `manager.rs:558`) just before taking the locks, as a fresh-plan apply
  effectively does already.
  - Consequence: a provider that fails to configure now fails these two commands before a run
    row exists. That is also what a fresh-plan apply does today.
  - Some providers still go unlisted, documented as a known limit:
    - providers started later, for orphaned resources (`start_orphan_providers`);
    - every provider on a refusal recorded before providers start, for example a
      saved-plan mismatch.

### 5.2 Why no caller-identity probe

`aws_caller_identity` and the other caller-identity data sources mean one extra cloud call per
provider per run. They are a new way for a run to fail or slow down (scopes, skipped
credential validation, LocalStack). They also add noise to security monitoring. They are out
of scope for 0.9.0 (section 13).

### 5.3 User-agent tag (the join to cloud audit logs)

`ProviderConnection::start` (`protocol.rs:455`) sets one variable in every provider's
environment:

- `TF_APPEND_USER_AGENT` = the user's value, if any, plus a space plus
  `oxid-invocation/<invocation_id>`. If the user's value already contains the token, nothing
  is added.
- `GOOGLE_TERRAFORM_USERAGENT_EXTENSION` is left as the user set it: the Google provider
  appends both it and `TF_APPEND_USER_AGENT`, so tagging both sent the token twice (seen live
  with google 6.50.0 and google-beta 8.12.0).

What the providers do with them:

- The AWS provider documents that `TF_APPEND_USER_AGENT` is "directly appended to the
  `User-Agent` header". CloudTrail records `userAgent`, up to 1 KB (reports security-2 and
  identity-2).
- The Google provider appends `TF_APPEND_USER_AGENT` too; GCP audit logs record it as
  `protoPayload.requestMetadata.callerSuppliedUserAgent`.
- Azure is not claimed.

The token is about 48 bytes. It uses `invocation_id`, not the run id: providers start before
the run row exists (apply plans first: `main.rs:2207-2216` comes before `start_run` at
`main.rs:2346`). `runs.invocation_id` maps one to the other.

**Needs one live verification before rc.1:** one apply against AWS, then CloudTrail Lake
`WHERE userAgent LIKE '%oxid-invocation/<id>%'` must return that apply's calls. The same check
against GCP looks at `protoPayload.requestMetadata.callerSuppliedUserAgent`. This is the only
check in this design that needs a cloud (section 10.6).

**Done, on 2026-12-20, with the v0.9.0-rc.1 release build** (`tests/e2e/live/run.sh`). AWS
eu-central-1: the apply created 27 resources; `cloudtrail lookup-events` (600 events scanned)
returned 119 events carrying that apply's `oxid-invocation/<id>`, each exactly once (for example
`DescribeRouteTables`, `CreateSubnet`, `AssociateRouteTable`). Its `cloud_identities` held the
region only, as section 5.1 says for plain access keys. GCP: the apply created 5 resources; all 11
Admin Activity entries (`compute.subnetworks.insert`, `compute.firewalls.insert`,
`compute.networks.insert`, `storage.buckets.create`) carried the tag exactly once, with the
project and region recorded for both `google` and `google-beta`. Both runs re-planned with no
changes and were destroyed, leaving nothing. An earlier run on main had tagged every Google call
twice, because the Google provider also appends `GOOGLE_TERRAFORM_USERAGENT_EXTENSION`; oxid now
tags only `TF_APPEND_USER_AGENT`. This used `lookup-events`, not CloudTrail Lake.

### 5.4 Child environment hygiene

Set on `protocol.rs:455` (providers) only. YAML mode's `terraform` child (`terraform.rs:144`)
is left unchanged: OpenTofu's own authenticated OTEL export needs those headers.

- **Removed:** every `OTEL_EXPORTER_OTLP_*HEADERS` variable (`OTEL_EXPORTER_OTLP_HEADERS` and
  the `_TRACES_`, `_LOGS_` and `_METRICS_` variants). These often carry collector API keys. The
  two OTLP client key and certificate paths are left alone, because a path is not a secret.
  Also removed: each `OTEL_EXPORTER_OTLP_*ENDPOINT` that may hold a credential, one with an `@`
  (userinfo), a `?` (a query, such as `?token=`) or a `#`.
- **Not added:** oxid never injects a `TRACEPARENT` of its own in v1. Inherited `TRACEPARENT`
  and `TRACESTATE` are left as they are, as OpenTofu leaves them, so behaviour does not change.
- Nothing else changes in the inherited environment.

## 6. Security requirements (MUST)

1. **Allowlist only.** Provenance reads only the variable names listed in sections 4 and 5. It
   never iterates the environment, and never stores variable names it was not told to read.
   No `TF_VAR_*` is read except the six Spacelift names of 4.3, by exact name.
2. **No argv.** The command line, `-var` values, `-backend-config` values and `TF_CLI_ARGS` are
   never recorded or exported. `oxid.command` is the subcommand path only (`apply`, `state rm`).
3. **Every string goes through the sanitizer (4.4)** before it is inserted, logged or exported.
4. **Capture never fails or blocks.** It makes no network calls (no IMDS, STS or OIDC), runs no
   subprocesses (no git), and reads no files. It runs once per process.
5. **Provenance columns are written by INSERT only.** No code path updates them.
6. **Every field has a source label.** Docs never call an `env`, `config` or `plan` field
   verified.
7. **Telemetry never exports:**
   - attribute values, `resource_id`, diffs or `diff_json`;
   - variable or output values;
   - provider configuration;
   - error message text (span status carries an error code only);
   - provider stderr;
   - events from existing `tracing` call sites. Only the `run_span` and `run_audit` targets
     are exported (7.3).

   The local log channels are a separate matter. `--verbose` and `TF_LOG` show provider stderr
   unmasked, as `--verbose` does today. That is the user's own terminal or file, and it is
   outside the canary promise (Done #6).
8. **Collector credentials.** `OTEL_EXPORTER_OTLP_*HEADERS` are never logged, printed, stored
   or passed to provider processes (5.4). YAML mode's `terraform` child keeps them, because
   OpenTofu's own export needs them.
9. **No cleartext credentials.** If the endpoint is `http://` to a host that is not loopback
   *and* headers are configured (or the URL holds a user name, password or query string, such
   as `?token=`), export is disabled with one warning. Plain `http` without
   credentials is allowed: in-cluster collectors use it, and spans carry no values.
10. **No redirects and no retries.** The OTLP client follows no redirects, so headers cannot
    be replayed to another host. The exporters never retry, so a throttling collector cannot
    stall the export thread. It never reads a response body, so a hostile collector cannot make oxid
    buffer data.
11. **Export never changes the outcome.** Exporter errors never change an exit code or stdout.
    The HTTP client stores the first failure, guarded by an `AtomicBool`, and `shutdown()`
    prints it with `eprintln!` (not `tracing`). So at most one warning line goes to stderr per
    process, naming the endpoint (scheme, host,
    port) and the error kind (connect, timeout, or HTTP status), never the error text.
12. **Files.** `TF_LOG_PATH` files are created owner-only through `private_fs`, like
    `--log-file`. OpenTofu uses 0666; oxid's logs can hold resource values.
13. **Dependencies.** Versions are exact (`=`) and at least two weeks old. No second
    reqwest, tonic or hyper major version is added. `cargo audit` stays in CI.

## 7. OpenTelemetry

### 7.1 Switches (OpenTofu's, with two stated departures)

- **Traces** are on only when `OTEL_TRACES_EXPORTER` is exactly `otlp`.
- **Logs** are on only when `OTEL_LOGS_EXPORTER` is exactly `otlp`.
  - Neither OpenTofu nor Terraform exports logs, so this is a superset.
  - Setting only `OTEL_EXPORTER_OTLP_ENDPOINT` does not turn either on. This deliberately
    departs from the spec's `otlp` default, as OpenTofu (`internal/tracing/init.go`) and
    Terraform (`telemetry.go`) both do.
- **Disabling.** `OTEL_SDK_DISABLED=true` turns both off. This is a departure: OpenTofu
  1.11.5's `init.go` does not read it. The spec defines it.
- **Protocol.** It must be `http/protobuf` (also the value when unset) in
  `OTEL_EXPORTER_OTLP_PROTOCOL` and its per-signal variant. `grpc` and `http/json` give one
  warning and disable that signal. Port 4318 is the default. This is the second departure:
  OpenTofu supports `grpc` through autoexport. CI configured with `grpc` for tofu gets the
  warning from oxid until gRPC OTLP lands (section 13).
- **Variables oxid resolves itself, once, in the spec's precedence**, and passes to the
  builder explicitly (`with_endpoint`, `with_headers`):
  - the endpoint: `OTEL_EXPORTER_OTLP_{TRACES,LOGS}_ENDPOINT` used as given, else
    `OTEL_EXPORTER_OTLP_ENDPOINT` plus `/v1/traces` or `/v1/logs`, else
    `http://localhost:4318/...`;
  - the headers: the per-signal `*_HEADERS`, else `OTEL_EXPORTER_OTLP_HEADERS`. Rule 6.9 needs
    both, and they are never logged;
  - `OTEL_EXPORTER_OTLP_TIMEOUT` in milliseconds, as the spec says (the default is 3000, capped
    at 10000);
  - `OTEL_EXPORTER_OTLP_CERTIFICATE` (a PEM CA added to the client).
- **Variables left to the SDK:** `OTEL_SERVICE_NAME` (default `oxid`), `OTEL_BSP_*` and
  `OTEL_BLRP_*`. Except a `*_MAX_QUEUE_SIZE` of 0, which the SDK would take and then drop
  everything: the specification's valid values are positive, and an invalid value is warned
  about and treated as not set, so oxid warns (once per variable, apart from 6.11's export
  warning, which must still be shown) and uses the default (2048).

  Client certificates (mTLS) are not supported in 0.9.0. They are unverified with a custom
  client, and are future work.
- **Parent context.** `TRACEPARENT` and `TRACESTATE` set the root span's parent, through
  `TraceContextPropagator` over a map carrier, as in OpenTofu. An invalid value is ignored, and
  a new root starts. `BAGGAGE` is not read; OpenTofu does not read it either.
- **Not for every command.** OTEL is never initialized for `oxid watch`: its events relay
  Terraform's own output (`main.rs:4726-5000`).
- **Stability.** Span names and attributes were documented as experimental in the 0.9.0 release
  candidates, as both upstream tools document theirs. From 0.9.0 they are stable: only added to.

### 7.2 Spans

All spans use `target: "run_span"`, at info level. They are `tracing` spans; the
`tracing-opentelemetry` layer exports them.

| Span (OpenTofu's name) | Where | Attributes |
|---|---|---|
| `oxid` (root; OpenTofu's is `tofu`) | `main`: the `match cli.command` future, `.instrument(root)` | `oxid.command`, `oxid.invocation_id`, `oxid.run.id` (recorded after `start_run`), `oxid.initiator.kind`, `oxid.actor`, `oxid.actor.source`, `oxid.agent`, `oxid.agent.session`, `oxid.ci.system`, `oxid.ci.run_url`, `oxid.vcs.commit`, `oxid.reason`, `oxid.plan.sha256`; `otel.status_code=ERROR` when the command fails or is refused (an exit status, such as 2 under `-detailed-exitcode` or from drift, is not a failure) |
| `Plan phase` | `#[instrument(name = "Plan phase", target = "run_span", skip_all, fields(...))]` on `ResourceEngine::plan` (`engine.rs:447`) | `oxid.plan.mode` (`normal` or `destroy`), `oxid.plan.refresh` |
| `Apply phase` | the same, on `ResourceEngine::apply` (`engine.rs:1345`) and `destroy` (`engine.rs:2556`) | `oxid.apply.mode` (`apply` or `destroy`) |
| `Configure provider` | around `conn.configure` (`manager.rs:575`) | `oxid.provider.source`, `oxid.provider_config.address` |
| `Plan resource instance changes` / `Apply resource instance changes` (destroy uses the apply name, as OpenTofu does) | `spawn_node` (`walker.rs:385-454`). Created before `tokio::spawn`, which drops span context, and attached with `.instrument(span)`. It therefore includes the semaphore wait. | `oxid.resource_instance.address`, `oxid.action`, `oxid.status`, `otel.status_code=ERROR` on failure. No message. `oxid.action` is set in apply mode only, mapped from `changed_addresses`' symbols: `+` create, `~` update, `-` delete, `-/+` replace, `<=` read. Spans are made for managed and data resource instance nodes only; other node kinds (outputs, locals and so on) get none. |

- **Tracing on, no TRACEPARENT.** The root's trace id goes into `RunProvenance.trace_id`. It is
  read once, when the root span is created, through `OpenTelemetrySpanExt::context`, and kept
  as a string. No clone of the root `Span` is ever stored: a held clone would keep the root open,
  and it would never be exported.
- **Building the root.** `root_span` declares `oxid.run.id` as `field::Empty`, and calls
  `set_parent` (from `TRACEPARENT`) before anything enters the span or reads its context. In
  tracing-opentelemetry 0.34, `set_parent` returns `Result<(), SetParentError>` and fails once
  the span has started; a failure is ignored, giving a new root.
- **The root closes only when its children have.** The registry keeps a parent open while any
  child is open. Node spans live in detached `tokio::spawn` tasks (`walker.rs:454`). The
  invariant: every walk drains its node tasks on every path, error and interrupt included,
  before it returns ("running nodes finish", `walker.rs:462-465`). Track C verifies this. If
  any path does not drain, node spans are created with no parent and a `follows_from` link
  instead. Test 10.5.6's Ctrl-C case proves the root is exported.
- **Run id.** `oxid.run.id` is recorded with `Span::current().record(...)` at the `start_run`
  sites. None of those sites is inside a child span: the phase spans cover only the engine
  calls.
- **Not added:** spans per RPC, per expression, per heartbeat or per state-writer batch. Init,
  install and refresh-for-destroy get none either (YAGNI). A plan of 1,000 resources makes
  about 1,000 spans.

### 7.3 Logs

The OTEL logs layer (`opentelemetry-appender-tracing`) is filtered to `target: "run_audit"`
only. Existing events are never bridged: their fields include free text (`error`) and
attribute values (`resource_id`). There are two audit events.

- **`run.started`**: `event = "run.started"`, `run_id`, `operation`, and the same fields as the
  root span. It is emitted by `main.rs` right after each `start_run`, `record_plan_run` and
  `record_refused_run`.
- **`run.completed`**: `event = "run.completed"`, `run_id`, `operation`, `status`, `error_code`,
  `resources_succeeded`, `resources_failed` and `duration_ms`. It is emitted by one small
  `finish_run` helper in `main.rs`. The helper replaces the seven direct `complete_run` calls
  (`main.rs:1545, 2374, 2386, 2420, 3197, 3431, 3447`) and the new ones.

The bridge adds trace and span ids to each record. The `--log-file` JSON layer (filter `info`)
receives the same two events, and its lines gain `span` and `spans` keys from the active spans.
Section 7.5 shows why this is additive.

### 7.4 Exporter, queues and flush

- **Transport.**
  - `opentelemetry-otlp` is used with `http-proto` and **no client feature**. Its own reqwest
    features would pull reqwest 0.13 (verified: otlp 0.33.1 depends on `reqwest ^0.13.1`,
    optional, behind `reqwest-client` / `reqwest-blocking-client`).
  - `telemetry.rs` implements `opentelemetry_http::HttpClient` for a small wrapper around
    **our reqwest 0.12**, with its `blocking` feature added (one new feature, no new crate
    version).
  - The trait is `send_bytes(&self, Request<Bytes>) -> Pin<Box<dyn Future<Output =
    Result<Response<Bytes>, HttpError>> + Send>>`, with `Debug + Send + Sync` (docs.rs
    opentelemetry-http 0.33.1). It is wired with `WithHttpConfig::with_http_client` (docs.rs
    opentelemetry-otlp 0.33.1).
  - The client:
    - has the 3 s timeout, `redirect(Policy::none())` and the optional CA;
    - is built lazily on its first `send_bytes`, on the SDK's export thread;
    - returns the response status with an empty body.

    reqwest's blocking client must not be created, used or dropped inside a tokio runtime.
    The export thread is not a tokio thread.
  - The exporter's `with_timeout` is not relied on, because the client enforces the timeout.
  - **Retries are off.** The client calls `.with_retry_policy(RetryPolicy::disabled())` on both
    exporters, so each export is a single attempt. The default is `recommended()`: 3 retries
    with backoff, and docs.rs says "a server-provided throttling delay may raise this limit". A
    hostile 429 with `Retry-After` could then stall the export thread. A failed batch is
    dropped. `RetryPolicy` exists with `http-proto` (docs.rs opentelemetry-otlp 0.33.1).
- **Why blocking.** The SDK's default `BatchSpanProcessor` and `BatchLogProcessor` export on a
  dedicated OS thread. The docs say they do not support async HTTP clients, and recommend a
  blocking client or the experimental async-runtime processor (docs.rs opentelemetry_sdk
  0.33.1, `BatchSpanProcessor`). The blocking path also keeps the exporter away from tokio's
  shutdown.
- **Bounded queues that drop.** `BatchConfig` defaults are a queue of 2048, a batch of 512 and
  a 5 s delay, honouring `OTEL_BSP_*`. When the queue is full, spans are dropped (docs.rs
  `BatchConfigBuilder`). Spans end and records are emitted through a non-blocking hand-off, so
  a slow collector never holds up a node.
- **Sampling.** The SDK default, ParentBased(AlwaysOn), honours a CI parent's sampled flag.
- **Resource.** `service.name` is `OTEL_SERVICE_NAME` or `oxid`, and `service.version` is the
  oxid version. Whether `Resource::builder()` also applies `OTEL_RESOURCE_ATTRIBUTES` in 0.33
  is unverified (OpenTofu does not); either is acceptable.
- **No feedback loop.** The SDK's `internal-logs` feature is off (`default-features = false`).
  The OTEL layers accept only the two oxid targets, so reqwest and hyper events cannot recurse.
- **Flush on every exit, capped at 2 s in total.**
  - `telemetry::shutdown()` runs `shutdown_with_timeout(2 s)` on the tracer and logger
    providers, each in its own fresh `std::thread`, in parallel, so one cannot use up the
    other's budget. Fresh threads also avoid the deadlock the SDK docs warn about, which comes
    from blocking shutdown on a current-thread runtime's main thread.
  - The providers live in a `OnceLock` and are never dropped. Dropping the last
    `SdkTracerProvider` triggers a second shutdown with no cap. The caller waits on a channel with one shared 2 s deadline,
    so a hung export thread cannot hold the process.
  - `telemetry::exit(code) -> !` runs `shutdown()` and then `std::process::exit(code)`. It is a
    no-op flush when telemetry was never initialized, which is the case for the four early
    exits: 554, 689, 699 and 739. The interface commit moves 739, the log-file open failure,
    into `telemetry::init`, together with the logging block.
  - The panic hook's exit 141 (a closed stdout, `main.rs:19`) also flushes. A root span that is
    still open at that point is lost, which is accepted.
  - Every `std::process::exit` in `main.rs` becomes `telemetry::exit`. A `clippy.toml` with
    `disallowed-methods = ["std::process::exit"]` enforces this. The one `#[allow]` is inside
    `telemetry::exit`.
  - **The root span must end before the flush.** The three exits that happen inside a command
    (800 detailed exit code, 5993 drift, 6346 validate) instead return a marker error
    `ExitStatus(n)`, as `Interrupted` is a marker today. `main` turns it into
    `telemetry::exit(n)` after the instrumented future has finished. That happens before the
    `-json` error reporting at `main.rs:868-879`, so the marker is never reported as an error.
  - The normal end of `main` calls `telemetry::shutdown()` before it returns `result`.
  - SIGKILL and an unhandled SIGTERM end the process with no flush. Export is best effort.

### 7.5 `TF_LOG` and `TF_LOG_PATH` (DEFERRED: not in 0.9.0, see 14.4)

- **`TF_LOG` without `TF_LOG_PATH`** raises the stderr level **of oxid's own code and of
  `provider_stderr` only**, as OpenTofu logs only its own code. The filter is
  `warn,oxid=<lvl>,provider_stderr=<lvl>`; it is never global, so h2, hyper, sqlx and rustls
  internals do not flood stderr. `--verbose` still gives `debug` (global, as today) and takes
  precedence.
  - `TRACE`, `DEBUG` and `INFO` (case-insensitive) set `<lvl>`.
  - `JSON` sets trace level, in JSON lines.
  - Any other value means trace level plus one warning, as OpenTofu does.
  - `WARN`, `ERROR` and `OFF` leave the level at `warn`. A value that would *lower* the level
    is ignored, because oxid's own warnings go through this channel (`warn!`, for example
    `provider_stderr` at `protocol.rs:539`). Hiding them would change what users see today.
    This is the one deliberate difference from OpenTofu.
- **`TF_LOG` with `TF_LOG_PATH`** adds a third layer: a file with the same scoped filter
  (which also excludes `run_span` and `run_audit`). If the file cannot be opened, oxid gives one
  warning and continues without it: `TF_LOG` never fails a run, unlike `--log-file`. A file that
  already exists keeps its mode, with `private_fs`'s warning when others can read it.
  A new file is created owner-only and appended to. stderr then stays exactly as it is today. OpenTofu sends logs only to
  the file; oxid does not move today's stderr warnings into it. `TF_LOG_PATH` without `TF_LOG`
  does nothing, as in OpenTofu.
- **`TF_LOG=JSON`** writes lines with OpenTofu's hclog keys: `@level` (lowercase), `@message`,
  `@module` (`oxid.<target>`) and `@timestamp` (RFC 3339, microseconds), plus the event's
  fields flattened. This is a small custom `FormatEvent` in `telemetry.rs`.
- **`--log-file`** keeps its format. Its lines gain the additive `span`/`spans` keys and the
  two audit events. Nothing is renamed and nothing is removed.
- **Every layer has its own per-layer filter.** Today's no-log-file path uses a global
  `with_env_filter("warn")` (`main.rs:763-768`); that would disable the info spans for the OTEL
  layer too, so Track C replaces it. The console and `TF_LOG_PATH` filters add
  `run_span=off,run_audit=off`. The `--log-file` filter keeps both targets at `info`. The target
  names are chosen not to start with `oxid`, because `EnvFilter` matches targets by prefix: a
  directive `oxid=debug` would otherwise match them. `--verbose` output therefore keeps today's lines and gains no
  span prefixes. *To verify while building:* per-layer filtering must hide the context of a
  filtered span from that layer's formatter.
- **Users who set `TF_LOG` for OpenTofu** now also get oxid's logs. That includes provider
  stderr at debug, unmasked, exactly as `--verbose` shows it today and as `tofu` shows it under
  `TF_LOG=DEBUG`. The CHANGELOG says so (section 14, Q4).
- Providers already inherit `TF_LOG` and `TF_LOG_PROVIDER`. That does not change.

## 8. What `oxid query` users see

Both backends expose the new columns with no setup:

- SQLite copies `runs` when the SQL names it.
- PostgreSQL's views are refreshed at migration 10.

`oxid query --schema` lists the columns. The docs (`docs/commands.md`) give the
source/trust table from 4.1.

**Who changed a resource** (both dialects):

```sql
SELECT h.captured_at, h.action, r.operation, r.actor, r.actor_source, r.initiator_kind,
       r.agent, r.ci_system, r.ci_run_url, r.vcs_commit, r.reason, r.db_user, r.plan_sha256
FROM resource_history h JOIN runs r ON r.id = h.run_id
WHERE h.address = 'aws_s3_bucket.logs'
ORDER BY h.captured_at DESC;
```

**All runs started by agents** (both dialects):

```sql
SELECT started_at, operation, status, agent, agent_session, actor, reason, error_code
FROM runs WHERE initiator_kind = 'agent' ORDER BY started_at DESC;
```

**Each apply with the plan it applied**: the plan row, and the maker recorded in the file,
which is there even without the row.

```sql
-- SQLite
SELECT a.started_at AS applied_at, a.actor AS applied_by, a.ci_run_url AS apply_job,
       p.started_at AS planned_at, p.actor AS planned_by, p.ci_run_url AS plan_job,
       json_extract(a.provenance_json, '$.plan.made_by.actor') AS planned_by_per_file,
       a.plan_sha256
FROM runs a
LEFT JOIN runs p ON p.workspace_id = a.workspace_id AND p.operation = 'plan'
                AND p.plan_sha256 = a.plan_sha256
WHERE a.operation = 'apply' AND a.plan_sha256 IS NOT NULL AND a.status <> 'refused'
ORDER BY a.started_at DESC;
-- PostgreSQL: a.provenance_json->'plan'->'made_by'->>'actor' in place of json_extract(...)
```

**Runs that used an AWS account:**

```sql
-- SQLite
SELECT started_at, operation, actor, cloud_identities FROM runs
WHERE cloud_identities LIKE '%"account":"123456789012"%' AND status <> 'refused';
-- PostgreSQL
SELECT r.started_at, r.operation, r.actor, c->>'principal' AS principal
FROM runs r, jsonb_array_elements(r.cloud_identities) c
WHERE c->>'account' = '123456789012' AND r.status <> 'refused';
```

The SQLite `LIKE` relies on serde_json's compact output (no spaces), which is what is stored.
`json_each` over a column has not been checked under `oxid query`'s SQLite authorizer
(`sqlite.rs:1094-1100`). Track D checks it and documents it if it works.

**Join to CloudTrail:** run `SELECT invocation_id FROM runs WHERE id = '<run>'`, then in
CloudTrail Lake run `… WHERE userAgent LIKE '%oxid-invocation/<invocation_id>%'`.

## 9. Retention and tamper evidence (documented, no code)

- **Retention.** Runs are kept forever, as today. `docs/state-and-safety.md` gives a
  `DELETE FROM runs WHERE started_at < …` recipe for retention and erasure. It also notes that
  history rows keep their `run_id` and lose their actor. There is no prune command.
- **Workspace deletion** cascades to `runs` (`schema.rs:107`): deleting a workspace deletes
  its audit trail.
- **Tamper evidence.** Whoever can write the SQLite file can rewrite its rows. The defensible
  records are:
  - PostgreSQL with `db_user`, with one login per person or pipeline;
  - an OTLP sink the runner does not control;
  - the cloud's own audit log, joined through the user-agent tag.

## 10. Test plan (QA executes it)

All tests are offline. They use `terraform_data` (the builtin provider) or the existing local
fixtures, unless a test is marked otherwise.

- Postgres variants run with `OXID_TEST_PG_URL` (AGENTS.md).
- Every CLI test runs under `env -i HOME=$TMP PATH=$PATH` plus the listed variables, so the
  tester's own environment (for example a Claude Code session) cannot leak in.

### 10.1 Unit-level (`tests/provenance_test.rs`, calls the pure `capture` with maps)

1. **Each CI row of 4.3.** Run id, URL, commit, actor and PR are as specified. GitHub
   `refs/pull/7/merge` gives pr `7`. `GITHUB_TRIGGERING_ACTOR` takes precedence over
   `GITHUB_ACTOR`. `CI=1` alone gives `ci_generic=true`, with `ci_system` NULL and the kind not
   `ci`.
2. **Agents.** Each marker of 4.2. `OXID_AGENT_ID` takes precedence over `AI_AGENT`, which
   takes precedence over the markers. `CLAUDE_CODE_SESSION_ID` is the session fallback.
3. **Precedence.** `actor` is resolved in the order of 4.1, with `actor_source` matching. The
   kind is agent, then ci, then human (tty), then unknown.
4. **Sanitizer.**
   - NUL, ESC, CR/LF, DEL and C1 are removed.
   - Values of 1 MB, including multibyte at the cut, are capped at a char boundary.
   - Each secret pattern is rejected into `rejected`.
   - An empty result becomes `None`.
5. **`OXID_RUN_CONTEXT`.** Valid input is kept. Each of these drops the object with exactly
   one entry in `Captured.warnings`:
   - invalid JSON, a non-object or nested values;
   - more than 2 KiB or more than 32 keys;
   - a key that is `"a\u0000"`, empty, 65 bytes long or `a b`.

   A string value with `\u0000` is cleaned.
6. **`TRACEPARENT`.** A valid value is parsed. All-zero ids, wrong lengths, uppercase hex,
   version `ff` and garbage are ignored.
7. **`record_cloud`** with sample configuration JSON for aws, google and azurerm.
   - The allowlisted fields and sources are recorded.
   - `account` is derived from the role ARN.
   - The env fallback is used only when config is null.
   - `access_key`, `secret_key`, `token`, `credentials`, `client_secret` and `access_token`
     set to `CANARY-…` never appear in the output.
   - An unknown provider records only its source and address.
8. **User-agent env.**
   - Unset becomes the token.
   - `TF_APPEND_USER_AGENT=foo` becomes `foo oxid-invocation/<id>`.
   - A value that already holds the token is unchanged.
   - Both variables are covered.
9. **Child env.** All four `*_HEADERS` variables are removed. The other `OTEL_*` variables are
   kept, and `TRACEPARENT` is kept unchanged.
10. **No false rejections.** `task-runner`, `desk-01`, `risk-team`, `gh_user` and `sk-short`
    pass. Real-shaped AWS, GitHub, GitLab, Slack and Google keys, JWTs and private keys are
    rejected.

### 10.2 State (`tests/state_backend_test.rs`, SQLite and PostgreSQL)

1. **Round trip.** `start_run`, `record_refused_run` and `record_plan_run` write every column.
   On PostgreSQL, `db_user` equals `session_user`; on SQLite it is NULL. Inputs with every
   allowed character class, and JSON built from strings that held `\u0000` before
   sanitizing, insert on PostgreSQL.
2. **Migration 9 to 10.**
   - A v9 fixture, built with the existing old-schema fixture pattern, upgrades.
   - The new columns exist and old rows read NULL. Old rows' `db_user` is NULL, not the
     migrating user.
   - `schema_migrations` reads 10.
   - PostgreSQL views made by `setup-query-role` before the upgrade expose the new columns,
     extending `pg_v8_rebuilds_the_query_views`.
   - `ensure_not_newer` refuses 11.
3. **`list_runs` and `get_latest_run`** exclude plan runs, as they exclude refused ones. After
   only a `record_plan_run`, `list_runs(ws, 1)` is empty and `get_latest_run` is `None`. This
   extends `check_agent_and_refused_runs` (`state_backend_test.rs:1020`).
4. **No UPDATE.** After `complete_run` and `release_holder`, the provenance columns are
   unchanged.

### 10.3 CLI (`tests/provenance_cli_test.rs`, `tests/saved_plan_test.rs`; SQLite and PostgreSQL)

1. **`env -i` human or unknown.**
   - `oxid apply -auto-approve` with no markers gives kind `unknown` (no tty in tests).
   - With `USER` set, `actor` = `os_user` = `$USER`, with source `env:USER`. With `USER` and
     `LOGNAME` unset, both read `uid:<n>` with source `os`.
   - `invocation_id` is 32 hex.
   - The run succeeds.
2. **Agent.** `CLAUDECODE=1 AI_AGENT=claude-code_2-1-296_agent CLAUDE_CODE_SESSION_ID=s-1
   OXID_REQUEST_ID=OPS-1 oxid apply -auto-approve --reason "rotate"` gives kind `agent`, agent
   `claude-code_2-1-296_agent`, session `s-1`, reason `rotate` with source `flag:--reason`, and
   request_id in JSON.
3. **GitHub PR plan, then merge apply, across two directories** (the saved-plan handoff):
   - In `A/`, run `GITHUB_ACTIONS=true GITHUB_ACTOR=pr-author GITHUB_EVENT_NAME=pull_request
     GITHUB_RUN_ID=100 GITHUB_SHA=abc… GITHUB_REF=refs/pull/7/merge GITHUB_REPOSITORY=o/r
     GITHUB_SERVER_URL=https://github.com oxid plan -out p.bin`.
   - Copy `A/` to `B/`, including `.oxid` (same workspace id), or use the same
     `OXID_DATABASE_URL` and schema on PostgreSQL.
   - In `B/`, run `GITHUB_ACTIONS=true GITHUB_ACTOR=merger GITHUB_EVENT_NAME=push
     GITHUB_RUN_ID=200 GITHUB_RUN_ATTEMPT=1 GITHUB_REPOSITORY=o/r
     GITHUB_SERVER_URL=https://github.com oxid apply p.bin`. Set `GITHUB_RUN_ATTEMPT=1` in `A/`
     as well. A plan made with `-var`, `-var-file` or `TF_VAR_*` values is applied with the same
     ones (`oxid apply -var password=… p.bin`): with other values it is refused as
     `saved_plan_mismatch`.
   - A variant with `GITHUB_SERVER_URL` unset gives `ci_run_url` NULL, with the run id still in
     `details.ci`.
   - Assert:
     - the apply row has actor `merger`, kind `ci`, and `ci_run_url` ending `/runs/200/…`;
     - `plan_sha256` equals the file's `sha256`;
     - the join in section 8 returns `planned_by = pr-author` and `plan_job` ending
       `/runs/100/…`;
     - `provenance_json.plan.made_by.actor = pr-author`;
     - the history rows of the applied resources join to the apply.
4. **Plan row missing.** As in 10.3.3, but `B/` gets a copy of `.oxid` taken *before* the plan,
   so the workspace is the same and there is no plan row. Apply succeeds. The join gives NULL,
   and `made_by` from the file is present.
5. **Plan run is best effort.** Make the row write fail with the existing debug-only fault
   hook, `test_fault` (`src/executor/mod.rs:21`), by adding a `fail-plan-run` kind that Track D
   checks in `cmd_plan`. A read-only file or a SELECT-only role would fail earlier, in
   `initialize()` or `reap_dead_runs`. Then:
   - `plan -out` succeeds, writes the file and prints one warning;
   - `plan` without `-out` writes nothing;
   - after a `plan -out` on a fresh workspace with a `terraform.tfstate` present,
     `check_state_imported` still refuses as before (no run listed).
6. **`state rm` and `import ADDR ID`** each create a run (`state rm`, `import resource`). Their
   history rows have a non-NULL `run_id` that joins to that run's actor. After `import ADDR ID`
   then `state rm` down to empty, with a `terraform.tfstate` present, `init` does not
   auto-import (the accepted change of 3.4). A held lock (a second process holds the address)
   records a refused `state rm` run. A forced commit failure, through the `test_fault` hook,
   ends the run `failed`; neither case leaves a `running` row.
7. **Trace id.** `TRACEPARENT=00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01` gives
   `runs.trace_id = 4bf9…4736` with OTEL off. With `TRACEPARENT=garbage`, the run succeeds and
   `trace_id` is NULL.
8. **Terragrunt-like.** Two directories get the same `TRACEPARENT` and are applied in parallel
   against one PostgreSQL. Two runs share the `trace_id` and have different `invocation_id`s.
9. **Agent mode inside CI.** `GITHUB_ACTIONS=true GITHUB_ACTOR=copilot-swe-agent[bot]
   GITHUB_TRIGGERING_ACTOR=alice OXID_AGENT_ID=copilot` gives kind `agent`, actor `alice`
   (from the triggering actor), and `ci_system` filled.

### 10.4 Canary secrets (both backends; Track D's CLI test, plus Track B's stub-provider test)

**Plant `CANARY-7f3a…` in:**

- `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`
- `GITHUB_TOKEN`, `ACTIONS_ID_TOKEN_REQUEST_TOKEN`, `CI_JOB_TOKEN`, `SPACELIFT_API_TOKEN` and
  `CLAUDE_CODE_MESSAGING_TOKEN`
- `TF_VAR_password`, a sensitive variable, and `-var password=…`. The variable is declared and
  *unused*, so state legitimately holds no copy of it.
- `TF_CLI_ARGS_apply="-var password=…"`
- `OTEL_EXPORTER_OTLP_HEADERS=authorization=Bearer CANARY-…`
- `OXID_REASON="AKIAABCDEFGHIJKLMNOP"`, which must be rejected
- a provider config `access_key`, in the 10.1 unit test

**Run** plan `-out`, apply and destroy with `--log-file` and both OTEL signals on, against the
fake collector (10.5). Then run them again with `TF_LOG=TRACE TF_LOG_PATH=…`, asserting only
on the `TF_LOG_PATH` file. `terraform_data` emits no provider stderr, so oxid's own lines are
what is checked there (Done #6).

**Assert** that the canary appears in none of the following, checked by byte grep:

- the SQLite file, including `-wal`;
- `pg_dump` of the test schema. This needs `pg_dump` on `PATH`; the test fails under `CI` if it
  is missing, and otherwise skips with a message;
- the log file and the `TF_LOG_PATH` file;
- stdout and stderr;
- every OTLP request body the collector received;
- a stub provider's dumped environment, for the `OTEL_EXPORTER_OTLP_*HEADERS` canary only.
  Providers inherit the other variables by design (5.4). The stub is installed through
  `dev_overrides`, writes `env` to a file and exits; oxid failing on it is expected. Its env must
  also hold the user-agent token.

### 10.5 Collector behaviour (`tests/telemetry_test.rs`, the CLI, with a test-side `TcpListener`)

1. **Good collector.** C's tests check spans and transport. Provenance attributes on the root
   and the audit events' contents are checked again in D's CLI test once B and D are merged.
   - The listener records each `POST /v1/traces` and `/v1/logs` body.
   - The spans of 7.2 are present by name. The protobuf is decoded with
     `opentelemetry-proto` 0.33.1 (`gen-tonic-messages`, `trace`, `logs`), which C adds as a
     dev-dependency; its prost 0.14 is already in the tree via otlp.
   - The root carries the provenance attributes.
   - With `TRACEPARENT` set, the root's parent is that span id.
   - The two audit events are present.
   - No attribute key is outside the 7.2 and 7.3 lists.
2. **Off.** With no `OTEL_*`, or only `OTEL_EXPORTER_OTLP_ENDPOINT` set, there are no
   connections and the stderr bytes are identical to main before this change. The same holds for
   `OTEL_TRACES_EXPORTER=otlp OTEL_SDK_DISABLED=true`.
3. **Dead collector** (port closed): the exit code is unchanged, there is one warning line, and
   wall time is within the 2 s cap of the OTEL-off time.
4. **Black-hole collector** (accepts, never answers): the same, with wall time ≤ the OTEL-off
   time + 2.5 s. A 300-resource `terraform_data` apply's time *before the flush* (the
   `apply.summary` event's `elapsed_secs`) is within 10% of the OTEL-off run.
5. **Slow-drip and malicious collector:**
   - It answers 500, 429 with `Retry-After: 3600`, or 301 to another port. The other port must
     see **no** request (no redirects), and the 429 must cause no retry.
   - It starts a 1 GB response body. The collector side counts the bytes it managed to write
     before oxid closed the connection, and that count must stay under 1 MB. oxid exits within
     the 10.5.4 bound.
   - It sends invalid HTTP.
   - In every case the exit code is unchanged and at most one warning appears.
6. **Exit paths flush.**
   - Each of `plan -detailed-exitcode` (2), `drift` with drift (2), invalid `validate` (1),
     `-json` apply error (1) and Ctrl-C during apply (130) still sends its root span to the
     good collector.
   - `cargo clippy` with `clippy.toml` proves no bare `std::process::exit` is left.
7. **Cleartext credentials.** An `http://` non-loopback endpoint with headers, or with a user
   name, password or query string in the URL, disables export, with one warning. Without them,
   export happens.
8. **`TF_LOG`.**
   - Each level selects what is shown.
   - `TF_LOG=JSON` lines parse and carry `@level`, `@message`, `@module` and `@timestamp`.
   - `TF_LOG_PATH` without `TF_LOG` creates no file.
   - With `TF_LOG`, the file is mode 0600 and appends, and stderr is unchanged.
   - `TF_LOG=ERROR` and `TF_LOG=OFF` still show today's warnings.
   - `--verbose` output with no `TF_LOG` matches main before this change line for line, minus
     timestamps.
   - `--log-file` lines still have `timestamp`, `level`, `fields` and `target`.

### 10.6 Upgrade, release and live checks

1. **Upgrade.**
   - Create a database with the latest released binary before 0.9: 0.8.x, or v0.7.1 until 0.8
     ships. Both are schema 9. Run apply and destroy on SQLite and PostgreSQL, with
     `setup-query-role` on PostgreSQL.
   - Then run 0.9.0-rc.N `oxid query "SELECT …new columns… FROM runs"`. Old rows read NULL and
     a new apply fills them.
   - The 0.8 binary then refuses the database with the "newer schema" error.
2. **Bench.** `bench/run.sh 1000 oxid terraform tofu`, main against the branch, with OTEL off:
   the median of three is within 5% / 30 ms, as in design 0005. Then the same with
   `--log-file`, and with OTEL on against the good collector, reported but not gated.
3. **Live (once, before rc.1; the only cloud step; within the AWS approval in project memory).**
   - One `aws_s3_bucket` apply and destroy in eu-central-1. CloudTrail shows `userAgent`
     containing `oxid-invocation/<id>` for that run's calls.
   - The same on GCP project `ops0-470113` through `callerSuppliedUserAgent`.
   - Record the result in the PR. If the token does not appear, the doc and CHANGELOG say
     "AWS/GCP join unverified" instead of shipping a claim.

## 11. Implementation: tracks

### 11.0 Interface commit (main session, before the tracks; about 1 hour)

It makes the shared signatures real, so that the four tracks own disjoint files.

- `src/state/models.rs`: `RunProvenance` (3.2) and `PlanMaker` (3.5).
- `src/state/backend.rs`, `sqlite.rs` and `postgres.rs`:
  - the new `start_run` and `record_refused_run` signatures, still writing only `holder` and
    `agent_id`;
  - `record_plan_run`, returning `Err("not yet")`.
- Every call site updated to `RunProvenance { holder, agent_id, ..Default::default() }`:
  `main.rs` (5) and `tests/{state_backend_test,parallel_plan_test}.rs`.
- `src/provenance.rs` stubs, every function returning empty values:
  - `pub struct OsFacts { uid: Option<u32>, hostname: Option<String>, tty: bool }`;
  - `pub struct Captured { pub provenance: RunProvenance, pub warnings: Vec<String> }`;
  - `capture(env: impl Fn(&str) -> Option<String>, os: OsFacts, reason: Option<&str>) ->
    Captured` (pure);
  - `init(reason: Option<&str>) -> &'static Captured` (captures once from the process);
  - `current() -> &'static Captured`;
  - `invocation_id() -> &'static str`;
  - `record_cloud(instance: &str, source: &str, config: &serde_json::Value)`;
  - `cloud_identities() -> Option<serde_json::Value>`;
  - `child_env(get: impl Fn(&str) -> Option<String>) -> (Vec<(String, String)>, Vec<String>)`,
    returning the variables to set and to remove;
  - `sanitize_plan_maker(PlanMaker) -> PlanMaker`.
- `src/telemetry.rs`:
  - `pub struct Options { verbose: bool, log_file: Option<String>, no_color: bool, otel:
    bool }`, where `otel` is false for `watch`;
  - `init(&Options)` holds today's logging block **moved verbatim** from `main.rs:713-769`;
  - `exit(code) -> !` is `std::process::exit`;
  - `shutdown()` is a no-op;
  - `root_span(&RunProvenance, command) -> Span` returns `Span::none()`, and
    `trace_id() -> Option<String>` returns `None`;
  - `audit_run_started(&RunProvenance, run_id, operation)` and `audit_run_completed(...)`
    are no-ops.
- `main.rs`, mechanical wiring, so that Track C can test export end to end before Track D:
  - the command future is `.instrument(telemetry::root_span(..))`;
  - `telemetry::shutdown()` runs at the end of `main`;
  - every `std::process::exit` becomes `telemetry::exit`;
  - the two `audit_*` calls go next to each `start_run` and `complete_run`.
- `pub mod provenance;` in `src/lib.rs`; `mod provenance; mod telemetry;` in `main.rs`.

Gates: fmt, clippy and the full suite, with behaviour identical to main.

### 11.1 Track A: state (owns `src/state/{migration,postgres_schema,backend,models,sqlite,postgres}.rs`, `tests/state_backend_test.rs`, `tests/parallel_plan_test.rs`)

- Migration 10 on both backends (3.1) and `refresh_views` at 10.
- The INSERTs write every `RunProvenance` field. JSON goes in as TEXT on SQLite and as JSONB
  through sqlx's `json` feature on PostgreSQL.
- `record_plan_run`.
- `list_runs` excludes plan runs on both backends.
- Tests 10.2.

### 11.2 Track B: capture and provider env (owns `src/provenance.rs`, `src/state/lock.rs` (`hostname` made `pub(crate)` only), `src/provider/protocol.rs`, `src/provider/manager.rs`, `tests/provenance_test.rs`, `tests/provider_env_test.rs`)

- Sections 4 and 5: the capture, the sanitizer, the CI and agent tables, `record_cloud` at
  `manager.rs:572`, the `Configure provider` span at `manager.rs:575`, and the child env at
  `protocol.rs:455`.
- Tests 10.1 and the stub-provider env part of 10.4.

### 11.3 Track C: telemetry (owns `Cargo.toml`, `Cargo.lock`, `src/telemetry.rs`, `src/dag/walker.rs`, `src/executor/engine.rs`, `tests/telemetry_test.rs`)

Dependencies:

```toml
opentelemetry = { version = "=0.33.1", default-features = false, features = ["trace", "logs"] }
opentelemetry_sdk = { version = "=0.33.1", default-features = false, features = ["trace", "logs"] }
opentelemetry-otlp = { version = "=0.33.1", default-features = false, features = ["http-proto", "trace", "logs"] }
opentelemetry-http = { version = "=0.33.1", default-features = false }
tracing-opentelemetry = { version = "=0.34.0", default-features = false }
opentelemetry-appender-tracing = { version = "=0.33.1" }
reqwest = { version = "0.12", default-features = false, features = ["json", "rustls-tls", "blocking"] }

[dev-dependencies]
opentelemetry-proto = { version = "=0.33.1", default-features = false, features = ["gen-tonic-messages", "trace", "logs"] }
prost014 = { package = "prost", version = "=0.14.N" }  # N: the 0.14 release Cargo.lock resolves for otlp; `Message::decode` in tests
```

What the pins rest on (crates.io, checked 2026-12-19):

- **Releases.** opentelemetry-otlp 0.33.1 and opentelemetry-appender-tracing 0.33.1 were
  released 2026-10-09. tracing-opentelemetry 0.34.0 was released 2026-09-23 and requires
  `opentelemetry ^0.33.0` and `tracing-subscriber ^0.3.22`; ours is 0.3.23.
- **Feature graph.** otlp's `http-proto` enables `opentelemetry-proto/gen-tonic-messages`,
  which enables only `prost`. This adds prost 0.14 next to our 0.13, which no current release
  avoids, and **no tonic**. `http-proto` also turns on otlp's `metrics` feature, which compiles
  the metrics code; no meter provider is built. otlp's reqwest (0.13) is optional and stays off. opentelemetry-http
  0.33.1's reqwest is optional too.
- **Unverified.** The release dates of `opentelemetry` and `opentelemetry_sdk` 0.33.1 were not
  checked one by one; they are the same release train, and otlp 0.33.1 requires `^0.33.1` of
  both. C confirms them on crates.io and also confirms:
  - that opentelemetry-http re-exports `Bytes`, `Request` and `Response`; otherwise add `http`
    and `bytes`, which are already in Cargo.lock;
  - the exact `TracerProviderBuilder` and `SdkLoggerProvider` method names.

C reports `cargo tree -d` before and after. The only new duplicate majors allowed are prost and
prost-derive 0.14, and (decided 2026-12-19 when Track C found it) rand, rand_chacha and rand_core
0.9 with getrandom 0.3 and its small target deps: opentelemetry_sdk's `trace` feature requires
`rand ^0.9` in every release from 0.31 to 0.33.1, so no version avoids them.

Work:

- 7.1 to 7.5: the logging init, OTEL init, the HTTP client, `shutdown`, `exit`, the root span
  and `trace_id`, and `TF_LOG`.
- The `Plan phase` and `Apply phase` spans in `engine.rs`, and the node spans in `walker.rs`.
- Tests 10.5.

### 11.4 Track D: CLI wiring and docs (owns `src/main.rs`, `clippy.toml`, `docs/commands.md`, `docs/state-and-safety.md`, `docs/postgresql.md`, `CHANGELOG.md`, `tests/provenance_cli_test.rs`, `tests/saved_plan_test.rs`)

- A global `--reason` flag. The tofu-style `-reason` spelling works through `tf_style_args`.
- `provenance::capture` after parse, then `telemetry::init`, then capture's warnings. OTEL is
  skipped for `watch`.
- The real `RunProvenance` passed to the root span, and `Span::current().record("oxid.run.id")`.
- A `RunProvenance` built at every run site, with `trace_id` and `cloud_identities`.
- `plan -out`: `made_by` in the file, then a best-effort `record_plan_run`.
- `read_plan_file` returns the SHA-256, and apply fills `plan_sha256` and `details.plan`.
- `engine.initialize_providers` before locks for a saved-plan apply and
  `destroy -refresh=false`.
- Runs for `state rm` and `import ADDR ID`.
- The `finish_run` helper (one `complete_run` plus `audit_run_completed`).
- The `ExitStatus` marker for the three exits inside a command, and `clippy.toml`. The other
  exits were routed through `telemetry::exit` in the interface commit.
- Docs: 4.1's table, 8's queries, 9's retention and roles, 7's env vars marked experimental, and
  the CHANGELOG "Upgrading" notes (downgrade refusal, `TF_LOG` now honoured, `--log-file`'s
  additive keys).
- Tests 10.3, 10.4 (except the stub provider) and 10.5.6. The exit-path cases go in
  `tests/provenance_cli_test.rs`, with a copy of C's test collector helper.

### 11.5 Merge order and gates

The interface commit lands first. A, B and C then run in parallel, each in its own worktree,
and merge in the order A, B, C: their files are disjoint. D develops against the interface
commit, rebases on A+B+C, and merges last; its end-to-end tests need all three. The main
session then runs 10.6.

Every track's gates are those in AGENTS.md:

- fmt;
- clippy `--all-targets --all-features -D warnings`;
- the full suite, with `OXID_TEST_PG_URL` for A and D.

D also runs `tests/e2e/provider_matrix.sh` (local cases) and the bench of 10.6.2. Each track's
change gets the four review passes.

## 12. Decisions where the reports disagree, or where the source overrules them

| Topic | Reports | Decision and reason |
|---|---|---|
| OTEL on-switch | security-1 and tf-2: on when an endpoint is set. tf-1 and security-3: `OTEL_*_EXPORTER=otlp` | **`=otlp`**, as OpenTofu and Terraform do. CI that already sets these for tofu lights up the same way, and an endpoint alone exports nothing. |
| Cargo feature `otel` | security-1, security-3 and tf-2: behind a feature | **No feature.** The owner wants it compiled into release builds. One build configuration to test (constitution III: no flags without a second use case). |
| OTLP transport | security-3: otlp's `reqwest-blocking-client`, which adds reqwest 0.13 | **Our reqwest 0.12 (blocking) behind otlp's `HttpClient` trait.** No second reqwest. Verified in the crate dependency lists. |
| Storage shape | tf-2: 7 columns plus `context_json`. security-2: columns plus a `run_identities` table. identity-2: a key-value `run_identities`. identity-1: one JSON plus 4 columns | **16 query columns plus 2 JSON columns on `runs`, one INSERT.** The questions owners ask (who, agent, CI, plan, account) need no dialect-specific JSON. A new table would need its own write, view and grants. |
| Cloud join token | security-2 and identity-2: the run id | **`invocation_id`.** Providers start before the run row exists (`main.rs:2207` comes before 2346). |
| When plan writes a run | security-2: every plan. tf-2: `-out` only | **`-out` only, best effort** (owner). It is excluded from `list_runs`, which none of the reports noticed (`main.rs:1390, 1563`). |
| Git metadata | identity-1: `git rev-parse` / `status` with a timeout. security-1: read `.git` directly | **Neither.** No git process and no file reads (owner; `core.fsmonitor` risk). The commit comes from CI env only. Local commit is future work. |
| HTTPS for OTLP | security-1 M6: refuse non-loopback `http` | **Allow `http`; refuse only `http` plus headers (or a user name, password or query string in the URL) to a non-loopback host.** Sidecar collectors use plain `http`, and no values are exported. |
| Provider stderr in OTEL logs | security-3: bridge warn lines (masked) | **Nothing from existing events, only the `run_audit` target.** The owner excludes provider stderr. Existing events carry `error` text and `resource_id`. |
| Error text on spans | security-3: masked message | **Error code only.** Masking misses transformed secrets (`engine.rs` `Secrets` notes this). |
| Flush cap, export timeout | OpenTofu: 5 s. security-3: ≤ 2 s and 3 s. security-1: 2-5 s and ≤ 5 s | **2 s cap and 3 s timeout.** The cap bounds what a dead collector costs the run. |
| `BAGGAGE`, `OTEL_RESOURCE_ATTRIBUTES` | tf-1: honour both (Terraform's superset) | **`BAGGAGE` not read** (OpenTofu parity, owner). Resource attributes as the SDK does by default (unverified). |
| Exit sites | security-3 and tf-2 list line numbers from older main | Re-verified on b18dfad: 19, 554, 689, 699, 739, 800, 876, 883, 5993, 6346. |
| `TF_CLI_ARGS` | tf-3: unsupported | **Supported on main** (`main.rs:604-648`). Its words are argv, which is never recorded. |
| Agent markers | identity-1: long list. tf-3: Cursor and Codex unverified | **Six markers with stated evidence** (4.2). Third-party-detector-only markers are left out (Copilot, Amp, Devin). |
| Agent variable name | identity-1: new `OXID_AGENT`. tf-3: keep `OXID_AGENT_ID` | **Keep `OXID_AGENT_ID`.** One name for one thing; it is already documented. New: `OXID_ACTOR`, `OXID_AGENT_SESSION`, `OXID_REQUEST_ID`, `OXID_REASON`, `OXID_RUN_CONTEXT`. |
| Emails, SSH IP, git author, argv, parent chain | identity-1: optional | **Never collected** (minimization). |
| `OXID_PROVENANCE=minimal|off`, prune command, `run_resources` timings, approvals | security-1, security-2, tf-2 | **Out of 0.9.0** (owner: stable, not more features). Listed in section 13. |
| Closing actorless writes | tf-2: `state rm`, `import ADDR`, `state mv` | **`state rm` and `import ADDR ID` only.** `state mv` writes no history, so there is no row to attribute. |
| GCP `request_reason` | identity-2: set it when unset | **No.** Some orgs use it for Access Approval justification; that would mean rewriting user intent. |
| `TF_LOG`, OTEL logs, `OXID_RUN_CONTEXT` | cold review 1: cut all three for stability | **Kept**, because the owner asked for each by name. Each is made smaller instead: `TF_LOG` is scoped to oxid's own targets and never lowers the level; OTEL logs carry two events only; `run_context` is a flat object with strict keys. Q4 asks the owner again about `TF_LOG`. |
| `db_user` trust | owner: "the trustworthy one" | **Trustworthy as the login, not as an unforgeable stamp.** oxid's user owns the schema and runs migrations, so a column-grant layout is untested (section 13). |
| Strip collector headers from YAML mode's `terraform` | security-3: from every child | **Providers only.** OpenTofu run by YAML mode needs its own OTEL headers. |
| Saved-plan apply provider start | none of the reports | **Configure before the locks** (5.1), so `cloud_identities` is in the single INSERT with no UPDATE path. |

## 13. Future (not 0.9.0)

- An opt-in caller-identity probe (`aws_caller_identity`, `azurerm_client_config`,
  `google_client_openid_userinfo`, never `google_client_config`), auto-skipped under the
  `skip_*` flags.
- Verified CI identity from OIDC claims.
- The local git commit, read safely.
- OTEL metrics.
- `TRACEPARENT` for providers.
- gRPC OTLP, once oxid is on tonic 0.14.
- mTLS to the collector.
- A PII-minimizing mode.
- A prune command.
- Signed plans and approvals (design 0004 phase 2).
- A PostgreSQL role layout that makes `db_user` unforgeable (column-level grants), with its own
  end-to-end test.
- Runs for `state mv`.
- `run_resources` start and end times.
- Recording refused destroys.

## 14. Decisions on the open questions

Decided by the main session on 2026-12-19 while the owner was away; these supersede the
sections they name. The owner may revisit any of them before 0.9.0-rc.1.

1. **Migration number.** 10, or the next free number if 0.8.0 takes 10 first. The SQL does
   not change.
2. **Opt-outs.** `OXID_NO_USER_AGENT_TAG=1` ships (5.3): when set, providers' user-agent
   variables are left exactly as the user set them. It is cheap insurance against a proxy or
   provider that rejects a changed user agent. No opt-out for the OS user and hostname, which
   `holder` already stores.
3. **New runs.** Keep the runs for `state rm` and `import ADDR ID`: they change state, so
   they belong in the history.
4. **`TF_LOG` parity.** Deferred: 0.9.0 does not read `TF_LOG` or `TF_LOG_PATH`, and 7.5 is
   not built. CI that sets `TF_LOG` for OpenTofu would otherwise make oxid print unmasked
   provider stderr into CI logs. Revisit once provider stderr is masked.
5. **Configuring earlier.** Accepted as written in 5.1: the two paths then behave as a
   fresh-plan apply already does.
6. **Plain `http`.** Agreed, as written in section 6, item 9.
