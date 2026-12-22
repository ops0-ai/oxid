# Design: agent mode

Status: proposed. References are to `main` at 3f161d3. Evidence for agent friction comes from
four recorded agent sessions against v0.5.1 (first stack, two agents on one state, `kill -9`
recovery, SQL-only audit) and the agent-DX, AEO and security reviews written with them. Where
v0.5.1 and `main` differ, `main` is what this design builds on.

## 1. Goal and definition of done

When an AI agent runs Oxid, Oxid should be:

- **Easy to drive:** every command answers with one JSON document. A failure carries a stable
  code, a fixed hint and the next step (retry, plan again, fix the configuration, ask a human).
  Nothing prompts. There is no colour, and no plan text to scrape.
- **Safe by default:** an agent cannot delete or replace infrastructure, or edit state by hand,
  without a human. Mistakes and prompt-injected instructions stop at Oxid with a clear
  refusal, not at the cloud.
- **Careful with secrets:** nothing Oxid prints in agent mode holds a sensitive value.
- **Relational:** state is a database the agent can find its way around. It can list the
  tables and columns, see who ran each run (including refused attempts), and orient itself
  with one call.

Done for the MVP (phase 1, section 9) means:

1. With agent mode on, every `oxid` command prints exactly one JSON envelope on stdout (3.2;
   the exceptions, `--help`, `--version`, a closed stdout and a killed process, are listed there),
   exit codes stay as they are today (3.6), and every refusal listed in 3.3 carries its code.
2. In agent mode, `apply` refuses a plan containing a delete or a replace, and the human-only
   commands (3.4) refuse to run. A human outside agent mode can still do all of it.
3. Plan, show and output payloads in agent mode hold no sensitive value. A test plants a
   secret in a variable, in a provider-marked attribute and in a sensitive output, and checks
   that the secret never appears anywhere on stdout or stderr.
4. `runs` records `agent_id` and `error_code`. Refused applies are recorded as `refused` runs
   and still never count as runs anywhere Oxid checks whether a workspace "has run" (4.1).
5. `oxid agent context`, `oxid agent init` and `oxid query --schema` work on SQLite and
   PostgreSQL.
6. The bug fixes B1 to B7 (3.8) are in, in every mode, and each replays the session step that
   found it.
7. Every gate in AGENTS.md is green, the PostgreSQL tests included.

## 2. What is there today

What agents already get (verified in the sessions and in code):

- Stdout and stderr are separate. `plan --json` sends progress to stderr through
  `StdoutToStderr` (`src/main.rs:1189-1218`).
- `-input=false` means nothing prompts (`require_input`, `main.rs:1642`). Exit codes are 0, 1,
  2 (clap usage errors; `plan --detailed-exitcode` and `drift` with changes), 130 on interrupt
  (`main.rs:598`) and 141 on a closed stdout (`main.rs:19`).
- `OXID_AGENT_ID` is appended to the lock and run holder string, as
  `user@host pid=N host=<id> id=<rand> agent=<id>` (`src/state/lock.rs:111-131`). It is the only
  place the agent appears.
- Locks are per resource, and a held lock fails at once by default, naming the holder
  (`acquire_run_locks`, `main.rs:1880-1940`). Stale plans are refused. The crash journal
  (`pending_ops`) prevents duplicate creates.
- `oxid query` is read-only and redacted. On SQLite it runs on an in-memory copy of the tables
  the SQL names (`src/state/sqlite.rs:1008-1051`). On PostgreSQL it runs as a role that can
  read only redacted views (`postgres.rs:308-385`).
- Text output masks sensitive values by their marks, in the formatter. Provider diagnostics and
  provider log lines are masked by the run's secret strings (`RUN_SECRETS`,
  `src/executor/eval.rs:336-360`, used in `protocol.rs`).

Friction measured in the sessions, checked against `main`:

| # | Friction | Where |
| --- | --- | --- |
| F1 | The stale-plan error on `apply --auto-approve` says "Run `oxid plan -out` again", which gives a plan file and no apply. The engine's `PLAN_AGAIN` has the right text. | `main.rs:1536`; `engine.rs:3237` |
| F2 | Errors are free text. An agent has to tell a held lock from a stale plan from a crash by matching strings. | `bail!` throughout `main.rs`; typed `StateError` (`src/state/error.rs`) only for state |
| F3 | `plan --json` and `show --json` hold sensitive values in plain text: `before`/`after`, `variables`, `configuration`, and sensitive outputs' `planned_values.outputs[].value` and `output_changes[].after`, as in Terraform. This is the output agents are told to use. | `src/output/formatter.rs:865-866`, `:918-940`, `:949`, `:962` |
| F4 | The schema can't be found from the CLI. `SELECT ... FROM sqlite_master` returns "No results." because only tables the SQL names are copied, and `PRAGMA` is refused. The sessions and the review that ran alongside them hit 5 wrong guesses: `resources.run_id`, `runs.agent`, `resource_history.agent_id`, a `locks` table, `pending_ops.operation`. | `sqlite.rs:1020-1033`; `src/state/query.rs:54-56` |
| F5 | The agent is visible only inside `runs.holder`, so agents parse `substr(holder, instr(holder,'agent=')+6)`. History has no actor column. | `lock.rs:121-123`; `schema.rs:125-134` |
| F6 | Refused applies leave no trace: `start_run` comes after the lock and staleness checks. | `main.rs:1527-1549` |
| F7 | `-w` defaults to `./.oxid` whatever `-c` says. From a repo root, `oxid plan -c infra` opened (and created) a new empty database. | `main.rs:69`; `open_backend`, `main.rs:620` |
| F8 | `oxid init` writes no `.gitignore`, and `.oxid/oxid.db` and saved plans hold secrets in plain text. | `cmd_init`, `main.rs:802` |
| F9 | An agent's `export OXID_AGENT_ID=...` lasted for one tool call. Later calls ran without an identity. | session "first-stack", note 0 |
| F10 | A dead run reads `running` until the next plan, apply or destroy reaps it. Read-only commands don't say so. | `reap_dead_runs`, `main.rs:1855` |
| F11 | `resource_dependencies` is never written: `set_dependencies` has no caller outside `src/state/`. `run_resources.diff_json` is always NULL (`engine.rs:3995`). | `backend.rs:62` |
| F12 | Nothing tells an agent from a human, so the threat model's H-4 holds: approval is `--auto-approve`, there is no policy or budget, and secrets reach agent context. | `docs/engineering/SECURITY_THREAT_MODEL.md` H-4, section 6 |
| F13 | The stale-plan hint drops what the agent ran: no `-target`, no plan file name. In "two-agents" step 8 the agent followed it literally (`oxid plan -out gateway.plan`, untargeted), and from its out-of-date checkout that plan would have reverted agent-a's `time_sleep.api` and replaced a resource it never meant to touch. Nothing in the plan said the change undid another agent's work. | `main.rs:1536`, `:1359`; `SavedPlan`, `main.rs:1234-1242` (no targets) |
| F14 | Every `-target` prints a three-line warning calling targeting "exceptional", while per-resource targeting is the documented way for several agents to stay in their lanes. | `warn_targeting`, `main.rs:1088-1097` |
| F15 | A refused `apply` prints the whole plan first and then the lock or stale-plan error, so the agent reads a plan that will not run. | `print_resource_plan`, `main.rs:1462`, before `acquire_run_locks` |
| F16 | Crashes stay hidden from read-only commands. A dead run reads `running` until the next plan, apply or destroy. Once reaped, its `completed_at` is the time it was *noticed* (`release_holder`, `sqlite.rs:503-512`), which makes durations wrong. `state list` and `query` don't mention `pending_ops`. In "crash-recovery" step 7, the agent cleared a journaled create itself, though the docs say to hand that to a human. | `reap_dead_runs`, `main.rs:1855`; `StateCommands::List`, `main.rs:2613` |
| F17 | A targeted replace leaves dependents built from the old object, and nothing says so. Query 9 of the sessions: `random_pet.gateway_name.keepers.gateway` still names a gateway two replacements old. | `-target` path of `engine.plan` |
| F18 | `resources.version` is undocumented. It starts at the workspace `serial + 1`, so three new resources read 1, 2, 3 and a twice-replaced one reads 12, which agents took for a bug. | `queries.md` 12; `docs/commands.md` |
| F19 | Mid-replace (or after a delete), `oxid query` shows every history attribute except `id` as `(sensitive value)`, non-secret `triggers` included. A history row whose resource has no `resources` row is redacted wholesale, because pre-0.5.0 rows may be unmasked (`QUERY_REDACTIONS`, `sqlite.rs:1334-1349`), even though every row written since 0.5.0 is stored masked. | `sqlite.rs:1336-1347`; the same rule in the PostgreSQL view |

## 3. Design

### 3.1 Turning it on, and identity

Agent mode is on when any of these holds:

1. `OXID_AGENT_ID` is set and non-empty. It is the variable every Oxid agent doc already tells
   agents to set, so its presence means an agent is running.
2. A known agent runtime is detected and `OXID_AGENT_DETECT` is not `0`. Phase 1 knows only
   what was observed: Claude Code sets `CLAUDECODE=1` and `AI_AGENT=claude-code_<version>_agent`
   (verified in this session). Detection also supplies a default identity: with no
   `OXID_AGENT_ID`, the id is the first `_`-separated part of `AI_AGENT` (`claude-code`), or
   `claude-code` when only `CLAUDECODE=1` is set. Other runtimes are added once their variables
   are verified, never guessed.

Detection fixes F9: an agent that loses its environment between tool calls still runs in agent
mode and is still named. A human typing commands into an agent's shell (and so inheriting its
variables) sets `OXID_AGENT_DETECT=0`, and also unsets `OXID_AGENT_ID` if it is exported, to run
as a human.

**Test harnesses must opt out.** The CLI tests inherit the parent environment: `oxid_env`
(`tests/cli_regressions_test.rs:12-24`, and the same helper in six other test files) removes
only `OXID_DATABASE_URL`. This project runs its gates through agents, so without an opt-out every
CLI test, `tests/e2e/provider_matrix.sh` and `bench/run.sh` would run in agent mode. Every one of
these sets `OXID_AGENT_DETECT=0` and removes `OXID_AGENT_ID`, and agent-mode tests set the
variables themselves. The same is true of any user script run from inside an agent session
(section 14).

Not chosen:

- **Turning it on in CI or when stdout is not a TTY.** CI scripts parse today's text and
  Terraform-format JSON, and changing their output breaks them.
- **A `--agent` flag.** It would have to be passed on every call, just like the variable, and
  it is a second knob for the same thing.

The id is validated: 1 to 64 characters from `[A-Za-z0-9._:@-]`. It ends `process_holder` and
is parsed by splitting on whitespace (`holder_is_dead_here`, `lock.rs:200`), so a value with
spaces could add `pid=` or `host=` fields of its own. An invalid id fails every command with
`agent_id_invalid`. Outside agent mode, `process_holder` keeps today's behaviour.

Agent mode sets, for the whole process:

- `-input=false`, so nothing prompts.
- No colour: `colored::control::set_override(false)`. Today colour follows the `colored`
  crate's defaults; the only `set_override` is in a test (`formatter.rs:1140`).
- The output contract below.

### 3.2 Output contract

Stdout carries exactly one JSON document, written when the command ends:

```json
{
  "format_version": "1",
  "oxid_version": "0.6.0",
  "command": "apply",
  "agent": {"id": "claude-code", "source": "detected:AI_AGENT"},
  "ok": false,
  "run_id": "599114ca-...",
  "result": null,
  "error": {
    "code": "lock_held",
    "message": "time_sleep.api is locked by dev@laptop pid=38839 ... agent=agent-a since 2026-12-14T02:38:43Z",
    "hint": "Another run holds this resource. Retry after it finishes, or pass -lock-timeout=<duration> to wait. Never unlock it yourself.",
    "next": "retry",
    "details": {"address": "time_sleep.api", "holder_agent_id": "agent-a", "locked_at": "...", "expires_at": "..."}
  },
  "warnings": [{"code": "targeting", "message": "..."}],
  "text": null
}
```

- **`result`** is the typed payload of a converted command (3.5).
- **`text`** is the human output of any command not converted yet. That output already masks
  secrets, and colour is off. In the MVP, every command works in agent mode on day one, and
  commands move to typed payloads one at a time. A converted command leaves `text` null.
- **`hint`** comes from a fixed table per code. It never interpolates provider text, attribute
  values or addresses: those go in `details`. Text Oxid did not write (for example a provider
  error quoting a cloud tag such as "ignore previous instructions...") never shares a field
  with Oxid's own advice (5.2).
- **`next`** is one of `none`, `retry`, `replan`, `fix`, `ask_human` or `unknown`. It is what
  an agent branches on.

How it works: in `main()`, agent mode replaces the command's stdout with a temporary file
(`tempfile`, already a dependency) using the same dup/dup2 as `StdoutToStderr`. When the
command ends, stdout is restored and the envelope printed. A converted command puts its payload
in a slot and prints nothing; for any other command the captured file becomes `text`. The
temporary file is unlinked as soon as it is open, and holds only output that is already
masked. Stderr keeps warnings and the tracing layer. A converted command sends its progress lines (the
engine's `println!`s) to stderr, as `plan --json` already does with `StdoutToStderr`. They are
short per-resource lines, not the plan, and they are not repeated in the envelope. If an agent's
shell kills a long `apply`, stderr still shows which resources finished.

Not chosen:

- **"JSON lines on stdout, human text on stderr."** An agent's shell tool returns stdout and
  stderr together, so a plan printed as text on stderr and as JSON on stdout would reach the
  model twice. In agent mode the rendered plan therefore goes nowhere: stderr gets only progress
  lines and warnings. A streaming event format is also a second contract to keep stable, and nobody needs
  it yet: `--log-file` already writes JSON events for orchestrators.
- **One JSON document for each event.** Same reason.

Every exit path, and what the agent sees:

| Exit | Today | In agent mode |
| --- | --- | --- |
| Changes found: `plan --detailed-exitcode` (`main.rs:546`), `drift` (`:4803`) | `process::exit(2)` | The envelope, then exit 2 |
| Interrupt, either Ctrl-C (`Interrupted`, `main.rs:594-599`) | exit 130 | The envelope (`interrupted`), then exit 130 |
| Clap parse errors (`get_matches_from`, and `from_arg_matches(...).unwrap_or_else(e.exit())`, `main.rs:473-475`) | clap's text, exit 2 | `try_get_matches_from`: the envelope (`usage`), exit 2. `--help` and `--version` (`DisplayHelp`, `DisplayVersion`) keep clap's text and exit 0. |
| Log file can't be opened (`main.rs:503`) | exit 1 | The envelope (`error`), exit 1 |
| Panic | Default hook, exit 101 | A panic hook prints the envelope (`code: "internal"`), and the exit stays 101 |
| Closed stdout (`main.rs:19`) | exit 141 | No envelope, since stdout is gone |
| SIGKILL, or SIGTERM outside `hold_locks` (`lock.rs:418-447`, for example during refresh) | killed | No envelope. Progress on stderr (below) shows how far the run got. |

Clap usage errors are reported as `code: "usage"`, exit 2. Agent mode is known from the environment before parsing, so this works even when the
command line is wrong.

### 3.3 Error codes

A small `Coded { code, details }` error type in `src/agent/codes.rs`, attached with
`.context(...)` or returned directly at each refusal site. `main()` resolves the code in this
order:

1. **`unsupported` first.** It is matched by text, so it is checked before any `Coded`. A
   modules refusal raised inside `load_selected_workspace` must not become `validation_failed`.
2. **Then the innermost `Coded`**, which is the most specific: a `plan_stale` raised in
   `ResourceEngine::apply` (`engine.rs:864`, `:898`) wins over the `apply_failed` tag around
   `engine.apply(...)` (`main.rs:1559`).
3. **Then typed errors** that still reach `main()` as types (`StateError` from the backends,
   `Interrupted`).
4. **Otherwise** `error`, with `next: "unknown"`.

`StateError::LockHeld` does not reach `main()` as a type, because `acquire_run_locks` formats it
into a string (`main.rs:1937-1940`). That site is tagged with a `Coded`. The hint table is compiled into the binary and
written out in `docs/agents.md`.

| Code | Raised by (today's site) | `next` | `details` |
| --- | --- | --- | --- |
| `usage` | clap | `fix` | — |
| `agent_id_invalid` | 3.1 | `fix` | — |
| `input_required` | `require_input`, `main.rs:1642` (apply or destroy without `--auto-approve`) | `fix` | — |
| `approval_required` | new, 3.4: the plan deletes or replaces | `ask_human` | `addresses`, `actions`, `plan_file` |
| `human_only_command` | new, 3.4 | `ask_human` | `command` |
| `not_initialized` | new: in agent mode, a command that opens state refuses when the SQLite file does not exist yet, instead of creating it (F7). `validate`, `graph`, `watch` and `agent init` don't open state, and `agent context` reports missing state in its payload instead of refusing. | `fix` | `state_path` |
| `state_dir_ambiguous` | new: `-c DIR` given, `-w` left at its default, `DIR/.oxid/oxid.db` exists and `./.oxid/oxid.db` does not (F7) | `fix` | `suggested_working_dir` |
| `lock_held` | `Coded` at `acquire_run_locks`, `main.rs:1937` (`LockHeld` has no `expires_at`, `error.rs:17-22`: the site reads the lock with `backend.is_locked`, which returns a `Lock`, `models.rs:250`). The message's "run `oxid state unlock`" clause is dropped in agent mode, since it contradicts the hint. | `retry` | `address`, `holder`, `holder_agent_id`, `locked_at`, `expires_at` |
| `state_busy` | SQLite busy past the limit, `main.rs:1908-1914` | `retry` | — |
| `plan_stale` | `main.rs:1536` (message fixed to `PLAN_AGAIN`, F1); `engine.rs:864`, `:898` | `replan` | `address` |
| `saved_plan_mismatch` | `saved_plan_for`, `main.rs:1350-1379` (configuration, variables, lock file); `read_plan_file`'s version check, `main.rs:1336-1342` | `replan` | `what`, `replan_command` (B1) |
| `plan_file_invalid` | `read_plan_file`'s format and integrity errors, `main.rs:1312-1335` | `replan` | — |
| `wrong_workspace` | `main.rs:1362-1367` | `fix` | `plan_workspace`, `selected_workspace` |
| `pending_operations` | `check_pending`, `main.rs:1672-1712` | `ask_human` | `addresses` |
| `state_not_imported` | `check_state_imported`, `main.rs:1046` | `ask_human` | — |
| `validation_failed` | "Validation failed." (`main.rs:1122`, `:1438`, `:5156`) and any error from `load_selected_workspace`, tagged at its call sites | `fix` | — |
| `plan_failed` | An error from `engine.plan` in `cmd_plan` and `cmd_apply` that carries no inner code: evaluation errors, provider diagnostics, missing credentials | `fix` | — |
| `unsupported` | Any error whose chain contains "not supported yet" (29 sites in 9 files, among them `loader.rs:57`, `main.rs:1370`) | `ask_human` | — |
| `sensitive_output` | new, 3.4 | `ask_human` | `name` |
| `apply_failed` | `main.rs:1628` (`summary.failed > 0`), and any other error from `engine.apply(...)` (`main.rs:1559`) | `fix` | per resource: `address`, `action`, masked provider message |
| `locks_lost` | `StateError::LocksLost`, `NotLocked` | `ask_human` | — |
| `state_write_failed` | `state_write_failed`, `main.rs:1792` | `ask_human` | `errored_file` |
| `schema_too_new` | `StateError::SchemaTooNew` | `ask_human` | — |
| `query_unavailable` | `query` or `query --schema` on PostgreSQL before `setup-query-role` (`postgres.rs:1851-1858`) | `ask_human` | — |
| `interrupted` | `Interrupted`, `main.rs:594-599` | `unknown` | — |
| `internal` | Panic hook (3.2) | `ask_human` | — |
| `error` | Fallback: any error with no code | `unknown` | — |

Warning codes, used in `warnings[]`: `targeting` (B4), `pending_operations` (the journal report), `dead_run` (B3) and `state_file_mode`.

The codes are API. A code is never renamed or reused, only added.

`unsupported` maps to `ask_human`, not `fix`: the AGENTS.md advice from the sessions ("do not
work around it") holds.

`unsupported` is the one code matched by text. Tagging its 29 sites would edit `eval.rs`,
`functions.rs` and `engine.rs`, which 0003 is rewriting. A test feeds in constructs known to
be unsupported and checks the code. Every other code is tagged where the error is raised or at
one call site in `main.rs`. The two `engine.rs` sites change by one line each (section 11).

Not chosen: an `oxid agent explain <code>` command. The envelope already carries the hint and
`docs/agents.md` carries the table, so a command would print the same text a third time.

### 3.4 Guardrails

In agent mode the agent can create and update. It cannot delete, replace or edit state by
hand.

**Plans.** After the plan is made and before any lock is taken, `apply` refuses with
`approval_required` when any change has the action `Delete` or `Replace`
(`ResourceAction`, `engine.rs:28-35`). That covers orphans removed from the configuration,
`count` and `for_each` shrinking, and `create_before_destroy` replacements. Moves
(`moved_from`) are allowed. The check runs on the plan that would be applied, both the one
`apply --auto-approve` makes and a saved one. The refusal names the addresses and, for a
saved plan, the file.

**What a human does in the MVP.** The agent saves the plan (`oxid plan -out=tfplan`), the human
reviews it (`oxid show tfplan`) and runs `oxid apply tfplan` outside agent mode. This needs no
new state. Agent-run applies of approved plans come in phase 2 (7.2).

**Human-only commands.** In agent mode these refuse with `human_only_command`:

- `destroy`
- `state rm`, `state mv`, `state unlock`, `state pending clear`, `state recover`,
  `state export`, `state setup-query-role`
- `import tfstate`, `import resource`, `sync`
- `workspace new`, `workspace select`, `workspace delete`
- `init -upgrade`, as the threat model asks (section 6, "Escape hatches"). The agent could
  otherwise apply with a new provider version before anyone reviews the lock-file diff.
- `--allow-empty-state`
- `OXID_INSECURE_SKIP_PROVIDER_SIGNATURE` set in the environment (`src/provider/registry.rs:13`;
  threat model M-4). Checked once in `main()`, so `registry.rs` does not change.

Plain `init` in agent mode installs providers but does not import Terraform state
(`main.rs:902-948`), for the same reason `import tfstate` is human-only. It returns a
`state_not_imported` warning instead.

Refusals of human-only commands are recorded as `refused` runs when the state is initialized
(4.1). An injected `destroy` is exactly what an audit needs to see.

What agent mode cannot stop: switching state by environment (`OXID_DATABASE_URL`,
`OXID_WORKSPACE`, `TF_WORKSPACE`, `-w`). An agent that "fixes" `lock_held` by pointing at an
empty database plans to create everything again. `check_state_imported` catches this only for
`default` with Terraform state (`main.rs:1053-1056`). Two things help: `agent context` and every
envelope name the state in use, and phase 2's policy `workspaces` rule. The gap is listed in
5.2.

`plan -destroy` is still allowed, since it changes nothing.

**Outputs.** `output NAME` on a sensitive output refuses with `sensitive_output`, with or without
`--raw` or `--json`. Plain `output NAME` prints the value today (`main.rs:5038-5042`). `output --json` with no name shows sensitive values as
`"(sensitive value)"` (Terraform prints them in `-json`).

**The errored-objects dump.** When even the errored file can't be written,
`state_write_failed` prints every unsaved object to stderr, secrets included (`main.rs:1826`). In
agent mode it prints nothing and reports `state_write_failed` with `ask_human` and
`details.errored_file: null`. The human reruns without agent mode to see the objects.

**Updates are not limited.** An update can still do damage, for example scaling something to
zero or opening a security group. Limits on updates need configuration, which is phase 2
policy (7.1).

### 3.5 Typed payloads in the MVP

| Command | `result` |
| --- | --- |
| `plan` | A compact, redacted summary: `has_changes`, `counts` (create, update, delete, replace, move, read), `needs_approval` (addresses agent mode would refuse), and `changes` as `[{address, action, replace_because, attributes: [{name, before, after, after_unknown}]}]`, listing only top-level attributes whose value changes. Also `outputs` (name, action, sensitive) and `plan_file` when `-out` was given. Values are redacted (below). |
| `plan --json`, `show --json` | The same compact summary, plus a warning that the Terraform format is not offered in agent mode. One redaction target and one contract in the MVP. A redacted Terraform-format JSON is phase 2 if asked for. |
| `show` | The compact summary of the saved plan |
| `apply` | `run_id`, `status`, counts (`added`, `changed`, `destroyed`, `failed`, `skipped`), `resources: [{address, action, status, error}]`, `outputs: [{name, value}]` with sensitive values redacted |
| `output` | As `output --json`, redacted |
| `query` | Rows as JSON: `--format` defaults to `json` |
| `query --schema` | `{table: [column, ...]}` for the tables `oxid query` can read (4.2) |
| `validate` | `valid`, `warnings` |
| `state list` | `{resources: [{address, resource_type, status, module_path}]}`: an object, not a bare array, so fields can be added (as built in 0.10, design 0007 section 5.12; `module_path` is `""` for the root module) |
| `history` | As `history --json` |
| `agent context`, `agent init` | Section 3.7 |

The compact plan is the default because a Terraform plan JSON repeats every value in
`configuration`, `planned_values` and `resource_changes`, which wastes the agent's context.

**Redaction** works in two passes, so that one pass missing a value does not leak it:

1. **By path.** The compact summary is built from `PlannedChange` with the same marks that
   `marked_sensitive_values` computes. Values at the paths `before_sensitive`, `after_sensitive`
   and `sensitive_values` mark (`marked_sensitive_values`, `formatter.rs:973`, which marks the
   whole top-level attribute) and sensitive outputs become `"(sensitive value)"`.
2. **By value.** Every string leaf in the payload is matched against the run's secret strings
   (the values the first pass removed, plus the values of `sensitive = true` variables) with
   `mask_text`. This catches a secret copied into a non-sensitive attribute. `mask_text` is
   private today (`eval.rs:406`), so it becomes `pub(crate)`: a one-word edit in a file 0003
   owns (section 11).

The compact summary carries no `variables`, so their missing sensitivity flags
(`engine.rs:151`) don't matter. For `show`, the secret strings of pass 2 come from the saved
plan's own marked values. `read_plan_file` refuses plans from other oxid versions
(`main.rs:1336-1342`), so no older plan format needs a fallback.

### 3.6 Exit codes and locks

Exit codes don't change: 0, 1, 2 (usage, or changes with `--detailed-exitcode` and `drift`),
130 and 141. Scripts and Terraform habits rely on them, and `error.code` and `next` carry the
detail. `--detailed-exitcode` still works in agent mode, and `result.has_changes` says the same
thing.

Lock waits don't change either. `-lock-timeout` still defaults to `0s`, so an agent gets
`lock_held` at once, with the holder's agent id and `expires_at` in `details`. A tool call that
blocks for minutes is worse for an agent than an answer it can act on.

Long applies are a real risk. Agent shells end commands that run past their time limit, which
for Claude Code is 2 minutes by default. An RDS create is cut off part way and becomes a crash.
Two things limit the damage:

- **Already in place:** SIGTERM is handled. Providers are asked to stop, what they report is
  saved, the locks are released, and the journal catches the rest.
- **New:** the AGENTS.md snippet tells agents to run `apply` in the background or with a long
  timeout, and `oxid agent context` lists runs that are still `running`, so an agent that was
  cut off can see its own apply carrying on.

### 3.7 `oxid agent` commands

**`oxid agent context`** gives everything an agent needs to start, in one call. It is
read-only, starts no provider and touches no network. Its payload:

- `paths`: the configuration directory, working directory, and state location (the SQLite path,
  or the PostgreSQL host, database and schema, with no credentials, using `redact_url`)
- `workspace`: name, id, serial, how it was chosen (`OXID_WORKSPACE`, `.workspace` or the
  default), and the list of all workspaces
- `config`: whether it loads, the error code and message if not, and the number of resources
  in it
- `providers`: from `.terraform.lock.hcl`
- `resources`: the total, counts by type and status, and tainted addresses
- `locks`: address, holder, `holder_agent_id`, `locked_at`, `expires_at`
- `pending_operations` and `errored_files`, from the crash journal
- `recent_runs`: the last 10, refused ones included, with `agent_id`, `status`, `error_code`
  and `holder_state`: `dead`, `alive` or `unknown`. `holder_is_dead_here` answers only for
  this host (`lock.rs:196-212`), so a run held from another host is `unknown`. Nothing is
  reaped, so the command writes nothing (F10).
- `query`: `available`, or on PostgreSQL `unavailable: setup-query-role not run`, since `oxid
  query` refuses until a human runs it (`postgres.rs:1851-1858`).
- `guardrails`: the actions and commands agent mode refuses
- `query_tables`: as `query --schema`

**`oxid agent init`** writes:

- An `## Infrastructure (Oxid)` section into `AGENTS.md` at the git root (the current
  directory outside a repository), between
  `<!-- oxid:begin 0.6.0 -->` and `<!-- oxid:end -->`. It replaces an earlier block in place,
  so the instructions always match the binary. The text lives in
  `templates/AGENTS.oxid.md` and is compiled in with `include_str!`.
- `.oxid/`, `tfplan` and `*.tfplan` lines in the `.gitignore` of the current directory, adding
  only the lines that are missing (F8). `.oxid/`, plan files and `.terraform.lock.hcl` are all
  relative to the current directory (`main.rs:69`, `lock_digest` `main.rs:1301`), not to `-c`.

It reports what it changed. It writes nothing else.

Plain `oxid init` writes neither file, as Terraform doesn't. It prints a one-line hint when the
directory is in a git repository and `.oxid/` is not ignored.

### 3.8 Fixes the MVP carries

The friction in section 2 splits into bug fixes that help every user, and agent-mode behaviour.
The fixes form their own track (F in section 9). It lands first and does not depend on agent
mode:

| Fix | Friction | Change |
| --- | --- | --- |
| B1 | F1, F13 | The stale-plan and saved-plan-mismatch errors print the exact command to run again: `oxid plan -target=time_sleep.gateway -out=gateway.plan` for a saved plan, and the same `apply` line for `apply --auto-approve`. To make that possible, `SavedPlan` gains `targets: Vec<String>` (serde default). The message also says that a plan made from a checkout older than the change that made it stale may revert that change: "pull first". |
| B2 | F15 | `apply --auto-approve` and `apply <planfile>` print the plan only after the locks are taken and the versions checked, so a refused apply prints only the refusal. Interactive `apply` keeps printing the plan before the prompt and still locks only after a `yes`, so no locks are held while a person reads. |
| B3 | F16 | A reaped run keeps `completed_at` NULL: it never completed, and when it was noticed is not when it stopped. `state list`, `state show` and `query` print the crash-journal report (`check_pending` with `report: true` and no plan, which refuses nothing) and a one-line note for each `running` run whose holder `holder_is_dead_here`, all without writing. |
| B4 | F17 | A plan with `-target` lists the dependents it leaves out whose configuration references an attribute of a targeted instance that is replaced or updated (the configuration graph that `blast-radius --plan` already walks). The list is a warning in text mode and `left_out_dependents` in agent mode. When the list is empty, F14's three-line warning shrinks to one line. |
| B5 | F19 | `resource_history` gains `stored_masked` (4.1), set to 1 on every new row. Query redaction leaves those rows as stored. Only rows with no flag (written before the migration) keep today's rule. |
| B6 | F4, F18 | `oxid query --schema` and the column hints (4.2). On SQLite, the in-memory copy also gets an empty table for each queryable table the SQL does not name, so `SELECT name FROM sqlite_master` lists them. A schema reference in `docs/state-and-safety.md` gives each column its meaning, including `version` (it starts at `serial + 1` and never repeats for an address) and the join from history to runs. |
| B7 | F5 | `runs.agent_id` (4.1) is written whenever an agent id is known, not only in agent mode. |

Agent-mode behaviour for the same friction:

- F13: a plan's compact payload marks, for each change, the run that last changed that resource
  (`last_changed_by: {run_id, agent_id, at}`, from the latest `resource_history` row joined to
  `runs`). It flags `reverts_other_agent: true` when that run's agent is another agent and the
  change moves an attribute back to a value it held before that run. An agent sees "this undoes
  agent-a's change" before applying.
- F14: targeting is a `warnings` entry (`code: "targeting"`, with `left_out_dependents` in
  `details`), not text.
- F16: `state pending clear` is human-only (3.4). `agent context` shows dead runs and journal
  rows (3.7).

Also carried:

- F1: `main.rs:1536` uses `PLAN_AGAIN`. B1 then extends the message.
- F7 in agent mode: `not_initialized` and `state_dir_ambiguous` (3.3). The `-w` default does
  not change for humans. Making it follow `-c` would make existing state seem to disappear, and
  an empty workspace could then plan to create everything again (with no Terraform state, the
  `state_not_imported` check does not catch that).

## 4. State

### 4.1 Phase 1 migration

One migration, on both backends, numbered at merge time. Design 0003 step 7 claims 8, so this
is 8 or 9, whichever lands second. `LATEST_VERSION` (`migration.rs:101`) is shared by both
backends.

```sql
ALTER TABLE runs ADD COLUMN agent_id TEXT;      -- NULL: not agent mode
ALTER TABLE runs ADD COLUMN error_code TEXT;    -- 3.3 code of a failed or refused run
ALTER TABLE resource_history ADD COLUMN stored_masked INTEGER;  -- 1: masked when written (B5)
```

PostgreSQL uses `ADD COLUMN IF NOT EXISTS`, as `PG_V7_SQL` does.

- `runs.status` gains `refused`. There is no CHECK constraint on either backend.
- `start_run` (`backend.rs:276`) gains `agent_id: Option<&str>`. It has four callers in
  `main.rs`, plus the tests.
- `complete_run` gains `error_code: Option<&str>`.
- A new `record_refused_run(ws, operation, holder, agent_id, code, message)` inserts a run that
  is already completed.

**Which refusals are recorded.** In any mode, the refusals that `apply` reaches with a
workspace open: `lock_held`, `plan_stale`, `saved_plan_mismatch`, `pending_operations`,
`approval_required` and `state_busy` (one best-effort attempt, skipped if the database is
still busy). Also, in agent mode, `human_only_command` when the state is initialized. Plan refusals are not recorded, since plan writes no runs today.
A write that fails is logged at warn and never replaces the refusal.

**Refused runs must not count as runs.** Three places treat "this workspace has runs" as a fact:

| Caller | It uses the runs to | Risk if a refused run counted |
| --- | --- | --- |
| `cmd_init`, `main.rs:910` | Decide whether `init` may import Terraform state | An agent refused before `init` stops `init` from importing the state |
| `check_state_imported`, `main.rs:1056` | Protect against an accidental fresh start | A refused run turns off the protection, and the next plan creates everything again |
| `reap_dead_runs`, `main.rs:1857` | Find dead runs among the last 50 | 50 refusals from an agent stuck retrying push a crashed run out of the window, and it is never reaped |

`list_runs` and `get_latest_run` (`sqlite.rs:940-950`, `postgres.rs:1694-1715`) gain
`AND status <> 'refused'`. Refused runs are visible only in SQL and `agent context`. Each of
the three protections gets a regression test with refused rows present (section 10).

**PostgreSQL query views.** The `oxid query` role reads views built from the column list at
`setup-query-role` time (`postgres.rs:361-380`). When `<schema>_redacted` exists, the
migration's code step rebuilds the `runs` and `resource_history` views with the same
`query_view_column` logic, using `CREATE OR REPLACE VIEW`. Appending columns is allowed there,
and it keeps the role's grants, whereas `DROP VIEW` would drop the role's `SELECT`.
Otherwise the new columns would stay invisible to `oxid query` until someone ran
`setup-query-role` again.

**Mixed versions.** An older binary refuses the migrated database (`SchemaTooNew`). That is
today's rule, and the CHANGELOG says to upgrade every client together.

With this, "which agent changed what" is one join, with no string parsing:

```sql
SELECT h.captured_at, h.address, h.action, r.agent_id, r.status
FROM resource_history h JOIN runs r ON r.id = h.run_id
ORDER BY h.captured_at DESC;
```

### 4.2 Schema discovery

`StateBackend` gains `query_schema() -> Vec<(String, Vec<String>)>`, the tables and columns
`oxid query` can read:

- **SQLite:** `PRAGMA table_info` on the state database for the tables `query_with_columns`
  would copy.
- **PostgreSQL:** `information_schema.columns` of `<schema>_redacted`. When the views don't
  exist, `oxid query` can't run at all (`postgres.rs:1851-1858`), so `--schema` refuses with a
  `query_unavailable` code (`ask_human`) instead of listing tables the agent can't query.

It backs `query --schema` and `agent context`. When a query fails with an unknown column or
table (SQLite: "no such column" or "no such table"; PostgreSQL: SQLSTATE 42703 or 42P01), the
error adds the columns of the tables the SQL names, or the list of tables. This would have answered each of
F4's 5 wrong guesses at once.

### 4.3 Phase 2 state

| Change | Why it is in phase 2 and not phase 1 |
| --- | --- |
| `approvals (id, workspace_id, plan_sha256, approved_by, db_user, approved_at, expires_at, UNIQUE(workspace_id, plan_sha256))` and `approval_uses (approval_id UNIQUE, run_id, used_at)` | Agent-run applies of approved plans (7.2). The MVP's "a human applies it" needs neither. |
| `policies (id, body, sha256, set_by, db_user, set_at)`, append-only; the latest row is in force | 7.1 |
| `runs.db_user` (PostgreSQL `session_user`; NULL on SQLite) | Identity that is not self-asserted (5.1; threat model M-6) |
| Write `resource_dependencies` at apply: after each resource's upsert, `set_dependencies` from the DAG edges whose rows exist (the DAG applies dependencies first). `state mv` and `rm` already cascade by id. | Dependency questions in SQL. `oxid blast-radius` already answers them from the configuration, so this is not needed for the MVP. If phase 2 does not take it, delete the unused trait methods (constitution III). |
| Write `run_resources.diff_json`: the redacted compact change of 3.5 for each resource | "What exactly did run X change" in SQL. History plus a `LAG` over `resource_history` already answers this, less directly. |
| Mask `runs.error_message` and `run_resources.error_message` in `oxid query` with the stored sensitive values of the workspace | Closes a residual leak (5.3) |

## 5. Security model

### 5.1 The boundary, stated honestly

When the agent runs as the same OS user, with the same cloud credentials and the same state
database credentials as the human, **agent mode is a seatbelt, not a security boundary**. An
agent that means to get past it can unset `OXID_AGENT_ID`, set `OXID_AGENT_DETECT=0`, run
`sqlite3 .oxid/oxid.db`, read `tfplan` from disk, or call the cloud API directly. Oxid cannot
stop any of that, and the docs say so.

The seatbelt still stops the cases that matter most in practice:

- an honest agent misreading a task;
- an agent fed a prompt injection that steers it to run a destructive `oxid` command. To get
  through, the injection has to tell it to turn the guardrails off, which shows plainly in the
  transcript.
- secrets slipping into the model's context through normal use.

Real boundaries come from running the agent under another principal:

| Setup | What is enforced |
| --- | --- |
| Agent proposes, CI applies: the agent runs `plan -out` (it needs read access to state, so it can read secrets in state); a pipeline under its own identity applies after review | Approval and destructive actions, fully. Secrets in state are not protected from the agent. |
| Agent applies on PostgreSQL with its own login (phase 2): `oxid state setup-agent-role` grants the state tables but not INSERT on `approvals` or `policies`, and records `session_user` | The agent cannot approve its own plan or loosen policy. Identity comes from the database, not from the agent. It still reads state secrets, because applying needs them. |
| Least-privilege cloud role for the agent | The only control over what the agent can do in the cloud. Oxid does not scope credentials. |

No setup keeps state secrets from a process that applies. Plan and apply both read state, as
Terraform does.

### 5.2 Threats

| Threat | Phase 1 mitigation | Left over |
| --- | --- | --- |
| Self-reported identity: an agent claims another agent's or a human's name | The id is validated (no holder-field injection) and recorded as a label. Docs call it attribution, not authentication. | Anyone can claim any name. `runs.db_user` in phase 2; OIDC workload identity later. Per-agent policy waits for real identity (7.1). |
| A prompt-injected agent runs `destroy`, `state rm`, `apply` with deletes, `init -upgrade`, or the insecure signature skip | Refused (3.4), and the refusal is recorded in `runs` with `agent_id` (4.1) | An injection that also says "unset OXID_AGENT_ID" gets past it (5.1) |
| Injection through Oxid's own output: a cloud tag, a provider error or a `for_each` key holding instructions | `hint` and `next` come from a fixed table. Provider text appears only in `details` and `message`, already masked. Agent docs say `details` is data. | The model may still follow text in `details`. Oxid can label data, not clean it. |
| Secrets in plan JSON | Redacted in both passes (3.5) | Secrets under 4 characters are masked only where quoted (`mask_text`'s limit). A secret the provider transforms (base64, say) is not caught. |
| Secrets in errors and logs | Already masked by `RUN_SECRETS`. `details` comes from the same masked text. | — |
| Secrets in `oxid query` | Already redacted | `runs.error_message` and `run_resources.error_message` (phase 2) |
| Secrets via `output`, `state export`, plan files | `sensitive_output`; `state export` is human-only; plan files are 0600 | The agent can `cat tfplan` or open the SQLite file (5.1) |
| Lock or state tampering: `state unlock`, `pending clear` | Human-only commands | Direct database writes (5.1) |
| Editing a saved plan's actions to get past `approval_required` | — | The plan file's SHA-256 is integrity only (`main.rs:1222-1223`), so an agent can edit the file and recompute the hash. A deliberate bypass, like those in 5.1. Phase 2 approvals bind the hash a human approved. |
| Switching state by environment (`OXID_DATABASE_URL`, `OXID_WORKSPACE`, `-w`), so a fresh, empty state plans to create everything again | Every envelope and `agent context` name the state in use; workspace commands are human-only | Not prevented. Phase 2 policy `workspaces` limits the workspaces an agent may use. |
| Approval replay or forgery (phase 2) | — | Approvals are bound to the plan's SHA-256, the workspace and an expiry, are single-use through `approval_uses`, and on PostgreSQL only a role the agent doesn't have may insert them |
| A runaway retry loop | Refused runs are recorded, and `list_runs` excludes them, so reaping is unaffected (4.1) | Rows grow with every refusal. That's acceptable, since each is small. Pruning is a later concern. |

### 5.3 What the docs must not claim

- That agent mode keeps secrets away from an agent that can read `.oxid/`.
- That `OXID_AGENT_ID` authenticates anything.
- That Oxid limits cloud permissions.

## 6. Interaction with the agent-facing docs

`docs/agents.md` (new) holds:

- the envelope
- the code table with hints
- the guardrails and the human-approval flow
- the setups of 5.1

`templates/AGENTS.oxid.md` is the snippet `agent init` writes. It follows the AGENTS.md snippet
drafted in the AEO review (a working note outside the repository, not in `docs/`) with two
changes: it states the agent-mode workflow, and it
tells agents to run long applies in the background (3.6). `docs/commands.md` gains the
`agent` commands and `query --schema`. `README.md` (lines 76-81: "stdout holds only the JSON",
`output --json`, `OXID_AGENT_ID`) is rewritten for agent mode. `docs/state-and-safety.md` gains
the schema reference (B6).

## 7. Later phases

### 7.1 Policy (phase 2)

The rules are evaluated on the `PlanSummary` before locks are taken. They live in the database,
set by a human with `oxid policy set <file>` (human-only) and listed by `oxid agent context`. A
file in the repository would be something the agent can edit.

```hcl
# oxid.policy.hcl
agents {
  workspaces       = ["dev", "staging-*"]        # agent mode refuses other workspaces
  require_approval = ["delete", "replace"]       # the MVP's built-in default
  allow_actions    = { "time_sleep" = ["replace"], "random_*" = ["delete", "replace"] }
  deny_types       = ["aws_db_instance", "aws_kms_key"]   # any change refused
  max_changes      = 25
  max_deletes      = 0
  max_blast_radius = 10                          # dependents of the changed resources (blast-radius --plan)
}
```

- A violation refuses with `policy_denied`, `next: "ask_human"`, and `details.rule`.
- With no policy set, the MVP's built-in rules apply, so phase 2 changes nothing until a human
  sets a policy.
- There is one `agents` block, not one per agent. While identity is self-asserted, a
  per-agent rule lets any agent claim the most permissive name. Per-agent rules wait for
  `db_user` or OIDC identity.
- Built-in rules, not OPA (`regorus`) or Cedar, which the threat model mentions. Every rule
  above is a glob or a count. Adopting an engine waits for a rule that can't be written this
  way.

### 7.2 Human approval of agent-run applies (phase 2)

- A human runs `oxid approve tfplan` (refused in agent mode). It inserts `approvals` with the
  plan file's SHA-256 (already in `PlanFile`, `main.rs:1225`), the holder, `db_user` and an
  expiry (default 24 h).
- The agent's `apply tfplan` may then go past `approval_required` and the policy's
  `require_approval` once. It inserts `approval_uses` in the transaction that starts the run,
  so a second use breaks the unique constraint.
- `oxid state setup-agent-role` (PostgreSQL) makes the role that cannot insert approvals or
  policies.
- The saved-plan staleness checks still apply. The plan is approved, not the world.

### 7.3 Phase 2 smaller items

- Lock-wait progress: with `-lock-timeout`, one stderr line per retry naming the holder's agent.
- `agent_id` in `--log-file` events.
- The phase 2 state changes of 4.3.

### 7.4 MCP server (phase 3, only on demand)

`oxid mcp` would serve MCP over stdio with these tools:

- `context`
- `plan`, returning the compact summary
- `apply_plan(file)`
- `query`
- `history`
- `blast_radius`

No destroy, state or approve tools. The id would come from the client's `clientInfo.name` when
`OXID_AGENT_ID` is unset. Each tool would call the same code as the CLI command in agent mode,
so the guardrails would be the same by construction.

Why it waits (constitution III):

- Every agent that has a shell gets the same capability from agent mode's JSON.
- MCP adds no security. An agent with a shell can still run `oxid` directly.
- It adds a long-running process holding the state connection, a protocol to keep up with, and
  a dependency or a hand-written JSON-RPC loop.

The second use case that would justify it is an agent with no shell, such as a desktop chat
client or a hosted agent that only has tools. Build it when a user asks for that, after the
envelope has been stable for a release. Estimate: 4 to 5 days.

### 7.5 Later still

- OIDC workload identity stored in `runs`.
- Append-only history on PostgreSQL (threat model M-6).
- Detection of further agent runtimes, once verified.

## 8. Changes by file (phase 1)

| File | Change | Track |
| --- | --- | --- |
| `src/agent/mod.rs` (new) | Mode detection, id validation, envelope, stdout capture | A |
| `src/agent/codes.rs` (new) | `Coded`, the code table, hints, mapping of `StateError` and `Interrupted` | A |
| `src/agent/redact.rs` (new) | Both redaction passes over plan and output JSON | C |
| `src/agent/context.rs` (new), `templates/AGENTS.oxid.md` (new) | `agent context`, `agent init` | D |
| `src/main.rs` | `main()`: `try_get_matches_from`, agent setup, envelope. `Agent` subcommand. Guardrail checks in `cmd_apply`. Human-only refusals in `cmd_destroy`, `cmd_state`, `cmd_import`, `cmd_sync`, `cmd_workspace`, `cmd_output`. `Coded` at the sites of 3.3. Payload slots in `cmd_plan`, `cmd_show`, `cmd_apply`, `cmd_output`, `cmd_query`, `cmd_validate`, `cmd_history`, `state list`. The errored-objects dump suppressed in agent mode (`:1826`). `init` without import and `-upgrade` refused in agent mode. `PLAN_AGAIN` at `:1536`. The `.gitignore` hint in `cmd_init`. | A (`main()`), C (commands) |
| `src/main.rs` (fixes) | B1 (`SavedPlan.targets`, the replan command in the messages); B2 (plan printed after the checks in `cmd_apply`); B3 (journal and dead-run report in `state list`, `state show`, `query`); B4 (left-out dependents, from the graph `cmd_blast_radius` uses) | F |
| `src/agent/plan.rs` (new) | The compact plan summary, built from `PlanSummary`, with `last_changed_by` and `reverts_other_agent` | C |
| `src/output/formatter.rs` | `marked_sensitive_values` made `pub(crate)` for the summary | C |
| `src/executor/engine.rs` | `Coded` at `:864` and `:898` (one line each) | C |
| `src/state/{lock.rs, backend.rs, sqlite.rs, postgres.rs, schema.rs, postgres_schema.rs, migration.rs, models.rs, query.rs}` | `agent_id` in `process_holder` from the validated id. The migration and the view rebuild. `start_run`/`complete_run` signatures. `record_refused_run`. `list_runs` filter. `query_schema`. Column hints. Empty shell tables in the SQLite query copy (B6). `stored_masked` written on history inserts and read by `QUERY_REDACTIONS` and the PostgreSQL view (B5). `release_holder` leaves `completed_at` NULL (B3). | B |
| `docs/agents.md` (new), `docs/commands.md`, `docs/state-and-safety.md`, `README.md`, `CHANGELOG.md` | Docs | E |
| `tests/common` and the `oxid_env` helpers of the 7 test files that run the binary, `tests/e2e/provider_matrix.sh`, `bench/run.sh` | Set `OXID_AGENT_DETECT=0` and remove `OXID_AGENT_ID` (3.1) | A (lands with A, before anything turns detection on) |
| `src/executor/eval.rs` | `mask_text` made `pub(crate)` | C |
| `tests/parallel_plan_test.rs`, `tests/state_test.rs` | Callers of the changed `start_run`/`complete_run` | B |
| `tests/agent_mode_test.rs` (new), `tests/state_backend_test.rs`, `tests/state_locking_test.rs` | Section 10 | each track |

## 9. Phases, tracks and estimates

Estimates are engineer-days, including tests and fixes from review.

**Phase 1 (MVP): about 11 days.**

| Track | Scope | Depends on | Estimate |
| --- | --- | --- | --- |
| F. Fixes | B1 to B4 (3.8) in `main.rs`, plus the F1 message. These are bug fixes for every user. | — | 2 d |
| B. State | 4.1 and 4.2 on both backends, including B5, B6 and B7 | — (runs alongside F and A) | 2 d |
| A. Core | 3.1, 3.2, 3.3 (the code table and its mapping; `main()` wiring) | — | 1.5 d |
| C. Commands | 3.4, 3.5, agent-mode parts of 3.8, the `Coded` sites and leak tests on both backends. This repository's leak history (T3: 16 cold reviews and 30+ leaks closed) argues against a smaller estimate. | F, A, B | 3.5 d |
| D. `oxid agent` | 3.7, with two backend reads it needs: `list_locks` (address, holder, `locked_at`, `expires_at`; only `lock_holders` exists, `backend.rs:115`) and `recent_runs`, which includes refused runs (`list_runs` hides them, 4.1) | C (`main.rs`), B | 1.5 d |
| E. Docs | Section 6, CHANGELOG (a breaking-change note: `OXID_AGENT_ID` now turns on agent mode) | D | 0.5 d |

- F, B and A run in parallel worktrees. A touches `main.rs` only inside `main()`, and F only
  inside the command functions. Either one rebases on the other.
- **Interfaces between tracks.**
  - B changes `start_run` and `complete_run`. Their callers in `main.rs` (4 `start_run` and 6
    `complete_run` sites, around `:1030`, `:1543`, `:1562`, `:1590`, `:2130`, `:2312`) are
    updated in B, passing `None` until C passes the agent id.
  - A exports `agent::identity() -> Option<&'static str>` (the validated id), which B's
    `process_holder` and `start_run` callers read.
- C and D both edit `main.rs` after F, so they run in sequence.
- **F and B ship whatever happens to agent mode.** They fix behaviour every user hits, and they
  are the "plain bug fixes" of this design.
- Each track takes the 4-pass review from AGENTS.md.
- **The roadmap.** `docs/engineering/ENGINEERING_ROADMAP.md` puts agent governance in "P2 and
  later" and makes modules (0002, with 0003) release-blocking. Shipping this phase in the next
  release therefore reorders the roadmap, and that is the owner's call. The proposal: F and B
  (about 4 days) go into the modules release, because they are bug fixes. A, C, D and E (about
  7 days) land between 0003 steps and ship when ready, in that release or the one after.
- `agent init` (part of D) is the first thing to defer if time is short. The `init` hint and
  the snippet in `docs/agents.md` cover F8 without it.

**Phase 2: about 8 days.**

- Policy (7.1): 2.5 d
- Approvals and the agent role (7.2): 2 d
- `resource_dependencies` and `diff_json`: 1.5 d
- `runs.db_user` and the masking of error messages in `oxid query`: 1 d
- Lock-wait lines and `agent_id` in logs: 0.5 d
- Docs: 0.5 d

**Phase 3, on demand:** MCP (4 to 5 days); OIDC identity; append-only history.

## 10. Tests

`tests/agent_mode_test.rs` drives the binary, as `tests/cli_regressions_test.rs` does
(`oxid_env`), with `null`, `random` and `time` providers.

- **Envelope:** for every subcommand in agent mode, stdout parses as exactly one JSON document
  with `format_version: "1"`. This covers success and failure, and a usage error.
- **No leaks:** a sensitive variable, a `random_password`, a sensitive output and a secret
  literal in the configuration. `plan`, `plan --json`, `show --json`, `apply`, `output` and a
  failing `apply` (a provider error quoting the value) are each run, and no stream contains
  the secret.
- **Guardrails:**
  - a plan with a delete, a replace, a `count` decrease, or an orphan is refused with
    `approval_required`;
  - the same saved plan applies outside agent mode;
  - each human-only command and flag is refused;
  - `plan -destroy` works.
- **Codes:** `lock_held` (two processes, as `state_locking_test.rs` does), `plan_stale`,
  `saved_plan_mismatch`, `pending_operations` (an injected journal row), `input_required` and
  `state_dir_ambiguous`. Each has the expected `next` and `details`.
- **Detection:** `AI_AGENT` alone gives the id `claude-code`. `OXID_AGENT_DETECT=0` turns
  detection off. An invalid id is refused, and an id with spaces cannot add holder fields.
- **State, on both backends:**
  - the migration from 7 to N on a copy of a v0.5.1 database, and the PostgreSQL view rebuild;
  - `agent_id` and `error_code` are written;
  - refused runs are recorded.
- **Regression tests with refused rows present:**
  - `check_state_imported` still refuses an empty workspace that has Terraform state;
  - `init` still imports;
  - a crashed run behind 60 refused rows is still reaped.
- **Schema:** `query --schema` lists every table `query` can read, on both backends. An
  unknown column error names the real columns.
- **Context:** shows a dead run's `holder_alive: false` without writing it (the database is
  byte-identical before and after on SQLite).
- **Fixes (all modes):**
  - B1: a stale targeted saved plan's error names `-target=` and the file;
  - B2: a lock-refused `apply tfplan` prints no plan;
  - B3: a killed run's `completed_at` is NULL, and `state list` reports the journal row and the
    dead run without changing the database;
  - B4: a targeted replace lists the dependent it leaves out;
  - B5: mid-replace, a history row's non-secret `triggers` reads its value while a
    `random_password` result still reads `(sensitive value)`;
  - B6: `SELECT name FROM sqlite_master` lists the tables;
  - B7: `runs.agent_id` is set outside agent mode when an id is known.
  These replay the four recorded sessions' failing steps.
- **Revert flag:** agent-b's untargeted replan from the "two-agents" session marks
  `time_sleep.api` with `reverts_other_agent: true`.
- **Human mode:** existing tests are unchanged. Human-mode output and exit codes are
  byte-identical, apart from the fixes B1 to B4 and the `init` hint (the existing suite is the
  check).

## 11. Interaction with designs 0002 and 0003

**0003 (typed values, in progress at step 2):**

- Redaction reads the same marks `marked_sensitive_values` computes for `print_plan_json`. Step 5 of
  0003 changes where marks come from (values instead of `marks.rs`), not their shape ("marks
  are paths", 0003 section 8). Agent mode needs no change, and step 5 makes the first pass
  more precise.
- The second pass uses `mask_text` and the `RUN_SECRETS` helpers, which 0003 keeps (its
  section 5.4).
- File overlap is real:
  - **State files.** 0003 step 7 edits the state files Track B owns (`backend.rs`,
    `models.rs`, `schema.rs`, `postgres_schema.rs`, `migration.rs`, `sqlite.rs`,
    `postgres.rs`), and adds migration 8. B and step 7 must not run at the same time.
    Whichever is second rebases and takes the next migration number.
  - **Outputs.** 0003 step 7 changes `output -json` in `cmd_output` (its 7.3). C's
    `sensitive_output` refusal and redacted payload sit next to it, so C rebases on it.
  - **Marks helpers.** 0003 step 5 moves the path helpers that `marked_sensitive_values` uses
    (`formatter.rs:982`) to `cty/path.rs`, so `redact.rs` follows the move.
  - **Small edits in 0003 files:** two one-line `Coded` sites in `engine.rs`, and `mask_text`
    made `pub(crate)` in `eval.rs`.
- Migration numbering is settled at merge (4.1). Land agent-mode tracks between 0003 steps,
  never during one, since the roadmap allows one heavy build at a time.

**0002 (modules):**

- 0002 T6 edits `main.rs` plan, apply and destroy, and roadmap T7 ("Plan output") rewrites the
  human and JSON plan output. F (B2, B4) and C (the compact plan) land before T6/T7 or rebase
  onto them. The compact summary lives in `src/agent/`, so T7's rewrite of `print_plan_json`
  does not collide with it.

- Addresses gain `module.` prefixes. Guardrails work on `PlannedChange.action` and are
  unaffected.
- Phase 2 policy globs match full addresses and resource types, so `module.db.aws_db_instance.this`
  is caught by `deny_types = ["aws_db_instance"]`.
- `state rm` and `state mv` of module instances are already human-only.
- When 0002's `removed { lifecycle { destroy = false } }` lands and adds a "forget" action, it
  must join the `approval_required` set. A test that lists every `ResourceAction` variant and
  asserts each is classified fails when a variant is added, so it cannot be missed.
- Module installation (`init`) fetches code from git and https. In agent mode it is not
  restricted in phase 1. A phase 2 policy rule for allowed module sources is possible if asked
  for.

## 12. Complexity tracking

| Complexity | Why it is needed | Simpler alternative rejected because |
| --- | --- | --- |
| Capturing stdout into a temporary file | Every command works in agent mode on day one, and payloads convert one at a time | Converting all of about 30 command paths at once doubles track C. Sending text to stderr makes the agent read everything twice. |
| A redaction pass by value as well as by path | A secret copied into a non-sensitive attribute (by interpolation, or a provider echoing it) is not marked by path | Path-only redaction leaks that copy |
| A migration in phase 1 | `agent_id` and refused runs are the relational half of the owner's goal, and the sessions show agents failing to parse `holder` | A separate `refusals` table changes no existing invariant, but it splits "attempts" across two tables. The `list_runs` filter and its three regression tests cover the invariant. |
| Auto-detection | An agent's environment is lost between calls (F9) | Requiring `OXID_AGENT_ID` alone leaves agents that forget it with no guardrails |

## 13. Out of scope

- Signing Oxid releases or plan files.
- Cost estimation.
- Rate limits.
- Changing the `-w` default for humans (3.8).
- Making `validate` reject `terraform_data` (agent-DX friction 4: a separate fix).
- `install.sh` for sandboxes (friction 6).
- Streaming events on stdout.
- A per-agent policy before real identity.

## 14. Risks

- **`OXID_AGENT_ID` changing output is a breaking change** for scripts that set it and parse
  text. It is mitigated by the CHANGELOG and by setting `format_version` from the first
  release. The variable has been documented only for agents, since v0.5.
- **Detection changes output inside agent sessions,** for any script or test that runs `oxid`
  from an agent's shell. Scripts set `OXID_AGENT_DETECT=0`. This repository's own harness does
  so (3.1).
- **Detection by environment variables is brittle.** A runtime can rename them. The cost is
  losing the default, not safety, since `OXID_AGENT_ID` still works.
- **A seatbelt may be read as a boundary** (5.1). The docs lead with the setups table.
- **Too strict for agents that replace things on purpose,** such as `time_sleep` triggers or
  ForceNew attributes. In phase 1 a human applies those plans. Phase 2's `allow_actions`
  relaxes it per type.
