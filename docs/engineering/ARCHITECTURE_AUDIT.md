# Oxid architecture audit (Phase 0)

Snapshot: `main` @ 2247f09 plus the uncommitted `-var`/`-var-file` change. Every claim below was checked against source; docs, README and CHANGELOG were treated as unverified. Line anchors are `file:line`.

## 1. Architecture map

**Pipeline (apply)**

1. CLI: `src/main.rs:423` `main` parses clap args (single-dash rewrite, `-var` order via `cli_vars_in_order` `main.rs:395`) and dispatches (`main.rs:514` plan, `main.rs:533` apply).
2. Config: `load_selected_workspace` `main.rs:663` → `config/loader.rs:27` `load_workspace` (refuses modules, `loader.rs:40`) → `hcl/mod.rs:13` `parse_directory` (HCL via `hcl/parser.rs`, JSON via `hcl/json_parser.rs`; variable precedence plus CLI vars applied last).
3. Backend: `open_backend` `main.rs:598`. `OXID_DATABASE_URL` selects Postgres, otherwise SQLite at `<working_dir>/oxid.db`.
4. Plan: `ResourceEngine::plan` `executor/engine.rs:280`. Provider init and state reads run concurrently (`engine.rs:293`, not one snapshot), then `resource_graph::build_resource_dag` `dag/resource_graph.rs:85`, then a parallel per-node `NodePlanner` (`engine.rs:2098`, `plan_node` `:2154`). Plan takes no locks and writes nothing.
5. Approval, then locking: prompt, then `acquire_run_locks` `main.rs:1321` locks only the changed addresses, all-or-nothing and sorted. `hold_run_locks` (`state/lock.rs:278`) renews leases and handles Ctrl-C. Versions are rechecked at `main.rs:1325`.
6. Apply: `ResourceEngine::apply` `engine.rs:768` reloads rows under the locks (`:790`) and rechecks version and fingerprint (`:811-834`) plus read dependencies (`:836-879`). It applies implied moves (`:909`), then starts `StateWriter` (`executor/journal.rs:293`) and walks the DAG.
7. Walker: `dag/walker.rs:100`. It is event driven: a node is spawned when its in-degree reaches 0, under a `Semaphore` permit (`:445`), is checked against the global `STOP` flag (`:452`), and has panics caught. A failure skips only its transitive dependents.
8. Provider: `provider/manager.rs` (`RwLock<HashMap>` of connections) → `provider/protocol.rs` (tonic over the provider's unix socket, `:316-335`). Client-side RPC timeouts: Apply 600 s (`:615`), Plan, Read and Configure 30 s.
9. State writes go through the `StateWriter` group-commit task (`journal.rs:216`): at most 256 writes per transaction, and each caller is answered only after COMMIT.

**Concurrency model.** Multi-threaded tokio. A per-node `tokio::spawn` runs under a semaphore (`--parallelism`, default 10). `DashMap` holds resource states. A process-global `AtomicBool STOP` (`lock.rs:259`) is set by interrupts, lost locks and failed state writes. SQLite uses a single `std::sync::Mutex<Connection>` (`state/sqlite.rs:17`) with blocking calls inside async fns, WAL mode, and no explicit `busy_timeout` (`sqlite.rs:31`). Postgres uses a pool of 10 (`postgres.rs:96`) and a per-workspace advisory xact lock for lock acquisition (`postgres.rs:350`).

**Every state write path**

| Path | Call site | Transaction / guard |
|---|---|---|
| Journal intent (create/delete/replace-*) | `journal.rs:465` `provider_apply` | writer batch tx, committed *before* the RPC |
| Outcome: row + history + journal clear (+ next journal) | `journal.rs:357` → `commit_change`/`commit_batch` (`sqlite.rs:670/678`, `postgres.rs:1228/1235`) | one tx, version CAS (`sqlite.rs:1382`) |
| Deposed history | `journal.rs:415` | single statement, no CAS |
| No-op mark/schema upgrade | `engine.rs:1242`, `engine.rs:4218` | `upsert_resource_checked` (CAS) |
| Implied move + history | `engine.rs:909`, `:920` | two separate txs |
| Destroy / orphan / forget | `engine.rs:3663-3668`, `:1748` | writer (CAS) |
| Outputs | `main.rs:1789` retain, `:1830` set | **after locks are released**, no CAS |
| Runs / run_resources | `main.rs:1337/1384`, `engine.rs:3551` | separate txs |
| Locks | `sqlite.rs:51` (IMMEDIATE), `postgres.rs:330` | own tx |
| `state rm/mv/pending clear` | `main.rs:2164/2205/2263` | under address lock (rm is unchecked delete) |
| `state recover` | `main.rs:2310-2415` | under locks, CAS on `expected_version` |
| `import resource` | `main.rs:2591` | insert-if-absent CAS, no lock |
| `import tfstate`, `init` auto-import | `main.rs:903/2488` → `sqlite.rs:977` | one tx, `ON CONFLICT DO NOTHING`, **no lock** |
| `sync` | `main.rs:1872` → `sqlite.rs:1085`, `postgres.rs:1790` | upsert in tx, then **unlocked, non-transactional deletes with errors discarded** (`sqlite.rs:1234`, `postgres.rs:1945`) |
| Migrations | `state/migration.rs:156`, `postgres.rs:650` | one tx (PG uses an advisory lock and splits on `;`) |

**Dead or legacy code** (hidden by `#![allow(dead_code)]` in `lib.rs:1` and `main.rs:1`): `executor/parallel.rs` and `executor/terraform.rs` (which shells out to a `terraform` binary), `state/store.rs`, `planner/diff.rs`, `output/report.rs`, `state/lock.rs:6` `FileLock`, `dag/builder.rs` and `dag/resolver.rs`. `tests/config_test.rs`, `dag_test.rs`, `executor_test.rs`, `integration_test.rs` and `state_test.rs` mostly exercise this legacy YAML/module path, not the engine.

## 2. Capability status

| Capability | Status | Evidence |
|---|---|---|
| Crash-safe journal & recovery | Implemented but insufficiently tested | Creates and deletes are journaled (`journal.rs:465`), **in-place updates are not** (`engine.rs:1356`). Errored file + `state recover` (`main.rs:1571`, `:2310`). Tests: `safety_test::kill_9_after_create_is_journaled_and_its_locks_reclaimed`, `failed_commit_is_not_replayed`, `failed_state_write_stops_the_run_and_saves_objects_to_a_file`. No kill-9 test for update, replace, or Postgres. |
| Stale plan: state revision / resource versions | Implemented and independently verified | `main.rs:1325`, `engine.rs:811`; `stale_plan_is_refused_after_a_concurrent_replace`, `..._reuses_the_version`, `apply_does_not_overwrite_a_row_written_after_it_started` |
| Stale plan: config fingerprint, provider version/schema, input values, plan hash | Not implemented | Apply re-plans in-process. `prior_fingerprint` (`engine.rs:111`) fingerprints stored objects, not config. |
| Saved plan files `-out` | Partially implemented | Write-only (`main.rs:1191`, 0600, redacted). Apply cannot consume them (`main.rs` Plan help). Test `saved_plans_are_private_and_hold_no_secrets`. |
| Resource-level locking | Implemented and independently verified | `sqlite.rs:51`, `postgres.rs:330`; `sqlite_locks`, `pg_concurrent_lock_race` (PG only with `OXID_TEST_PG_URL`) |
| Leases / renewal / expiry | Implemented but insufficiently tested | TTL 600 s (`lock.rs:96`), renew every TTL/4. Expiry uses the **client clock** (`postgres.rs:322-328`). Transient renew errors never stop the run (`lock.rs:302`). Tests: `sqlite_lock_renewal`, `pg_lock_renewal`. |
| Fencing tokens / CAS writes | Partially implemented | Row-version CAS on every engine write. No fencing token on provider calls, outputs, or `sync`/`import tfstate`. |
| Deadlock prevention / lock ordering | Implemented and independently verified | Single-tx all-or-nothing acquisition over sorted addresses (`lock.rs:54`). No starvation protection. |
| SQLite backend | Implemented and independently verified | 49 tests in `state_backend_test.rs` |
| PostgreSQL backend | Implemented but insufficiently tested | Tests silently pass when `OXID_TEST_PG_URL` is unset (`state_backend_test.rs:1321`). CI never sets it (`.github/workflows/ci.yml`). |
| Migrations | Implemented but insufficiently tested | `migration.rs:156` (7 versions, newer schema refused). PG runner splits on `;` (`postgres.rs:674`). No pre-migration backup. Tests: `sqlite_upgrades_v044_in_place`, `pg_upgrades_*` |
| State import (tfstate) | Implemented but insufficiently tested | `sqlite.rs:977`, unlocked. Tests: `imported_for_each_instances_match_the_configuration`, `init_fails_when_existing_state_cannot_be_imported` |
| State export | Not implemented | No `state pull`/export command (`main.rs` StateCommands). Only `oxid query`. |
| Modules | Not implemented | Refused at `loader.rs:40`; `module_blocks_are_refused` |
| Dynamic blocks | Not implemented | Refused at `hcl/parser.rs:292`, `:832` |
| moved / import / removed blocks | Not implemented | Refused at `parser.rs:69`. Only the implied `x` ↔ `x[0]` move exists (`engine.rs:3740`). |
| Provisioners | Not implemented | Refused at `parser.rs:293`, `:302` |
| create_before_destroy | Partially implemented | Works, but a deposed object lives only in history and the journal (`engine.rs:1410`), with no deposed state |
| prevent_destroy | Implemented and independently verified | `engine.rs:4060`; `destroy_keeps_prevent_destroy_after_count_is_added` |
| ignore_changes | Partially implemented | Top-level attributes only (`parser.rs:416`) |
| replace_triggered_by | Not implemented | `parser.rs:378` |
| Pre/postconditions | Partially implemented | Output preconditions only (`parser.rs:541`). Resource lifecycle conditions refused (`parser.rs:385`). |
| Sensitive values | Implemented and independently verified | `executor/marks.rs`; about 25 `cli_regressions_test` cases. Plaintext in `resources.attributes_json` by design. |
| Unknown values | Implemented and independently verified | NUL-delimited string sentinel (`unknown.rs:11`); `unknown_helpers_and_msgpack_codec`, `known_values_match_ignores_values_unknown_at_plan_time` |
| Provider private state | Implemented and independently verified | `private` column; `sqlite_private_and_schema_version` |
| Provider aliases | Implemented and independently verified | `aliased_null_provider_resolves`, `undeclared_alias_fails_the_plan` |
| Data sources | Implemented and independently verified | `data_sources_depending_on_pending_changes_are_read_during_apply` |
| count / for_each | Implemented and independently verified | `resource_graph.rs`; `adding_or_removing_count_moves_the_instance`, `each_value_is_marked_per_instance` |
| -var / -var-file (uncommitted) | Implemented but insufficiently tested | `hcl/mod.rs` CLI_VARS, `main.rs:395`. One test: `var_and_var_file_apply_in_command_line_order`. Untested: sensitive `-var`, undeclared name, bad file, structural types. |
| Multi-workspace graph | Not implemented | — |
| Cross-workspace execution | Not implemented | `terraform_remote_state` refused (`engine.rs:2051`) |
| Encryption at rest | Partially implemented | PG sensitive outputs only (pgcrypto, `postgres.rs:243`). SQLite `oxid.db` is created with the default umask (no chmod, `sqlite.rs:22`). |
| Audit log / history | Partially implemented | `resource_history`, `runs`, `run_resources`. Identity is the self-reported `$USER@host` (`lock.rs:102`). Not tamper-evident. Sync history errors discarded. |
| Secrets redaction | Implemented and independently verified | `history_masks_sensitive_attributes`, `evaluation_errors_mask_sensitive_values` |
| Provider verification | Implemented and independently verified | SHA-256 + `SHA256SUMS` signature + lock `h1:` (`registry.rs:461`). Signing keys come from the same registry response (no pinned key). 15 `provider_security_test` cases. |
| Cancellation / graceful shutdown | Implemented but insufficiently tested | `lock.rs:278`. No provider `StopProvider` RPC; a second Ctrl-C abandons in-flight calls. `ctrl_c_finishes_in_flight_work_releases_locks_and_exits_130` |
| Partial apply handling | Implemented and independently verified | Tainted partial results (`engine.rs:1381`); `partial_state_from_a_failed_create_is_saved_tainted_and_replaced` |
| Drift detection | Implemented but insufficiently tested | `cmd_drift` `main.rs:3724`; `drift_lists_deleted_resource_once_and_exits_2` |
| Continuous reconciliation | Not implemented | `oxid watch` (`main.rs:2767`) only parses Terraform JSON logs |
| Agent governance (identity, policy, approval) | Not implemented | Only the `OXID_AGENT_ID` string in the lock holder (`lock.rs:108`) |
| Benchmarks | Implemented but insufficiently tested | `bench/run.sh`, `bench/aws-fair/`, results committed by hand. No CI regression gate. |

## 3. Top 15 correctness and data-loss risks

| # | Risk | Anchor | Failure scenario | Test to expose it |
|---|---|---|---|---|
| 1 | `sync` deletes rows outside any lock or transaction | `sqlite.rs:1223-1238`, `postgres.rs:1945`, `main.rs:1842` | Apply A creates `x` while `oxid sync` from an older tfstate runs. Sync deletes `x`'s row, so a live object is orphaned and the next apply creates a duplicate. Delete errors are discarded (`let _`). | Start an apply with a slow resource, run `sync` mid-walk, and assert the row survives or sync is refused. |
| 2 | Hard 600 s client timeout on ApplyResourceChange | `protocol.rs:615`, `:639` | An EKS or RDS create (15-40 min, user `timeouts { create = "60m" }`) times out. oxid reports a failure and kills the provider at shutdown mid-create. The object exists but is not in state; for updates nothing is journaled. | Fake provider that sleeps 601 s in Apply; assert no timeout (or that the configured timeout is honoured). |
| 3 | Lease expiry uses the client clock | `postgres.rs:322-328`, `:356` | Host A's clock runs 11 min behind. Host B sees A's lock as expired, deletes it and applies the same resource concurrently, so both call providers. CAS saves only the state row. | Inject a clock offset on one PG client; assert B cannot take A's live lock. |
| 4 | Transient renew failures never stop the run | `lock.rs:302` | The DB is unreachable for 12 min while a long update runs (updates are not journaled, so no write is needed to start it). The lease expires, host B takes over, and both mutate the same object. | Make `renew_locks` return a non-`StateError` past the TTL; assert STOP is set before TTL expiry. |
| 5 | In-place updates are not journaled | `engine.rs:1356` | kill -9 after the provider applies an update (for example one that changes a security-group rule or rotates a password) but before commit. State keeps the old attributes and private data. `oxid plan` shows no pending op, and if the refresh cannot see the difference the change is silently lost. | `OXID_TEST_FAULT=kill-after-apply` on an update; assert a pending `update` op is reported. |
| 6 | Outputs written after locks are released, with no CAS | `main.rs:1389` → `:1410`, `:1737` | Concurrent applies A and B (disjoint locks) both run `retain_outputs` and `set_output` from different snapshots, so the last writer stores outputs computed from stale resources. | Two concurrent applies on resources feeding one output; assert the final output matches final state. |
| 7 | `import tfstate` / init auto-import take no lock | `main.rs:2488`, `sqlite.rs:977` | Import during an apply inserts rows for addresses the apply is creating. The apply's create CAS fails after the provider call, so the object goes to the errored file and the run stops. | Import concurrently with a create; assert import is refused while the locks are held. |
| 8 | Postgres tests pass when skipped; CI has no PG | `state_backend_test.rs:1321`, `ci.yml` | A PG regression (CAS SQL, advisory lock, migration split on `;`) ships green. | A CI job with a `postgres` service that fails when `OXID_TEST_PG_URL` is missing. |
| 9 | Read dependencies are not locked | `engine.rs:1065-1085` (shortcut) | Run B replaces `aws_vpc.main` after A's per-node recheck. A creates a subnet in the deleted VPC id, or worse, the provider accepts it. | Barrier test: B locks and replaces a dependency between A's recheck and A's RPC. |
| 10 | SQLite `busy_timeout` is implicit (rusqlite default 5 s) behind one blocking mutex | `sqlite.rs:17`, `:31` | Two processes on one SQLite file: a large `import tfstate` or batch holds IMMEDIATE for more than 5 s, so the other run's commit gets SQLITE_BUSY. That is a state write failure: the run stops and leaves an errored file. | Hold an IMMEDIATE tx for 6 s from a second connection during apply. |
| 11 | Ambiguous single commits are not marked `CommitUnknown` | `postgres.rs:1231`, `sqlite.rs:674` | A network drop during COMMIT of a non-batched write that actually landed: `recover` then hits StaleResource and the operator is told the object was unsaved. | Fault `fail-commit` on a batch of size 1 on PG; assert CommitUnknown semantics. |
| 12 | A move and its history entry are separate transactions | `engine.rs:909`, `:920` | A crash between them leaves a moved row with no history. Audit gap, and `recover` has no context. | Fault injection between the two writes. |
| 13 | State DB is world-readable with plaintext secrets | `sqlite.rs:22-31` | `.oxid/oxid.db` gets 0644 under the default umask, so any local user reads `random_password.result`. | Assert the mode is 0600 after `init`. |
| 14 | Provider signing keys are trusted from the same registry response | `registry.rs:401`, `:461` | A compromised or mirrored registry serves a matching binary, SHA256SUMS and key, and the signature check passes. The lock `h1:` only protects re-installs. | Mock registry with an attacker key; assert refusal for `hashicorp/*`. |
| 15 | Global process statics (`STOP`, `CLI_VARS`) duplicated across the lib and bin crates | `lock.rs:259`, `hcl/mod.rs` CLI_VARS, `main.rs:30` | A library or embedding caller (the future MCP/agent mode) running two holds shares or resets `STOP` (`lock.rs:308`). One run's interrupt cancels or un-cancels another. | Two concurrent `hold_locks` in one process; interrupt one and assert the other continues. |

## 4. ADRs worth writing

1. **Optimistic CAS plus per-resource leases as the concurrency model.** The guarantees are spread across `main.rs`, `engine.rs` and both backends. Record what CAS protects (state rows) and what it cannot (provider side effects).
2. **Server-side time for leases.** Postgres leases use client clocks. Decide whether to use DB `now()` and what clock-skew budget is acceptable.
3. **Journal scope (create/delete only).** Updates are excluded implicitly. Record the rationale or extend the journal.
4. **Provider RPC timeouts.** Fixed client timeouts conflict with resource `timeouts` blocks. Decide the policy: none, configurable, or derived from config.
5. **Saved-plan apply contract.** Define the hash inputs (config, vars, provider versions and schemas, state serial) before implementing `apply <planfile>`.
6. **Out-of-band state mutators (`sync`, `import tfstate`).** Decide whether they take the workspace lock and use CAS.
7. **Encryption-at-rest scope.** Only PG sensitive outputs are encrypted today, and attributes stay plaintext. Pick a key management model.
8. **Removal of legacy YAML/terraform-shell code.** It is dead code compiled into the binary, and its tests inflate coverage.
9. **Postgres as a CI-gated tier.** PG is a default feature but untested in CI.

## 5. Engineering tracker seed

| ID | Pri | Work item | Owner role | Depends | Acceptance criteria |
|---|---|---|---|---|---|
| T1 | P0 | `sync`/`import tfstate` under the workspace lock, transactional, errors surfaced | State engineer | — | Concurrent-apply test refuses sync. No `let _ =` in sync paths. |
| T2 | P0 | Remove or derive the 600 s Apply timeout; keep the 30 s Read/Plan timeouts configurable | Provider engineer | ADR 4 | 601 s fake-provider apply succeeds. A timeout still journals. |
| T3 | P0 | DB-side `now()` for lock expiry and renewal (PG) | State engineer | ADR 2 | Skewed-clock test passes. |
| T4 | P0 | Stop the run when renewals have failed for more than TTL − margin | State engineer | — | Fault test sets STOP before TTL. |
| T5 | P0 | PG service in CI; skipped PG tests fail rather than pass | CI engineer | — | `cargo test --all-features` with PG runs in CI. |
| T6 | P1 | Journal in-place updates | Executor engineer | ADR 3 | kill-9 update test reports a pending `update`. |
| T7 | P1 | Store outputs under locks with a serial check | Executor engineer | ADR 1 | Concurrent-apply output test. |
| T8 | P1 | `oxid.db` 0600, `.oxid` 0700 | Security engineer | — | Mode assertion test. |
| T9 | P1 | Mark single-commit COMMIT failures as `CommitUnknown`; put the move and its history in one tx | State engineer | — | Fault tests for both. |
| T10 | P1 | Saved-plan apply with an integrity hash | Planner engineer | ADR 5 | Tampered or stale plan files are refused (config, vars, provider, serial). |
| T11 | P1 | `-var` hardening tests (sensitive, undeclared, structural, missing file) | QA | — | Four new regression tests. |
| T12 | P2 | Pin the HashiCorp signing key for `hashicorp/*` | Security engineer | — | Mock-registry test refuses a foreign key. |
| T13 | P2 | Delete legacy YAML/terraform-shell modules and drop `allow(dead_code)` | Maintainer | ADR 8 | Clippy clean without the allow. |
| T14 | P2 | Lock read dependencies (shared locks) | State engineer | T1, ADR 1 | Barrier test (risk 9). |
| T15 | P2 | Modules, dynamic blocks, moved/import/removed blocks | Language engineer | — | OpenTofu parity fixtures. |
| T16 | P2 | Benchmark regression gate in CI (null provider, 1000 resources) | Perf engineer | T5 | CI fails on a >15 % regression. |
| T17 | P2 | Agent identity, policy and approval (signed approvals) | Governance engineer | T10 | Design doc approved. |
