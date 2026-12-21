# Execution recovery: crash safety audit and chaos plan

Status: Phase 0 audit (read-only). Nothing in `src/` was changed. Line numbers are for the
working tree on 2026-12-14 (`main` at `2247f09` plus uncommitted edits to `src/main.rs`), so
they may drift by a few lines.

Scope: apply, destroy and replacement operations; the intent journal (`pending_ops`); the
group-commit state writer; interrupts; provider process lifecycle; state database faults.

---

## 1. The operation state machine as implemented

Every provider operation that can create or delete a real object goes through
`StateWriter::provider_apply` (`src/executor/journal.rs:465`). Every outcome goes through
`StateWriter::commit` (`journal.rs:357`), which writes the resource row, its history row and the
journal clear in **one transaction** (`write_change`, `src/state/sqlite.rs:1477`,
`src/state/postgres.rs:2250`). All writes are serialised through one writer task that batches
up to 256 writes per transaction (`save_queued`, `journal.rs:216-276`). A caller is answered
only after its write committed.

### 1.1 Create (also `replace-create`)

```
 PLANNED ──journal row committed──▶ JOURNALED ──ApplyResourceChange sent──▶ IN_FLIGHT
 (memory)   journal.rs:472-488       (pending_ops row,                       journal.rs:489
                                      durable)
 IN_FLIGHT ──Ok(new_state)───────────▶ ANSWERED ──commit(Upsert, clears op)──▶ SAVED
                                       (memory only;      journal.rs:357-410   (row+history,
                                        kill-after-apply   engine.rs:1428-1446  journal gone,
                                        hook here, :491)                         one txn)
 IN_FLIGHT ──Ok(None) (no object)────▶ forget() ─▶ DONE (journal row deleted, engine.rs:1462)
 IN_FLIGHT ──ApplyFailed + state────▶ commit(Upsert TAINTED, clears op) ─▶ SAVED_TAINTED
                                       engine.rs:1374-1421
 IN_FLIGHT ──ApplyFailed, no state──▶ forget() ─▶ FAILED (provider said nothing exists)
                                       journal.rs:495-504
 IN_FLIGHT ──any other Err──────────▶ UNCERTAIN (journal row stays): RPC transport error,
                                       provider crash, 600 s timeout (protocol.rs:615-641),
                                       undecodable new_state (protocol.rs:678-682)
 ANSWERED  ──commit fails───────────▶ UNSAVED: request_stop(), object kept in memory
                                       (journal.rs:401-408) → .oxid/errored-<run>.json at
                                       the end of the run (main.rs:1571-1620); journal row
                                       stays unless the failed COMMIT actually landed
 JOURNALED ──journal write fails────▶ STOPPED: nothing sent, best-effort row removal
                                       (journal.rs:475-485)
```

Create is journaled at `engine.rs:1357-1366`; `replace-create` at `engine.rs:4096-4129`.

### 1.2 Update (not journaled)

`engine.rs:1356`: `Some(_) => ("update", apply.await)`. An in-place update calls the provider
directly, with no journal row. On any error or crash the row keeps the pre-update object; the
next refresh shows the drift. Partial state with an error is saved with status `created`
(`engine.rs:1389-1392`).

### 1.3 Delete (destroy and orphans)

`destroy_executor` (`engine.rs:3559`): journal `delete` → provider → `commit(Delete(version))`
(`engine.rs:3663-3669`). A provider error of type `ApplyFailed` (with or without state) clears
the journal and keeps the row (`journal.rs:498-500`, `action == "delete"`). A transport error,
timeout or kill leaves `delete` pending, and the row stays. Rows whose objects were refreshed
as gone are forgotten with `RowWrite::Delete` first (`engine.rs:1744-1749`).

### 1.4 Replacement

- **destroy-then-create** (default, `engine.rs:1301-1342`): `destroy_instance(... "delete")`
  → `commit(Delete row, "replace-destroy")` → `create_instance` (`replace-create` journaled)
  → `commit(Upsert)`. Between the two halves the address has no row and no object.
- **create_before_destroy** (`engine.rs:1293-1299`, `1428-1501`): `replace-create` journaled
  → provider → `commit(Upsert new row, clears replace-create, inserts replace-destroy journal
  for the old object)` **in the same transaction** (`journal.rs:363-379`) → destroy the old
  object (already journaled, so not journaled again, `journal.rs:472`) →
  `commit(Keep, "replace-destroy")` clears it. If the old destroy fails, the
  `replace-destroy` row is **kept** (`journal.rs:496-500`) and the old object is recorded as
  `deposed` in history (`journal.rs:415-448`). A failed `deposed` write is fatal and goes to
  the errored file.

### 1.5 Run-level states

- **STOP flag** (`src/state/lock.rs:259`). It is set by a state-write failure
  (`journal.rs:326`), the first Ctrl-C or SIGTERM (`lock.rs:331-341`), lost locks
  (`lock.rs:296-300`), or a read dependency changed by another run (`engine.rs:1072-1084`,
  `engine.rs:3472`, `4348`). The walker checks it once per node, before the node starts
  (`src/dag/walker.rs:451-466`). A node that has started runs every step to the end, including
  both halves of a replacement.
- **Second Ctrl-C**: `hold_locks` returns `Interrupted` at once (`lock.rs:331-333`). The walk
  future is dropped, but node tasks were started with a plain `tokio::spawn`
  (`walker.rs:443`), so they are **not** aborted. The caller releases the locks
  (`main.rs:1389`), stops the providers (`main.rs:1392`), then `kill_live_providers()` sends
  SIGKILL and the process exits 130 (`main.rs:572-577`, `src/provider/protocol.rs:41-50`).
- **Run status** is `succeeded`, `failed` (any failure, skip or state error) or `crashed`. A run
  is marked `crashed` by `reap_dead_runs` when its holder's PID is gone on this host
  (`main.rs:1634-1655`, `lock.rs:187-211`).
- **Locks**: these are per address, with a 600 s TTL (`lock.rs:96`) renewed every TTL/4. A dead
  holder on the same host is reclaimed by the next command; a holder on another host is
  reclaimed only when its TTL expires.

---

## 2. The ambiguous-outcome model

An outcome falls into one of four classes:

| Class | Meaning | Where it lives | How the user is told |
|---|---|---|---|
| Saved | The provider answered and the commit landed. | Resource row, history, journal cleared | Normal summary |
| Known but unsaved | The provider answered, but the state write failed. | `.oxid/errored-<run>.json`, owner-only, fsynced (`main.rs:1191-1202`). If writing the file fails too, the JSON is printed to stderr (`main.rs:1607-1617`). | The run fails with the file name and `oxid state recover <file>`. Each later plan, apply and destroy warns until the file is deleted (`main.rs:1503-1518`). |
| **Uncertain** | A journal row exists whose run is not live. The object may or may not exist. | `pending_ops`, filtered to rows not locked by a live holder (`sqlite.rs:637-654`) | `report_pending` (`main.rs:1520-1565`), on plan (`main.rs:1083`), apply (`1267`) and destroy (`1924`), with a message per action: `create`, `replace-create`, `delete`, `replace-destroy`. |
| Uncertain, **unflagged** | The outcome is unknown and **nothing records it**. | nowhere | Not told. See gaps G3 and G5. |

How the uncertain class is enforced:

- `check_pending` refuses Create or Replace at an address with a pending `create` or
  `replace-create` (`main.rs:1476-1499`). This is re-checked under the run's locks
  (`main.rs:1325`), so another run cannot create the object a second time. Pending `delete` and
  `replace-destroy` rows are only reported, not blocking.
- `workspace delete` counts pending rows as content (`main.rs:2710-2730`).
- To resolve: `oxid import resource <addr> <id>`, `oxid state recover <file>` (which journals a
  still-existing old object as `replace-destroy`, `main.rs:2333-2343`), or
  `oxid state pending clear <addr>` (taken under the address lock, `main.rs:2252-2272`).
- A COMMIT whose result is unknown (`CommitUnknown`, `src/state/error.rs:40`) is never replayed.
  Every write in the batch fails (`journal.rs:247-255`), and `recover` is idempotent: if the
  same attributes are already present it skips them, and otherwise writes only over the
  expected version (`main.rs:2352-2363`).
- The design is deliberately conservative. Being killed after the journal write but before the
  request is sent produces a **false positive** ("may exist"), which the operator clears. It
  never produces a false negative for create or delete.

---

## 3. Crash-point matrix

"Test" names a test in `tests/` that drives this point today. "Partial" means the test reaches
the point but does not assert the recovery invariant.

| # | Crash point | Expected | Current behaviour (code) | Test today |
|---|---|---|---|---|
| 1 | Before the provider request: the journal write fails | Nothing sent, the run stops, no stray row | Matches (`journal.rs:475-485`) | **Partial**: only the `CommitUnknown` journal-in-batch case, `failed_commit_is_not_replayed`. `fail-save` matches outcomes only (`journal.rs:207-208`). |
| 1b | Before the provider request: killed after the journal commit | Reported as "may exist", cleared by the operator | Pending row, false positive, safe | **None** |
| 2 | During provider communication (transport error, provider dies) | The run fails fast and the journal row stays | Non-`ApplyFailed` error, so the row stays (`journal.rs:495-504`) | **Partial**: `provider_crash_fails_the_apply_instead_of_hanging` asserts only a non-zero exit and no hang, not the pending row |
| 3 | After the provider received the request (oxid killed mid-RPC) | Pending row; the provider must not outlive oxid | Pending row. If only oxid's PID is killed, the provider process is **orphaned** and keeps going (no parent-death signal) | **None** (the SIGKILL test kills the whole process group, `safety_test.rs:89`) |
| 4 | Infrastructure created, provider response lost | Uncertain: create blocked until resolved | Same as #2 or #3. If the provider reports an error **without** state but did create the object, oxid trusts it, as Terraform does | **None** |
| 5 | After the response is received, before commit | Pending row, create blocked | Matches | `kill_9_after_create_is_journaled_and_its_locks_reclaimed`, **create only** |
| 6 | Before DB persistence (write refused) | Run stops, in-flight work finishes, errored file written, recoverable | Matches | `failed_state_write_stops_the_run_and_saves_objects_to_a_file`, `recover_replaces_the_row_the_failed_write_expected`, `an_interrupted_run_still_names_the_errored_file` |
| 7 | During the DB transaction | The transaction rolls back atomically and only the faulty write is lost | An injected pre-COMMIT failure falls back to one write at a time (`journal.rs:256-274`) | `failed_write_in_a_batch_loses_nothing_else`, `sqlite_/pg_writer_batches_and_isolates_a_failed_write`. **No real process death with a transaction open.** |
| 8 | After commit, before the ack | No replay, no duplicate history | `CommitUnknown`: every write fails and nothing is replayed | `failed_commit_is_not_replayed`, `failed_batch_commit_fails_every_write_without_a_replay`. **Kill after commit: none.** |
| 9 | During delete | Pending `delete` reported, the row kept until confirmed | Matches (`engine.rs:3663-3669`) | **None** for kill, `fail-save` or provider error on the destroy path (`destroy_refresh_failure_deletes_nothing` covers only the refresh before deleting) |
| 10 | Replacement, create_before_destroy | The new row and the old object's `replace-destroy` journal are written atomically, and the old object is never lost | Matches (`journal.rs:363-379`) | `recover_replaces_the_row_the_failed_write_expected`, `a_failed_deposed_history_write_is_fatal_and_saved_to_the_errored_file`, `replacements_are_logged_as_replace_create`. **No kill at any step.** |
| 11 | Replacement, destroy-then-create | Killed between the halves: neither row nor object exists, and the next apply creates | Matches (`engine.rs:1306-1342`) | **None** under fault |
| 12 | Parallel execution | A failure stops new nodes, in-flight nodes finish and save, batch isolation holds | Matches | `failed_write_in_a_batch_loses_nothing_else` and `failed_commit_is_not_replayed` (parallelism 30), `ctrl_c_finishes_in_flight_work_releases_locks_and_exits_130`. **Kill with N in flight: none.** |
| 13 | State migration (DB schema) | Atomic; an old database stays usable | One IMMEDIATE transaction (`src/state/migration.rs:153-185`); on PostgreSQL an advisory transaction lock plus a transaction (`postgres.rs:651-690`). No backup before migrating. | Successful upgrades (`sqlite_upgrades_v044_in_place`, `sqlite_upgrades_v2_to_v3`, `pg_*`), `sqlite_refuses_newer_schema`. **Failure or kill mid-migration: none.** |
| 13b | Provider schema upgrade save | Best effort, version-checked | `save_upgraded_states` (`engine.rs:4175`) | `upgraded_states_are_saved_only_when_safe` |
| 14 | Provider shutdown | Bounded; no orphans | `stop()` sends the Stop RPC with **no timeout**, then kills (`protocol.rs:1046-1060`, `manager.rs:509-518`, which holds the connections write lock). A wedged provider hangs exit. | `ctrl_c_finishes_...` asserts no provider is left over. **A hang in Stop: none.** |
| S1 | SIGKILL | Journal plus lock reclaim | Same host: reaped. Other host: TTL of 600 s. Update outcome unflagged (G3). | `kill_9_after_create_is_journaled_and_its_locks_reclaimed`, `only_dead_holders_of_this_host_are_reclaimable` |
| S2 | SIGTERM | Same as Ctrl-C | Same handler (`lock.rs:358-362`) | **None** (only SIGINT is tested). SIGHUP and SIGQUIT are not handled, so the process dies at once. |
| S3 | Second Ctrl-C | Stop now; nothing writes after the locks are released | Spawned node tasks are not aborted and can commit after `release_run_locks` until `exit(130)` (the version check guards overwrites) | **None** |
| P1 | Provider crash | See #2 | | Partial (see #2) |
| P2 | Provider timeout | Uncertain; the provider must not keep acting | Apply 600 s, plan, read and configure 30 s, handshake 30 s. After a timeout the provider keeps running until shutdown, so the object can appear after oxid reported the failure. The journal row covers this. | **None** |
| P3 | Invalid provider response | Uncertain | Undecodable state is a non-`ApplyFailed` error, so the row stays (`protocol.rs:678-682`, `1148-1153`) | **None** |
| D1 | DB restart, connection exhaustion | Fail safe, no lost objects | PostgreSQL pool `max_connections(10)` (`postgres.rs:95-96`), sqlx default acquire timeout. A failed heartbeat is transient (`lock.rs:302`). Batch COMMIT is `CommitUnknown`, but single-write `commit_change` is not (`sqlite.rs:670-676`, `postgres.rs:1228-1233`), so an ambiguous COMMIT is reported as failed; `recover` tolerates it. SQLite busy timeout is rusqlite's default (not set explicitly; verify). | `pg_concurrent_lock_race`, `pg_concurrent_checked_writes` cover contention only. **A real restart: none.** |
| D2 | Disk full | The errored file is written, otherwise JSON on stderr | Matches by design (`main.rs:1595-1617`), but the errored file usually sits on the same full disk | Simulated only (`fail-save`). **The stderr fallback is never exercised.** |
| D3 | Corrupted or truncated state | Refuse to run; nothing lost silently | No `integrity_check`, no backup. A garbage file fails at open (`sqlite.rs:29-31`). A deleted `-wal` file **silently loses committed rows**, leaving untracked objects with no journal. | **None** |
| D4 | Migration failure | Rolled back, clear error | The transaction rolls back | **None** |
| C1 | HTTP 429 or 500 from the cloud | The provider SDK retries; a final error becomes a diagnostic | `ApplyFailed`. A create with no state is forgotten (provider trusted). oxid has no retry of its own; `executor/retry.rs::with_retry` is unused (dead code). | `partial_state_from_a_failed_create_is_saved_tainted_and_replaced` (an error **with** state only) |
| X1 | Duplicate execution requests | Never apply twice | `apply` always re-plans; there is no saved-plan apply. Per-address locks, a version re-check under the locks (`main.rs:1326-1334`), `check_pending` under the locks. | `lock_timeout_waits_for_the_holder_and_input_false_never_prompts`, `stale_plan_is_refused_after_a_concurrent_replace`, `apply_does_not_overwrite_a_row_written_after_it_started`, `pending_creates_are_rechecked_under_the_locks`, `apply_is_refused_after_a_concurrent_replace_of_a_dependency`, `pg_concurrent_lock_race` |

---

## 4. Gaps, ranked

Severity combines impact (an orphaned or duplicated real object, or a lost state row) with
likelihood.

1. **G1: Ambiguous provider outcomes are untested** (#2, #3, #4, P2, P3). These are the core
   promise of the journal, and only "killed after a successful create" is tested. The code
   reads correctly, but nothing proves it.
2. **G2: Orphaned providers after oxid is killed alone** (#3). OOM-kill, `kill -9 <pid>` or a CI
   runner that kills only the main PID leave the provider (which holds cloud credentials)
   running. It can finish creating after oxid died. The journal still flags the address, but
   the process leak is unbounded. Linux could use `PR_SET_PDEATHSIG`; macOS needs a
   stdin-close watchdog.
3. **G3: Update is not journaled** (§1.2). A crash or timeout mid-update produces no warning.
   Refresh catches drift, but non-idempotent updates (rotations, counters) can be applied twice
   without the user being told.
4. **G4: A provider `Stop` with no timeout can hang exit** (#14). After the first Ctrl-C has
   been consumed, the process can be left waiting forever; the tokio handler stays installed, so
   another Ctrl-C does nothing and only SIGKILL ends it.
5. **G5: Silent loss of state on SQLite file damage** (D3). There is no backup before
   migration or apply, and no integrity check. Losing the WAL makes objects untracked with no
   pending row.
6. **G6: Destroy and replacement paths have no kill or fault tests** (#9, #10, #11).
7. **G7: Signals.** SIGTERM is untested (S2). SIGHUP is not handled. After a second Ctrl-C,
   node tasks can still commit after the locks are released (S3), a race bounded by
   `exit(130)`.
8. **G8: Fallback paths are never run**: the errored-file write failing and printing to stderr
   (D2); a failed or killed migration (D4); a real PostgreSQL restart or pool exhaustion (D1),
   including parallelism above the pool size of 10.
9. **G9: Low.** Single-write `commit_change` reports a failed COMMIT as definite instead of
   `CommitUnknown`; `recover`'s "already saved" branch (`main.rs:2356-2359`) leaves that
   address's journal row; `retry.rs` is dead code.

---

## 5. Fault-injection plan

### 5.1 Conventions (unchanged)

The hooks use `OXID_TEST_FAULT=<kind>:<target>[,...]` through `executor::test_fault`
(`src/executor/mod.rs:15`). They work in debug builds only, and the target must match an
address or resource type exactly. Existing kinds: `fail-save`, `fail-commit` (`journal.rs:207`,
`236`, `266-268`), `fail-history` (`journal.rs:421`), `kill-after-apply` (`journal.rs:490-494`),
`apply-diagnostic` (`protocol.rs:651`, `714`).

Add one helper next to `test_fault`, `fault_signal(point, target)`. It checks
`kill-<point>`, `term-<point>` and `int-<point>`, then raises SIGKILL, SIGTERM or SIGINT to its
own process (unix and debug builds only). `kill-after-apply` keeps its name. This gives one
hook per point and three signal behaviours for free.

### 5.2 New points

| Kind | Hook site | Simulates | Expected result |
|---|---|---|---|
| `fail-journal:<addr>` | `journal.rs:207-208` (let `faulted` also match `Queued::Journal` for this kind) and `:266` | Journal write refused | Nothing sent, run stops, no pending row (#1) |
| `{kill,term,int}-before-apply:<addr>` | `journal.rs:489`, before `op.await` | Killed after the journal commit, before the request | Pending row and no object: the false-positive path (#1b) |
| `{kill,term,int}-during-apply:<addr>` | `journal.rs:489`: `select!` on `op` against a sleep of `OXID_TEST_FAULT_DELAY_MS` (default 300) | Killed mid-RPC (use `time_sleep` so the call is really in flight) | Pending row; with `kill`, check for an orphaned provider (#3, G2) |
| `{term,int}-after-apply:<addr>` | `journal.rs:491` (generalise the existing hook) | Graceful signal after the response | In-flight work saved, exit 130 (S2) |
| `lose-response:<addr>` | `journal.rs:489-494`: after `Ok`, replace the result with a non-`ApplyFailed` error | Object created, response lost (#4) | Pending row; the next apply refuses to create |
| `{kill}-in-commit:<addr>` | `sqlite.rs:674` and `:690`, before `tx.commit()`; `postgres.rs:1231` and `:1253` | Process death with a transaction open (#7) | Nothing from the batch is in state; journal rows present |
| `{kill}-after-commit:<addr>` | `journal.rs:242` (batch) and `:273` (single), before `reply.send` | Death between commit and ack (#8) | State saved; for create_before_destroy, `replace-destroy` is pending |
| `provider-kill:<type>` | `protocol.rs:634` and `:695`: spawn a SIGKILL of `self.pid` after the delay, then await the RPC | A real provider crash at a chosen point (#2) | Fails fast; pending row asserted |
| `apply-timeout:<type>` | `protocol.rs:615`: `timeout_dur` = 1 s | Provider hang or timeout (P2) | Pending row; the object appears later (timing oracle) |
| `apply-undecodable:<type>` | `protocol.rs:673` and `:721`: replace `new_state` with invalid msgpack | Invalid response (P3) | Pending row, clear error |
| `apply-error-nostate:<type>` | `protocol.rs:651` and `:714`: push the diagnostic "429 Too Many Requests" and drop `new_state` | Cloud 429 or 500 after retries (C1) | Journal forgotten; no row; the next apply creates |
| `stop-hang:<type>` | `protocol.rs:1050`, before the Stop RPC: `pending().await` | Wedged provider at shutdown (#14) | Today: hangs (G4). After the fix: bounded exit |
| `fail-errored-file:run` | `main.rs:1595`, before `write_private_file` | Disk full for the errored file too (D2) | The JSON is printed to stderr and can be recovered from it |
| `lose-locks:run` | `lock.rs:283`: arm a 1 s timer that stores a `LocksLost` into `lost` and sets STOP | Locks expired or stolen mid-run | New nodes are skipped; the lock error is returned |
| `fail-migration:<version>`, `kill-migration:<version>` | `migration.rs:171-178` inside the loop; `postgres.rs:678` | Migration failure or crash (#13, D4) | The database is still at the old version and the next open migrates cleanly |

Delete, `replace-create` and `replace-destroy` need no extra sites, because they all go through
`provider_apply` and `commit`. Targeting the address with these kinds covers #9, #10 and #11.
D3 (corruption) and D1 (database restart) are applied by the harness from outside, not by hooks.

### 5.3 Deterministic, seeded, randomised crash harness

File `tests/chaos_test.rs`. Every test is `#[ignore]`, so `cargo test` stays fast and offline.
Run it with:

```
OXID_CHAOS_SEED=42 OXID_CHAOS_ITERS=200 cargo test --test chaos_test -- --ignored --nocapture
OXID_CHAOS_SEED=42 OXID_CHAOS_ONLY=137 ...      # replay one iteration
```

- **Random source**: `rand::rngs::StdRng::seed_from_u64(seed)`. `rand` 0.8 is already a
  dev-dependency, and the stream is stable under `Cargo.lock`. Every random choice (config,
  mutation, fault, target, signal) comes from this stream, and each failure prints
  `seed`, `iteration`, the `OXID_TEST_FAULT` value and the configuration so it can be replayed.
- **Generator**: 3 to 12 resources drawn from `local_file` (a real object on disk),
  `random_id`, `null_resource` and `time_sleep` (1-2 s, to widen in-flight windows). Edges go
  only from lower to higher index, so the graph has no cycles. `count` is 0 to 3, and
  `create_before_destroy` is set with probability 0.3. Each `local_file` content embeds its
  address and generation number.
- **One iteration**: apply the first generation cleanly. Then mutate the config (change
  content to force a replace, delete a block, change a count), pick
  `(kind, target, signal)` uniformly from the catalogue in §5.2 over the addresses the plan
  touches, and run `apply` (or `destroy`, with probability 0.2) with `--parallelism` drawn from
  {1, 4, 30}. Use `--parallelism 1` in replay mode to remove scheduling non-determinism. Faults
  are keyed by address, not by time; `*-during-apply` is the only timed fault.
- **Operator automaton** (a deterministic runbook, and itself a test of the documented
  recovery steps):
  1. `oxid state recover` each `errored-*.json`, then delete the file.
  2. Read the pending rows (`oxid query "SELECT address, action FROM pending_ops"`).
  3. For each pending `create` or `replace-create`: if the oracle shows an object not in state,
     delete it by hand. Then run `oxid state pending clear`.
  4. For each pending `delete` or `replace-destroy`: delete any object that remains (taking
     its old id from `planned_json`), then clear.
  5. `oxid apply --auto-approve` must succeed, and `oxid plan` must report "No changes".
- **Invariants**, checked after every faulted run and again after recovery:
  - I1, no silent orphan: every file under `out/` is in a state row, a pending `create` or
    `replace-create` row, an errored-file object, or a `replace-destroy` row's `planned_json`.
  - I2, no ghost: every `local_file` row's file exists, or a pending `delete` row covers it.
  - I3, no duplicate: an apply never starts a create at an address with a pending create (it
    exits non-zero with "Refusing to create"), and there is at most one file per address
    generation.
  - I4, no replay: the number of history rows equals the number of commits that landed (no
    duplicate `create` rows per run).
  - I5, liveness: the exit code is 130 for `int` and `term` and non-zero for other faults; no
    `running` runs and no locks remain after the next command; no provider process survives
    (for `kill-*`, record a G2 finding instead of failing until G2 is fixed).
  - I6, convergence: after the operator automaton, I1 to I5 hold and the plan is empty.
- **External faults** (D1, D3), applied between runs:
  - Truncate `oxid.db` to a random length, delete `oxid.db-wal`, or flip a random page byte.
    oxid must refuse with an error and change nothing; G5 is expected to fail until it is fixed.
  - With `OXID_DATABASE_URL` set (optional PostgreSQL job), the harness runs
    `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name ...` in the
    middle of a run, or restarts the container.
  - Disk full: a 4 MiB tmpfs on Linux, or `hdiutil attach -nomount ram://8192` on macOS, as
    `-w`.

### 5.4 Verifying offline with null, random, local and time providers

1. Warm the provider cache once while online: `oxid init` in a template directory pinning
   `hashicorp/null 3.2.4`, `hashicorp/time 0.13.1`, `hashicorp/random 3.7.2` and
   `hashicorp/local 2.5.2` (the versions the existing tests use). Store `.oxid/providers/` and
   `.terraform.lock.hcl` under `target/chaos-providers/`.
2. Each iteration copies them into a fresh `tempfile::tempdir()`. `ensure_provider` re-hashes
   cached, locked packages before any download (`src/provider/manager.rs:146-200`).
3. Prove there is no network access: run the whole campaign with
   `HTTPS_PROXY=http://127.0.0.1:9 HTTP_PROXY=http://127.0.0.1:9`, so any registry call fails
   loudly. On Linux CI, also use `unshare -n`.
4. What each provider shows. `local_file` gives a ground truth you can observe (files on disk),
   which drives I1 to I3. `null` and `random` exercise the journal and the graph cheaply.
   `time_sleep` keeps a call in flight on purpose, for the `during-apply`, `provider-kill`
   and `apply-timeout` faults.
5. Follow-up, optional (P2): a tiny in-repo tfplugin6 test provider whose
   `ApplyResourceChange` appends to an audit log before and after acting, and which can return
   429 or 500, hang or send garbage. This turns "the object may exist" into an exact oracle for
   #4 and C1. Do it only if the hooks in §5.2 turn out to be insufficient.

### 5.5 Order of work (Phase 1)

1. Add the `fault_signal` helper and the journal-level hooks (`before`, `during`, `after`,
   `lose-response`, `in-commit`, `after-commit`, `fail-journal`). Add one deterministic test per
   matrix row #1 to #12, extending `tests/safety_test.rs`'s helpers.
2. Add the provider-level hooks (`provider-kill`, `apply-timeout`, `apply-undecodable`,
   `apply-error-nostate`, `stop-hang`) and their tests. This turns G4 and G2 into failing tests
   before they are fixed.
3. Add the remaining hooks (migration, `fail-errored-file`, `lose-locks`) and the seeded harness
   (§5.3), first with `local_file` only, then add the external faults.
