# State consistency: invariants, enforcement, gaps (Phase 0 audit)

Status: audit only. Verified against source at `2247f09` plus the working tree. Line numbers
refer to that tree. Severity uses the same scale as `DISTRIBUTED_LOCKING.md`.

Notation: `ws` is a workspace, `a` an address, `row(ws,a)` the `resources` row, and `v(ws,a)`
its `version`. `serial(ws)` and `lineage(ws)` are columns of `workspaces`. `J(ws,a)` is the set
of `pending_ops` rows for `(ws,a)`. `H(ws,a)` is the `resource_history` rows.

## 1. Invariants

### I1. Unique address

At most one row exists per `(ws, a)`.

**Enforced.** `UNIQUE(workspace_id, address)` (`schema.rs:55`, `postgres_schema.rs:54`).

### I2. Versions strictly increase per address, across delete, recreate and move

For any two successive committed incarnations or updates of `row(ws,a)`, `v_new > v_old`.
This is what keeps the compare-and-swap free of ABA: a stale `expected_version` can never match
a different object.

**Mechanism.** Updates write `version + 1`. Inserts and moves write `serial(ws) + 1`. Every
checked write bumps `serial` in the same transaction:

| write | SQLite | Postgres |
|---|---|---|
| insert | `sqlite.rs:1394` | `postgres.rs:2157` |
| update | `sqlite.rs:1421` | `postgres.rs:2187` |
| move | `sqlite.rs:603-607` | `postgres.rs:1150-1152` |
| serial bump | `sqlite.rs:1448,1472,626` | the CTEs at `postgres.rs:2160,2190,2229`, and `:1180` |

The supporting lemma is that `serial(ws) ≥ v` for every committed row once the writing
transaction commits. A delete bumps the serial (`sqlite.rs:1472`, `postgres.rs:2229`), so a
recreated row gets `serial + 1`, which is greater than any earlier version.

**Holds** on SQLite, including `import_tfstate` and `sync_tfstate`. Both write all rows and bump
the serial once inside one `IMMEDIATE` transaction (`sqlite.rs:1067-1068`, `:1213-1214`).

**Gap (P3), Postgres only.** `sync_tfstate` commits each row on its own and bumps the serial
only once, at the end (`postgres.rs:1953`). If successive syncs crash before that final bump,
the lemma breaks. For example: sync 1 updates `a` to `s+1`, crash; sync 2 updates `a` to
`s+2`, crash. Then a delete bumps the serial to `s+1`, and a recreate writes `s+2`, so the
version repeats. Fix: one transaction (DISTRIBUTED_LOCKING 2.6).

**Not enforced in the schema.** There is no trigger or `CHECK`. A plain `UPDATE` through a
hand-written query could break it. (`oxid query` is read-only: `sqlite.rs:959-973`, and the
Postgres read-only transaction and role.)

### I3. The workspace serial never decreases, and it increases on every committed state change

**Enforced for the never-decreases part.** Every writer uses `serial = serial + 1`
(`sqlite.rs:1374-1379`, `postgres.rs:2115-2121`, plus the CTEs). Nothing assigns the serial
directly, except the `0` written at create (`sqlite.rs:128-130`, `postgres.rs:701-703`).

**Gap (P2).** Some state changes do not bump the serial:

- `delete_workspace` does not need to.
- `record_resource_history` (`sqlite.rs:908-925`) does not bump it. History is not state, so
  that is fine.
- `set_dependencies` (`sqlite.rs:303-320`, `postgres.rs:880-901`) is not transactional and does
  not bump the serial. It has no callers in `src/`, so it is dead code.
- Journal writes do not bump it. That is arguably correct.
- PG `retain_outputs` bumps only when rows were deleted (`postgres.rs:1328-1334`). That is
  correct.
- (P3) Migrations 3, 4 and 6 rewrite resource rows (`migration.rs:31-60,116-119`) without
  bumping `version` or `serial`. This is acceptable, because a migration runs before any
  version is read, but it is an exception to I3.

### I4. Lineage is immutable

`lineage(ws)` is set once and never changes.

**Enforced by having no writers.** It is set at create (`sqlite.rs:130`, `postgres.rs:709`) and
backfilled by migration 2 when NULL (`migration.rs:19-24`, `postgres_schema.rs:165-166`). No
`UPDATE` of `lineage` exists elsewhere.

**Gap (P3).** The column is nullable and reads use `COALESCE(lineage, '')`
(`sqlite.rs:138,150`). Nothing outside `oxid` stops a NULL.

### I5. Every committed change to a resource row has exactly one history row, in the same transaction

**Enforced** for every write that goes through `commit_change` or `commit_batch` →
`write_change` (`sqlite.rs:1477-1515`, `postgres.rs:2250-2285`; the set-based batch path at
`postgres.rs:2327-2412`). That covers the provider-driven create, update, delete, replace and
forget in apply and destroy, plus `import <addr>` and `state recover`.

**Violated (P2)**, contrary to `docs/state-and-safety.md`, which says "Every change adds a
history row":

| path | what happens |
|---|---|
| no-op apply that saves an upgraded schema or new marks (`engine.rs:1229-1247`) | `upsert_resource_checked`: version bumped, no history row |
| `save_upgraded_states` (`engine.rs:4218`) | version bumped, no history row |
| `oxid state rm` (`main.rs:2164`) | unchecked `delete_resource`: **no history, no version check** |
| `oxid state mv` (`main.rs:2204-2213`) | `move_resource` moves the old history; no `move` row is added |
| apply-time implied move (`engine.rs:907-922`) | the `move` history row is a **separate** write after the move transaction, so a crash in between leaves the move unrecorded |
| `import_tfstate` (`sqlite.rs:1071-1076`, PG per row) and `sync_tfstate` (`sqlite.rs:1217-1240`, `postgres.rs:1900-1951`) | history is written **outside** the row transaction, errors are discarded with `let _ =` |

**Gap (P2).** `resource_history` has no `version` column. "One history row per version" cannot
be checked, and history is ordered by `captured_at`, which is the client's wall clock
(`sqlite.rs:1496`, `postgres.rs:2262`). With several hosts on Postgres, the order shown can be
wrong. In the SQLite schema the column defaults to `datetime('now')` (`schema.rs:132`), which is
a different text format from the RFC 3339 that writers supply. A row that used the default
would sort wrongly. Today every writer supplies the value.

**Fix.** Add `resource_history.version BIGINT` (migration 8), written in `write_change` from
the `RETURNING version`. Route `state rm`, `state mv`, upgrade saves and implied moves through
`commit_change`, using `RowWrite::Delete(v)` or a new `RowWrite::Move`. Order history by
`(captured_at, version)`.

### I6. Intent journal: written before the provider call, cleared in the same transaction as the outcome

For a create, delete, replace-create or replace-destroy `P` at `(ws, a)` in run `r`:

- (a) a `pending_ops` row for `P` has **committed** before `P` is sent;
- (b) it is removed in the **same transaction** that writes the row and history for `P`'s
  outcome, or by `forget` when the provider answered and there is nothing to record.

**Enforced:**

- (a): `provider_apply` awaits the journal commit before it awaits the provider future
  (`journal.rs:472-489`). `apply_resource` is an `async fn` (`provider/manager.rs:379`), so it is
  lazy and nothing is sent before the await.
- (b): `JournalClear::Op(id)` is executed inside `write_change` (`sqlite.rs:1499-1510`,
  `postgres.rs:2265-2280`). A create_before_destroy's old object is re-journaled
  (`replace-destroy`) in the same transaction (`journal.rs:366,378`; `sqlite.rs:1511-1513`).

**Gaps:**

- **(P2) In-place updates are not journaled** (`engine.rs:1355-1356`). A crash after the
  provider applies an update but before the commit leaves stale attributes. The next refresh
  reconciles them, and the object is still tracked. This is documented as "every create and
  delete", so it is consistent with the docs, but it is not "every provider operation".
- **(P1)** `import <addr>` clears **all** journal rows for the address, including a live run's
  (`main.rs:2598`). See DISTRIBUTED_LOCKING 2.6.
- **(P2)** `forget` failures are only logged (`journal.rs:455-457`). A stale journal row then
  blocks the next create at that address. That fails safe.

### I7. A changed row's version equals the version its plan was made from, under the lock

Apply re-checks under the locks (`main.rs:1326-1334`), and destroy does too
(`main.rs:2034-2042`). Each row write is a compare-and-swap against that version: `UPDATE ...
WHERE version = $expected RETURNING version` (`sqlite.rs:1420-1423`, `postgres.rs:2186-2189`),
`INSERT ... ON CONFLICT DO NOTHING RETURNING` for a create (`sqlite.rs:1395-1396`,
`postgres.rs:2158-2159`), and `DELETE ... WHERE version = $expected` (`sqlite.rs:1460`,
`postgres.rs:2227`).

**Enforced** for every checked path. Under Postgres READ COMMITTED, a concurrent `UPDATE` waits
for the row lock and re-evaluates `version = $v`, so exactly one of N racers wins
(`pg_concurrent_checked_writes`, `tests/state_backend_test.rs:2090`).

**Gap (P1):** the commit is **not** conditioned on still holding the lock. The journal stops duplicate creates. Updates and deletes can race. See
DISTRIBUTED_LOCKING 2.1.

### I8. Unchanged dependencies an applied change reads are not being changed by another run

**Partially enforced.** `refuse_changing_reads` and a version re-check run before each change
(`engine.rs:1073-1086`, `engine.rs:3456-3480`). This is not atomic with the provider call: a
lock taken after the check is missed, as the `shortcut:` at `engine.rs:1070-1072` says.
Severity P2. To close it, lock read-dependencies in shared mode.

### I9. Run records end in a terminal state

`runs.status` ends as one of `succeeded`, `failed`, `cancelled` or `crashed` (`models.rs:303-311`).

**Partially enforced:**

- by `complete_run` on the normal paths and on state-write failure
  (`main.rs:1355-1357,1383-1385,2062-2079`). An early `?` return skips it, for example at
  `main.rs:1353,2060`. If `complete_run` itself fails at `:1385`, the run is left `running` too, and so does a second Ctrl-C (`lock.rs:332-333`). Those runs
  stay `running`;
- by `release_holder` for dead holders and for `state unlock --run` (`sqlite.rs:475-485`,
  `postgres.rs:1055-1065`).

**Gaps (P3):**

- Such a run, or one on another host that died, stays `running` forever unless a later
  command on the same host reaps it, because `reap_dead_runs` only reaps holders on this host (`main.rs:1644-1647`). Its locks expire, but its row status does
  not change.
- `reap_dead_runs` only scans the latest 50 runs (`main.rs:1636`).

### I10. Schema version monotonic, forward-only, and never newer than the binary

**Enforced:**

- Migrations only add (`migration.rs:1-5`).
- Applied versions are recorded in `schema_migrations`.
- All pending migrations apply in **one** transaction: `BEGIN IMMEDIATE` on SQLite
  (`migration.rs:155-185`); on Postgres a single transaction with
  `pg_advisory_xact_lock(7364913829101)`, and Postgres DDL is transactional
  (`postgres.rs:650-692`).
- A database newer than `LATEST_VERSION = 7` is refused with `SchemaTooNew`
  (`migration.rs:101,142-151`, called from `migration.rs:168` and `postgres.rs:667`). This is
  tested in `sqlite_refuses_newer_schema` (`tests/state_backend_test.rs:1216`).
- Pre-release Postgres schemas with TEXT columns are refused, not dropped
  (`postgres.rs:622-640`).

**Gaps:**

- **(P2)** There is no downgrade path and no backup step before migrating. That is acceptable
  for forward-only, but it should be documented: take a backup before upgrading.
- **(P2)** A migration runs while older binaries may still be mid-run. Those binaries passed
  `ensure_not_newer` at startup. Additive columns are harmless to them. Migration 4 rewrites
  addresses in `resources`, `resource_history` and `resource_locks` (`migration.rs:40-60`),
  under a lock that an old run would not recheck. Gate migrations that rewrite data on "no
  unexpired locks in any workspace".
- **(P3)** The `SCHEMA_VERSION = 1` (`schema.rs:9`) and `PG_SCHEMA_VERSION = 2`
  (`postgres_schema.rs:8`) constants and the `schema_version` tables are unused. The constants
  contradict `LATEST_VERSION`. Delete them.
- **(P3)** On Postgres the migration advisory key is database-wide, not per schema. A long
  migration in one schema blocks `initialize` in every other schema in the same database.
- **(P2)** SQLite takes a write transaction on every command start, even when nothing is
  pending (DISTRIBUTED_LOCKING 2.8).

### I11. Each locked address has at most one live holder

**Enforced** by the primary key and by serialized acquisition (DISTRIBUTED_LOCKING 1.5).
**Not enforced** at commit time. See DISTRIBUTED_LOCKING 2.1.

## 2. Transaction boundaries per command

"Txn" is one database transaction. "Auto" means autocommit for each statement.

| command / step | SQLite | Postgres | locks held |
|---|---|---|---|
| every command: `initialize` | 1 txn `IMMEDIATE` (`migration.rs:155`) | 1 txn and advisory lock (`postgres.rs:650-692`); `CREATE EXTENSION` auto, outside it | none |
| `apply`: lock acquisition | 1 txn (`sqlite.rs:69`) | 1 txn and per-workspace advisory lock (`postgres.rs:349-414`) | n/a |
| `apply`: implied move | 1 txn (`sqlite.rs:593-627`), then history **auto** (`engine.rs:918-922`) | same (`postgres.rs:1140-1181`) | changed addresses |
| `apply`: journal row and outcomes | group commit: up to 256 writes per txn (`journal.rs:150,216-276`); on failure, 1 txn per write | same; set-based when the journal order allows it (`postgres.rs:2301-2322`) | changed addresses |
| `apply`: no-op upgrade save (`engine.rs:1241`) | 1 txn, **no history** | 1 statement | changed addresses |
| `apply`: `start_run`, `complete_run` | auto | auto | changed addresses |
| `apply`: `save_upgraded_states` (`main.rs:1360`, `1285`) | 1 txn per row | 1 statement per row | inside the hold on the change path; **none** on the no-change path |
| `apply`: outputs (`main.rs:1410`) | `retain_outputs` txn, then 1 txn per output | `retain_outputs` 1 statement, `set_output` 1 txn each | **none** (after release) |
| `destroy` | as apply; `forget` writes are batched (`engine.rs:1744-1750`) | same | `__workspace__` or the targets |
| `state rm` | 1 txn, unchecked, no history (`sqlite.rs:228-240`) | 1 statement | address (read happens **before** the lock, `main.rs:2153`) |
| `state mv` | 1 txn (`move_resource`) | 1 txn | source and destination |
| `state recover` | 1 txn per object (`commit_change`) | same | the file's addresses |
| `state pending clear` | auto | auto | address |
| `state unlock` | auto / `release_holder` 1 txn | same | n/a |
| `import <addr> <id>` | 1 txn (`commit_change`) | 1 txn | **none** |
| `import tfstate`, `init` import | rows and outputs in 1 txn; history auto, errors ignored (`sqlite.rs:989-1076`) | **auto per row**, errors in warnings (`postgres.rs:1690-1785`) | **none** |
| `sync` | upserts and outputs in 1 txn; history and **deletes** auto, errors ignored (`sqlite.rs:1101-1240`) | **all auto**, errors ignored (`postgres.rs:1790-1955`) | **none** |
| `workspace delete [-force]` | auto, cascades | auto, cascades | **none** |

## 3. Gaps, ranked

| # | gap | invariant | sev | fix |
|---|---|---|---|---|
| 1 | commit is not fenced by lock ownership | I7, I11 | P1 | DISTRIBUTED_LOCKING 2.1 |
| 2 | `sync`: unlocked; when run with an apply it can **silently** delete or overwrite rows that apply just created, leaving the objects untracked; not atomic; row errors are swallowed, so it reports success with rows missing and the next apply creates duplicates | I2, I5, I6, I7 | P1 | `__workspace__` lock; 1 txn; checked deletes; history in the txn |
| 3 | `import <addr>` clears a live run's journal; `workspace delete` (even without `-force`) can cascade-delete a live run's locks and journal | I6 | P1 | lock the address (`import`) or `__workspace__` (`workspace delete`); clear only journal rows of dead runs |
| 4 | `import tfstate` / `init` import, on both backends: a row that fails becomes a warning (`sqlite.rs:1047-1050`, `postgres.rs:1761-1764`) and the import still returns Ok. `record_import` (`main.rs:1002-1014`, called at `:904`, `:2489`) then records a run, which turns off the empty-workspace guard against duplicate creates. On Postgres it is also not atomic, so a crash leaves a partial import | I5 | P1 | 1 txn |
| 4a | heartbeat renew can hang (no timeout, no Postgres keepalive) and the lease lapses without `STOP` (DISTRIBUTED_LOCKING 2.3) | I11 | P1 | timeout and self-fence |
| 4b | lock expiry set and judged by the client clock (DISTRIBUTED_LOCKING 2.2) | I11 | P1 | DB `clock_timestamp()` |
| 5 | `state rm`, `state mv`, upgrade saves and implied moves write no history, or write it outside the txn | I5 | P2 | route through `commit_change`; add `history.version` |
| 6 | outputs written after lock release, unlocked; `retain_outputs` races | — | P2 | write under the locks; `__outputs__` lock |
| 7 | in-place update not journaled | I6 | P2 | journal `update` too (no `check_pending` block, report only) |
| 8 | read-dependency check is not atomic | I8 | P2 | shared read locks |
| 9 | data-rewriting migrations are not gated on live runs | I10 | P2 | refuse if unexpired locks exist |
| 10 | `commit_change` COMMIT failure not tagged `CommitUnknown` | I6 | P2 | tag it (`sqlite.rs:674`, `postgres.rs:1231`) |
| 11 | PG sync crash window can repeat a version | I2 | P3 | gap 2's fix |
| 12 | dead code: `FileLock`, `set_dependencies`, `upsert_resource` (unchecked; no `src/` callers), `SCHEMA_VERSION` constants | — | P3 | delete |

## 4. Tests that would pin the invariants

All of these are new unless marked otherwise. Backend-level tests go in
`tests/state_backend_test.rs` as a `check_*` function plus `sqlite_*` and `pg_*` wrappers, the
existing pattern. Subprocess tests go in `tests/safety_test.rs` style files.

1. **I2 property test.** Over random sequences of insert, update, delete, move, `sync_tfstate`
   and `import_tfstate` on 3 addresses, record every `RETURNING version` per address and assert
   that the sequence is strictly increasing. `import_tfstate` and `sync_tfstate` return counts,
   not versions, so read them with `get_resource_versions` after each step. On Postgres add a
   fault hook, `fail-sync-before-bump:*` **(new)**, that aborts `sync_tfstate` after the row writes. It should
   fail today and pass after gap 2 is fixed.
2. **I5 audit test.** After a scripted run of apply (create, update, replace), `state mv`,
   `state rm`, a no-op apply with an upgraded schema, and destroy, assert that `COUNT(history)`
   equals the number of version-changing writes for each address. After the fix, assert that
   `history.version` is exactly the set of row versions ever committed.
3. **I6 crash test.** This exists: `kill_9_after_create_is_journaled_and_its_locks_reclaimed`
   (`tests/safety_test.rs:320`). Add an update crash with a new hook,
   `kill-after-update:<addr>`, placed at `engine.rs:1356`. The existing `kill-after-apply`
   lives in `provider_apply` (`journal.rs:491`), which updates never reach. Assert that the
   next plan reconciles the object. Add `import`-during-create (DISTRIBUTED_LOCKING 2.6).
4. **I7 and I11.** See the fencing test in DISTRIBUTED_LOCKING 2.1.
5. **I10.** This exists for "refuses newer" (`tests/state_backend_test.rs:1216`). Add a
   Postgres twin (`pg_refuses_newer_schema`). Add a concurrency test: two processes call
   `initialize` on a fresh database at the same time, and both succeed with exactly one row
   per version in `schema_migrations`.
6. **`sync` atomicity.** Inject `OXID_TEST_FAULT=fail-sync-row:<addr>` **(new)** in the middle
   of a sync. Assert that no row changed and the serial did not change.
