# Distributed locking: audit (Phase 0)

Status: audit only, nothing implemented. Every claim below was checked against the source at
commit `2247f09` (plus the uncommitted working tree). Line numbers are for that tree.
Severity: **P0** means real infrastructure can be duplicated, orphaned or left out of state under
conditions that happen in practice. **P1** means the same harm needs an unusual but reachable
condition. **P2** is degraded behaviour or a misleading audit trail. **P3** is cosmetic.

## 1. Current lock model

### 1.1 Rows

One row per locked address in `resource_locks`
(`src/state/schema.rs:82-93`, `src/state/postgres_schema.rs:81-92`):

| column | meaning |
|---|---|
| `(resource_address, workspace_id)` | primary key: at most one holder per address |
| `lock_id` | `UNIQUE`, a fresh UUIDv4 for each acquisition (`sqlite.rs:90`, `postgres.rs:382-385`) |
| `locked_by` | holder string `<user>@<host> pid=<pid> host=<hash> id=<rand8>[ agent=..]` (`lock.rs:102-119`) |
| `locked_at`, `expires_at` | wall-clock times written by the **client** (see 1.2) |

`__workspace__` (`models.rs:240`) is a pseudo-address that conflicts with every other lock in
the workspace (`lock.rs:64-79`). A full `destroy` takes it (`main.rs:2017-2018`). `apply` and
targeted `destroy` lock only the addresses they change, plus the old address of a move
(`main.rs:1308-1321`, `main.rs:2019-2022`).

`FileLock` (`lock.rs:5-48`) is dead code with no callers. It can be deleted.

### 1.2 TTL and clock

- `RUN_LOCK_TTL_SECS = 600` (`lock.rs:96`).
- Expiry is `chrono::Utc::now() + ttl`, computed **in the oxid process**: SQLite
  `sqlite.rs:64-66`, Postgres `postgres.rs:346-347`. Postgres binds that client-side
  `DateTime` into `TIMESTAMPTZ`. It never uses the server's `now()`.
- "Expired" is also judged against the client's clock, passed in as a bound parameter:
  `sqlite.rs:70-73,384-391,460,535,644` and `postgres.rs:355-361,968-975,1038,1095,1205`.
- SQLite stores RFC 3339 text and compares it as text. That is correct only because every
  writer uses `chrono::Utc::to_rfc3339()`, so the format is identical.

### 1.3 Renewal (heartbeat)

`hold_locks` (`lock.rs:278-344`) runs the work and a heartbeat inside one `tokio::select!`:

- The heartbeat interval is `ttl * 250 ms`, which is TTL/4 = 150 s (`lock.rs:288-290`).
- `renew_locks(ids, ttl)` sets `expires_at = client_now + ttl` by `lock_id`
  (`sqlite.rs:434-454`, `postgres.rs:1017-1033`). If fewer rows match than ids were passed, it
  returns `StateError::LocksLost`.
- A `StateError` sets the global `STOP` flag, so no new DAG node starts (`dag/walker.rs:451`).
  The command then returns the error after in-flight work finishes (`lock.rs:296-300,325-327`).
- Any other error, for example the database being unreachable, is logged and retried on the
  next tick (`lock.rs:302-303`). **There is no timeout on the renew call.**
- Renewal does not check `locked_by` or `expires_at`. A lock that has expired but has not been
  reclaimed yet comes back silently. That is benign.

### 1.4 Dead-PID reclaim

`reap_dead_runs` (`main.rs:1634-1655`) runs before plan-time checks and before acquisition
(`main.rs:1266`, `main.rs:1668`, `main.rs:1692-1694`). For every holder of an unexpired lock,
and every `running` run among the last 50, it calls `holder_is_dead_here` (`lock.rs:187-214`).
A holder counts as dead only when all of these are true:

- its `host=` hash equals ours. The hash is sha256 of hostname, boot id and PID namespace on
  Linux (`lock.rs:136-182`), or of hostname and boot time on macOS.
- its pid is not ours, or it is ours but carries a different `id=`, which covers PID reuse
  inside this process.
- `kill(pid, 0)` fails with `ESRCH`.

Locks on other hosts are never reclaimed early. They wait for the TTL. `release_holder`
(`sqlite.rs:468-488`, `postgres.rs:1046-1068`) deletes all of the holder's locks and marks its
`running` runs `crashed` in one transaction.

### 1.5 All-or-nothing acquisition and ordering

`acquire_locks` → `acquire_locks_inner`:

- SQLite (`sqlite.rs:51-109`): `BEGIN IMMEDIATE`, then delete expired rows, select all the
  workspace's locks, check for a conflict in memory, insert every row, and commit.
- Postgres (`postgres.rs:333-416`): one transaction that first takes
  `pg_advisory_xact_lock(hashtext(workspace_id))`, which serializes acquirers per workspace.
  Then the same delete/select/check steps, and one `INSERT ... SELECT FROM UNNEST`.
- Addresses are sorted and de-duplicated first (`lock.rs:54-59`). Because the whole set is
  taken in one serialized transaction, the order does not matter for safety.
- The retry loop is `acquire_run_locks` (`main.rs:1659-1710`). It retries only on
  `StateError::LockHeld`. Backoff starts at 1 s and doubles up to 16 s, bounded by
  `-lock-timeout`. The default is `0s` (`main.rs:76`), which fails at once.
- Release is `release_locks` by `lock_id` (`main.rs:1723-1735`). On failure it only warns, and
  the locks then expire by TTL.

### 1.6 What actually guards a state write

A resource row write is guarded by **optimistic concurrency on `resources.version` only**
(`sqlite.rs:1382-1474`, `postgres.rs:2140-2247`). `commit_change` and `commit_batch`
(`sqlite.rs:670-693`, `postgres.rs:1228-1255`) **never consult `resource_locks`**. The lock
decides who may start. It does not decide who may commit.

Other version checks in place:

- At lock time, apply re-checks every changed row against the plan's versions
  (`main.rs:1326-1334`). Destroy does the same (`main.rs:2034-2042`).
- Read-dependencies are re-checked before each change (`engine.rs:1073-1086`). That check is
  not atomic with the change, as the `shortcut:` comment at `engine.rs:1070-1072` admits.

### 1.7 Commands that write state without locks

| command | write | lock? | check |
|---|---|---|---|
| `oxid sync` (`main.rs:1842-1900`) | `sync_tfstate`: overwrites rows (`version + 1`), **deletes rows missing from the tfstate** | **none** | **none** |
| `oxid import tfstate`, `oxid init` (`main.rs:2488`, `main.rs:903`) | `import_tfstate`: insert, `ON CONFLICT DO NOTHING`; a row that fails is only a warning, yet the import is recorded (STATE_CONSISTENCY gap 4) | none | insert-only |
| `oxid import <addr> <id>` (`main.rs:2590-2601`) | `commit_change` with `JournalClear::Address` | none | insert-only, but **clears every run's journal rows for the address** |
| outputs after apply (`main.rs:1410`, `1295`) | `retain_outputs` and `set_output` | none (written after `release_run_locks`) | none |
| `save_upgraded_states` (`engine.rs:4175-4232`) | checked upsert | none (`is_locked` check, then write: TOCTOU) | version |
| `oxid workspace delete [-force]` (`main.rs:2731`) | `DELETE workspaces`, which cascades to locks, journal and rows | none | without `-force`, it refuses only if there are rows or **left-behind** journal rows (`main.rs:2708-2714`). A live run's journal is hidden by `list_pending_ops`, so a new workspace whose first creates are in flight is deleted |
| `state unlock <addr>` / `--run` (`main.rs:2222-2248`) | deletes **live** locks | n/a | none |

## 2. Failure analysis

Each scenario lists the current behaviour, a severity, the proposed fix, and the automated test
that would prove the fix. The tests reuse the subprocess harness in `tests/safety_test.rs`
(`oxid_cmd` and `CARGO_BIN_EXE_oxid`, `tests/safety_test.rs:9-34`) and the `OXID_TEST_FAULT`
hooks (debug builds only). Postgres variants use `OXID_TEST_PG_URL` and the per-test schema
helper (`tests/state_backend_test.rs:1255-1330`). That helper is private to `mod pg`, so new
test files must copy it. Subprocess tests must also pass `OXID_DATABASE_URL` and
`OXID_DATABASE_SCHEMA` to the child, because `oxid_cmd` removes the URL
(`tests/safety_test.rs:15`). New test-only hooks are marked **(new hook)**.

### 2.1 Lease expiry while a slow worker still runs: no fencing. **P1**

**Current behaviour.** Run A holds lock L on address `x` and is inside a long provider call:
a database, a cluster, a laptop that went to sleep. If A cannot renew for more than 600 s, or if
an operator runs `oxid state unlock x` or `--run`, run B reclaims `x`. B's expired-row DELETE is
at `sqlite.rs:70-73` and `postgres.rs:355-361`. B gets a new `lock_id`. `is_locked` also
deletes expired rows (`sqlite.rs:386-391`, `postgres.rs:968-975`), without the advisory lock.
It is reached from `save_upgraded_states` (`engine.rs:4197-4201`), so a plain `plan` or `apply`
with no changes can reclaim a lock too.

The second trigger is likely. The `LockHeld` error message itself tells the user to run
`oxid state unlock <address>` "if it crashed" (`main.rs:1703-1704`). Nothing tells them whether
the holder is in fact alive on another host.

A's in-flight work is not stopped. `STOP` only prevents new nodes (`walker.rs:451`), and A only
learns of the loss at its next heartbeat, which can be up to 150 s later. When A's provider call
returns, A commits through `StateWriter`. That commit checks only `version`, never lock
ownership. **A non-holder can commit.** What happens next depends on the action:

- **A is creating or replacing `x`.** A's journal row (`create` or `replace-create`) was
  committed before the call (`journal.rs:472-489`). Once A's lock is gone, B's
  `check_pending` under its own lock (`main.rs:1325`) treats that row as left behind
  (`list_pending_ops`, `postgres.rs:1199-1215`). B then **refuses** to create or replace `x`
  (`main.rs:1475-1500`). So the journal prevents a duplicate create. That fails safe.
- **A is updating `x` in place.** Updates are not journaled (`engine.rs:1355-1356`). B has
  passed its version re-check (`main.rs:1326`), so both runs mutate the same real object at
  the same time. Whichever run commits first wins in state. The other run fails
  `StaleResource` and writes an errored file. The real object may hold the loser's values while
  state holds the winner's, until the next refresh.
- **A is deleting `x`, and B updates or deletes it.** The provider calls race. One commit
  fails `StaleResource`. State may keep a row for an object that is gone until the next
  refresh.
- Inside one node, a replace runs destroy and then create (`engine.rs:1306-1343`). Both calls
  happen even after `STOP` is set, because `STOP` is checked only at node start.

Every outcome is either detected (an errored file) or fixed by the next refresh. No object is
silently duplicated or orphaned. The property the lock promises, that only the holder mutates
`x`, does not hold, and this is the root that 2.2, 2.3 and 2.4 feed into. Hence P1.

There is no fencing token. `lock_id` would be a natural one, but it is never checked at commit.

**Proposed fix.**

1. **Fence every state write of a run in the same transaction as that write.** `ChangeCommit`,
   `BatchWrite` and journal inserts carry the `lock_id` covering the address: the address's own
   lock, or `__workspace__`. Before writing, check that this **one** row still exists:
   - Postgres:
     `SELECT 1 FROM resource_locks WHERE lock_id = $id AND locked_by = $holder FOR KEY SHARE`.
     `FOR KEY SHARE` conflicts with the `FOR UPDATE` lock a DELETE takes, so a concurrent
     reclaim waits until commit. Under READ COMMITTED, a fence that waits behind a committed
     DELETE sees no row. Renewal updates a non-key column, which takes `FOR NO KEY UPDATE`,
     so it is not blocked. Lock one row per change, in address order, and not `ANY($ids)` with
     an aggregate: Postgres rejects `FOR KEY SHARE` with `count(*)`, and locking many rows can
     deadlock against the multi-row reclaim DELETE.
   - SQLite: the same `SELECT` inside the existing `BEGIN IMMEDIATE`, which already excludes
     all other writers.

   Put the fence in `write_change`, in the Postgres set-based path `write_batch_by_set` →
   `write_row` (`postgres.rs:2288,2327`), and in `insert_pending_op`. Fencing journal inserts
   stops a create or delete from being **sent** after its lock is lost, whatever the cause, even
   after `oxid state unlock`.

   Do **not** add `expires_at > now()` to the fence. The reclaim deletes the row, so the row
   being present is the token. The extra predicate would make the check depend on clocks, and
   would fail commits whose lease has expired but has not been reclaimed, which renewal
   deliberately revives today.

   A miss fails with `StateError::LocksLost` and writes nothing. The writer then sets `STOP` and
   saves the object to the errored file, which is the existing path in `journal.rs:401-408`.
   Because `lock_id` is a fresh UUID per acquisition and reclaim deletes the old row, row
   presence works as a fencing token. A monotonic `BIGINT` token is only needed if tokens must
   be handed to providers. They cannot take one, so it is not proposed.
2. **Self-fence on the holder's side.** Record the monotonic `Instant` of the last successful
   renew. Before **sending** any provider apply, refuse if `elapsed > ttl/2`. That check goes in
   two places:
   - `provider_apply` (`journal.rs:465-489`, after the journal write), which covers create,
     delete and replace;
   - the in-place update path, which calls the provider directly and bypasses
     `provider_apply` (`engine.rs:1355-1356`).

   Put it in one helper that both call. Wrap `renew_locks` in `tokio::time::timeout(ttl/4)` (see 2.3).
   Take the `Instant` **before** sending the renew request, not when it succeeds. Updates are
   not journaled, so for them this is the only guard against expiry, and it holds only with the
   DB clock (fix in 2.2). It does nothing against `oxid state unlock` on a live run, which only
   the journal fence (1) catches for creates and deletes. To cover in-place updates there too,
   journal them as well (STATE_CONSISTENCY I6).
3. Check `stop_requested()` between the destroy and create halves of a replace
   (`engine.rs:1306-1343`).

Fencing cannot undo a provider call that is already in flight. That limit is inherent. With
(2) and the DB clock, a call can start only while the lease has at least TTL/2 left. Against an
operator's unlock, only journaled operations are fenced before they are sent.

**Tests.**

1. Commit fence, at backend level, in `tests/state_backend_test.rs` (`check_commit_fence`,
   with `sqlite_*` and `pg_*` wrappers). Use two backend instances on the same database: two
   `SqliteBackend::open` on one file (separate connections, as two processes would have), or
   two Postgres pools.
   - A: `acquire_locks(["x"])` and `commit_change(create x)`, which succeeds.
   - Run `force_unlock("x")`. B: `acquire_locks(["x"])`.
   - A: `commit_change(update x, expected = v, lock_ids = A's)` must fail with `LocksLost`, and
     the row must still be at version `v`.
   - B: the same commit with B's ids succeeds.
   - On Postgres, also race A's commit against B's reclaim DELETE in two tasks, 50 rounds.
     Never may both a reclaim and A's commit succeed.
   - Without the fix, A's commit succeeds. That is the regression signal.
2. Self-fence, as a subprocess test in `tests/lock_fencing_test.rs`. Hooks:
   **(new hook)** `OXID_TEST_LOCK_TTL_SECS=4`, and **(new hook)** `OXID_TEST_FAULT=stall-renew:*`
   (the heartbeat stops renewing). `test_fault` only matches `kind:target`
   (`executor/mod.rs:15-21`), so every new hook needs a target. Also **(new hook)**
   `pause-before-send:<addr>`, which sleeps 3 s just before the provider call. It must sit in
   the shared fence helper, so it fires for updates (`engine.rs:1356`) as well as for
   `provider_apply`.
   - Run `apply` that updates the `time_offset` attributes, or replaces `null_resource.a` by
     changing `triggers`.
   - Assert that the process exits non-zero with the self-fence error, and that the provider
     was not called: no history row for this run, and the old object id is unchanged in state.

### 2.2 Clock skew: client clock sets and judges expiry. **P1** (Postgres), **P3** (SQLite)

**Current behaviour.** See 1.2. Host A writes `expires_at = A_now + 600`. Host B treats the
lock as expired once `B_now > A_now + 600`. A renews every 150 s, so a skew greater than about
450 s lets B reclaim a **live** lock. That then becomes 2.1. A host whose clock is more than
600 s behind writes locks that every correctly timed host already sees as expired. The same
skew corrupts `lock_holders`, `locked_by_others` and `list_pending_ops`. The last of these
decides whether another run's journal rows count as "left behind" (`postgres.rs:1199-1215`), so
a skewed host can report, or refuse on, a live run's journal rows. On SQLite every process
shares one host clock. Only a wall-clock step (NTP slew, VM resume) matters there, and only for
the expiry of the local run's own lease.

**Proposed fix.** Use the database clock for both writing and comparing. On Postgres use
`clock_timestamp()`, not `now()`. `now()` is the transaction start time, so a wait on the
advisory lock makes it stale. Set `expires_at = clock_timestamp() + make_interval(secs => $ttl)`
and compare with `expires_at < clock_timestamp()` everywhere, including `is_locked`. Bind no
client timestamps for lock logic. On SQLite keep the client clock (there is one host) but
compute through one helper. Optionally store `ttl_secs` in the row so a reader can show the
remaining time. `locked_at` should use `now()` too.

**Test** (`tests/lock_clock_test.rs`, Postgres): **(new hook)** `OXID_TEST_CLOCK_OFFSET_SECS`
offsets `chrono::Utc::now()` in the lock code paths. Process A runs `apply` with offset `-900`
and pauses (2.1 hook). Process B runs with offset `0` and `-lock-timeout=0s`. Assert that B is
refused with `LockHeld`. Before the fix B wins, because A's lock already looks expired. The
mirrored case (A at `+900`) refuses B both before and after the fix, so it is not a regression
signal and is not proposed.

### 2.3 Database connection loss mid-run. **P1**

**Current behaviour.**

- **Writes.** A failed state write marks the run failed and sets `STOP`, and the object goes to
  the errored file (`journal.rs:325-330,401-408`). A batch whose COMMIT fails is tagged
  `CommitUnknown` and not replayed (`sqlite.rs:691`, `postgres.rs:1253`, `journal.rs:249-255`).
  The fallback per-write `commit_change` does **not** tag its COMMIT as unknown
  (`sqlite.rs:674`, `postgres.rs:1231`). It is reported as a definite failure, and
  `state recover` then dedups by comparing attributes (`main.rs:2355-2358`). That is acceptable
  (P2).
- **Heartbeat.** The renew call has no timeout (`lock.rs:294`). The Postgres pool is built with
  `max_connections(10)` only (`postgres.rs:95-97`). sqlx's defaults give a 30 s
  `acquire_timeout`, but there is no `statement_timeout`, no TCP keepalive and no
  `tcp_user_timeout`. On a half-open TCP connection, such as a NAT timeout or a failover with no
  RST, the renew `await` can hang until the kernel gives up retransmitting (about 15 min on
  Linux). During that time `hold_locks` neither renews nor sets `STOP`. The lease expires on the
  server and another host may reclaim it, which leads to 2.1.
- **Journal.** If the connection drops after the journal row commits and before the provider is
  called, the row stays and blocks the next run with "may already exist". That fails safe.

**Proposed fix.** Wrap renewals in `timeout(ttl/4)` and add self-fencing (2.1 item 2). Set
`statement_timeout` (for example 60 s) and TCP keepalives on the oxid pool connections through
`PgConnectOptions::options`. Tag the COMMIT in `commit_change` with `CommitUnknown` so that
both commit paths behave the same.

**Test** (`tests/pg_partition_test.rs`, Postgres): an in-test TCP proxy (a tokio
`TcpListener` forwarding to the real server, with a "blackhole" switch that stops forwarding
without closing sockets). Point `OXID_DATABASE_URL` at the proxy. Run `apply` with
`OXID_TEST_LOCK_TTL_SECS=8` and a pause hook. Blackhole for 12 s, then restore. Assert that the
process exits with "state locks were lost" (via the self-fence) within about TTL/2 + TTL/4,
and that a second process can acquire the lock after the TTL. To check that no provider call
was **sent** after the blackhole started, **(new hook)** `log-provider-calls:*` appends each
apply's address and a timestamp to a file. Journal rows cannot show this: journal writes fail
during the blackhole anyway, and updates write none. Without the fix the process hangs past the TTL.

### 2.4 Network partition (oxid ↔ database, oxid still ↔ cloud). **P1** via 2.1

**Current behaviour.** This combines 2.3 and 2.1. While partitioned, in-flight provider calls
complete against the cloud. Commits fail, so `STOP` is set and objects go to the errored file.
That is safe if nobody else touches the addresses. If the partition lasts longer than the TTL
and another host reclaims the lock, run B re-plans. A's objects are in A's errored file and
journal: the journal row was written before the partition, so B's `check_pending` refuses to
create at those addresses (`main.rs:1458-1501`). That case is safe. The unsafe case is
an in-place update or a delete (not blocked by `check_pending`) that is in flight when the
partition starts and that commits after it heals, while B has started meanwhile. That is
exactly 2.1.

**Fix and test.** As 2.1 and 2.3. The partition test in 2.3 additionally starts a second
process after the TTL and asserts that only one of them commits a row for the address.

### 2.5 Deadlock between runs with overlapping sets. **None at lock level; P2 at row level**

**Current behaviour.** Acquisition takes all locks in one serialized transaction and never holds
and waits (1.5). Two runs cannot deadlock on `resource_locks`. The loser gets `LockHeld` and
retries with backoff. `pg_concurrent_lock_race` (`tests/state_backend_test.rs:2006`)
covers overlapping sets.

Row level, Postgres only: every checked write updates its `resources` row and then the shared
`workspaces` row (serial bump, `postgres.rs:2160-2161,2190-2191`). A batch writing A then B,
racing a single write of B, would lock in opposite orders and deadlock. PG detects it with
40P01 after `deadlock_timeout`, the batch fails before COMMIT, and it falls back to per-write
saves (`journal.rs:256-275`). Overlapping writers exist only through unlocked paths (1.7), or
when a lock is lost.

**Proposed fix.** None needed for the lock protocol. The row-level case goes away once 2.1 and
2.6 put every writer under locks. Optionally bump the serial before touching any resource row
in `commit_batch`, so the lock order is always workspace first, then resources.

**Test.** The lock-level property is covered by `pg_concurrent_lock_race`. The row-level
deadlock cannot be reached through locked runs, because their lock sets are disjoint and so are
their rows, and a 40P01 is hidden by the per-write fallback (`journal.rs:256-275`). After the
"bump serial first" change, add a backend-level test: two tasks call `commit_batch` on
overlapping rows in opposite orders, 100 rounds. Assert that neither returns SQLSTATE 40P01.

### 2.6 Unlocked writers racing a locked run. **P1**

**Current behaviour** (see 1.7).

- `oxid sync` takes no lock and checks no version. By design it mirrors the tfstate: it
  overwrites rows and **deletes every row whose address is not in the tfstate**
  (`sqlite.rs:1224-1240`, `postgres.rs:1943-1951`), so it removes rows that oxid created even
  when nothing else is running. Running it alongside an apply adds more:
  - an apply's commits interleave with the sync. Some of them fail `StaleResource` and the
    run writes an errored file. Those are detected.
  - **silently**, the sweep (`sqlite.rs:1225-1240`, `postgres.rs:1936-1951`) reads the row
    list after the apply committed and deletes the row of an object the apply has just
    created. Its journal row was cleared in that same commit, so the object is left untracked
    with no journal row, no errored file and no warning.
  - **silently**, the `ON CONFLICT DO UPDATE` (`sqlite.rs:1153-1161`) overwrites a row the
    apply has just created with the tfstate's object for that address, which orphans the real
    object.
  - on Postgres the whole sync is autocommit row by row, so a concurrent reader sees half the
    old state and half the new;
  - a crash leaves the sync half-applied.

  Separately, and worse, a row that fails to write is only logged (`sqlite.rs:1193-1195`,
  `postgres.rs:1911-1919`). The sync still reports success, so the next apply plans a
  **duplicate create** for that object.
- `oxid import <addr> <id>` uses `JournalClear::Address` (`main.rs:2598`). That deletes the
  journal row of a live run that is creating `addr`. If that run then dies, the object it
  created is untracked and has no journal entry.
- `workspace delete`, **even without `-force`**, can delete the workspace of a live run whose
  first creates are still in flight. No row exists yet, and `list_pending_ops` hides the live
  run's journal (`main.rs:2708-2714`). The cascade removes its locks and journal, so the
  objects it creates exist with no journal row, and its commits fail because the workspace's
  rows are gone.

**Proposed fix.** Make `sync` take the `__workspace__` lock through `acquire_run_locks` and
`hold_run_locks`, and run in one transaction. Removals should use `delete_resource_checked`
against the versions read under the lock. Make `import <addr>` lock `addr`, and
`import tfstate`, `init` import and `workspace delete` (with or without `-force`) lock
`__workspace__`. Store
outputs while still holding the apply's locks, and add `__outputs__` (a new pseudo-address that
every output-writing command takes) so two applies do not race `retain_outputs`.

**Test** (`tests/unlocked_writers_test.rs`, subprocess): process A runs `apply` that updates
`null_resource.a` with **(new hook)** `pause-before-commit:null_resource.a`. Start
`oxid sync --state-file s.tfstate`. Assert that `sync` fails with `LockHeld` within
`-lock-timeout`, then release A and assert that A succeeds with no errored file. Atomicity:
**(new hook)** `fail-sync-row:<addr>` fails one row. Assert that `sync` exits non-zero and that
no row and no serial changed. A second case does the same with
`oxid import null_resource.new <id>` and asserts that A's `pending_ops` row survives until A
commits.

### 2.7 Lock contention behaviour. **P3**

**Current behaviour.** By default (`-lock-timeout=0s`) contention fails at once and names the
holder and `acquired_at` (`main.rs:1702-1705`). With a timeout set, the backoff runs 1, 2, 4, 8
and then 16 s. There is no queue and no fairness: a run that wants `__workspace__`, such as a
full destroy, can starve behind a steady stream of targeted applies, and a large lock set
starves behind small ones. Postgres acquirers in one workspace are serialized by the advisory
lock, which is held only for the short acquisition transaction. All committed writes in a
workspace also serialize on the `workspaces.serial` row (one hot row). Throughput is bounded by
commit latency, which group commit (`journal.rs:216-276`) mitigates.

**Proposed fix.** None for MVP. If starvation shows up, add a `lock_waiters` intent row that
blocks newer conflicting acquisitions, the way writer-preferring rwlocks do.

**Test.** The existing `lock_timeout_waits_for_the_holder_and_input_false_never_prompts`
(`tests/safety_test.rs:427`) covers wait and give-up. Add a starvation test only if a fix is
made.

### 2.8 SQLite multi-process behaviour. **P2**

**Current behaviour.**

- `PRAGMA journal_mode=WAL` is set on open (`sqlite.rs:31`). `open_memory` does not set it.
- No `busy_timeout` is set explicitly. rusqlite 0.32 sets a **5000 ms** default
  (`rusqlite-0.32.1/src/inner_connection.rs:119`).
- `synchronous` is left at the default (FULL), which is durable.
- Every write uses `BEGIN IMMEDIATE`, so the busy handler applies before any snapshot is taken.
  That avoids the WAL `SQLITE_BUSY_SNAPSHOT` upgrade failure.
- Within one process, every call goes through one `std::sync::Mutex<Connection>`
  (`sqlite.rs:17`). That mutex is held across blocking SQLite calls inside `async fn`s, so a
  writer that waits up to 5 s blocks a tokio worker thread, and the heartbeat contends with the
  writer task for the same mutex.
- After 5 s, `SQLITE_BUSY` comes back as a plain `rusqlite::Error`:
  - In `acquire_run_locks` it is **not** treated as `LockHeld`, so the command fails at once
    with "database is locked" instead of retrying (`main.rs:1684-1691`).
  - In `commit_batch` it triggers the per-write fallback, and further `BUSY` errors fail the
    run with an errored file. That is safe but noisy.
  - In `renew_locks` it is treated as transient and retried.
- `initialize()` runs on every command and takes `BEGIN IMMEDIATE` (`migration.rs:155-156`).
  Even `plan` and `query` briefly need the write lock.
- WAL does not work on network filesystems. Nothing detects that case.

**Proposed fix.** Set `busy_timeout` explicitly, for example 30 s, and document it. Map
`SQLITE_BUSY` in `acquire_locks_inner` to a retryable `StateError` (or retry inside
`acquire_run_locks`). Make `migrate_sqlite` skip the write transaction when `MAX(version) =
LATEST_VERSION`, using a deferred read first. Move SQLite calls to `spawn_blocking`, or use
`tokio::sync::Mutex`, so they do not block runtime workers.

**Test** (`tests/sqlite_multiprocess_test.rs`): spawn 8 `oxid apply -target null_resource.n[i]`
processes on one `.oxid/oxid.db` with `-parallelism=10`, plus a background process holding
`BEGIN IMMEDIATE` for 3 s in a loop (a small test binary or a `rusqlite` thread in the test).
Assert that every apply succeeds, that no output contains "database is locked", and that the
final `SELECT COUNT(*) FROM resources` is 8.

## 3. Summary of fixes, in priority order

| # | gap | sev | fix |
|---|---|---|---|
| 1 | commits not fenced by lock ownership; a non-holder can commit and race the provider (2.1, 2.4). Duplicate creates are prevented by the journal | P1 | lock-row check (`FOR KEY SHARE` / `IMMEDIATE`) in the commit transaction, plus self-fence before provider calls |
| 2 | `sync`: unlocked, not atomic, swallows row errors and so can lead to duplicate creates (2.6) | P1 | `__workspace__` lock, one transaction, checked deletes |
| 3 | heartbeat can hang with no timeout, no PG keepalive (2.3) | P1 | `timeout(ttl/4)`, `statement_timeout`, keepalives |
| 4 | client clock sets and judges expiry (2.2) | P1 | DB `now()` on Postgres |
| 5 | `import <addr>` clears live journals; `workspace delete` (even without `-force`) can delete a live run's workspace (2.6) | P1 | lock first; clear only rows whose run holds no live lock |
| 6 | outputs written after lock release (1.7) | P2 | write under locks plus an `__outputs__` lock |
| 7 | SQLite `BUSY` not retried; mutex blocks the runtime (2.8) | P2 | explicit `busy_timeout`, retry, `spawn_blocking` |
| 8 | row-level lock order resource → workspace (2.5) | P2 | bump serial first |
