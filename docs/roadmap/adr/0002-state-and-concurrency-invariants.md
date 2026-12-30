# ADR 0002: State and concurrency invariants

Status: proposed (0.11.4). Date: 2026-12-28.

## Context

Locks and state live in the same database. Every state write requires an unexpired lock held by
the writer; leases renew every 150 s with a 600 s TTL; each resource row carries a `version`
compared at commit; plans are refused when a row they change, or a file a provider function read,
moved (`engine.rs` stale checks). Rows a plan only reads are not checked today (#64). Separate
monotonic fencing tokens are a common recommendation for distributed locks whose lock service is
apart from the data store.

## Decision

1. No separate fencing tokens. The lock check and the write commit in one transaction on one
   database (SQLite: `check_fence` inside `BEGIN IMMEDIATE`; PostgreSQL: `oxid__fence` holds the
   lock row `FOR KEY SHARE`, using the server clock), so a stale holder cannot commit.
2. Fence on the lock's unique `lock_id`, not on `locked_by`: `locked_by` is one string per process
   (`process_holder`), which would merge runs if one process ever ran several (a 0.12.0
   controller). The `lock_id` is already a per-lock random id on both backends.
3. Lock reclaim must stay a `DELETE` on PostgreSQL (`FOR KEY SHARE` does not block an `UPDATE` of
   `locked_by`); a test pins this.
4. Read sets (#64): rows a plan reads (data dependencies, targeted destroys) are checked against
   their versions when the apply starts, and then held by a shared read lock until it ends (no
   second check per commit). Shared locks change the `resource_locks` key: a breaking change, in
   0.12.0 (point 10).
5. Record intent before every provider call (the journal) and the outcome in the same transaction
   as the state change. An outcome that cannot be recorded leaves the journal row; the resource is
   quarantined until a person reconciles it. Quarantine builds on today's journal rows
   (`pending_operations`, `refuse_in_flight` already block in-flight addresses); `oxid state
   pending inspect` and `reconcile` read it back through the provider and the person confirms.
6. Never unlock automatically except a dead process on the same host after a missed renewal (as
   today). Never replay a create whose outcome is unknown.
7. State that a cloud call may complete after a lock is lost; the database cannot cancel it. The
   journal and quarantine make that visible instead.
8. **Forward-compatible schema (0.11.4).** 0.11.3 refuses any unknown schema version, so 0.11.4
   adds no numbered migration and prepares the next ones:
   - Each future migration writes one row into the existing, unused `schema_version` table (both
     backends already create it) in the same transaction: its version, the minimum version that
     may read, and the minimum version that may write.
   - `ensure_known` in 0.11.4 accepts an unknown version only when every unknown version's row
     allows this binary to read; it opens read-only unless every row also allows it to write.
     A database with no such row (or a breaking migration) is refused as today.
   - Query views null any column the binary does not know, and a binary never remakes views on a
     database newer than itself (today `views_stale` would remake them with its own redaction).
   - Read-only commands on PostgreSQL run no DDL; a `pg_dump` upgrade runbook is published (#52).
   - Only 0.11.5 and later benefit: 0.11.3 still refuses any unknown version, as it always did.
9. **PostgreSQL write functions version 4 (0.11.4).** The migration-record guard, the record
   reads and the side tables under enforced writes are server-side, and 0.11.3 calls the same
   functions (they install when the bundled version is newer). Version 4 adds new functions in a
   separate file and keeps every version 3 function's name, signature and behaviour, except the
   record guard, which fires only on records 0.11.3 never creates and only for writes whose lock
   was taken after the record moved. Version 3 write functions note callers that do not identify
   as 0.11.4 or later (an older binary), which `oxid migration cutover` and `handback` refuse on.
   The released 0.11.3 binary is driven through CLI scenarios on a version 4 database in the
   upgrade job. 0.11.3's `setup-roles` refuses a version 4 schema, so roles are set up with 0.11.4.
   Fencing on `lock_id` (point 2) is deferred to 0.12.0: no 0.11.4 command runs two runs in one
   process, and 0.12.0 changes the lock table anyway.
10. **Shared read locks are a breaking change** (the `resource_locks` key changes, so a 0.11.x
    runner's exclusive lock could sit beside a new shared lock). They ship in 0.12.0, a minor
    release, with write functions version 5.

## Alternatives

- Fencing token per lock, checked by every write: adds a column and a check that duplicates the
  in-transaction holder check, and gives nothing extra when lock and data share a database.
  Revisit only if state and locks are ever split.

## Consequences

Read locks add contention for plans that read many shared resources; measured before the
release that ships them.
