# ADR 0001: Migration ownership and cutover

Status: proposed (0.11.4). Date: 2026-12-28.

## Context

0.11.3 derives a workspace's class (never, mirror, copy, owned) from the operation of its newest
state-writing run (`ownership()`). A take-over reads the backend once just before
(`refuse_backend_changed`, lineage and serial); an export is written at the backend's serial plus
one, so `tofu state push` refuses a stale export; a handback is the person's push followed by a
`sync` that checks content and serial and makes the workspace a mirror again. Nothing records that
a migration is in progress, what was checked, or who said Terraform's writers were stopped.

oxid never writes to the source backend. A check of the backend's version just before cutover
only narrows the window: a Terraform write a second later is not prevented.

## Decision

1. **The more restrictive of the record and the derived class wins.** A workspace with an active
   migration record refuses a bare `apply -take-over` (it names `oxid migration cutover`); a
   record in `hand_back_pending` or `source_written` refuses every write the way a mirror does;
   a derived class of mirror refuses writes whatever the record says. In the states before
   `oxid_owned` and in `hand_back_pending`, a state-writing run newer than the record's last event
   invalidates the record (it must be reconfirmed); in `oxid_owned`, applies are the normal case
   and do not. Workspaces
   without a record behave exactly as in 0.11.3.
2. **Every runner on 0.11.4 first.** A 0.11.3 runner on the same database reads only the derived
   class: it does not honour `hand_back_pending`, the take-over refusal or the source watch. So
   `oxid migration freeze`, `cutover` and `handback` refuse while the workspace's run history shows
   an older runner within a window (7 days, longer for workspaces that run less often, at most 180),
   or the PostgreSQL write functions noted an older client, naming the date the refusal ends. On PostgreSQL with enforced writes the refusals
   also live in the write functions (version 4, ADR 0002). The functions run for every PostgreSQL
   login, so the guard holds on every PostgreSQL database with version 4 functions (not only with
   enforced writes); only a login writing tables directly, without `setup-roles`, bypasses it.
3. **No numbered schema migration in 0.11.4.** The source of truth is an unnumbered side table
   (`migration_records`, created `IF NOT EXISTS` by 0.11.4, `ON DELETE RESTRICT` on the workspace so
   a 0.11.3 `workspace delete` cannot remove an active record (0.11.4 deletes inactive records
   itself first), hardened by 0.11.4's `setup-roles`), so pruning old runs cannot remove a record. Each event is
   also written to a run for history, with the event in its provenance. Those runs record the
   operation `plan`, which 0.11.3 already skips when it derives the class
   (`NON_WRITING_OPERATIONS`), so a migration run never makes 0.11.3 treat a mirror as owned.
4. **States and edges.** `assessed -> snapshotted -> shadow_verified -> source_frozen ->
   final_sync -> cutover_verified -> oxid_owned`; `shadow_verified -> shadow_verified`
   (re-verify); `source_frozen -> shadow_verified` (a verify after the freeze failed); any state
   before `oxid_owned -> aborted`; `oxid_owned -> source_written` (the watch saw a Terraform
   write); `source_written -> oxid_owned` (`oxid migration reconfirm`: the person confirms, a fresh
   verify plans no-op against the new source state, and the fingerprint is updated) or
   `source_written -> hand_back_pending`; `oxid_owned -> hand_back_pending -> source_owned`;
   `hand_back_pending -> oxid_owned` (handback cancelled before the push); `final_sync ->
   final_sync` and `cutover_verified -> final_sync` (a rerun of `cutover` after a failed step);
   `final_sync -> oxid_owned` and `cutover_verified -> oxid_owned` (a rerun or `abort` that finds
   this migration's take-over already committed, matched by the run id and holder stored in the
   record before the take-over); `oxid_owned -> source_owned` and `source_written -> source_owned`
   (a 0.11.3-style rollback `oxid sync` after a hand-pushed `state export`); `source_written ->
   oxid_owned` also by `oxid migration reconfirm -adopt-source` (the newer source state is synced in
   under the lock, both engines verify it, and the take-over is recorded again);
   `oxid_owned -> retired`, and `source_written -> retired` once the source is gone or
   unreadable (`oxid migration retire`: a person attests the old backend is decommissioned or
   archived, which ends the watch; owner decision, 2026-12-28). After `aborted`,
   `source_owned` or `retired` a new migration may start with a new id.
5. **Freeze is watched, not written (owner decision, 2026-12-28).** Cutover requires a freeze
   attestation (person, time, what was paused). The fingerprint records the backend's own version
   where it has one (S3 ETag and version id, GCS generation, Azure ETag, HCP state version id;
   lineage and serial everywhere). After cutover, every 0.11.4 write, plan and drift on that
   workspace and `oxid migration status` re-read the source (read-only commands such as `state
   list`, `query`, `output` and `show` stay offline); an unreadable source warns until retired; a change moves the record to `source_written`, which
   refuses writes and names the new version. This detects a stray Terraform write; it does not
   prevent one, and the docs say so.
6. **Cutover needs a fresh verify** (ADR 0003) at the `final_sync` serial, a fingerprint match and
   a no-op plan with refresh.
7. **Handback.** `handback` moves the record to `hand_back_pending` (no lock held across the
   person's push; locks lease for 600 s), exports **current** state and prints the push command.
   The person pushes. `oxid sync` verifies content and serial, as 0.11.3 does, makes the workspace
   a mirror, and the record becomes `source_owned`. A stored snapshot is never offered.
8. oxid never pushes to or locks the source backend.

## Alternatives

- Hold the source backend's lock as a tombstone after cutover: prevents writes, but is a write to
  the source. Rejected by the owner for 0.11.4.
- A stored class column: changes how every workspace is read; rejected.

## Consequences

The 0.11.3 flow keeps working without a record. Watching costs one backend read per oxid run on a
migrated workspace (a metadata read with a 10 s deadline where the backend has one). An `assessed`
record blocks nothing; protections start at `snapshotted`. A team that keeps a 0.11.3 runner cannot
use `oxid migration cutover` until it upgrades.
