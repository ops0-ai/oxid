# Backlog: 0.11.4 to 0.12.0

One row per issue-sized slice. Status: `todo`, `doing`, `done`, `partial`, `deferred`. When a status
changes, the Evidence column names the commit, the tests and the QA run. Estimates are working days
for one engineer with review, assuming the current code layout ([baseline](baseline.md)); they are
ranges, not promises.

Rollback for every slice: it lands as its own PR; a revert of that PR restores the previous
behaviour unless the row says otherwise (schema rows say how a database is handled).

## 0.11.4: Migration and trust

Design doc: `docs/design/0010-0-11-4.md` (written before code; four review passes).

No numbered schema migration in 0.11.4 (ADR 0002 point 8): 0.11.3 runners refuse unknown schema
versions. Slices that need storage say where it goes (side tables created `IF NOT EXISTS` with a
foreign key to the workspace, run provenance, or a file next to the state); anything that needs a new column
is in 0.11.5, after M8.1 makes additive migrations readable by the previous patch release. M2.1
(identity, now I0) and M5.3 (read locks, now G0) moved out of 0.11.4. New protections apply once
every runner on a database is 0.11.4; a 0.11.3 runner sees the same data but not the new refusals.

| ID | Slice | Depends | Acceptance criteria | Risk | Est. | Status | Evidence |
|---|---|---|---|---|---|---|---|
| M8.1a | Forward-compatibility marker (ADR 0002 point 8): one row per future migration in the existing `schema_version` table (version, minimum reader, minimum writer); `ensure_known` accepts unknown versions only when allowed, read-only unless writing is allowed (#52) | none | A crafted additive schema 14 row opens on 0.11.4 read-write or read-only as its row says; a breaking one and a row-less one are refused; 0.11.3 behaviour unchanged | High | 2-4 | todo | |
| M8.1b | Query views null columns the binary does not know; never remake views on a newer database | M8.1a | A crafted extra sensitive column reads as null through `oxid query` on both backends; views not rebuilt by an older binary | Medium | 1-2 | todo | |
| M8.1c | Read-only commands on PostgreSQL run no DDL; `pg_dump` upgrade runbook (#52) | M8.1a | A read-only role runs plan, query and drift on an upgraded database; runbook tested in CI | Medium | 1-2 | todo | |
| M8.1d | PostgreSQL write functions version 4: new functions in their own file, version 3 functions kept, record guard, older-client sightings set per transaction (ADR 0002 point 9) | M8.1a | The released 0.11.3 binary passes the 16 CLI scenarios of design 0010 section 18.1 on a version 4 database, before and after `setup-roles`; behind PgBouncer in transaction mode no false older-client sighting | High | 2-3 | todo | |
| M0.1 | Regression fixtures for every fixed incident in the 0.10 to 0.11.3 changelogs that has no test yet | none | A list maps each changelog fix to a test name; every missing one is added and passes on SQLite and PostgreSQL | Low | 2-4 | todo | |
| M0.2 | OpenTofu 1.12.x as a second reference in the corpus harness (1.11.5 stays the baseline) | none | `corpus.sh` takes a reference version; a 1.12 baseline CSV committed; differences from the 1.11.5 baseline listed by configuration | Low | 1-2 | todo | |
| M1.1 | `oxid migration assess` static pass: preflight findings, backend and workspace resolution, providers (source, version, lock), modules (source, revision), encryption block, per workspace; versioned JSON report and text summary; no provider started, no backend write | M0.1 | Report validates against its schema; blocked / degraded / ready per workspace with reasons; a stub backend logs zero writes; secret canary absent from report and logs | Medium | 4-6 | todo | |
| M1.2 | Assess dynamic pass (opt-in): credential readiness by one read-only call per backend (never printing values); HCP Terraform dependencies it can read (variables by name, variable sets, run triggers, agents, execution mode), GET only | M1.1 | HCP mock sees only GET; variable values (returned by the API for non-sensitive ones) never kept, logged or printed; each dependency listed as "not migrated, move by hand" | Medium | 3-5 | todo | |
| M1.3 | Sanitized diagnostic bundle (`--bundle`) | M1.1 | Bundle holds report, versions, redacted logs; canary tests find no secret, token or state value | Low | 1-2 | todo | |
| M2.2 | Fidelity report on import and sync: counts plus semantic equality per address (physical id, outputs, sensitive marks, deposed, tainted, private bytes, schema versions; not dependencies, which oxid rebuilds from configuration), computed inside the import transaction; a report only, never failing an import or sync, blocking only with `-strict-fidelity` | M0.1 | Equal on the round-trip corpus and real state files from Terraform 1.5-1.12 and OpenTofu 1.6-1.12; a crafted state with each unsupported element is reported by name, and blocked under `-strict-fidelity` | Medium | 3-5 | todo | |
| M3.1 | Verify runner: reference binary (path or pinned version) and oxid in a temporary directory on a copy of the state, local backend override and `-lock=false` for the reference, state key passed when encrypted | M1.1, M2.2 | Request logs on every stub show zero source reads by the reference and zero writes by either; encrypted state verified | High | 3-4 | todo | |
| M3.2 | Plan normalizer with per-reference profiles (1.11.5, 1.12.x) and golden tests (ADR 0003) | M0.2 | Golden files for each normalization rule; a seeded difference of each kind (action, attribute, replace reason, unknown path, sensitive path, output, schema version) survives normalization | Medium | 2-4 | todo | |
| M3.3 | `oxid migration verify` report: per address and path, redacted, accepted-differences list, inconclusive rerun | M3.1, M3.2 | Identical plans report equal; each seeded difference reported at its path; changing live read gives inconclusive, never equal; secret canary absent from the report | Medium | 2-3 | todo | |
| M3.4 | Accepted parity fixtures: imported-state workspaces (s3 and gcs shapes, modules, count/for_each, deposed) verified with refresh against both references | M3.3 | Fixtures in CI on stubs; zero unexplained destructive differences | Medium | 2-4 | todo | |
| M3.5 | Shadow mode: verify repeatable in CI with a health summary (last N runs) | M3.3 | A CI fixture runs verify three times against a changing source and reports each | Low | 1-2 | todo | |
| M4.1 | Migration record (ADR 0001): `migration_records` side table as source of truth, events also in `plan`-operation runs; states and allowed edges; the more restrictive of record and derived class wins; a newer state-writing run invalidates the record; bare `-take-over` refused when a record exists | M8.1d, M1.1 | Every disallowed edge refused; a 0.11.3 run on the database never changes the derived class through a migration run (upgrade job); pruning runs keeps the record | High | 3-5 | todo | |
| M4.6 | `oxid migration status`, `reconfirm` and `retire`: source watch result, `source_written` handling, ending the watch after the old backend is decommissioned, history of events | M4.2a, M4.2b | A Terraform write after cutover moves the record to `source_written` and refuses writes; `reconfirm` with a no-op verify returns it to `oxid_owned` | Medium | 2-3 | todo | |
| M4.2a | Source version capture and watch for s3, gcs, azurerm (ETag, version id, generation) | M4.1 | A Terraform write after cutover refuses the next oxid run and names the new version, on stubs and live s3 and gcs | Medium | 2-4 | todo | |
| M4.2b | Source version capture and watch for http, pg, remote/cloud (serial, lineage, HCP state version id) | M4.1 | Same as M4.2a on the http stub, PostgreSQL and the HCP mock | Medium | 2-4 | todo | |
| M4.3 | `oxid migration cutover`: freeze attestation, verify at the `final_sync` serial, fingerprint match, no-op plan with refresh, no 0.11.3 runner in the last 7 days; wraps take-over | M3.3, M4.2a, M4.2b | Refused without each precondition, naming it; passes the guide flow on local, s3, gcs, azurerm (stub), pg, http, HCP mock; agent mode refuses | High | 3-5 | todo | |
| M4.4 | `oxid migration handback`: `hand_back_pending` refuses writes; export current state; person pushes; `sync` verifies and mirrors; record `source_owned` | M4.3 | A snapshot is never offered; an oxid apply during `hand_back_pending` is refused; interrupted export tested | High | 3-4 | todo | |
| M4.5 | Bulk migration: many workspaces, bounded concurrency, canary first, stop on failure | M4.3 | Ten-workspace fixture; a failure stops the rest and reports which moved | Medium | 2-4 | todo | |
| M5.1 | `oxid state pending inspect`: journal rows, locks, calls in flight, known and unknown per address | M0.1 | Each crash point of `crash_points_test` yields a readable inspection | Medium | 2-3 | todo | |
| M5.2 | Quarantine on journal rows: writes to an ambiguous address refused until `oxid state pending reconcile` reads it back and a person confirms | M5.1 | Fault injection at every provider-call boundary ends in known state or quarantine; no automatic force-unlock | High | 3-5 | todo | |
| M5.4a | Shallow clones (#59): warn by default in 0.11.4 naming the fix, refuse under `OXID_STALE_GUARD=strict`; default flips to refuse in 0.12.0 (owner decision) | M0.1 | Depth-1 stale update warns (recorded in the run); refused under `strict`; release notes announce the flip | Medium | 1-2 | todo | |
| M5.5 | SQLite `integrity_check` after an unclean shutdown; backup and restore tests (SQLite `VACUUM INTO`, PostgreSQL `pg_dump`) | M0.1 | Corrupted fixture refused with a restore hint; restore round trip passes in CI | Low | 2-3 | todo | |
| M5.6 | Test that PostgreSQL lock reclaim stays a `DELETE`, and that 0.11.3 fences correctly on version 4 functions (fencing on `lock_id` deferred to G0, 0.12.0) | M8.1d | Reclaim test passes; upgrade-job scenario passes | Low | 1 | todo | |
| M6.1 | Capability matrix (tested / partial / rejected / untested), generated from test names, against 1.11.5 and 1.12.x | M0.2 | `docs/compatibility.md` table generated; each "tested" cell names its test | Low | 2-3 | todo | |
| M6.2a | `apply -refresh=false` reads data sources as OpenTofu does (#199) | M0.1 | Parity test passes | Medium | 1-2 | todo | |
| M6.2b | JSON UI messages for ephemeral resources (#38) | M0.1 | Parity test passes | Low | 1-2 | todo | |
| M6.2c | Encryption blocks merged from override files (#37) | M0.1 | Parity test passes | Medium | 1-2 | todo | |
| M6.3 | Classified provider failures (provider, address, stage, retryable, run id) in text and JSON | M0.1 | Errors from each stage carry the class; JSON schema versioned | Low | 2-3 | todo | |
| M6.4 | Silent-unsupported audit: every construct the parser accepts but does not implement is refused by name or listed by `validate` | M0.1 | A test enumerates the block types, meta-arguments and lifecycle arguments the HCL parser recognizes (`src/hcl/`) plus the OpenTofu 1.11.5 language reference's list, and fails on any that is neither implemented (a named test) nor refused | Medium | 2-3 | todo | |
| M7.1a | Refuse a plaintext downgrade of a workspace that had encryption (#101); effective once every runner is 0.11.4 | M0.1 | Failing-then-passing test on both backends | High | 1-2 | todo | |
| M7.1b | Authenticate data-key row succession (#102); rows written by 0.11.3 stay accepted | M0.1 | Failing-then-passing test on both backends; key rows written by the 0.11.3 binary accepted (upgrade job) | High | 2-3 | todo | |
| M7.1c | Key-provider and recovery edge cases (#168, code shipped in 0.11.2: tests and closing the issue) | M0.1 | One test per listed case | Low | 1 | todo | |
| M7.2 | Plan format `oxid-plan-v2` with keyed commitments (ADR 0005): per-variable digests and the values inside `config_sha256`; key from HKDF of the data key (id recorded) or an owner-only file; never a SQLite table | M7.1b | The plan file holds no unkeyed digest of any variable value; a dictionary test finds no match; `oxid query` on SQLite cannot read the key; a plan saved during an unfinished rekey still checks; 0.11.4 refuses a v1 plan and 0.11.3 a v2 plan as an unsupported format | Medium | 3-4 | todo | |
| M8.2 | Release gates: required re-approval after a push on `main` (#72, the owner applies the setting); any remaining skip of a missing tool fails under CI (#77, mostly done) | none | Settings change documented and applied by the owner; CI fails on a skipped tool | Low | 1 | todo | |
| M8.3 | gcs first-init stall (#201): reproduce with timestamps, bound the blocking step | none | Reproduced or ruled out with evidence; any unbounded wait gets a deadline and a clear error | Medium | 1-3 | todo | |
| M9.1 | Bench: memory, database writes, lock wait, error rate; 10,000-resource modeled fixture; import timing | M0.1 | Results file with hardware and versions; every run uses the default refresh, locking and verification settings | Low | 2-4 | todo | |
| M9.2 | Per-release evidence report (#39): tested versions, fixtures, backends, clouds, corpus and parity results, known unsupported list | M3.4, M6.1, M9.1 | Generated for 0.11.4 and linked from the release notes | Low | 1-2 | todo | |
| R4 | 0.11.4 release: candidate, live QA (every guide command on local, s3, gcs, pg, http, HCP mock; cutover and handback with a concurrent source write, a changed source version and an interrupted export; object versions of the live buckets checked unchanged during assess and verify), owner permission, tag | all P0 | Gate in the roadmap met; QA report attached to the permission request | - | - | todo | |

## 0.11.5: Infrastructure intelligence

These are epics; design doc `docs/design/0011-0-11-5.md` splits them into issue-sized slices before code.

| ID | Item | Depends | Acceptance (summary) | Status |
|---|---|---|---|---|
| I0 | Protocol 5.10/6.10: list resources, config generation; resource identity stored, sent and round-tripped (#137, additive schema readable by 0.11.4) | 0.11.4 | Proto updated; capability negotiated per provider; older providers keep working; identity survives import, apply and export | todo |
| I1b | Guards keep working after old runs are deleted (#127; additive column) | I0 | Guard tests pass after `runs` pruning on both backends | todo |
| I1 | Desired, managed, observed views; confirmed and inferred edges; provider-scoped physical identity; data sources in state (#32) (additive schema) | I0 | Duplicate strong-identity owner warned; graph queries through read-only SQL views | todo |
| I2 | `oxid inventory` on enrolled scopes: provider list first, cloud inventory API for gaps (AWS first); coverage per type; partial-scan status | I1 | Never writes; incomplete scan never marks deletion; published coverage | todo |
| I3 | Drift history and classification; attribution only from evidence | I1 | Out-of-band change shows versioned, redacted evidence | todo |
| I4 | Adoption preview, generate, verify | I0, I2, I5 | Generated HCL plus import blocks plan a verified no-op on supported fixtures; owned resources refused | todo |
| I5 | Risk-ordered review rules over plans | I1 | Seeded destructive and protected changes always first; full plan kept | todo |
| I6 | Scoped change preview (read-only) | I5 | Refuses when the closure widens | todo |
| I7 | Selective planning | I1 | Equal to a full plan on the oracle corpus or not used | deferred |
| R5 | 0.11.5 release with live QA and owner permission | all P0 | Gate met | todo |

## 0.12.0: Governed delivery

These are epics; design doc `docs/design/0012-0-12-0.md` splits them into issue-sized slices before code.

| ID | Item | Depends | Acceptance (summary) | Status |
|---|---|---|---|---|
| G0 | Shared read locks for read dependencies and targeted destroys (#64; breaking `resource_locks` key change, write functions version 5; ADR 0002 point 10); fence on `lock_id` (ADR 0002 point 2) | 0.11.5 | Two plans reading the same resource proceed; a write waits or is refused naming the reader; contention measured | todo |
| G1 | Cedar in the engine; managed mode denies on error or missing facts; policy test and explain (#35) | 0.11.5 | Allow and deny tests including errors, unknowns, tenant boundaries, revocation mid-run | todo |
| G2 | Identity chain, plan format v3 with signed approvals | G1, M7.2 | Approval bound to digest, target, actor, expiry; replay refused | todo |
| G4 | Isolated runner | G2 | Malicious-repository fixtures contained; no host credentials reachable | todo |
| G3 | API, queue, controller (single node) | G4 | Crash and retry tests; no duplicate effect or quarantine | todo |
| G5 | Web UI on the API | G3 | End-to-end flow install to verify; accessible | todo |
| G6 | `observe` and `manual` modes; PR plan and apply (#36); `auto_safe` behind its own tests | G3 | No prune or self-heal by default | todo |
| G7 | MCP, read-first, current stable spec (#29) | G3 | Tested with two clients; mutating tools only queue approval-required runs | todo |
| G8 | Policy packs, external facts, server telemetry, audit chain | G1 | Fail closed on missing mandatory facts | todo |
| R6 | 0.12.0 release (alpha or beta labels) with QA and owner permission | all P0 | Gate met | todo |

## Out of scope until evidence justifies it

Cross-cloud inventory beyond published coverage, arbitrary module reconstruction, property-level
provider patches, destructive auto-prune or self-heal, distributed high availability, atomic
transactions across states or clouds, AI-generated policy enforcement, application CD for
Kubernetes, a hosted service requirement, a new language, rewriting providers, one-click rollback.
