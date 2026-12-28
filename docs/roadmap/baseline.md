# Baseline: v0.11.3

Recorded 2026-12-28 at `ec5d644` (tag `v0.11.3`, `Cargo.toml` 0.11.3). Each row separates what was
read in the source (**observed**) from what is assumed. Line numbers are at that commit and drift;
symbols are the stable reference.

## Numbers

| What | Value | How |
|---|---|---|
| Tests | 1,798 passed, 0 failed, 104 test binaries | `cargo test -- --test-threads=4` on macOS arm64, 2026-12-28 (observed) |
| Test files | 101 `tests/*.rs`; 1,283 `#[test]` and 247 `#[tokio::test]` under `tests/`, 42 `#[test]` in `src/` | grep (observed); the rest are macro-generated SQLite and PostgreSQL pairs (assumed) |
| Schema | 13 migrations on both backends (`SQLITE_MIGRATIONS`, `PG_MIGRATIONS`, `LATEST_VERSION = 13`); PostgreSQL write functions version 3 | `src/state/migration.rs`, `src/state/postgres_schema.rs` |
| Provider protocol | tfplugin5.9 and tfplugin6.9 | `proto/` |
| OpenTofu reference | 1.11.5 (out of upstream support since 2026-08-01, per upstream) | `oxid version`, `tests/e2e/corpus.sh`; plan: add 1.12.x in 0.11.4 (M0.2) |
| Parity corpus | 261 configurations planned offline against OpenTofu 1.11.5: 189 same plan, 12 differ, 1 refused by oxid, 59 fail in both | `tests/e2e/corpus-baseline.csv` |
| CI | check, fmt, clippy, test (PostgreSQL 16, corpus self-test, module compatibility, Atlantis replay), PostgreSQL 14 and 17, macOS, Linux arm64, Windows, GitHub Action, upgrade from released versions, release versions, build, security audit; weekly corpus, flaky loop, fuzz | `.github/workflows/` |
| Commands | init, plan, show, apply, destroy, refresh, taint, untaint, sync, state (list, show, rm, mv, unlock, recover, export/pull, encryption, pending, setup-query-role, setup-roles, grant-writer, revoke-writer, writers, replace-provider, migrate), import, query, workspace, graph, providers, drift, output, validate, version, blast-radius, history, watch | `src/main.rs` (`Commands`) |

## Invariants

| # | Invariant | Status | Observed today | Gap and where it closes |
|---|---|---|---|---|
| 1 | No provider mutation from read paths | partial | `validate` runs no provider (`executor/preflight.rs`); `init -backend=false` opens no database; `drift` and `plan` call read and plan RPCs only; mirrors refuse writes (`refuse_mirror`) | Plans still run data sources, ephemeral opens and provider functions; no process isolation or read-only credential mode. M1 documents it per workspace; G4 isolates the control plane (0.12.0). The local CLI stays unisolated: it runs what the configuration names, as documented |
| 2 | Nothing dropped silently | partial | Unsupported settings and constructs refused by name (`docs/compatibility.md`); dropped identity warned (`warn_dropped_identity`) | Identity not stored (#137, M2); data sources not in state (#32, deferred to 0.11.5 with I1) |
| 3 | One writer per physical resource | partial | Shared-object refusal at import (`refuse_shared_objects`); one lineage per workspace; cross-root guard (`refuse_other_root`, `src/root_identity.rs`) | Not per resource, not scoped to account and region, import-time only. I1 (0.11.5) |
| 4 | Read and write sets validated | partial | Per-row `version` compare-and-set (migration 2, `plan_stale`); writes need an unexpired lock held by the writer (`state/backend.rs`, `NotLocked`); leases renewed every 150 s, TTL 600 s (`state/lock.rs`); stale-config guard (`stale_guard`) | Rows a plan only reads are not checked (#64, 0.11.5); shallow clones not refused by default (#59, M5). ADR 0002 |
| 5 | Intent before mutation | partial | `pending_ops` journal written before each provider call and cleared with the outcome (`executor/journal.rs`); ambiguous commits not replayed | In-flight journal rows already block creates and operations on that address (`pending_operations`, `refuse_in_flight`); no readback or reconcile, resolution is manual. M5 |
| 6 | Plans bound to what was reviewed | partial | `SavedPlan` binds version, workspace, configuration digest (root, modules, `modules.json` and the raw variable values), lock file digest, targets, per-variable digests, revision, per-row versions, cloud identities, self-asserted `made_by` (`config_digest`, format `oxid-plan-v1`) | No policy, graph or read-set binding, no principal or expiry; both digests unkeyed. M7.2, ADR 0005 |
| 7 | Lifecycle protections; deny in managed mode | partial | Lifecycle rules implemented (table below); agent mode refuses person-only flags (`agent::mode::refuse_in_agent_mode`) | No managed policy mode. G1 (0.12.0) |
| 8 | Redaction and encryption | partial | Encryption at rest of state, private data, journal, outputs, plans and errored files (`state/crypto.rs`, `docs/encryption.md`); redacted query views; tests `state_encryption_test`, `ephemeral_canary_test`, `agent_secrets_test` | #101, #102, #168, unkeyed digests. M7 |
| 9 | Versioned persistence, downgrade refusal | partial | Newer schema refused (`SchemaTooNew`); one transaction per migration run on both backends; plan and JSON envelopes versioned | Backup before migration only for SQLite at the 0.11 boundary (`.pre-0.11`), none for PostgreSQL; any new numbered migration locks out the previous patch release (#52). M8.1 |
| 10 | No overclaiming | docs | Corpus results published with limits; history documented as not tamper-proof | Per-release evidence report (#39). M6, M9 |

## 0.11.4 areas

**Migration commands (M1, M2, M4).** Observed:

- `init` installs providers and modules and imports the backend's state (local, s3, gcs, azurerm,
  http, pg, remote/cloud; reads bounded at 60 s). Remote state becomes a mirror, local a copy.
  `-reconfigure`, `-migrate-state` and `-force-copy` are accepted and do nothing.
- `init -backend=false` installs only; `validate` lists what plan or apply would refuse, exit 0.
- Ownership classes Never, Mirror, Copy, Owned are derived from the newest state-writing run
  (`ownership()`); there is no stored state machine or migration id.
- `sync` re-mirrors; refuses another lineage, an older serial, and an owned workspace except a
  rollback (a pushed export since oxid's last write, fixed in 0.11.3).
- `apply -take-over` and `state export` read the backend once just before (`refuse_backend_changed`);
  no ETag or generation conditions; source freeze is a written instruction.
- Source fingerprint `state/source.rs` (`Source`): label, settings hash, lineage, serial,
  workspace, backend, partial flag, configuration hash; never credentials.

**Fidelity (M2).** Kept on import and export: private bytes, deposed objects, tainted status,
sensitive marks, lineage and serial (tests `state_export_test`, `import_adoption_test`,
`adoption_gaps_test`). Not kept: resource identity (#137), data sources (#32). No staged namespace.

**Parity (M3, M6).** `tests/e2e/corpus.sh` and `modules_compat.sh` compare JSON and text plans with
OpenTofu 1.11.5 offline (no state, no cloud); `plan_json_parity_test.rs` holds 9 fixed
expectations; `provider_matrix.sh` runs init, apply, no-op plan and destroy per provider. Missing:
a comparison against imported state with refresh, a per-address report, a second reference version.

**Lifecycle coverage (M6).**

| Feature | Tests (observed) |
|---|---|
| `prevent_destroy` | 4 across `eval_test`, `cli_regressions_test`, `lifecycle_test`, plus assertions in `plan_modes_test` and `parallel_plan_test` |
| `create_before_destroy` | 5 `lifecycle_test::cbd_*` |
| `replace_triggered_by` | `modules_engine_test`, plus `plan_modes_test` and `modules_plan_json_test` |
| `ignore_changes` | about 10 |
| `moved`, `removed`, `import` blocks | about 43, 23 and 5 |
| `destroy = false` (forget) | 8 |
| ephemeral | about 22 in 4 files |
| write-only | 1 (`provider_compat_test`) |

**Providers.** Lock file (`provider/lockfile.rs`), `h1:` and `zh:` checksums, PGP signature with the
pinned HashiCorp key (skip refused under CI), filesystem and https network mirrors, safe archive
extraction (plain names, size and count caps, no symlinks), repository plugin directories excluded
unless named. Missing: schema-upgrade impact preview, classified failures.

**Recovery (M5).** Journal with group commit; per-resource and workspace locks; lease renewal and
`LocksLost`; same-host reaping of dead runs after a missed renewal; `state unlock`, `state pending
clear`, `state recover <errored.json>`; debug-only fault injection (`OXID_TEST_FAULT`); tests
`crash_points_test`, `fault_points_test`, `signals_test`, `state_locking_test`, `clock_skew_test`.
Missing: readback and reconcile, SQLite integrity check, automated backup and restore
tests, model tests.

**Bench (M9).** `bench/run.sh` (init, apply, no-op plan, destroy) up to 5,000 resources; one run
per result file. Missing: memory, database writes, lock wait, error rate, 10,000 resources, import.

## 0.11.5 and 0.12.0 areas

| Item | Status | Observed |
|---|---|---|
| Graph and history (I1) | partial | `resource_dependencies` (explicit and implicit edges), `resource_history`, `runs`, `run_resources`; no observed view, no inferred edges |
| Discovery (I2) | absent | Protocol 5.9/6.9 has no list RPC; identity schemas exist in the proto but oxid sends identity as `None` |
| Drift (I3) | partial | `oxid drift` reads each row and diffs, writes nothing, exit 2 on drift; nothing persisted |
| Adoption (I4) | partial | `import` blocks work; no configuration generation |
| Risk (I5) | partial | `oxid blast-radius` walks the graph; JSON plans match OpenTofu's format; no risk rules |
| Targeting (I6) | exists | `-target`, `-exclude`, files, `-replace` |
| Selective planning (I7) | absent | Full plans, planned in parallel |
| Policy (G1) | absent | PostgreSQL writer scopes and agent-mode refusals only (#35) |
| Identity (G2) | partial | Self-asserted provenance (agent, person, CI, machine, cloud identities); PostgreSQL `db_user` is the one authenticated identity |
| Server, controller, UI (G3 to G6) | absent | GitHub Action and Atlantis integration in `integrations/` |
| MCP (G7) | absent | `src/agent/` holds error codes and agent-mode detection (#29) |
| Telemetry (G8) | exists | OTLP traces and logs (`src/telemetry.rs`; 18 tests in `tests/telemetry_test.rs`) |

## Open issues mapped (milestone 0.11.4)

| Issue | Item |
|---|---|
| #137 identity, #32 data sources | I0, I1 (0.11.5, need a schema change) |
| #59 shallow clones | M5 |
| #127 guards after deletion | I1b (0.11.5, needs a column) |
| #64 read locks | G0 (0.12.0, breaking lock-table change) |
| #101, #102, #168 encryption | M7 |
| #199 `-refresh=false`, #38 ephemeral JSON messages, #37 override encryption blocks | M6 |
| #52 mixed versions, #72 main protection, #77 skipped tests (under `CI`, a missing PostgreSQL or tofu already fails), #201 gcs init stall | M8 |
| #39 per-release report | M6, M9 |
| #30 `terraform_remote_state` backends | Done in 0.11.3 as #194; closed 2026-12-28 |
| #31, #33, #34 | Compatibility P2, after 0.11.5 |
| #27, #28 multi-workspace | After 0.12.0 |
| #35 policy, #36 PR workflow, #29 MCP | 0.12.0 |
