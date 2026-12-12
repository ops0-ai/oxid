# Plan: Oxid v0.5 — infrastructure-as-a-database, speed and security

Source: Oxid PRD (claude.ai/artifact/3179yUCt69w2NwWmbohQ1E), scope "IaaD + safety floor".
Branch: `feat/iaad-speed-security`. Release is prepared locally; the maintainer pushes and tags.

## Tracks

| Track | Owner | Files | Depends on |
| --- | --- | --- | --- |
| A Supply chain | agent (worktree) | `src/provider/registry.rs`, `src/provider/cache.rs`, `install.sh`, `Cargo.toml` | — |
| B IaaD state | agent (worktree) | `src/state/*` | — |
| C1 Fail-closed evaluation + unknown values + lifecycle | agent (worktree) | `src/executor/engine.rs` (eval + plan error paths + replace path), `src/hcl/parser.rs`, `src/provider/protocol.rs` (unknown codec), `src/output/formatter.rs`, `src/config/types.rs` | — |
| D Benchmarks + provider matrix | agent (worktree) | `bench/**`, `tests/e2e/**` (new files only) | — |
| C2 Speed: parallel plan, provider init, schema cache, aliases, walker fix | agent | `engine.rs` plan loop, `walker.rs`, `manager.rs`, `resource_graph.rs` | C1 merged |
| I Integration | main session | `main.rs` lock + version wiring, docs, changelog, version | A, B, C2 |

## Interface contracts between tracks

- **Unknown values (C1):** `crate::executor::unknown` exposes `UNKNOWN_SENTINEL`, `is_unknown(&Value)`, `unknown()`; cty unknown (msgpack ext 0) decodes to it and encodes back.
- **State (B):** `StateBackend` gains `acquire_locks(ws, addrs, holder, ttl_secs) -> Result<Vec<Lock>>` (all-or-nothing, sorted), `release_locks(ids)`, per-resource `version` (i64, +1 per write), `get_resource_versions(ws, addrs)`, `upsert_resource_checked(res, expected_version: Option<i64>)` failing with `StateError::StaleResource`; `StateError::LockHeld { address, holder, acquired_at }`. Migrations are versioned and additive; no `DROP TABLE` on schema mismatch.
- **Run lock (I):** apply/destroy lock exactly the changed addresses (sorted); plan takes no lock and never writes state.

## Quality gates per track

`cargo fmt --all -- --check`, `cargo clippy --all-targets --all-features -- -D warnings`, `cargo test --all-features`; Postgres tests run when `OXID_TEST_PG_URL` is set (local: `postgres://oxid:oxid_dev_pw@127.0.0.1:5433/oxid`).

## Out of scope for v0.5

Hash-bound saved-plan apply, agent mode with signed approvals, MCP server, modules, credential split.
