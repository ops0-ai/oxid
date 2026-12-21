# Architecture for contributors

A short map of where things happen in the code. For how Oxid behaves from the user's side, read
[docs/commands.md](commands.md) and [docs/state-and-safety.md](state-and-safety.md). For the
reasoning behind larger parts, read the design docs in [docs/design/](design/).

## The pipeline

```
.tf / .tf.json / .yaml
  -> config      parse and merge into WorkspaceConfig
  -> DAG         one node per resource instance, edges from references and depends_on
  -> providers   download, verify, start, talk gRPC (tfplugin5 / tfplugin6)
  -> plan        each node planned in parallel against the provider
  -> walker      run nodes as their dependencies finish (plan, apply, destroy)
  -> state       SQLite or PostgreSQL, one row and one lock per resource
```

`oxid plan` stops after planning and writes no resource state. `oxid apply` plans, asks for
approval, locks the resources that change, then walks the graph.

## Where each step lives

| Step | Start here | What it does |
|---|---|---|
| CLI | `src/main.rs` | Clap commands and their `cmd_*` functions. `open_backend` picks SQLite or PostgreSQL; `acquire_run_locks` locks what an apply changes. |
| Config | `src/hcl/mod.rs` (`parse_directory`), `src/hcl/parser.rs`, `src/hcl/json_parser.rs`, `src/config/loader.rs` | Reads `.tf` and `.tf.json` into `WorkspaceConfig` (`src/config/types.rs`), applies variables in Terraform's order. `src/config/module_install.rs` installs modules for `oxid init`. |
| Values | `src/cty/` | cty's value model as OpenTofu uses it: types, unknowns, marks (sensitive), numbers, and the JSON and msgpack codecs. |
| Expressions | `src/executor/eval.rs` (`EvalContext`), `src/executor/functions.rs` | Fail-closed evaluation and OpenTofu's built-in functions. Anything it can't evaluate is an error; known differences from OpenTofu are listed in the CHANGELOG. |
| DAG | `src/dag/resource_graph.rs` (`build_resource_dag`) | Expands `count` and `for_each`, builds the edges, checks for cycles. |
| Providers | `src/provider/manager.rs` (`ProviderManager`), `src/provider/protocol.rs`, `src/provider/registry.rs`, `src/provider/install.rs` | Finds, downloads and verifies providers (signatures, lock file hashes), starts them and makes the gRPC calls. The `.proto` files are in `proto/`, compiled by `build.rs`. |
| Planning | `src/executor/engine.rs` (`ResourceEngine::plan`, `NodePlanner`), `src/executor/objchange.rs` | Builds each resource's config and proposed new state, calls `PlanResourceChange`, and decides the action (`ResourceAction`: create, update, delete, replace, read, no-op, forget). |
| Apply | `src/executor/engine.rs` (`ResourceEngine::apply`), `src/dag/walker.rs` (`DagWalker`) | Rechecks versions under the locks, then runs nodes in parallel (`--parallelism`). A failure skips only what depends on it. The same walker drives planning and destroy. |
| Crash safety | `src/executor/journal.rs` (`StateWriter`), `src/state/lock.rs` | Journals each change before the provider is asked, saves its result in one transaction, holds and renews locks, handles Ctrl-C. |
| State | `src/state/backend.rs` (`StateBackend`), `src/state/sqlite.rs`, `src/state/postgres.rs`, `src/state/migration.rs` | The storage trait and its two backends. Schema changes are additive, versioned migrations. |
| Query | `src/state/query.rs`, `query_with_columns` in `sqlite.rs` and `postgres.rs` | `oxid query`: read-only SQL over redacted data. |
| Output | `src/output/formatter.rs`, `src/output/json_ui.rs` | The human plan output and the `-json` machine-readable UI. |
| Provenance | `src/provenance.rs`, `src/telemetry.rs` | Who or what started a run (design 0006) and the experimental OpenTelemetry export. |

## Where to start

- **A wrong plan or apply for one resource type:** reproduce it with a small config, then follow
  `ResourceEngine::plan` in `src/executor/engine.rs`. `tests/provider_compat_test.rs` shows
  how to test provider-facing behavior without a network.
- **An expression or function that differs from OpenTofu:** `src/executor/eval.rs` and
  `src/executor/functions.rs`; tests are in `tests/eval_test.rs` and `tests/functions_test.rs`.
- **A parsing error:** `src/hcl/parser.rs`; tests in `tests/config_test.rs` and
  `tests/tf_json_test.rs`.
- **State, locks or history:** `src/state/`; `tests/state_backend_test.rs` runs the same checks
  on SQLite and, with `OXID_TEST_PG_URL`, PostgreSQL.
- **Output text:** `src/output/formatter.rs`; `tests/cli_regressions_test.rs` runs the binary
  and checks what it prints.

Build, test and pull request steps are in [CONTRIBUTING.md](../CONTRIBUTING.md).
