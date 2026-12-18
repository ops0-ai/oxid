# Design: expansion after upstream managed resources are planned (0.7.2)

Follows design 0002 (4.3 T5, 4.4 T6, 4.9 T10). One track, one branch (`v072-eks`).

## Problem

Oxid expands `count` and `for_each` before managed resources are planned. An expansion that
reads a managed resource's attribute is refused ("`count` depends on values that are not known
until apply") even when the attribute is known at plan from the resource's configuration.
OpenTofu expands it after the resource is planned, from the planned value. terraform-aws-modules/
eks 21.30.2 does this (`data.aws_eks_cluster_versions` in each node group: `count` reads
`time_sleep.this[0].triggers["kubernetes_version"]`), and so does the root form
`count = tonumber(time_sleep.s.triggers["n"])`.

## Design

T6 already waits for data sources: `build_graph(Expansion::Data(values))` returns the expansions
it could not evaluate (`pending`, with `waits_for`), plan reads what they wait for and builds
again. This change lets them wait for managed resources too.

- **Graph** (`src/dag/resource_graph.rs`). `settle` counts managed resource instances, not only
  data source instances, among what a pending expansion waits for. `Expansion::Data` holds
  planned values of managed resources as well (by instance address, typed and marked, every
  instance of a resource or none: `check_data_values` checks both kinds). `Expansion::State`
  (destroy, `graph`, `drift`, ...) expands such an expansion to the instances state holds, as for
  data sources.
- **Plan** (`expanded_graph`, `src/executor/engine.rs`). While expansions wait, plan what they
  wait for, data sources and managed resources, with everything those read, through the same
  planner as before (now with every stored row's prior state), and build again with their
  planned values. Only the instances of the resources the expansions read go into the values;
  an instance planned with no value (a data source read at apply) leaves the expansion unknown,
  and an expansion still not known fails with its error, as today. Nothing waits after the
  loop, so T6's invariant holds: no graph with waiting expansions is planned, searched for
  orphans or targeted.
- **Reuse.** The changes planned to expand are reused by the plan's walk (`pre_read`), so a
  resource is refreshed and planned once (one `Refreshing state...`, one set of JSON UI events).
  A reused managed change is dropped from the plan when `-target` does not select it, like any
  other node outside the targets (a read data source stays, as in T6). A resource whose prior
  state a `moved` block changes (its address is a move's destination: the expansion planned it
  from the row at its own address) is planned again; if its planned value then differs from the
  one the expansion used, plan fails rather than expand from a value it does not apply.
- **Apply and saved plans.** `PlanSummary::expansion_values` holds the planned changes of the
  managed resources the expansions read (address, planned state, sensitive paths). `plan_graph`
  builds from them and from the data the plan read, so apply, `store_outputs` and the `-target`
  warning expand the instances the plan expanded, also when `-target` left those resources out
  of the plan. `refuse_other_instances` still refuses a graph that expands other instances. A
  saved plan from 0.7.1 has no such field and, binding the oxid version, is refused anyway.
- **Errors.** Unchanged texts: an expansion whose planned value is unknown is refused with the
  existing messages (OpenTofu's "Invalid count or for_each argument" for module calls).

## Out of scope

OpenTofu's partial plan ("planned the following actions, but then encountered a problem"):
oxid fails the plan with the error only. Reading a data source at plan when it depends on a
managed resource with no pending change (4.3) is unchanged.

## Tests

`tests/modules_engine_test.rs`-style tests with null/time/random/terraform_data: a root `count`
over `time_sleep.triggers` (plan, apply, re-plan with no changes, a trigger change), a
`for_each` over `terraform_data.input`, a module call's `count`, a data source's `count` (the
eks shape), a chain of two such expansions, an unknown value refused, a saved plan applied, a
targeted plan whose target does not select the upstream resource, destroy from state.
Compared with `tofu plan` (OpenTofu 1.11.5) on the same configurations, and the eks case of
`tests/e2e/modules_compat.sh`.

## Gates

fmt, clippy (`--all-targets --all-features -D warnings`), the full suite with
`OXID_TEST_PG_URL`, the provider matrix's local cases, `modules_compat.sh` (all cases), bench
main against the branch (N=1000 median of three, one N=5000) within 5% / 30 ms.
