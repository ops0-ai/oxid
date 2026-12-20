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
  planned values. Of the managed resources, only those the expansions read go into the values
  (one only read on the way may be planned in part; data sources go in as before); an instance
  planned with no value
  (a data source read at apply) leaves the expansion unknown, and an expansion still not known
  fails with its error, as today. Nothing waits after the loop, so T6's invariant holds: no
  graph with waiting expansions is planned, searched for orphans or targeted.
- **Reuse.** The changes planned to expand are reused by the plan's walk (`pre_read`), so a
  resource is refreshed and planned once (one `Refreshing state...`, one set of JSON UI events;
  see Moves for the exception).
  A reused managed change is dropped from the plan when `-target` does not select it, like any
  other node outside the targets (a read data source stays, as in T6).
- **Moves.** Each round plans from prior objects moved as far as that round's graph shows
  (`explicit_moves` in its quiet mode, which prints no warning and leaves out a move to another
  type whose destination is not expanded yet, then `implied_moves`, on a copy of the rows; an
  object moved to another type is planned from the moved row, as plan does). Plan then moves
  the rows from the whole graph; a resource whose prior object differs from the one it was
  planned from is planned again (and refreshed again), with everything that depends on it; the
  plan's expansion values take that plan, and the graph built from them must hold the same
  instances with the same `each.value`, or plan fails (move it first with `oxid state mv`).
- **Rounds.** A resource or data source that reads an expansion still waiting (its instances
  are not known yet: `BuiltGraph::blocked`), and everything depending on it, is not planned in
  that round; a resource waited for gives values only when all its instances are planned. So
  `a { input = length(terraform_data.p) }` over a `p` whose `count` waits is planned once `p`
  has expanded, not as empty.
- **Apply and saved plans.** `PlanSummary::expansion_values` holds the planned changes of the
  managed resources the expansions read. `plan_graph` builds from them and from the data the
  plan read, so apply, `store_outputs` and the `-target` warning expand the instances the plan
  expanded, also when `-target` left those resources out of the plan. `refuse_other_instances`
  still refuses a graph that expands other instances. A saved plan from 0.7.1 has no such field
  and, binding the oxid version, is refused anyway.
- **Errors.** A resource's `count` or `for_each` whose value is still unknown is refused with
  OpenTofu's summary and first sentence, as `tofu plan` words them for a `count`, a `for_each`
  set and any other `for_each` (`null_resource.c: Invalid count argument: the "count" value
  depends on resource attributes that cannot be determined until apply, so oxid cannot predict
  how many instances will be created`); module calls keep "Invalid count or for_each
  argument". OpenTofu's partial plan ("planned the following actions, but then encountered a
  problem") is not shown.

As built, found by the eks comparison:

- **Data sources read at plan.** eks's node group reads `data.aws_ssm_parameter.ami`, whose
  name reaches `time_sleep.this` (a pending create) through a module variable and locals; oxid
  read it at apply, OpenTofu at plan. A pending change now defers a read only through what
  OpenTofu's `forcePlanReadData` checks: `depends_on` (the data source's own and its module
  calls': explicit edges) and the managed resources the data source's own arguments, `count`,
  `for_each` and conditions name (`resource_graph::direct_managed_references`), not those
  reached through variables, locals or module outputs (`data_deps`). Checked with `tofu plan`
  on a root configuration (a local, a module variable and a direct reference).
  `resource_graph::data_waits` decides it as OpenTofu's `ReferenceMap.dependsOn` does (QA N1).
  A `depends_on` entry on a resource counts that resource (edge `Explicit`). One on a module
  call, its output, a variable or a local (`DependsOnAncestors`) counts every resource before
  what it reaches. As OpenTofu's close node, a call reaches its instances and what its
  arguments, `count`, `for_each` and `depends_on` read, with or without instances, and what
  the calls above it wait for (`close`, `call_reach`). As OpenTofu's variable and local nodes,
  a module's variable or local also reaches its expansion (`call_deps`). A data source's own
  entry on an instance of a call (`module.x[0]`, `DependsOnInstance`) only orders, as does
  its module calls'; reached through a variable, local or call it counts. As OpenTofu's
  `parentModuleDependsOn`, a module call's entry on a resource counts what is before it too.
  Not followed (a known limit): deletes of instances only in state, and a resource with no
  instances (`count = 0`) and what is before it, named directly or reached through it.
  OpenTofu's graph has one node per resource, so a resource counts with every instance and
  ancestors are taken by resource, except instances of the data source's own module other
  than its own. Where some instance of a resource a data source waits for is not before it
  in oxid's graph, a barrier node of that resource (`DagNode::Barrier`, one per resource, or
  per module instance for the data source's own module) has every instance before it and
  comes before the data source (`order_data_waits`, edges `Ordering`), as OpenTofu's resource
  node: a cycle, `-target` or skip through it is one OpenTofu has too, data sources get no
  edge from one another, and edges grow with instances plus data sources. Barriers are
  planned and applied as nothing, and neither counted nor shown (`oxid graph` leaves them
  and their edges out); a configuration where every instance waited for is before its data
  source already has none. The same barrier kind stands for direct edges where every
  instance of a resource comes before each instance of another (a `depends_on`, a module
  call's `depends_on`, `count` or `for_each`, a whole-resource reference): past 4096 such
  edges from one resource (`FAN_DIRECT`), its instances go to one barrier (`Ordering`) and
  the barrier to each dependent with the edge's own kind (`Builder::add_fan`), so the edges
  grow with instances, not their product. `edges_in` / `edges_out` give such a barrier's
  edges as the direct ones (a data-wait barrier's are all `Ordering`).

## Comparison with OpenTofu 1.11.5

Root configurations with hashicorp/null, time, random and `terraform_data`: `count` over
`time_sleep.triggers` (plan, apply, re-plan with no changes, a trigger change through a saved
plan, a `moved` block renaming the resource read, `plan -destroy`), `for_each` over
`terraform_data.input`, a module call's `count` over `random_pet.keepers`, a data source's
`count` (the eks shape), a chain of two expansions, `-target` plans selecting and leaving out
the resource read (saved and applied), the data-source reading rule above. Human plans and plan
JSON match `tofu plan` and `tofu show -json` (normalized as `modules_compat.sh` does); unknown
values are refused where OpenTofu refuses them.

`tests/e2e/modules_compat.sh eks` (offline stubs): init, validate match; plan and plan JSON
differ only in the two data sources read at apply (`module.eks.data.tls_certificate.this[0]`,
`module.eks.module.kms.data.aws_iam_policy_document.this[0]`), a gap older than this change
(`modules_compat.sh` lets eks's plan and plan JSON differ, but it must plan):

- oxid shows every attribute not configured as `(known after apply)`; OpenTofu's
  `PlannedDataResourceObject` leaves optional attributes that are not computed null, so they
  are not shown (`content`, `verify_chain`; `override_json`, `policy_id`, `source_json`,
  `version`) and are absent from `after_unknown`;
- a set inside a configured nested block (`statement.actions`) keeps the configuration's
  order; OpenTofu sorts it (the value is converted to the schema's type first).

Known limit: with `-target`, the resources an expansion reads are refreshed and planned
before the graph is complete even when no target reaches that expansion (OpenTofu refreshes
only what the targets need), so an error there fails the targeted plan; as for data sources
in T6, a graph with waiting expansions is never targeted.

## Out of scope

Those two deferred-read differences (they need the schema's `computed` flags and the
configuration decoded against the schema in the deferred path), OpenTofu's partial plan.

## Tests

`tests/plan_time_expansion_test.rs` (the root configurations above, through the CLI),
`tests/modules_graph_test.rs` (`pending` waits for a managed resource, expands from a known
planned value, refuses an unknown one, expands from state), `tests/cli_regressions_test.rs`
(`data_sources_reaching_pending_changes_through_locals_are_read_during_plan`: root and module).
`test_unexpanded_module_rows_are_not_orphans` (`tests/modules_engine_test.rs`) keeps T6's
invariant with a data source read at apply (its resource is replaced); with no change pending
the call now expands, as in OpenTofu.

## Gates

fmt, clippy (`--all-targets --all-features -D warnings`), the full suite with
`OXID_TEST_PG_URL`, the provider matrix's local cases, `modules_compat.sh` (all cases), bench
main against the branch (N=1000 median of three, one N=5000) within 5% / 30 ms.
