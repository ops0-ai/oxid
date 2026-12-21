# Core Engine Correctness Audit (Phase 0)

Scope: `src/hcl/`, `src/executor/eval.rs`, `src/dag/` (graph build, expansion, walker),
`src/executor/engine.rs` (plan/apply/destroy). Read-only audit: no code was changed.

Method: code reading plus offline probes with `target/debug/oxid` (built 2026-12-14 22:36,
which may predate the uncommitted edits in `src/hcl/mod.rs` and `src/main.rs`) against cached
`hashicorp/null` 3.2.3 and `hashicorp/random` 3.6.3. Probe workspaces are in
`$SCRATCHPAD/core/<name>/`. Line numbers refer to the working tree at the time of the audit.

Severity: **P0** can destroy or duplicate real infrastructure, or apply something other than
the approved plan. **P1** is a correctness or safety defect with a realistic trigger. **P2** is
a Terraform divergence or a wrong result that fails safe. **P3** is minor.

---

## Behaviour that can destroy or duplicate infrastructure, or apply something other than the approved plan

| # | Sev | What happens | Repro |
|---|-----|--------------|-------|
| F1 | P0 | A duplicate `resource` block (also `*_override.tf` files, which oxid treats as ordinary files) **creates two real objects**. Only one of them gets a state row, and the other ends up in an `errored-*.json` file | `dup2` |
| F2 | P0 | `for_each` over a **list** that holds duplicates **creates the same address twice** (two real objects, one in state) | `fe`, `fe2` |
| F3 | P0 | `prevent_destroy` is **ignored** for instances removed by lowering `count` or shrinking `for_each`, including `count = 0`. Those instances are destroyed | `pd` |
| F4 | P1 | Duplicate `locals`/`variable`/`output`/`data` definitions across files are accepted, and the last file wins **silently**. One stray file can change names and IDs and trigger replacements | `duploc` |
| F5 | P1 | `create_before_destroy` destroys the old object **before** dependents are moved to the new one | `cbd` |
| F6 | P1 | `ApplyResourceChange` has a hard 600 s client timeout. Long creates (RDS, EKS, CloudFront) "fail" while the provider keeps creating, which leaves an untracked object | code |

Plan/apply consistency itself is sound. Apply does re-plan each resource. Before it calls
`ApplyResourceChange`, it compares the action and the known planned values with the approved
plan (`check_approved`, engine.rs:4321), which is the equivalent of Terraform's "Provider
produced inconsistent final plan". It also stops the run when there is a mismatch. In F1 the
check stopped the second create only because the two blocks had different attributes. With
identical blocks it does not help.

---

## P0

### F1. Duplicate resource declarations are accepted and create duplicate infrastructure
- **Where:** `src/hcl/mod.rs:257` `merge_workspace` extends `resources` with no uniqueness check. `src/dag/resource_graph.rs:124-187` adds one node per declaration, and `node_map.insert` (line 182) silently overwrites the first. `oxid validate` reports the configuration as valid. There is no `override.tf` / `*_override.tf` merge support (`grep override src/hcl` finds nothing), so a Terraform override file becomes a second declaration.
- **Repro:** two identical `resource "random_id" "a" { byte_length = 4 }` blocks, then `oxid apply`. The output is `Plan: 2 to add`. The first create succeeds. The second create **also succeeds at the provider**, and then the state write fails with `state for random_id.a changed concurrently (expected version None, found Some(1))`. The second object goes to `.oxid/errored-*.json`. With a cloud provider, that is a real duplicate instance.
- **Terraform:** `Duplicate resource "random_id" configuration`. Override files are merged.
- **Fix direction:** reject duplicate resource/data/variable/output/local/provider-alias names at merge time with file:line, and either implement override merging or refuse `override.tf` / `*_override.tf` files explicitly.
- **Regression tests:** `config_test.rs::duplicate_resource_block_is_rejected` (two files and a single file), `config_test.rs::override_file_is_refused_or_merged`, and a CLI test that `oxid validate` exits 1.

### F2. `for_each` accepts lists, and duplicate elements become duplicate instances
- **Where:** `src/dag/resource_graph.rs:510-521`. `serde_json::Value::Array` is mapped element by element with no dedup, and `node_map.insert` (line 165) overwrites.
- **Repro:** `for_each = ["x","x"]`, or `for_each = concat(var.l, ["q"])` with `var.l = ["p","p"]`, then `apply`. This plans `random_id.a["x"]` twice and creates it twice, with the same `changed concurrently` error and an errored file as in F1. A `set(string)` variable is deduplicated correctly.
- **Terraform:** rejects any tuple or list (`must be a map, or set of strings, and you have provided a value of type tuple`). Users have to write `toset(...)`, which deduplicates.
- **Fix direction:** refuse list/tuple values as Terraform does. At a minimum, refuse duplicate keys. As a last line of defence, `build_dag` should `bail!` whenever `node_map.insert` returns `Some`, which covers F1 too.
- **Regression tests:** `resource_graph_test.rs::for_each_list_with_duplicates_is_rejected`, `resource_graph_test.rs::duplicate_instance_address_is_rejected`.

### F3. `prevent_destroy` is bypassed for instances orphaned by `count`/`for_each`
- **Where:** orphans are planned for deletion without a lifecycle check at `engine.rs:532-574` (plan) and `engine.rs:1713` (destroy: "Orphans: no config, so no prevent_destroy (as in Terraform)"). The check only runs for configured nodes (`engine.rs:2309`, `1709`).
- **Repro (`pd`):** `count = var.n` with `prevent_destroy = true`, then apply with n=2. `TF_VAR_n=1 oxid plan` plans the destroy of `random_id.a[1]`. `TF_VAR_n=0 oxid apply --auto-approve` reports `2 destroyed`.
- **Terraform:** the orphan node still has the resource block's config, so `checkPreventDestroy` fails with `Instance cannot be destroyed`. Only removing the whole block lifts the protection. "Toggle with count" is exactly the pattern people protect.
- **Fix direction:** in `plan` (orphans loop) and `destroy`, look up the orphan's base address in `workspace.resources`. If the block still exists with `prevent_destroy`, refuse.
- **Regression test:** `safety_test.rs::prevent_destroy_blocks_count_decrease` (count 2→1 and 2→0, and a `for_each` key removal), for both `plan` and `destroy`.

---

## P1

### F4. Duplicate locals, variables, outputs and data sources: the last file wins silently
- **Where:** `src/hcl/mod.rs:257-264`. `locals` is a `HashMap` (`extend` overwrites), and the vectors keep both entries.
- **Repro (`duploc`):** `locals { name = "prod-db" }` in `main.tf` and `locals { name = "test-db" }` in `z.tf`. The plan uses `test-db`, two `output "o"` lines are listed, the data source is read twice, and `validate` reports "valid".
- **Impact:** a stray or copied file silently changes values that feed resource names and IDs, which leads to unexpected replacements.
- **Regression test:** `config_test.rs::duplicate_local_variable_output_data_rejected`.

### F5. `create_before_destroy` destroys the old object before dependents are updated
- **Where:** `engine.rs:1295-1300` sets `destroy_after`, and `engine.rs:1465-1500` destroys the old object inside the same DAG node, so this happens before any dependent runs.
- **Repro (`cbd`, `--log-file`):** `random_id.a` (CBD) is referenced by `null_resource.user`. With a changed keeper, the log order is: create a → **"Old resource destroyed" (a)** → user replaced.
- **Terraform:** the old object's destroy node runs after every dependent's create/update (and CBD is propagated so dependents do not cause a cycle). In oxid, the classic uses (security group, ACM cert, launch template, DNS) either fail with "in use", which marks the node failed and skips the dependents, or, where the cloud allows the delete, cause downtime while dependents still point at the deleted object.
- **Regression test:** an `executor_test.rs`/`e2e` test with a fake provider that records RPC order. Assert that `Apply(destroy old a)` comes after `Apply(update user)`.
- **Related (P2):** a non-CBD replace of A destroys old A before dependents B that are also being replaced are destroyed. Terraform destroys B first. The result is cloud "dependency violation" errors.

### F6. Hard client timeout on provider RPCs
- **Where:** `src/provider/protocol.rs:615` (ApplyResourceChange 600 s), `:476` (PlanResourceChange 30 s), `:745` (ReadResource 30 s). Provider `timeouts {}` blocks are ignored.
- **Impact:** any create or delete longer than 10 minutes reports failure while the provider keeps working. The journal row stays (journal.rs:495-503), so the next apply refuses the address instead of duplicating the object. But the object exists outside state and needs manual recovery. A 30 s refresh fails plans under AWS throttling and retries.
- **Fix direction:** no client deadline on Apply (or one derived from the resource's `timeouts`), with cancellation only through StopProvider on interrupt.
- **Regression test:** a unit test with a fake provider whose apply sleeps longer than a shortened, injectable timeout. Assert that the apply waits and saves state.

---

## P2

### F7. No "Provider produced inconsistent result after apply" check
- **Where:** after `apply_resource`, the only check is `ensure_known(address, "provider result", ...)` (engine.rs:1504). The new state is never compared with the planned known values.
- **Impact:** a provider bug that silently changes a configured value is saved as success, and the next plan shows unexpected drift.
- **Test:** a fake provider returns `new_state` with a planned known attribute changed. Expect an error, with the object still saved.

### F8. Progress lines lie under parallelism or interrupt
- **Where:** `src/dag/walker.rs:409-442` prints `X: Creating...` and starts the elapsed clock in `spawn_node`, **before** `semaphore.acquire()` (line 445).
- **Repro (`sig`):** 300 instances with `--parallelism 1`, then SIGINT. All 300 printed `Creating...`, 93 were created, and 207 vanished without a `Skipped` line (only `null_resource.after` printed one). The state and exit code (130, run `failed`, 0 pending ops) were correct.
- **Test:** a walker test with parallelism 1 asserting that the "start" callback fires only after the permit, and that each never-started node reports `Skipped`.

### F9. Unknown propagation is whole-value
- `length([random_id.r.id, "x"])` evaluates to unknown (Terraform: 2). `count = length(random_id.r)` where `random_id.r` has `count = 2` fails with "count depends on values not known until apply". The DAG builder's context (`resource_graph.rs:119`) has no instance expansion and no state.
- This fails safe, but it is a common Terraform pattern that will not run. **Test:** `eval_test.rs::length_of_list_with_unknown_element_is_known`, `resource_graph_test.rs::count_from_length_of_counted_resource`.

### F10. Sensitive values reach `resource_history` through provider-derived attributes
- **Repro (`sens`):** `prefix = "${local.derived}-"` (derived from a sensitive variable). History masks `prefix`, but `b64_std`/`dec`/`hex` are stored with `HUNTER4SECRET` in clear text. `oxid history` masks them on display. `oxid query` does not.
- The live `resources` row holds the plaintext anyway (as Terraform state does), so this is P2. The history masking contract is incomplete. **Test:** history row for a resource whose computed attribute embeds a sensitive input contains no secret.

---

## P3

- **F11** No StopProvider RPC on Ctrl-C: the first interrupt waits for in-flight creates of any length. (`state/lock.rs:325`; `protocol.rs` only sends Stop at shutdown.)
- **F12** Cycle error has no node names: `resource_graph.rs:351` reports "Circular dependency detected in resource graph".
- **F13** Plan display order is reverse declaration order (`random_id.c[2], [1], [0]`, then `fe["z"], ["m"], ["a"]`). It is deterministic across runs (5 runs, identical apart from concurrent `Reading...` lines) but not sorted like Terraform.
- **F14** A data source that depends on a deferred data source only through `depends_on` is read at plan time. `pending` checks direct deps only, and their action is `Read`, which is excluded (`engine.rs:2120-2126`).
- **F15** `extract_refs_from_interpolation` (resource_graph.rs:726) is a token heuristic: it can add false edges, and therefore false cycles. Missing edges fail safe, because at apply an absent dependency evaluates to unknown and `ensure_known` stops the change.
- **F16** For a replacement, `create_instance` plans a third time and applies that plan without comparing it with the approved one (`engine.rs:4096`). This only matters for nondeterministic providers.
- **F17** For_each keys are interpolated into addresses unescaped (`format!("{}[\"{}\"]")`, resource_graph.rs:153). A key containing `"` or `]` gives an ambiguous address.

---

## Verified correct (no finding)

- **Apply re-plans and checks against the approved plan:** action changes (other than Update→NoOp) and differing known values stop the run (`check_approved`). Data sources read at plan reuse the planned value (engine.rs:1521). Prior state is the refreshed approved prior. The stale-row checks use version and fingerprint.
- **Failure isolation (`fail`, `OXID_TEST_FAULT=apply-diagnostic:null_resource`):** the failed node is saved tainted, its transitive dependent is `Skipped`, and the independent resource is created.
- **Graceful shutdown (`sig`):** the first SIGINT/SIGTERM stops new work, in-flight work finishes and is saved, exit 130, the run is `failed`, and no pending ops remain. A second signal aborts, and the journal keeps the in-flight ops.
- **Unsupported features are refused, not silently ignored:** provisioner/connection/dynamic blocks, `replace_triggered_by`, nested `ignore_changes` paths, `timestamp()`/`uuid()`, data source `count`/`for_each`, modules, and splat over non-references. Impure functions are absent, so there is no plan/apply value drift from them.
- **HCL and eval spot checks:** `$${}`/`%%{}` escapes, heredoc indent stripping, single-interpolation passthrough of a list, `&&`/`||` short-circuit with null, `"1" == 1` → false, and big-integer precision were all correct.
- **Walker:** parallel edges are counted per edge, panics become failures, and a skip is counted once.

---

## Regression tests to add (priority order)

1. `config_test.rs`: duplicate resource/data/local/variable/output rejected; override files refused or merged (F1, F4).
2. `resource_graph_test.rs`: duplicate instance address → error; `for_each` list rejected (F2).
3. `safety_test.rs`: `prevent_destroy` blocks count/for_each shrink in plan, apply and destroy (F3).
4. Fake-provider ordering test for CBD old-object destroy after dependents (F5).
5. Injectable apply timeout test (F6), and the post-apply consistency test (F7).
6. Walker test: progress/start only after a permit, and skipped nodes reported (F8).
