# Design: OpenTofu parity for 0.10

Status: proposed. References are to `main` at 7a054a0 (v0.9.0 released, 0.9.1 in progress on
`worktree-agent-a7869a2f689c24cc6`, section 13.1). The interface commit (section 11.0) starts from
`main` after 0.9.1 has merged; 0.9.1 moves some of the lines cited here (8831e5e rewrites
`literal_bool`, so section 2's `parser.rs` references shift), and each track re-finds its lines on
that base. Ships
as 0.10.0, a minor release, through 0.10.0-rc.1 and then stable (section 12). The inputs are three
gap analyses written on 2026-12-21 against oxid 0.9.0 and OpenTofu 1.11.5: language (`L-` ids),
CLI, state and operations (`C-` ids), and a 201-configuration module corpus run (`corpus.csv`,
causes `R`, `B`, `C`). Every claim they make that this design relies on was checked against the
source; section 2 lists what was verified and section 15 where the source overrules them.

The rule from 0.9.0 still holds: **stable and reliable first**. 0.10 adds features, so each one is
the smallest version that makes real configurations run, and everything that could change
existing behaviour is named in the CHANGELOG's "Upgrading" notes.

**PRD (AGENTS.md step 1).** There is no separate PRD document for 0.10; this summary stands in
for it. *Problem:* 42 of 201 corpus configurations written for OpenTofu are refused by oxid, most
for constructs they never execute, and weekly operator workflows (`-replace`, refresh-only,
private registries, mirrors) are missing. *Users:* teams moving from OpenTofu 1.11, their CI
(including Atlantis), and agents driving oxid through `--json`. *Requirements with acceptance
criteria:* the "Done means" list and the success metrics of section 1, each item's tests in
sections 4 and 5. *Phases and gates:* interface commit, tracks, rc.1, stable (sections 11 and 12),
with the corpus gate of section 10.6 as a hard gate for stable.

## 1. Goals and non-goals

**Goal.** Configurations written for OpenTofu 1.11 that oxid refuses today, and that refuse for no
reason that matters to them, run in 0.10. The workflows that operators and CI use every week
(`-replace`, refresh-only, `-exclude`, private registries, mirrors, a shared provider cache,
`TF_LOG`) work as they do in OpenTofu. The commands of section 5.12 gain `--json`, and when one of
them fails it answers with a stable error code.

Done means:

1. **Lazy refusal (section 3).** No construct that OpenTofu 1.11 accepts at init is refused by
   oxid at parse or init because oxid cannot execute it. It is refused only by the plan that
   would execute it, before any change, naming the instance and the construct.
2. **Language.** Ephemeral variables and outputs (L-01), `local-exec` provisioners with
   `when = destroy`, `on_failure`, `quiet` and `self` (L-03, L-05), `check` blocks (L-06), `import`
   blocks with `for_each` (L-07), `lifecycle { enabled }` (L-13), `deprecated` warnings (L-16),
   `provider::terraform::` functions (L-14), `terraform.applying` (L-15), a clear refusal of
   early evaluation in `backend` (L-11) and per-path sensitive display in dynamic attributes
   (L-20) all match `tofu plan` and `tofu apply` on the fixtures of section 10.
3. **CLI and state.** `-replace` (C-01) with `taint`/`untaint` (C-02), `-refresh-only` and
   `refresh` (C-03), `-exclude`, `-exclude-file`, `-target-file` (L-17), `state replace-provider`
   (C-17), `import tfstate -` (C-30), harmless OpenTofu flags and `init -lockfile=readonly`
   (C-24).
4. **Providers.** Private provider registries with service discovery and credentials (C-13),
   `network_mirror` (C-11), and `plugin_cache_dir` / `TF_PLUGIN_CACHE_DIR` (C-12).
5. **Operations.** `TF_LOG` and `TF_LOG_PATH` (C-45), `encryption` blocks accepted and used to
   decrypt imported state (C-33), `OXID_PG_POOL_MAX` and `oxid state migrate` (C-46, C-47).
6. **Machine output.** `--json` on the commands listed in section 5.12, and a stable error object
   with a code on stdout whenever one of those commands fails with `--json` (C-25, C-26). The
   commands that have `--json` today keep their formats (section 5.12). `sync`,
   `state recover`, `state pending`, `blast-radius`, `graph` and `watch` keep text only in 0.10;
   `query --format json` and `state export` already print JSON and are unchanged.
7. **Distribution.** A multi-arch container image, keyless signatures, build provenance and an
   SBOM for every release (C-39, C-40), and an Atlantis guide (C-42).
8. **No schema migration.** The state schema stays at version 10, so 0.9.x and 0.10 clients can
   share one SQLite file or PostgreSQL schema during a rolling upgrade.
9. Every gate in AGENTS.md is green, and the corpus gate of section 10.6 passes.

**Success metrics.**

| Metric | 0.9.0 (corpus run of 2026-12-21) | 0.10 gate |
|---|---|---|
| Corpus configurations refused by oxid (the two "refused by oxid" buckets) | 42 of 201 | **at most 5** |
| Of the 23 configurations refused where OpenTofu plans and that 0.10 targets (provisioners, ephemeral, `check`) | 0 plan | **at least 20 plan** |
| Same plan as OpenTofu | 57 | **0.9.1 baseline plus at least 10**, and no configuration that matches on 0.9.1 stops matching |
| Wrong value without an error (P0) | 1 (B1, fixed in 0.9.1) | **0** |
| Crash, panic or hang | 0 | **0** |
| Canary secrets found in state, plan files, logs or OTEL after an ephemeral apply | n/a | **0** |

The 42 break down as provisioners 22, ephemeral variables or blocks 10, `lifecycle` strings 5
(B3), `check` 3, B2 1 and B4 1 (counted from `corpus.csv`). B2, B3 and B4 are fixed in 0.9.1, so
35 remain, and all 35 have a first blocker that 0.10 removes. One of them, secrets-manager's
`examples/complete` (case 46), is counted under provisioners: its first blocker is the
`provisioner` blocks of the lambda module's `package.tf`, and its second is an ephemeral resource
it opens, so it stays refused under lazy refusal (section 2). The "at most 5" counts it and allows
for second blockers behind the others that the run cannot see yet. The same-plan estimate is
low on purpose: most
of the unblocked lambda and rds examples read data sources at apply and will show the known C1
display difference.

**Non-goals (0.10).** Everything in section 13: ephemeral resources beyond the lazy refusal
(L-02), `remote-exec` and `file` provisioners and `connection` (L-04), override files (L-12),
`-generate-config-out` (L-08), Windows (C-38), `fmt` (C-04), `test` (C-06), `console` (C-05),
the `cloud` block (C-37, L-22), oxid state in S3 or GCS (C-36), cost estimation (C-52), an MCP
server (C-27), agent-mode guardrails (design 0004 section 3.4, including refusing deletes or
`local-exec` without a human), and any schema migration. 0.10 follows OpenTofu 1.11.5; 0.11
moves to 1.13 (section 17).

## 2. What is there today (verified on 7a054a0)

- **Parse-time refusals.** `src/hcl/parser.rs`:
  - `import` and `check` blocks: `:93-94`; `ephemeral` blocks fall to "unknown top-level block
    type": `:96`. The same refusal is in tf.json: `src/hcl/json_parser.rs:68`.
  - `terraform.encryption` and `terraform.cloud`: `:147`.
  - `provisioner` and `connection`, as a block and as a tf.json attribute: `:333-334`, `:356-357`.
  - `lifecycle` takes only literal bools (`literal_bool`, `:595-603`) and no `enabled` (`:537`);
    a module call's `lifecycle` is refused by name (`:869-871`).
  - A variable's or output's `ephemeral` is "not supported by oxid" (`:693`, `:768`), and
    `deprecated` is accepted and dropped (`:692`, `:767`).
  - Module `source` and `version` must be literals (`:812-814`).
  - `parse_backend_block` turns every argument into text with `expr_to_string` (`:164-189`), so
    `path = var.p` becomes the literal path `var.p` (L-11 confirmed).
  - Override files are refused when loaded (`src/hcl/mod.rs:90-95`).
- **Types waiting to be used.** `ResourceConfig.provisioners: Vec<ProvisionerConfig>` and
  `ProvisionerWhen` exist (`src/config/types.rs:177`, `:196-208`) and are always empty (the
  parser's literal at `parser.rs:383`, and `dag/validation.rs:339`, `:425`, `:459`,
  `engine.rs:7859`).
- **Evaluation.** `Marks` is a `u8` bitset with only `SENSITIVE = 1` (`src/cty/value.rs:12-16`).
  `ephemeralasnull` is the identity (`src/executor/functions.rs:2789`). `terraform.applying` and
  `self.*` are refused (`src/executor/eval.rs:1845-1847`, `:1852-1855`); `with_self` already binds
  `self` for postconditions (`eval.rs:754-757`), and `check_conditions` evaluates condition rules
  (`eval.rs:3505`). The built-in provider's functions are refused at
  `src/executor/provider_functions.rs:290`. `FnEnv` knows the phase (`functions.rs:49-52`).
- **Engine.**
  - `ResourceAction` is `engine.rs:29-38`; `PlannedChange` carries `action_reason` (`:181-185`)
    and holds its objects and configuration as `serde_json::Value` (`planned_state`,
    `prior_state`, `user_config`, `:101-185`), so marks are gone by then; the marked paths travel
    beside them as strings (`new_sensitive`, `sensitive_attrs`). `PlanSummary` is `:210-250`.
    `PlanSummary::has_changes` and its `Display` (`:253-280`) count creates, updates, deletes,
    replaces, forgets and moves only. `PlanSummary.variables` (`:1035-1042`) holds every root
    variable's resolved value and is part of the saved plan body.
  - `plan(workspace, backend, workspace_id, refresh, targets, destroy)` is `:457-465`. With
    targets, plan selects their dependencies (`Direction::Incoming`) and `plan -destroy` their
    dependents (`Outgoing`, `:533-536`).
  - Replace reasons are chosen at `:5079-5096` (`replace_because_tainted`,
    `replace_by_triggers`, `replace_because_cannot_update`), and a tainted row comes from
    `status = tainted` (`:8563`, `:8585`).
  - Targeting is `targeted_nodes` and `target_selects` (`:7309-7340`).
  - A create goes through `pm.apply_resource` (`:2278`, `create_instance` at `:8358`). Deletes
    take two paths. `destroy_instance` (`:8396`) is a replacement's destroy half: in place
    (`:2236`), from `deposed_executor` for create_before_destroy (`:3372`) and from
    `destroy_first_executor` (`:3561`). `destroy_executor` (`:7475`) does plain deletes and calls
    `pm.apply_resource` itself (`:7570`): apply's orphans (built at `:1758`) and
    `ResourceEngine::destroy` (`:2643`, over `state_graph`, built at `:2767`). An orphan is any
    row with no instance node (`orphan_rows`, `:7616-7631`): a removed block, but also `a[1]`
    after `count` drops from 2 to 1, a key dropped from `for_each`, and (section 4.5) a disabled
    instance, whose resource block still exists. Orphans get graph nodes only at apply
    (`add_orphans`, `:1748`), so the plan has no node for them.
  - None of the delete paths takes an evaluation context: `destroy_instance` gets the prior
    object, private data and `config_json`; `deposed_executor` (`:3357`) and
    `destroy_first_executor` (`:3531`) take the provider manager, the writer and their maps,
    and `Deposed` (`:3240`) holds only `old`, `private`, `config` and `marks`. `destroy_executor`
    already takes `var_defaults` and `scopes`.
  - `oxid destroy` (`cmd_destroy`, `main.rs:3473`) never calls `plan`: it selects with
    `destroy_addresses` (`destroy_addresses_in`, `engine.rs:7970`, the targets' dependents),
    refreshes with `refresh_for_destroy` (`:2849`) and calls `ResourceEngine::destroy`.
  - Write-only attributes are already split from the configuration (`take_write_only`,
    `src/executor/objchange.rs:217`, used at `engine.rs:842-845`).
  - State goes through `StateWriter` (`src/executor/journal.rs:289`). `commit` (`:370-418`)
    takes a `RowWrite` holding a `ResourceState` whose `attributes_json` is already a string,
    and `history_attributes: Option<&str>`. It keeps one open journal op per address: each commit
    clears the address's open op, and a commit with `then_destroy` opens the old object's
    `replace-destroy` op in the same transaction. Its writes are fenced by the run's locks
    (`StateBackend::commit_change`, `src/state/backend.rs:213`); `upsert_resource_checked`
    (`:144`) checks the row version only.
  - A failed commit runs after ApplyResourceChange: it builds an `UnsavedObject` with the full
    attributes (`journal.rs:43-80`, `commit`'s `Err` arm), and `state_write_failed`
    (`main.rs:2923-2950`) writes them to `<working dir>/errored-<run_id>.json`, or prints the
    same JSON to stderr when that write fails (`:2955`). `oxid state recover` writes only
    objects whose `write` is `upsert`.
  - Other writers bypass `StateWriter`: `store_outputs` (`main.rs:3160`, `set_output` at
    `:3383`), `save_upgraded_states` (`engine.rs:8438`, `upsert_resource_checked` at `:8529`),
    a move's `lifecycle.destroy` update (`:1670`) and `state recover` (`commit_change`,
    `main.rs:4383`, `:4405`).
  - Strings marked sensitive during evaluation are noted for the run's output masking
    (`note_run_secrets`, `eval.rs:821`). Masking happens only where error text is built:
    provider diagnostics and stderr in `protocol.rs` (`check_diagnostics_v5` and `_v6`,
    `:2060-2145`, stderr at `:541`) and `mask_error` (`eval.rs:895`). The log and OTEL layers
    (`src/telemetry.rs`) mask nothing, and errors built in `journal.rs` are not masked.
- **Providers.** The vendored protos have the ephemeral RPCs (`proto/tfplugin5.proto:347-350`,
  `proto/tfplugin6.proto:367-370`); `src/provider/protocol.rs` calls none of them. A provider on
  another host is fetched from `https://HOST/v1/providers/...` with no service discovery and no
  token (`src/provider/manager.rs:310`, `registry.rs:187`). Module installation has both
  (`src/config/module_install.rs:769-776`, `registry_token` at `:879`). The provider and config
  layers already import each other: `src/provider/install.rs:14` imports
  `config::module_install`, and `module_install.rs:24` imports `provider::registry`.
  `network_mirror` and `oci_mirror` parse and are refused when used (`src/provider/install.rs:94`,
  `:305-308`). The cache is per working directory,
  `.oxid/providers/<host>/<ns>/<type>/<version>/` (`src/provider/cache.rs:30-40`). oxid writes
  `.oxid-verified` (`cache.rs:12-16`) and the schema cache (written by `manager.rs:1031-1038`)
  into each package directory. Nothing reads `plugin_cache_dir` or `TF_PLUGIN_CACHE_DIR`.
- **CLI.** Accepted no-op flags are `-lock`, `-compact-warnings`, `-concise` (`src/main.rs:104-114`)
  and init's `-backend`, `-get`, `-reconfigure`, `-migrate-state`, `-force-copy` (`:137-175`).
  Any other unknown one-dash flag is "flag provided but not defined" (`tf_style_args`,
  `:593-660`). `plan` has no `-replace`, `-refresh-only`, `-exclude` or `-target-file`
  (`:176-206`). `import tfstate` reads a path only (`:482-487`, `:4647-4650`). `drift` never
  writes state (`cmd_drift`, `:6038-6312`). `--json` exists on plan, show, apply, destroy, output,
  validate, version and history; `state *`, `workspace *`, `providers`, `drift`, `import` and
  `init` have none. Their formats differ: `plan --json` prints one document; `validate --json`
  prints `tofu validate -json`'s `{valid, diagnostics}` (`cmd_validate`, `main.rs:6606-6660`);
  on show, apply, destroy, output, validate, version and history the flag is declared with
  `alias = "ui-json"` (`main.rs:213-390`), so `-json` there is OpenTofu's flag.
  There is no `src/agent/` module: design 0004's envelope and codes are not
  built, while its state part (migration 7 and 8: `runs.agent_id`, `error_code`, refused runs,
  `stored_masked`) is, and `state::error::Refused { code, message }` (`src/state/error.rs:47`)
  already carries a stable code for refusals. A command that fails with `-json` prints a
  diagnostic on stdout only when the UI stream is on (`json_ui::error`, `main.rs:884-889`);
  otherwise the error goes to stderr only. `-state`, `-state-out` and `-backup` are already
  refused as unknown flags. New modules are declared in both `src/lib.rs` and `src/main.rs`.
- **Saved plans.** `PlanFile { format, sha256, body }` and `SavedPlan` (`main.rs:2052-2075`) bind
  the oxid version, workspace, configuration, variables and lock file. `config_digest`
  (`main.rs:2093`) hashes every root variable's resolved value (`variable_values`, `:2157`), and
  `variable_digests` (`:2171`) stores a hash per variable. A plan from another oxid version is
  refused, so new fields need no compatibility path.
- **State.** Schema version 10 is the latest (`LATEST_VERSION`, `src/state/migration.rs:142`).
  `resources.provider_source` holds `hashicorp/aws[.alias]` or an imported
  `provider["<host>/hashicorp/aws"][.alias]` (`src/state/schema.rs:46`,
  `models.rs:73-85`). History actions are text constants (`models.rs:347-355`, `import` among
  them) and statuses include `tainted` (`models.rs:185-194`). PostgreSQL's pool is fixed at 10
  (`src/state/postgres.rs:298-299`); its timeouts and keepalives are `SET` after connecting
  (`:279-293`), but a schema other than `public` is selected with a startup parameter,
  `options=-c search_path=<schema>` (`with_search_path`, `:250-256`), and queries name tables
  unqualified. Locks use transaction-scoped advisory locks (`pg_advisory_xact_lock`, `:658`,
  `:1023`). Every client migrates on first use.
- **Remote state.** `fetch_remote_state` reads `s3` and points every other backend at a state
  pull (`src/state/remote.rs:28-36`; its hint says `terraform state pull`). Encrypted state is
  refused with a decrypt-first hint (`remote.rs:41-58`). `check_importable_tfstate`
  (`remote.rs:44`) is called from `main.rs:1558`, `:3434`, `:4662` and from
  `terraform_remote_state` (`src/executor/builtin_provider.rs:279`). The backend readers for
  `init` and `import tfstate` are `existing_tfstate` (`main.rs:1526`) and `check_state_imported`
  (`main.rs:1693`).
- **Logging.** `TF_LOG` is not read; design 0006 section 7.5 designed it and section 14.4
  deferred it, because CI that sets `TF_LOG` for OpenTofu would print unmasked provider stderr.
- **Release.** `.github/workflows/release.yml:21-41` builds linux gnu and musl (x86_64, aarch64)
  and macOS, writes `.sha256` files (`:89`) and updates a Homebrew tap. No image, signature,
  provenance or SBOM.
- **OpenTofu, checked on this machine** (tofu 1.11.5, scratch directory): a configuration with a
  `count = 0` resource holding a `remote-exec` provisioner, an unused `ephemeral = true` variable
  and the three `provider::terraform::` functions plans, while `oxid init` stops on
  "`ephemeral` is not supported by oxid". `encode_tfvars({b = 1, a = "s", l = [1, 2], m = {k =
  true}})` gives `a = "s"\nb = 1\nl = [1, 2]\nm = {\n  k = true\n}\n`, and `encode_expr({b = 1, a =
  "s"})` gives `{\n  a = "s"\n  b = 1\n}`.
- **OpenTofu 1.11.5, checked by the cold review.** `count = length(var.secret) > 0 ? 1 : 0` with
  an ephemeral `var.secret` plans; an ephemeral value in a check's `error_message` is only the
  warning "Error message refers to ephemeral values"; `for_each`, `enabled`, resource arguments
  and plain outputs refuse ephemeral values. A plan made with `-var e1=one` (ephemeral `e1`)
  applied with `-var e1=two`; only ephemeral variables without a default must be given at apply;
  plan JSON keeps a defaulted ephemeral variable's default and leaves out given values.
  `-replace` of an address not in state gives no warning. With both a trigger and `-replace`,
  the reason is `replace_by_triggers`. A blank line in `-target-file` or `-exclude-file` is an
  error ("Variable name required"); `#` comments are allowed. An ephemeral value in a
  `local-exec` suppresses the "Executing" line too: two "(output suppressed due to ephemeral value
  in config)" lines and no command; with `quiet = true` it prints "local-exec: Executing:
  Suppressed by quiet=true"; "Creation complete" is printed after the provisioners. When `count`
  drops from 2 to 1, `a[1]`'s destroy-time `local-exec` runs. A data source inside a `check` is
  always planned as a deferred read ("# data.X will be read during apply" and "# (config will be
  reloaded to verify a check block)"; plan JSON `actions: ["read"]`, `action_reason:
  "read_because_check_nested"`; `-detailed-exitcode` 2). A child module variable without
  `ephemeral = true` given an ephemeral value fails: "Error: Variable does not allow ephemeral
  value ... The value used for the variable "v" is ephemeral, but it is not configured to allow
  one." `chef`, `puppet` and other removed provisioners are refused at init.
- **The corpus module that needs an ephemeral resource** (terraform-aws-modules/secrets-manager
  2.2.0, `main.tf:130-136`) gates it with `count = var.create && var.create_secret_version &&
  var.create_random_password ? 1 : 0`, and `create_random_password` defaults to `false`
  (`variables.tf:169-173`). Its two readers are conditionals on the same variable
  (`main.tf:104`, `:117`). So with lazy refusal a caller that keeps the default plans without
  ephemeral resources: the atlantis example does. The module's own `examples/complete`
  (`main.tf:54`) sets `create_random_password = true`, so corpus case 46 opens one and stays
  refused in 0.10. (Checked by the cold review against the pinned module; the checkout is not
  kept in this repository.)

## 3. Lazy refusal

### 3.1 Rule

oxid refuses what it cannot do at the latest point that is still before any change: **the plan
that would execute it**. Parsing, `init`, `validate`, `graph` and every read-only command accept
any construct OpenTofu 1.11 accepts. A configuration that contains an unsupported construct but
never executes it plans and applies normally.

A refusal names the instance, the construct and its file and line, uses the `unsupported` error
code (section 7.2), and is raised by `plan` (and so by `apply`, which plans first) and by
`cmd_destroy`, which does not plan (section 2): it runs the same check on its selected addresses
after `destroy_addresses` and before `refresh_for_destroy`. A saved plan never contains a change
that needs an unsupported construct, so `apply plan.bin` cannot reach one.

### 3.2 Where each refusal moves

| Construct | 0.9 refuses at | 0.10 refuses when | Otherwise |
|---|---|---|---|
| `provisioner "remote-exec"` / `"file"` (create time) | parse | the plan creates the instance, or replaces it (its create half) | parsed and kept; never run |
| the same with `when = destroy` | parse | the plan deletes or replaces the instance and its resource block is still in the configuration (OpenTofu runs destroy-time provisioners only then), including an orphan whose block remains (`a[1]` after `count` drops, a dropped `for_each` key, a disabled instance), or the instance is deleted through a `removed` block that carries the provisioner | kept |
| `connection` block | parse | never on its own: only through the provisioners above | kept; unused by `local-exec`, as in OpenTofu |
| `ephemeral` resource block (L-02, section 4.10) | parse | the plan expands it to at least one instance, or its `count`, `for_each` or `enabled` is unknown at plan | zero instances: references see an empty tuple, as for `count = 0` |
| `provisioner` with an unknown type (`chef`, `puppet`) | parse | parse, unchanged: OpenTofu 1.11 refuses these at init, so oxid keeps refusing at parse with OpenTofu's text | n/a |
| `encryption` with `enforced = true` (section 5.9) | parse | a command that would write resource rows (`state`) or a plan file (`plan`), as section 5.9 lists | accepted, with one warning |
| a non-literal `backend` argument (L-11) | never (misread) | oxid reads that backend: `init` auto-import, `sync`, `import tfstate` without a path | ignored, as today, when the backend is not read |
| override files, `cloud`, labelled `dynamic` | parse or load | unchanged: these change what the configuration means, so ignoring them is wrong | refused at load, as today |

Not chosen: refusing at apply time, when the provisioner is about to run. A failure there leaves
a created object without its provisioner's work and a partly applied run. The plan knows every
create and delete, so it refuses earlier with the same information.

### 3.3 Implementation

- `src/hcl` parses each construct into the types of section 6 instead of bailing.
- The graph builder (`src/dag/resource_graph.rs`) records on each instance node what it carries
  that oxid cannot run (`unsupported: Vec<Unsupported { what, when, location }>`).
- **Destroy-time provisioners are found by base address, not by node.** An orphan has no
  instance node at plan (section 2), yet its resource block may still exist (`a[1]` after
  `count` drops, a dropped `for_each` key, `enabled = false`), or a `removed` block may name it.
  One helper in `engine.rs`, `destroy_provisioners(workspace, address) ->
  Option<DestroyProvisioners>`, strips the instance key, finds the resource block in its module
  (or else the `removed` block whose `from` matches), and returns its `when = destroy`
  provisioners with the instance key and module path. The refusal checks and the delete paths
  (section 4.2) both use it.
- `engine.rs` checks once, after every change is planned and before the plan is returned or
  saved (`refuse_unsupported(&plan, &graph, &workspace)`): a create or replace of an instance
  whose node holds a create-time entry fails the plan, and so does every `Delete` or `Replace`
  (orphans included) whose `destroy_provisioners` holds a type other than `local-exec`, except
  a tainted instance's replacement (`replace_because_tainted`) and a `create_before_destroy`
  replacement's old object, which
  run no destroy-time provisioners (4.2).
- **Ephemeral resources are refused at expansion,** in the graph builder of a plan (B), not after
  the whole plan: an expansion to at least one instance, or a `count`, `for_each` or `enabled`
  unknown at plan, fails there. Otherwise a reference to it (from a resource, or from provider
  configuration) would fail first with an unrelated error. `validate` and `graph` build without
  refusing (section 3.1).
- `cmd_destroy` calls the same check (`refuse_unsupported_destroy(&workspace, &to_destroy)`, over
  `destroy_provisioners` of each selected address, so a `removed` block's provisioners are
  checked too) and records a `refused` run on failure, as its other refusals do.
- The refusal is one error listing every instance (sorted), so a user fixes them in one pass.

**Tests.** A provisioner of each refused kind behind `count = 0`, behind `count = 1` with the
instance already in state and unchanged (no refusal), on a create (refused, nothing changed, no
run row other than the `refused` one), on `plan -destroy` and on `oxid destroy` (both refused,
nothing deleted), and with the resource block removed from the configuration (destroy plans,
provisioner skipped, as OpenTofu); a `remote-exec` with `when = destroy` on `a` when `count`
drops from 2 to 1 and when `enabled` turns false (both refused at plan: the block remains), and in
a `removed` block (refused at plan and by `oxid destroy`); an `ephemeral` block
with `count = 0` read through a false
conditional (plans, matches `tofu plan`), with `count = 1` and with an unknown `count` (both
refused at plan, nothing changed). Every case compared with `tofu plan` where tofu plans.

## 4. Language

Each item: OpenTofu's behaviour (docs, and `tofu` runs for the fixtures), oxid today, the design,
safety, tests, effort and track (section 11). Docs are cited at
`https://opentofu.org/docs/v1.11/...`, the version oxid follows.

### 4.1 Ephemeral variables and outputs (L-01)

- **OpenTofu.** `variable { ephemeral = true }` and a child module's `output { ephemeral = true }`
  ([ephemerality](https://opentofu.org/docs/v1.11/language/ephemerality/)). An ephemeral value may
  flow only into write-only attributes, provider configuration, provisioner and connection
  configuration, other ephemeral variables and outputs, locals, `count` (tofu 1.11.5 plans
  `count = length(var.secret) > 0 ? 1 : 0`) and `ephemeralasnull()`. In a check's
  `error_message` it is the warning "Error message refers to ephemeral values". In `for_each`,
  `enabled`, a resource argument, a plain output or a child module variable not declared
  `ephemeral = true` ("Variable does not allow ephemeral value", section 2) it is an error.
  Ephemeral values are never
  written to state or the plan file; at saved-plan apply, ephemeral variables without a default
  must be given again, and a value other than the plan's is accepted (section 2). A root module
  output cannot be ephemeral.
- **oxid today.** Refused at parse (`parser.rs:693`, `:768`). The write-only attributes they feed
  already work (`take_write_only`).
- **Design.**
  - `src/cty/value.rs`: `Marks::EPHEMERAL = Marks(2)`. Marks are already a bitset that
    `union`, `marked_paths` and `mark_paths` combine, and design 0003 section 4.4's propagation
    applies unchanged: an expression reading an ephemeral value is ephemeral.
  - `src/config/types.rs`, `src/hcl/parser.rs`: `VariableConfig.ephemeral` and
    `OutputConfig.ephemeral`, constant bools as `sensitive` is (`constant_bool`). A root output
    with `ephemeral = true` is refused at load, with OpenTofu's message.
  - `src/executor/eval.rs`: an ephemeral variable is bound with the mark; a child output declared
    ephemeral keeps it; `ephemeralasnull` turns any value with the mark into a typed null of its
    type (paths without the mark keep their value, as OpenTofu does for collections). A module
    call argument with the mark, bound to a child variable without `ephemeral = true`, fails at
    binding with OpenTofu's "Variable does not allow ephemeral value" and its detail (section 2),
    naming the module call and the variable.
  - `src/executor/engine.rs`: one check, `check_ephemeral(value, sink)`, at every sink that
    outlives the run, on the typed value before it becomes JSON. A mark on any path of: a
    resource or data source configuration except a write-only path of the schema (checked on the
    typed `user_config` before `to_json`); `for_each`; `enabled`; a non-ephemeral output is
    OpenTofu's error, with the address and the attribute. An `import` block's `id` and
    `for_each` follow tofu, confirmed in the test. A mark in a check's `error_message` is
    OpenTofu's warning, and the message is not shown. `count`, provider configuration and
    `local-exec` configuration are allowed: they are evaluated each run and not stored.
  - **Ephemeral paths travel with the change.** As `new_sensitive` does for sensitive marks,
    `PlannedChange.ephemeral_paths: Vec<String>` carries the paths that held an ephemeral mark
    (always write-only paths once the sink check passed).
  - **Defence in depth: a byte scan.** Every ephemeral string value is noted for the run, as
    sensitive ones are (`note_run_secrets`, `eval.rs:821`), in a second list.
    `assert_no_ephemeral_bytes(&str)` fails when a noted value is found, as shown or JSON-escaped
    (as `mask_text` matches, `eval.rs:908`). Values shorter than 8 bytes are not scanned, so a
    short value such as `true` cannot trip it; the path check covers those.
  - **Both checks run before the provider is called.** A check at `StateWriter::commit` would run
    after ApplyResourceChange (section 2): a trip there is a partial apply, and the failed
    commit's `UnsavedObject` would carry the secret into the errored file. So for every change,
    before `writer.provider_apply` (the create, update, replace-create and delete paths of
    `engine.rs`), the path check runs on the planned object and the plan's `user_config` (write-only
    paths already null, `take_write_only`), and the byte scan on their JSON. A trip refuses the
    instance before anything is sent, as an internal error naming the address. A byte-scan trip
    can be a false one (an unrelated state value of 8 bytes or more equal to an ephemeral
    string); it stops the run before a change, never after.
  - **The writers scan again** (the provider's answer is new data): `StateWriter::commit` (on
    `attributes_json` and `history_attributes`), `record_deposed`, the journal's `planned_json`,
    the plan-file writer (`main.rs`, on the serialized body), and the writers that bypass
    `StateWriter` (section 2): `store_outputs`'s `set_output`, `save_upgraded_states`, the move
    update at `engine.rs:1670` and `state recover`. A trip at a writer means the provider returned
    an ephemeral value in its new state. The row is not written, and the `UnsavedObject` that
    `commit`'s `Err` arm builds has every matched byte replaced by `(ephemeral value removed)` and
    `write = "none"`, with an error naming `oxid import resource`, so neither the errored file nor
    its stderr fallback (`main.rs:2955`, which prints the same objects) holds the value, and
    `state recover` never writes a redacted object.
  - **Masking.** Ephemeral values are noted with the run's secrets, so the places that mask today
    mask them too: provider diagnostics and stderr (`protocol.rs`) and `mask_error`, which cover
    the error shown and `runs.error_message`. The log and OTEL layers mask nothing themselves
    (section 2); what they carry is safe because every event that holds text from a provider is
    built from that masked text, and oxid's own events hold addresses and counts, never values.
    An error built elsewhere that embeds a value would reach the logs unmasked; 0.10 adds none,
    and the canary test (section 10.4) checks the log file and OTEL export.
  - **Saved plans.** `SavedPlan.ephemeral_variables: Vec<String>` holds the names, never the
    values. `variable_values` (`main.rs:2157`) leaves ephemeral variables out, so neither
    `config_digest` nor `variable_digests` holds a hash of a secret, and a value that changed
    since the plan does not make it stale. `PlanSummary.variables` (`engine.rs:1035-1042`, the
    saved plan body and plan JSON's `variables`) leaves out an ephemeral variable whose value was
    given and keeps one that used its default, with the default value, as `tofu show -json`
    does. `apply plan.bin` requires each ephemeral variable without a default to be set again
    (`-var`, `-var-file`, `TF_VAR_*`) and refuses with the names otherwise; one with a default
    takes the value given at apply or its default.
- **Safety.** A missed sink stores a secret. The path check and the byte scan before the provider
  call turn that into a refusal before any change, the writers' scan catches what a provider
  returns, and the canary test of section 10.4 checks the database (outputs table included), the
  plan file, the errored file, the `--log-file`, OTEL logs and the journal. No schema change.
- **Tests.** `tests/ephemeral_test.rs`: rds's `password_wo` shape (ephemeral variable into a
  `_wo` attribute through a module; plan, apply, re-plan with no changes, the canary nowhere);
  each forbidden sink refused with tofu's text, including a child module variable without
  `ephemeral = true` ("Variable does not allow ephemeral value"); `count` from an ephemeral
  value (plans); a
  check's `error_message` (warning); `ephemeralasnull`; a saved plan applied with the variable,
  with a different value (applies, not stale), without it (refused when it has no default, the
  default used when it has one); the saved plan file and plan JSON hold no hash or value of a
  given ephemeral variable; a root ephemeral output refused; the pre-apply scan refusing a
  change that a planted bug lets through (test-only fault), with nothing sent to the provider and
  no row or errored file written; a provider answer holding the value (test-only fault) failing
  the commit, with the errored file and its stderr fallback holding the redacted object and
  `state recover` not writing it; an output and a moved row holding the value (refused). The
  corpus rds, rds-aurora and keyvault configurations plan.
- **Effort and track.** 6.5 days: parse (A), marks, binding and the child variable sink (B),
  sinks, path list, the pre-apply and writer scans and the redaction (C1; the interface commit
  places the scan calls in `main.rs`'s plan-file writer, `store_outputs` and `state recover`),
  `variable_values` and saved-plan apply (E1).

### 4.2 `local-exec` provisioners (L-03, L-05)

- **OpenTofu.** `provisioner "local-exec" { command, interpreter, working_dir, environment,
  quiet }` with the meta-arguments `when = create | destroy` and `on_failure = fail | continue`
  ([provisioners](https://opentofu.org/docs/v1.11/language/resources/provisioners/syntax/),
  [local-exec](https://opentofu.org/docs/v1.11/language/resources/provisioners/local-exec/)).
  Create-time provisioners run after the object is created (not after an update), in order. A
  failure with `on_failure = fail` taints the instance and fails the apply; with `continue` it is
  a warning. Destroy-time provisioners run before the object is deleted, only while the resource
  block is in the configuration (so they run for `a[1]` when `count` drops from 2 to 1), and a
  failure stops the delete. They do not run for a tainted object, nor for a deposed one (the old
  object of a `create_before_destroy` replacement): checked against tofu 1.11.5 by track C1,
  which overrules this design's first draft. `self` is the instance's own
  object. `quiet = true` prints "local-exec: Executing: Suppressed by quiet=true" instead of the
  command (output is still shown); output is replaced by "(output suppressed due to sensitive
  value in config)" when the configuration holds a sensitive value. With an ephemeral value the
  "Executing" line is suppressed too: two "(output suppressed due to ephemeral value in config)"
  lines and no command. "Creation complete" is printed after the create-time
  provisioners, and postconditions are evaluated after them. A destroy-time provisioner may
  reference only `self`, `count.index` and `each.key` ("Invalid reference from destroy
  provisioner" at validate). A `removed` block may carry destroy-time provisioners.
- **oxid today.** Refused at parse. The corpus's core module code uses only `local-exec`, three
  times with `interpreter` and once with `quiet` (terraform-aws-modules/lambda `package.tf`,
  default on); 22 of the 42 refused configurations stop here.
- **Design.**
  - **Parse** (`parser.rs`, `json_parser.rs`): `ProvisionerConfig { provisioner_type, config,
    when, on_failure, connection, location }`, in source order; the `removed` block takes
    `provisioner` blocks with `when = destroy` only (`parse_removed_block`, `parser.rs:938`).
    `self` is allowed only inside provisioner and connection configuration (and postconditions,
    as today).
  - **Graph** (`resource_graph.rs`, track B): references in provisioner and connection
    configuration become dependency edges, as attribute references do (`:765-775`) and in
    `direct_managed_references` (`:2266`); a `local-exec` reading `aws_s3_bucket.b.arn` runs after
    that bucket is applied. `dag/validation.rs` refuses any other reference in a destroy-time
    provisioner with OpenTofu's "Invalid reference from destroy provisioner".
  - **New `src/executor/provisioner.rs`** (one responsibility: run a `local-exec`):
    `run_local_exec(address, cfg: &LocalExec, quiet_output: bool) -> Result<()>` with
    `tokio::process::Command`. `interpreter` defaults to `["/bin/sh", "-c"]`. The environment is
    the parent's with `provenance::child_env`'s changes (OTEL collector headers removed, design
    0006 section 5.4, and `TF_APPEND_USER_AGENT` tagged, which the child inherits), plus
    `environment`; `working_dir` relative to the working directory. `OXID_DATABASE_URL`,
    `OXID_DATABASE_SCHEMA` and `OXID_STATE_ENCRYPTION_KEY` are kept. Removing them would be
    hygiene, not a fence: the child runs as the same user and can open `./oxid.db`, `PG*`
    variables or `~/.pgpass`, and a nested `oxid output -json` without `OXID_DATABASE_URL` would
    silently open a fresh SQLite file (`resolve_backend_config`, `main.rs:922-934`). The fence is
    the run's locks: a nested oxid is its own run, and one that touches an address this run holds
    is refused (`lock_held`). `docs/state-and-safety.md` says so (track O). Output streams line by
    line, prefixed `<address> (local-exec):` as OpenTofu prints it, and goes through the same
    masking as other output (`Secrets`). It is replaced by OpenTofu's "(output suppressed due to
    sensitive value in config)" when the evaluated configuration holds a sensitive mark; with an
    ephemeral mark the "Executing" line and the output are each replaced by "(output suppressed
    due to ephemeral value in config)"; with `quiet` the command line is replaced by "local-exec:
    Executing: Suppressed by quiet=true". The child is in its own process group and killed on
    interrupt.
  - **Create-time order and crash safety** (`engine.rs`, the create and replace-create paths at
    `:2262` and `:2278`): after ApplyResourceChange succeeds for a create, the new object is
    saved with `status = tainted` first; the provisioners run with `self` bound to it
    (`EvalContext::with_self`); when all succeed (or fail with `continue`), the row is saved again
    as `created`, then postconditions are evaluated and "Creation complete" is printed, in
    OpenTofu's order. A crash or kill in between leaves a tainted row, so the next apply replaces
    the object and runs its provisioners again, which is what OpenTofu's taint on failure means.
    The extra write happens only for instances that have create-time provisioners.
  - **The journal across the two writes.** `StateWriter::commit` keeps one open op per address
    and clears it on the next commit (section 2). For a create_before_destroy replacement the
    first (tainted) commit carries `then_destroy` and opens the old object's `replace-destroy`
    op; a plain second commit would clear it before `deposed_executor` (`engine.rs:3357`)
    destroys the old object, and a crash then would leak it. So the second write is
    `StateWriter::commit_keep_open(address, write, history_action, history_attributes)`, which
    writes the row through the same fenced `commit_change` and leaves the address's open op (and
    `ops` entry) as it is. The old object's op is cleared only by its destroy, as today.
  - **create_before_destroy and a failed provisioner.** OpenTofu keeps the old object deposed and
    the new one tainted. oxid has no deposed objects and reuses its kept-object path: the
    replacement registers its old object as after any create, then fails the instance, so its
    old-object node does not destroy it and `keep_deposed` (`engine.rs:3594`) records it
    (`record_deposed`, history `deposed`) with the existing error that it must be removed
    manually and is listed as a pending replace-destroy (its op is still open, see above). With
    `on_failure = continue` the replacement proceeds and the old object is destroyed.
  - **Destroy-time.** Before the delete, with `self` from the stored object, when
    `destroy_provisioners(workspace, address)` (section 3.3) finds them and `lifecycle { destroy =
    false }` does not forget the object, in both delete paths of section 2: `destroy_instance`
    (the three replacement callers) and `destroy_executor` (apply's orphans and
    `ResourceEngine::destroy`, so `oxid destroy` runs them). The lookup is by base address, so an
    orphan whose block remains (`a[1]` after `count` drops, a dropped `for_each` key, `enabled =
    false`) runs its block's provisioners, an orphan deleted through a `removed` block runs that
    block's, and one whose block is gone with no `removed` block runs none. As in OpenTofu, a
    tainted object runs none (`run_destroy_provisioners` skips a tainted stored object) and
    neither does a deposed one, a `create_before_destroy` replacement's old object destroyed by
    `deposed_executor`. `refuse_unsupported` leaves out a `replace_because_tainted`
    replacement and a create_before_destroy's old object; a tainted orphan, and the destroy
    command's check, are still refused (the safe side). A failure with `fail`
    keeps the row and fails that instance (its dependents are skipped, as for any failed delete).
  - **What the delete paths are given** (none takes an evaluation context today, section 2). The
    interface commit adds `DestroyProvisioners { provisioners: Vec<ProvisionerConfig>, key:
    the instance key, module_path: String, module_dir: PathBuf }` and threads it, empty, through
    every delete path: `destroy_instance(.., prov: Option<&DestroyProvisioners>)`; `Deposed`
    gains `prov: Option<DestroyProvisioners>`, filled where the replacement registers its old
    object; `deposed_executor`, `destroy_first_executor` and `destroy_executor` gain `prov:
    Arc<HashMap<String, DestroyProvisioners>>` (by address, built with `destroy_provisioners`).
    That is enough because OpenTofu allows a destroy-time provisioner only `self`, `count.index`
    and `each.key` (plus `path.*` and functions): the provisioner's `EvalContext` is built from
    the stored object (`self`), the key, and the module path and directory, with no variables
    or other resources.
  - **What the walk counts.** A provisioner runs inside its instance's node task, under the
    instance's lock and the parallelism semaphore. The run's result for the instance is `failed`
    when a provisioner fails it.
  - **Plan.** No change to the plan text or actions, as in OpenTofu. Plan JSON's `configuration`
    gains each resource's `provisioners` (type and expressions), as `tofu show -json` writes it.
  - **UI stream.** `-json` gains OpenTofu's `provision_start`, `provision_progress`,
    `provision_complete` and `provision_errored` messages (`src/output/json_ui.rs`).
  - **Provenance.** Each run of a provisioner logs `resource.provisioner.start`, `.complete` and
    `.failed` events (address, type, `when`, exit status; never the command or its output), which
    the `--log-file` and OTEL log layers already carry.
- **Safety.** `local-exec` runs a program the configuration names. oxid already treats the
  configuration as trusted in practice (`templatefile`, `external` data sources, provider
  binaries it names), but `docs/state-and-safety.md` does not say so yet: track O adds it, with
  a warning for agent setups (section 8, item 3). In 0.10 `local-exec` runs for agents too;
  guardrails come in 0.11 (section 17). The tainted-first write is what keeps a crash from
  forgetting a provisioner. No schema change: the `tainted` status exists.
- **Tests.** `tests/provisioner_test.rs`, through the CLI with `null_resource` and
  `terraform_data`: create-time runs once and not on update; order of several; `self.id` and
  `self.triggers`; `interpreter`, `environment`, `working_dir`; `quiet`; output suppression with a
  sensitive variable; `on_failure = fail` taints and the next plan replaces (`-/+`, "tainted");
  `continue` warns; postconditions see the provisioners' effects (evaluated after them);
  destroy-time on `oxid destroy`, on an orphan's delete in apply, and on a replace's destroy half
  (in place and destroy-first; none for a create_before_destroy's old object or a tainted
  object, as tofu); on `a[1]` when `count` drops from 2 to 1,
  on a dropped `for_each` key and on `enabled = false` (each runs, compared with `tofu apply`);
  skipped when the block is removed; in a `removed` block; a
  destroy-time reference other than `self`, `count.index`, `each.key` refused at validate; a
  provisioner reading another resource runs after it (graph edge); a kill between create and
  provisioner (fault injection through `OXID_TEST_FAULT`) leaves a tainted row; with
  `create_before_destroy`, a kill between the two writes leaves the old object's
  `replace-destroy` op open (the next plan lists it, nothing leaks), and a failing provisioner
  keeps the old object as `deposed` with the manual-removal error; the child's environment has
  no OTEL collector headers, and a nested `oxid output -json` in it reads this workspace's
  outputs (SQLite and PostgreSQL); a child process killed on Ctrl-C. Text
  (including the suppressed and `quiet` lines and "Creation complete" after the provisioners)
  and state compared with `tofu apply` on the same fixture. The corpus lambda configurations
  plan.
- **Effort and track.** 9 days (the base-address lookup, `removed` blocks and the new delete-path
  parameters add 1.5 to the first estimate): parse (A), `self` scope, provisioner edges and the
  destroy reference rule (B), runner, `destroy_provisioners`, both delete paths and their new
  parameters, `commit_keep_open` and the CBD cases (C1), `refuse_unsupported_destroy` in
  `cmd_destroy` (E1), UI messages (D).

### 4.3 `check` blocks (L-06)

- **OpenTofu.** `check "name" { data "t" "n" {...} assert { condition, error_message } }`
  ([checks](https://opentofu.org/docs/v1.11/language/checks/)), allowed in any module. Assertions
  are evaluated after plan, on planned values, and after apply. A failed assertion is a
  **warning**, never an error, and so is an error reading the scoped data source. An assertion
  that depends on unknown values is reported as "known after apply". The scoped data source cannot
  be referenced from outside its check, and it is always planned as a deferred read (section 2):
  "# data.X will be read during apply" with "# (config will be reloaded to verify a check
  block)", plan JSON `actions: ["read"]` and `action_reason: "read_because_check_nested"`, so
  `-detailed-exitcode` returns 2.
- **oxid today.** Refused (`parser.rs:93`, `json_parser.rs:68`). Blocks Azure/aks (2
  configurations) and cloudposse/eks-cluster.
- **Design.**
  - `WorkspaceConfig.checks: Vec<CheckBlock { name, data: Option<ResourceConfig>, asserts:
    Vec<ValidationRule> }>` (a check takes at most one scoped data source, refused otherwise as
    OpenTofu does).
  - Graph: the scoped data source is a `DataSource` node with `scoped_check: Some(name)`; a
    reference to it from outside the check fails at load. Each check is a `DagNode::Check`
    leaf, after everything its asserts read.
  - Engine: the scoped data source is read at plan when its configuration is known, so the
    asserts get a plan-time result, and is always planned as a `Read` change with
    `action_reason: "read_because_check_nested"`, read again at apply, where the asserts run
    again. These changes count in `PlanSummary::has_changes` (as `check_reads`, beside 4.4's
    `imports`), so a plan whose only change is a check read is not "No changes." and
    `-detailed-exitcode` returns 2, as tofu; the summary line is compared with tofu's. A scoped
    read's error becomes a warning ("Warning: ..." with the provider's diagnostic) and the check's
    asserts are not evaluated. `check_conditions` runs the asserts in a warning
    mode that returns failures instead of failing; failures are printed as OpenTofu's
    "Check block assertion failed" warnings after the plan and after the apply. An
    `error_message` that reads an ephemeral value adds OpenTofu's warning "Error message refers
    to ephemeral values" and is not printed (4.1).
  - Plan JSON gains `checks` (per check: address, `status` pass, fail or unknown, and failure
    messages), compared with `tofu show -json`. Nothing is stored in state.
- **Safety.** A check can never fail a run: the test plants a failing assertion and a failing
  scoped read and checks the exit status is 0 without `-detailed-exitcode` (2 with it, since a
  check with a scoped data source always plans a read).
- **Tests.** `tests/check_block_test.rs`: pass, fail, unknown at plan and known at apply, a scoped
  data source error, a check in a child module, a reference to the scoped data from outside
  (refused), tf.json; a check with a scoped data source and nothing else to change (the deferred
  read with its two comment lines, `read_because_check_nested` in plan JSON, exit 2 with
  `-detailed-exitcode`), and a check with asserts only (no data source, "No changes.", exit 0);
  human text and plan JSON against `tofu`. The three corpus configurations.
- **Effort and track.** 3.5 days: A, B, C2 (the deferred read and its count, and
  `PlanSummary`'s `Display`), D (the read text and plan JSON).

### 4.4 `import` blocks (L-07)

- **OpenTofu.** `import { to = ADDRESS, id = EXPR, for_each = EXPR, provider = REF }` in the
  root module only ([import](https://opentofu.org/docs/v1.11/language/import/)). `id` and
  `for_each` must be known at plan; `to` may use `each.key` and `each.value` in its index and can
  name an instance in a module. The plan imports the object (ImportResourceState, then
  ReadResource), plans the configuration against it and shows `# x will be imported`
  (`Plan: N to import, ...`). Apply persists it. A target already in state is not imported again.
  The target's configuration must exist (oxid has no `-generate-config-out`, section 13).
- **oxid today.** Refused at parse. `oxid import ADDRESS ID` already does ImportResourceState and
  ReadResource (`main.rs:4640`, `protocol.rs:1341`) and records a run (design 0006).
- **Design.**
  - Parse into `WorkspaceConfig.imports: Vec<ImportBlock { to: Expression, id: Expression,
    for_each: Option<Expression>, provider: Option<String> }>`; in a child module it is refused
    (OpenTofu refuses it too, AVM operationalinsights is "refused by both" in the corpus).
    `identity` is refused as OpenTofu 1.11 refuses it.
  - Graph (`resource_graph.rs`): expand each block (`for_each` with the same evaluator as
    resources), evaluate `to` to an instance address and `id` to a known string, and attach the
    id to that instance node. What `id` and `for_each` reference becomes dependency edges into
    that node, as for any expression. Two blocks naming one address, an id that is unknown, or
    an address that the configuration does not expand fail the plan with OpenTofu's messages.
  - Engine (`plan`): for an instance with an import id and no state row, import and read before
    planning it, and plan from the read object as prior state (refresh skipped for it: the read is
    the refresh). An import that returns more than one object, or none, is refused (as `oxid
    import` refuses). The change gets `importing: Some(Importing { id })`, any action
    (`NoOp`, `Update`, `Replace`), and the summary counts `imports`. With a state row, the block
    is ignored.
  - **Counting.** `PlanSummary::has_changes` (`engine.rs:253`) today counts only resource
    actions and moves, so an import-only plan would print "No changes." and apply nothing. It
    gains `imports` (and 4.3's `check_reads`). `PlanSummary`'s `Display` (`engine.rs:258`, so
    C2 changes it, not D) prints OpenTofu's `Plan: N to import, A to add, C to change, D to
    destroy.` when `imports > 0`, and `-detailed-exitcode` returns 2 for an import-only plan.
  - Apply: write the imported row first through `StateWriter::commit` (history action `import`,
    with the run id), then apply the change if there is one. A change with `importing` and action
    `NoOp` is not skipped by the walk: its row is written and nothing is sent to the provider. A
    saved plan carries the imported prior state; at apply, a row that now exists at the address
    makes the plan stale (`plan_stale`).
  - `-target`: a block whose target is not selected is not imported. `plan -destroy` ignores
    import blocks (to be confirmed against `tofu plan -destroy` in the test).
  - Locks: the target address is locked like any changed instance.
- **Safety.** Import adopts a real object into state, so the same checks as `oxid import` apply:
  the address is free, the provider returns exactly one object, and the write is fenced by the
  run's lock and the row version (`commit_change`). Plan text never shows a sensitive attribute the
  read returns (marks from the schema, as for refresh).
- **Tests.** `tests/import_block_test.rs` with `random` (importable by id) and `terraform_data`:
  plain, `for_each` over a map, into a module instance, an import-only plan (no other change:
  "N to import", exit 2 with `-detailed-exitcode`, apply writes the row), an import that also
  updates, an `id` read from another resource (ordered after it), an existing row (no-op), a
  missing configuration, a duplicate target, an unknown id, a saved plan applied
  and a stale saved plan; human text and plan JSON (`importing`) against `tofu`.
- **Effort and track.** 5 days: A, B, C2 (including the summary line), D (`# x will be imported`
  and plan JSON's `importing`).

### 4.5 `lifecycle { enabled }` (L-13)

- **OpenTofu 1.11.**
  [`enabled`](https://opentofu.org/docs/v1.11/language/meta-arguments/enabled/) takes a bool known
  at plan on resources, data sources and module calls. The object has one instance **without a
  key** when true, none when false, and a disabled object evaluates to `null`. It cannot be used
  with `count` or `for_each`.
- **oxid today.** "unknown lifecycle argument `enabled`" and the module call's lifecycle refused
  by name (`parser.rs:537`, `:869-871`).
- **Design.** `LifecycleConfig.enabled` and `ModuleRef.enabled` (`Option<Expression>`); the module
  call's `lifecycle` block accepts only `enabled`. Expansion (`resource_graph.rs`) treats it as a
  `count` that yields zero or one instance with `index: None`, so it follows `count`'s rules for
  values known at plan, including design 0005's planned-value expansion. What `enabled` reads
  becomes dependency edges, as `count`'s references do (`resource_graph.rs:770`). A reference to
  a disabled object is a typed null (`eval.rs`). An instance that turns disabled is an orphan
  and is deleted through the existing orphan path; its block remains, so its destroy-time
  provisioners run (4.2). With `count` or `for_each` it is refused at load.
- **Safety.** Moving from `count = x ? 1 : 0` to `enabled` changes the address (`a[0]` to `a`), as
  in OpenTofu; without a `moved` block that is a delete and a create, which the plan shows. The
  CHANGELOG says so.
- **Tests.** Resource, data source and module call, true and false, flipping to false (delete),
  a disabled resource's attribute read through `try`, combined with `count` (refused), the
  `moved` from `a[0]`; against `tofu`.
- **Effort and track.** 2 days: A, B.

### 4.6 `deprecated` warnings (L-16)

- **OpenTofu 1.10+.** `deprecated = "message"` on variables and outputs
  ([variables](https://opentofu.org/docs/v1.11/language/values/variables/),
  [outputs](https://opentofu.org/docs/v1.11/language/values/outputs/)). Setting a deprecated root
  variable warns "Deprecated variable used from the root module"; a module call passing a value to
  a deprecated child variable warns; a reference to a deprecated child output warns "Value derived
  from a deprecated source". `-deprecation=module:all|local|none` filters the module warnings.
- **oxid today.** Accepted and dropped (`parser.rs:692`, `:767`).
- **Design.** Store the message (`VariableConfig.deprecated`, `OutputConfig.deprecated`). Warnings
  are collected while the configuration is evaluated (the caller's argument, the reference to
  `module.x.o`) and printed once each, deduplicated, after plan, with OpenTofu's summary and
  detail. `-deprecation` is honoured (section 5.6); `local` means module calls whose source is a
  relative path.
- **Tests.** Each of the three warnings and the three `-deprecation` values against `tofu plan`.
- **Effort and track.** 1.5 days: A, B, E1.

### 4.7 `provider::terraform::` functions (L-14)

- **OpenTofu.** `encode_tfvars`, `decode_tfvars` and `encode_expr`, available when
  `required_providers` names `terraform.io/builtin/terraform`.
- **oxid today.** Refused at `provider_functions.rs:290`.
- **Design.** In `src/executor/builtin_provider.rs`: `decode_tfvars` parses with the existing
  tfvars loader and refuses non-constant content; `encode_tfvars` and `encode_expr` print an HCL
  body and expression in OpenTofu's layout (keys sorted, two-space indent, lists inline, nested
  objects on their own lines, as shown in section 2). Unknown arguments give unknown results.
- **Tests.** Cases added to `tests/fixtures/functions/cases.txt`, captured from `tofu console`
  (strings with escapes and templates markers, numbers, null, nested lists of objects, sets,
  empty collections, keys that need quoting).
- **Effort and track.** 1.5 days: B.

### 4.8 `terraform.applying` (L-15)

- **OpenTofu.** An ephemeral bool, true during apply (and destroy), false during plan; usable only
  where ephemeral values are.
- **Design.** `eval.rs:1845`: `Bool(phase == Apply)` with `Marks::EPHEMERAL`, from the phase
  `FnEnv` already has. The sink check of 4.1 then refuses it in a plain output, as OpenTofu does.
- **Tests.** In provider configuration and a `local-exec` environment (true at apply); in a plain
  output (refused with tofu's text). 0.5 day: B.

### 4.9 Early evaluation in `backend` refused clearly (L-11)

- **OpenTofu.** Backend arguments may read variables and locals (early evaluation).
- **oxid.** oxid reads a backend only to import Terraform state (`init`, `sync`, `import tfstate`
  without a path). Today a non-literal argument becomes its source text (`parser.rs:164-189`), so
  the import silently looks in the wrong place.
- **Design.** `parse_backend_block` records the names of non-literal arguments
  (`BackendConfig::non_literal: Vec<String>`). `fetch_remote_state` and the local-path lookup
  refuse when one of the arguments they use is non-literal: "backend \"s3\": `bucket` reads
  `var.b`; oxid does not evaluate backend settings. Import the state yourself: `tofu state pull |
  oxid import tfstate -`". A configuration whose backend is never read is unaffected (section 3).
  Evaluating backend settings is later, with early evaluation (section 13).
  **As built** (E1): `init` with a `local` backend whose `path` is non-literal does not refuse.
  It prints that message as a warning, says nothing was imported, and succeeds; the database and
  the `default` workspace exist afterwards. `plan` and `apply` then refuse the empty workspace as
  never imported (`check_state_imported`, which cannot tell whether that file holds state) until
  the state is imported or `--allow-empty-state` is given. `sync` and `import tfstate` without a
  path still refuse, and an `s3` backend with a non-literal setting it reads is refused by
  `fetch_remote_state` at `init` too.
- **Tests.** `local` with `path = var.p` at `init` (a warning, nothing imported, then `plan`
  refused until `--allow-empty-state`), `s3` with `bucket = local.b` at `init` (refused), and a
  plan of the same configuration with state already imported (runs).
  0.5 day: A (parse), K (`fetch_remote_state` in `remote.rs`), E1 (the local-path readers
  `existing_tfstate` and `check_state_imported` in `main.rs`).

### 4.10 Ephemeral resources (L-02): lazy refusal only

- **OpenTofu.** `ephemeral "type" "name" {}`, opened with OpenEphemeralResource whenever a walk
  needs it, renewed, and closed at the end of the walk; the value never reaches plan or state
  ([ephemeral resources](https://opentofu.org/docs/v1.11/language/ephemerality/ephemeral-resources/)).
- **0.10.** Parse the block (`WorkspaceConfig.ephemerals`), give it graph nodes and references
  (`ephemeral.<type>.<name>`, with `count`, `for_each` and `enabled`), and refuse at plan when the
  expansion yields at least one instance or is unknown (sections 3.2, 3.3). That unblocks the
  atlantis example, which calls secrets-manager with the default (section 2: count-gated, off).
  secrets-manager's own `examples/complete` sets `create_random_password = true`, so corpus case
  46 stays refused until 0.11. The refusal is raised in the graph builder when the plan expands
  the block (3.3), before any reference to it is evaluated.
- **Why not the whole feature.** Opening, renewing and closing need a per-walk handle registry
  closed on every exit path (errors, interrupts, a killed provider), provider configuration
  deferred until an ephemeral resource it reads is open, and an Open in both plan and apply.
  That is an L (3 to 5 weeks), larger than any other 0.10 item, and the only corpus module that
  needs it does not open one by default (one corpus example turns it on). Planned for 0.11
  (section 13).
- **Effort and track.** 1.5 days: A, B (nodes, references and the refusal at expansion).

### 4.11 Sensitive paths inside dynamic attributes, as displayed (L-20)

- **OpenTofu.** `terraform_data.input = { k = upper(var.pw), plain = "p", l = [var.pw, "x"] }`
  shows `k` and `l[0]` as `(sensitive value)` and the rest in clear.
- **oxid today.** The whole attribute is masked. Marks are kept per path (design 0003 section 4.4)
  and `state export` already uses them.
- **Design.** `src/output/formatter.rs` and plan JSON's `before_sensitive` / `after_sensitive` use
  `marked_paths()` inside dynamically typed attributes. Masking stays whole-attribute wherever a
  path cannot be resolved (fail safe).
- **Tests.** The case above, a sensitive value inside a list of objects, and azapi's `body` shape,
  against `tofu plan` and `tofu show -json`; the existing leak tests must still pass. 1.5 days: D.

## 5. CLI, state and operations

### 5.1 `-replace` and `taint` / `untaint` (C-01, C-02)

- **OpenTofu.** `plan -replace=ADDRESS` (repeatable; also on `apply`) plans a replacement of that
  instance even when the plan would update or do nothing; not with `-destroy`
  ([plan](https://opentofu.org/docs/v1.11/cli/commands/plan/)). The reason is
  `replace_by_request` and the text says "will be replaced, as requested". `taint` and `untaint`
  set the instance's tainted status in state.
- **Design.**
  - `PlanOptions.replace: Vec<String>` (section 6). In `engine.rs:5079-5096` a requested instance
    with a prior object becomes `(Replace, "replace_by_request")`, a new arm after the tainted and
    triggers arms and before the provider-required arm (`ResourceAction::Replace =>
    replace_because_cannot_update`, `:5090`), so the reason is OpenTofu's: tainted, then
    triggers, then requested, then provider-required (tofu 1.11.5 reports `replace_by_triggers`
    when both a trigger and `-replace` apply; a requested instance the provider would replace
    anyway reports `replace_by_request`, confirmed against tofu in the test).
    `create_before_destroy`
    and `prevent_destroy` apply as for any replace (`check_prevent_destroy` refuses). An address
    that names no instance in state is ignored with no warning, as tofu 1.11.5 does.
  - `SavedPlan.replace` records the list, so the message that names the command to plan again
    includes it.
  - `oxid taint ADDRESS` / `oxid untaint ADDRESS`: the status change goes through
    `StateWriter::commit` (a `RowWrite::Upsert` of the row with the new status and its version),
    so `commit_change` fences it by the run's address lock as well as the version
    (`backend.rs:213`); one history row (`taint` / `untaint`) and a run row (operation `taint` /
    `untaint`). No new trait method is needed. `untaint` of a row that is not tainted is
    OpenTofu's error.
- **Tests.** Replace of a no-op and of an update, with `create_before_destroy`, with
  `prevent_destroy` (refused), `-replace` and `-destroy` together (refused), a missing address (no
  warning), `-replace` with a trigger that also fires (`replace_by_triggers`), `-replace` of an
  instance whose change already forces replacement, a saved plan; taint
  after the lock expired (refused by the fence); taint then plan shows "tainted"; untaint; text and
  plan JSON against `tofu`; history and run rows on both backends.
- **Effort and track.** 2 days: C2 (engine), E1 (flags, commands).

### 5.2 `-refresh-only` and `refresh` (C-03)

- **OpenTofu.** `plan -refresh-only` reads every managed object, shows what changed outside
  OpenTofu and proposes no infrastructure change; `apply -refresh-only` writes the refreshed
  objects and root outputs to state. `refresh` is `apply -refresh-only -auto-approve`. Not with
  `-refresh=false`.
- **oxid today.** `drift` reads and compares but never writes (`main.rs:6038-6312`).
- **Design.**
  - `PlanOptions.refresh_only`. The plan walk refreshes every managed instance in state (as the
    normal plan's refresh does) and reads data sources, plans nothing, and returns the refreshed
    objects as changes with action `NoOp` and `refreshed: true`, both when the object differs and
    when the provider says it is gone (`refreshed_gone: true`; OpenTofu drops it from state). A
    gone object is never a `Forget`: it shows only in the drift section and `resource_drift`, as
    in tofu, so the summary has no ", N to forget" and `resource_changes` has no `forget`.
  - Output: OpenTofu's "Objects have changed outside of OpenTofu" section with the same diff
    renderer as `drift`, then the refresh-only note; JSON's `resource_drift`.
  - Apply: each refreshed row written through `StateWriter::commit` (`RowWrite::Upsert` with the
    planned version, so `commit_change` checks both the run's lock and the version; private data
    from ReadResource exactly as the normal refresh keeps it), history action `refresh`; a gone
    object removed with `RowWrite::Delete` the same way, history action `refresh` too (not
    `forget`); root outputs re-evaluated and stored
    (`store_outputs`, `main.rs:3160`). Run operation `refresh`. Not `upsert_resource_checked`,
    which checks the version only.
  - Counting: refresh-only changes count in `has_changes` (4.4), so a refresh-only plan with
    drift is not "No changes." and `-detailed-exitcode` returns 2, as tofu.
  - A saved refresh-only plan (`SavedPlan.refresh_only`) is applied the same way and is stale if
    a row's version changed since.
  - `drift` stays as it is (read-only, exit 2 on drift).
- **Safety.** A refresh-only apply changes only state, never infrastructure. A row another run
  changed meanwhile fails the version check and is reported, not overwritten. A provider that
  wrongly reports "gone" makes the row disappear, as in OpenTofu; the plan lists every such row
  before an interactive apply asks for "yes".
- **Tests.** `tests/refresh_only_test.rs` with `local_file` (edit and delete the file out of band):
  plan text and JSON against `tofu plan -refresh-only` (a gone object in `resource_drift` only,
  no "to forget"); apply updates the row and outputs, deletes the gone one (history `refresh`);
  `refresh`; a saved plan, and a stale one; with `-refresh=false` (refused); both
  backends.
- **Effort and track.** 3 days: C2, D, E1.

### 5.3 `-exclude`, `-exclude-file`, `-target-file` (L-17)

- **OpenTofu 1.9+.** `-exclude=ADDRESS` plans every instance except those matching and those that
  depend on them; `-exclude-file` and `-target-file` read addresses from a file; target and
  exclude options cannot be combined ([plan](https://opentofu.org/docs/v1.11/cli/commands/plan/)).
  The targeting warning is shown.
- **Design.** `PlanOptions.excludes`. The direction is the opposite of `-target`'s (section 2):
  plan's targets collect their dependencies (`Incoming`), while an exclusion removes the excluded
  and their dependents, so selection is the complement of `targeted_nodes(graph, excludes,
  Outgoing)`. For destroy the excluded and what they depend on stay: the complement of
  `targeted_nodes(graph, excludes, Incoming)`. Orphans that match are kept too. `cmd_destroy`
  does not plan (section 2), so `-exclude` is wired into it too: `destroy_addresses` and
  `forgotten_addresses` (`engine.rs:7939`, `:7953`) take the excludes and `destroy_addresses_in`
  (`:7970`) applies the destroy rule. tofu's destroy-mode behaviour (what stays when a
  dependency is excluded) is to be verified in the test. The file forms read one address per
  line; `#` comments are skipped, and a blank line is OpenTofu's error ("Variable name
  required"). `SavedPlan.excludes` is recorded and the plan is `targeted`.
- **Tests.** Exclude a leaf, a dependency (its dependents left out), a module, an orphan;
  `plan -destroy -exclude` and the destroy command with `-exclude` (the same addresses kept,
  compared with tofu's destroy); the file forms, with a comment and with a blank line (refused);
  `-target` with `-exclude` (refused); against `tofu`.
- **Effort and track.** 2 days: C2 (engine), E1 (flags, `cmd_destroy`).

### 5.4 `state replace-provider` (C-17)

- **OpenTofu.** `state replace-provider FROM TO` rewrites the provider of every resource that uses
  FROM, after a confirmation (`-auto-approve` skips it)
  ([state](https://opentofu.org/docs/v1.11/cli/state/)).
- **Design.** `StateBackend::replace_provider(ws, from, to, fence) -> Vec<String>`: in one
  transaction, every row whose `provider_source`, normalized to `host/namespace/type` (both the
  `hashicorp/aws[.alias]` and the `provider["..."]` forms, `models.rs:70-85`), equals FROM gets TO
  with its alias kept; one history row per resource (`replace-provider`, old and new value) and a
  run row. A row keeps the form it was stored in where that form can name TO: the
  `provider["<host>/..."]` form always can; the short form `ns/type` means the default registry
  host, so when TO names another host the row is written as `<host>/<ns>/<type>[.alias]`, the form
  `provider_instance` already returns for imported rows. The command takes the workspace's locks on
  every address it changes, and the transaction first checks, as `commit_change` does
  (`backend.rs:213`), that this process's unexpired lock covers each address (`fence`, the lock
  holder), so a concurrent apply either finishes first or is refused, and an expired lock writes
  nothing. The lock file and the configuration are not changed; the command prints which resources
  changed and reminds that `required_providers` must name TO.
- **Tests.** Both stored forms, an alias, a short-form row moved to another host (written in the
  long form and read back by `plan`), no match (nothing changes, exit 0, as tofu), a held lock
  (refused), an expired lock (refused by the fence), confirmation and `-auto-approve`, then `state
  export` and `tofu plan` on the export shows no changes (`plans_no_changes`); both backends.
- **Effort and track.** 1.5 days: F, E1.

### 5.5 `import tfstate -` (C-30)

`oxid import tfstate -` reads the state from standard input, so `tofu state pull | oxid import
tfstate -` imports from every Terraform backend. The encrypted-state check (`remote.rs:41`) and
section 5.9's decryption apply as for a file. The gcs, azurerm and http readers stay later: this
one form covers them all with no new SDK. Tests: a pipe, an empty stdin (refused), encrypted
input. 0.5 day: E1.

### 5.6 Harmless OpenTofu flags and `init -lockfile=readonly` (C-24)

| Flag | 0.10 |
|---|---|
| `-consolidate-warnings[=bool]`, `-consolidate-errors[=bool]` | accepted, no effect (oxid prints each warning once) |
| `-deprecation=module:all\|local\|none` | honoured (4.6) |
| `validate -no-tests` | accepted, no effect (oxid has no `test`) |
| `-show-sensitive` | accepted, no effect: oxid never prints secrets on request (section 17) |
| `-state`, `-state-out`, `-backup` | still refused, as today ("flag provided but not defined"); only the message changes: "oxid keeps state in its database (`-w`, `OXID_DATABASE_URL`); `-state` is not supported" (as built, naming the flag given), code `usage`. Ignoring them would write state somewhere the user did not ask for |
| `init -lockfile=readonly` | honoured: init fails, with OpenTofu's "Provider dependency changes detected", if it would add or remove a provider or change a locked version, and verifies against the file as it is. A change that only adds hashes to a locked version (another platform's) is not refused: it is not saved, with OpenTofu's warning "Provider lock file not updated" (as tofu does; the first draft said refuse). `-upgrade` with it is refused |

The global accept-list lives with the other no-op flags in `Cli` (`main.rs:104-114`).
`-lockfile=readonly` is a mode of `LockFile` (`src/provider/lockfile.rs`) that the installer
checks before writing. Tests: each flag on the commands tofu accepts it on, through
`TF_CLI_ARGS` too, and readonly with a missing provider, a new version and an up-to-date file.
1.5 days: E1, G.

### 5.7 Private provider registries (C-13)

- **OpenTofu.** A provider source `HOST/NS/TYPE` is found through
  `https://HOST/.well-known/terraform.json` (`providers.v1`), with the host's token from
  `TF_TOKEN_<host>` or a `credentials` block
  ([remote service discovery](https://opentofu.org/docs/v1.11/internals/remote-service-discovery/),
  [CLI configuration](https://opentofu.org/docs/v1.11/cli/config/config-file/)).
- **Design.** Move discovery and `registry_token` (`module_install.rs:879`) out of
  `src/config/module_install.rs` into a new `src/svchost.rs` (discovery per service, cached per
  process; token lookup, unchanged), used by module installation and by `RegistryClient`
  (`registry.rs`). The provider and config layers already import each other (section 2); the new
  module keeps this feature from adding a third crossing and is a step toward one-way dependencies
  (constitution VIII), not a fix of the existing ones. It is declared in both `src/lib.rs` and
  `src/main.rs`. The token is sent only to a request on the registry's own host and port, over
  https: its discovery document, and its `providers.v1` API when that API is on the same host
  and port (`RegistryClient::api_get`). An absolute `providers.v1` on another host, and every
  download (archive, `SHA256SUMS`, signature), get none; https is never redirected to http. A
  network mirror's documents carry the mirror host's own token (5.8). Decided by the main
  session at review. Signatures are checked against the keys the registry returns, as for any
  non-HashiCorp namespace today.
- **Tests.** A local https test server (as `tests/module_install_test.rs` uses) serving discovery
  with absolute and relative `providers.v1`, a token required, a download on another host (no
  token sent), a bad signature (refused).
- **Effort and track.** 2 days: G.

### 5.8 `network_mirror` and a shared provider cache (C-11, C-12)

- **OpenTofu.** `provider_installation { network_mirror { url, include, exclude } }` speaks the
  [network mirror protocol](https://opentofu.org/docs/v1.11/internals/provider-network-mirror-protocol/)
  (`<url><host>/<ns>/<type>/index.json`, then `<version>.json` with archive URLs and `h1:` hashes).
  `plugin_cache_dir` or `TF_PLUGIN_CACHE_DIR` shares one unpacked cache between working
  directories; a cached package is used only when the lock file has a matching checksum, unless
  `plugin_cache_may_break_dependency_lock_file` is set.
- **Design.**
  - `Location::Network(url)` in `src/provider/install.rs` (replacing the `Unsupported` arm at
    `:305-307`): fetch the index and version documents (https only), pick the archive for this
    platform, download it with the existing stall timeout, and verify its `h1:` against the
    mirror's hashes and the lock file. Mirror packages are unsigned in OpenTofu too; the lock file
    is the trust anchor and the docs say so. New lock entries record the hashes the mirror lists.
    `oci_mirror` stays refused when used.
  - The shared cache (`src/provider/cache.rs`) uses OpenTofu's layout,
    `<dir>/<host>/<ns>/<type>/<version>/<os>_<arch>/`, so oxid and tofu can share one directory.
    oxid writes **nothing** into a shared package directory: its `.oxid-verified` marker and schema
    cache would change the package's `h1:` hash that tofu computes, so they move to
    `.oxid/providers-meta/` in the working directory. A new package is unpacked into a temporary
    directory next to its target and renamed into place; if the rename loses a race, the winner's
    copy is verified and used. oxid already re-hashes a cached package on every use, so a shared
    cache cannot swap a binary silently.
- **Tests.** A mirror served by the test https server (index, version, archive, a wrong hash
  refused, `include`/`exclude`); two working directories sharing a cache (one download); a cache
  directory written by `tofu init` used by oxid and the reverse, with `tofu init` still verifying;
  two concurrent `oxid init` on one cache.
- **Effort and track.** 3 days: G.

### 5.9 `encryption` blocks (C-33)

- **OpenTofu 1.7+.** `terraform { encryption { key_provider ..., method ..., state { method,
  enforced }, plan { ... }, remote_state_data_sources { ... } } }` encrypts state and plan files
  ([state encryption](https://opentofu.org/docs/v1.11/language/state/encryption/)).
- **oxid today.** Any configuration with the block fails at parse (`parser.rs:147`), so OpenTofu
  users who enabled it cannot even `validate`. Encrypted state is refused on import with a hint.
- **Design.**
  - Parse the block into `TerraformSettings.encryption` (key providers, methods, targets,
    `fallback`). It says how OpenTofu's files are encrypted; it does not apply to oxid's database
    or plan files, and oxid says so once per run, as a warning.
  - **What counts as a write under `enforced = true`.** `state { enforced = true }` refuses every
    command that writes resource attributes: `apply`, `destroy`, `refresh`, `import` (both forms),
    `sync`, `taint`, `untaint`, `state rm`, `state mv`, `state replace-provider`, `state recover`
    (it writes rows through `commit_change`, `main.rs:4383`, `:4405`), and `init`'s auto-import.
    `plan { enforced = true }` refuses `plan -out`. The user asked that state never be written in
    plain text, and SQLite holds attributes in plain text. `init` without an import (it creates
    the database and the workspace, no attributes), `plan` without `-out` (it writes nothing: only
    `plan -out` records a run row) and read-only commands run.
  - **The passphrase.** OpenTofu evaluates the key provider's arguments early, usually
    `passphrase = var.x`. oxid evaluates them when it decrypts (`init`'s auto-import, `sync`,
    `import tfstate`, `terraform_remote_state`): a literal, or a `var.NAME` reference to a root
    variable, resolved with the usual precedence (`-var`, `-var-file`, `TF_VAR_*`, default) by
    the resolver `plan` uses (`build_variable_defaults`). Any other expression (locals,
    functions, other variables' interpolation) is refused naming the argument, with the
    `TF_ENCRYPTION` workaround. This is narrower than early evaluation, which section 4.9 still
    refuses for `backend`: a root variable needs no state or module and is already resolved
    before planning.
  - **`TF_ENCRYPTION`.** The variable holds an `encryption` block in HCL or JSON, as OpenTofu
    reads it, and is merged with the configuration's block as OpenTofu merges them (the
    environment wins for a key provider or method defined in both; confirmed against tofu in the
    test). It lets CI pass the passphrase without a variable.
  - Decrypt on import and in `terraform_remote_state` (new `src/state/tofu_encryption.rs`,
    called from `src/state/remote.rs`): key provider `pbkdf2` and method `aes_gcm`, the pair the
    OpenTofu docs lead with, plus `unencrypted` for migrations. Other key providers (`aws_kms`,
    `gcp_kms`, `openbao`, `external`) keep the decrypt-first refusal, naming the provider. Two
    new dependencies, `aes-gcm` and `pbkdf2`, from RustCrypto.
- **Safety.** Crypto compatibility is tested only against files written by `tofu` (fixtures
  committed with their passphrases), never against our own encryption. A wrong passphrase is
  refused, not imported as empty. The passphrase is a variable, so it is sensitive in the same
  way any variable is and is never stored.
- **Tests.** `tests/tofu_encryption_test.rs`: state files encrypted by `tofu` with pbkdf2/aes_gcm
  (sha256 and sha512, default and custom iterations) imported and compared; a wrong key; a
  fallback chain; `aws_kms` (refused with its name); the passphrase as a literal, as `var.x` from
  `-var` and from `TF_VAR_x`, and as a local (refused); `TF_ENCRYPTION` alone and merged with the
  block; `state.enforced = true` (apply, `import tfstate` and `init`'s import refused; `init`
  without import, `plan` and `validate` run); `plan.enforced = true` (`plan -out` refused);
  `terraform_remote_state` reading an encrypted local state.
- **Effort and track.** 4.5 days: A (parse), K (decryption, passphrase, `TF_ENCRYPTION`), E1
  (the `enforced` checks in `main.rs`). The first item to cut if the release slips
  (section 11.4).

### 5.10 `TF_LOG` and `TF_LOG_PATH` (C-45)

Build design 0006 section 7.5 as written, with one change that resolves its section 14.4: `TF_LOG`
raises the level of oxid's own targets only. Provider stderr stays at today's level (warn and
above) unless `--verbose` or `TF_LOG_PROVIDER` is set, so CI that sets `TF_LOG=DEBUG` for OpenTofu
does not start printing unmasked provider output. This is a stated difference from OpenTofu,
decided in section 17. Providers keep inheriting `TF_LOG` and `TF_LOG_PROVIDER`. Tests: 0006 section
10.5's cases for the levels, `JSON`, `TF_LOG_PATH` (owner-only file, append, unopenable path
warns), and a canary in provider stderr that does not appear on stderr under `TF_LOG=DEBUG`.
1.5 days: H.

### 5.11 PostgreSQL pool size and an explicit migration (C-46, C-47)

- `OXID_PG_POOL_MAX` (1 to 100, default 10) sets `max_connections` (`postgres.rs:298`). Teams
  behind PgBouncer or RDS Proxy with many runners asked for it; the second use case of the
  constitution's rule III is runners that must stay under a small `max_connections` server.
- `oxid state migrate [--dry-run]` applies pending migrations under the advisory lock the
  migrator already takes, prints each version, and records nothing else. Every other command
  still migrates on first use, as today. A switch to turn auto-migration off
  (`OXID_AUTO_MIGRATE=0`) was dropped: it has one use case (operators who migrate first), which
  the explicit command already serves, so it waits for a second one (constitution III).
- `docs/postgresql.md` documents transaction pooling and its limits:
  - PgBouncer 1.21+ with `max_prepared_statements`; RDS Proxy pins a session that uses
    prepared statements.
  - A non-`public` `OXID_DATABASE_SCHEMA` is selected with the startup parameter `options=-c
    search_path=...` (`postgres.rs:250-256`). PgBouncer refuses that parameter, or drops it with
    `ignore_startup_parameters`, and oxid's queries name tables unqualified, so they would read
    and write `public`. Behind transaction pooling, `OXID_DATABASE_SCHEMA` must be `public` (or
    unset); use a separate database per oxid installation instead of a schema. oxid cannot
    detect the pooler, so this is documented, not checked.
  - The `SET` timeouts and keepalives (`:279-293`) are session settings; with transaction
    pooling they land on whichever server connection served the `SET` and do not follow the
    client. Set `statement_timeout` on the role (`ALTER ROLE ... SET`) instead. Locks are
    transaction-scoped advisory locks, which transaction pooling keeps.
- 0.10 itself adds no migration, so these matter from the next one on.
- **Tests.** Pool size honoured and out-of-range refused; `migrate --dry-run` on an old copy lists
  and changes nothing; `migrate` then a command, on both backends (SQLite gets the same
  command). 1.5 days: F, E1.

### 5.12 JSON output and error codes (C-25, C-26)

- **What exists.** Design 0004 specifies the agent-mode envelope (section 3.2) and the error-code
  table (section 3.3); neither is built (section 2).
- **0.10 builds the two parts that do not change behaviour for anyone who does not ask:**
  - `--json` on exactly these commands: `state list`, `state show`, `state rm`, `state mv`, `state
    unlock`, `state replace-provider`, `taint`, `untaint`, `workspace list|show|new|select|delete`,
    `providers`, `drift`, `import` (both forms), `init`, `refresh`, `state migrate`, and `show`
    with no plan file, which prints OpenTofu's `show -json` state format (`format_version`,
    `values.root_module`; C-07), built from the code that writes `prior_state` for plan JSON. Each
    payload is a typed struct in a new `src/cli_json.rs` (one place, so 0004's envelope can later
    wrap the same values as its `result`). Each document is `{"format_version": "1", ...the
    payload}`; `state list --json` is `{"resources": [{address, resource_type, status,
    module_path}]}`, an object, not a bare array (0004 section 3.5 is updated to match).
    `drift --json` is `{has_drift, resource_drift, refresh_failed}`: each `resource_drift` entry
    has `address`, `mode`, `type`, `name`, `index`, `provider_name` (null for an instance only in
    the configuration), `change: {actions}` without `before` and `after`, `reason`
    (`changed_outside`, `deleted_outside`, `not_in_configuration`, `not_in_state`) and
    `attributes: [{path, before, after}]`, the values as masked strings exactly as the text
    output shows them; `refresh_failed` lists the instances whose refresh failed, so were not
    compared. Its exit code stays 2 on drift, with the payload, not an error document.
  - **Sensitivity (main session decision).** The OpenTofu-compatible formats keep OpenTofu's
    behaviour: `show -json` (with or without a plan file), `plan --json` and plan JSON hold
    sensitive values in plain text and mark them in `sensitive_values`, `before_sensitive` and
    `after_sensitive`, as `tofu show -json` does. oxid's own `--json` payloads of this section
    always mask sensitive values, and the error document's message is masked with the run's
    secrets. `sync`, `state
    recover`, `state pending`, `blast-radius`, `graph` and `watch` get no `--json` in 0.10 (0.11
    with the envelope); `query --format json` and `state export` already print JSON.
  - **Codes.** There is no new error type: `state::error::Refused { code, message }`
    (`src/state/error.rs:47`) already carries a stable code, and `apply` records it on refused
    runs. It gains `details: Option<serde_json::Value>`, and every new refusal raises it.
    `src/agent/codes.rs` holds only the hint table and the resolution order of 0004 section 3.3
    (code to `hint` and `next`; a plain error maps to `internal`), with these new codes:
    `lockfile_readonly`, `import_failed`, `provisioner_failed`, `ephemeral_value` and
    `encryption_enforced` (`unsupported` is 0004's). `src/agent/` is declared in both `src/lib.rs`
    and `src/main.rs`. When a command of the list above that gains `--json` in 0.10 fails with
    it, stdout gets exactly one document, `{"format_version": "1", "error": {"code", "message",
    "hint", "next", "details"}}`, and the exit code is unchanged. On a command that has `--json`
    today nothing changes (section 2): `plan --json` stays one plan document, `validate --json`
    keeps `tofu validate -json`'s `{valid: false, diagnostics}`, and on show, apply, destroy,
    output, version and history `--json` stays the OpenTofu flag (`alias = "ui-json"`), with a
    failure printed as today, a diagnostic in the UI stream when it is on (`json_ui::error`,
    `main.rs:884-889`) and stderr otherwise. `show` with no plan file gains the state document
    above but keeps today's failure output. In the `-json` UI stream, each diagnostic gains a
    `code` key; OpenTofu's keys are unchanged. Since 0.9.1, `-json` on a command without it fails
    with "flag provided but not defined: -json"; the commands above stop giving that error.
- **Later (0.11).** Agent-mode detection, the envelope on every command, and the guardrails of
  0004 section 3.4 (refusing deletes and `local-exec` without a human). They change what
  existing `OXID_AGENT_ID` users see and refuse deletes for them, so they need their own release
  and soak (section 17).
- **Tests.** For each command above, `--json` stdout parses as one document, success and failure;
  for each command that already had `--json`, success and failure output byte-identical to 0.9.1
  (no error document);
  each new code raised by its site; `show --json` without a plan compared with `tofu show -json`
  on the same state; a sensitive value never in any payload (the existing leak harness).
- **Effort and track.** 5 days: E2.

## 6. Data model and compatibility

### 6.1 Configuration types (interface commit)

`src/config/types.rs`:

- `VariableConfig { ephemeral: bool, deprecated: Option<String>, .. }`,
  `OutputConfig { ephemeral: bool, deprecated: Option<String>, .. }`.
- `ProvisionerConfig { provisioner_type, config, when, on_failure: OnFailure,
  connection: Option<HashMap<String, Expression>>, location: Option<SourceLocation> }`,
  `enum OnFailure { Fail, Continue }`; `RemovedBlock.provisioners`.
- `LifecycleConfig.enabled: Option<Expression>`; `ModuleRef.enabled: Option<Expression>`.
- `WorkspaceConfig { checks: Vec<CheckBlock>, imports: Vec<ImportBlock>,
  ephemerals: Vec<ResourceConfig>, .. }`.
- `TerraformSettings.encryption: Option<EncryptionConfig>`; `BackendConfig` gains
  `non_literal: Vec<String>` in its `S3` and `Local` variants.

`src/cty/value.rs`: `Marks::EPHEMERAL`.

### 6.2 Engine types (interface commit)

- `pub struct PlanOptions { refresh: bool, refresh_only: bool, destroy: bool,
  targets: Vec<String>, excludes: Vec<String>, replace: Vec<String> }`;
  `ResourceEngine::plan(workspace, backend, workspace_id, &PlanOptions)` replaces the positional
  arguments (`engine.rs:457-465`); every caller in `main.rs` and the tests is updated in the
  interface commit with today's behaviour.
- `PlannedChange { importing: Option<Importing { id: String }>, refreshed: bool,
  refreshed_gone: bool, ephemeral_paths: Vec<String>, .. }`.
- `PlanSummary { imports: usize, check_reads: usize, refresh_only: bool, checks:
  Vec<CheckResult>, deprecations: Vec<Warning>, .. }`; `has_changes` counts `imports`,
  `check_reads` and refreshed changes (4.3, 4.4, 5.2).
- `DagNode::Check` and the `unsupported` list on instance nodes (`resource_graph.rs`).
- `DestroyProvisioners` and `destroy_provisioners` (`engine.rs`), and the new delete-path
  parameters of 4.2, passed empty.
- `StateWriter::commit_keep_open` (4.2) and `assert_no_ephemeral_bytes` (4.1) in
  `src/executor/journal.rs`, with today's behaviour (the scan has nothing to find).
- `state::error::Refused` gains `details` (5.12).

### 6.3 State

- **No migration.** New history actions (`refresh`, `taint`, `untaint`, `replace-provider`) and
  run operations (`refresh`, `taint`, `untaint`, `state replace-provider`, `state migrate` writes
  none) are text in existing columns. One new trait method, `replace_provider` (5.4), fenced as
  `commit_change` is; taint, untaint and refresh-only apply write through the existing
  `commit_change` (5.1, 5.2). `oxid query` shows them with no change.
- **Mixed versions.** A 0.9.x client reading rows written by 0.10 sees known statuses and
  unknown history action words, which it only displays. A provisioner's tainted-first write uses
  the existing status.
- **Export.** `state export` is unchanged; check results are not stored, so no `check_results` is
  written (OpenTofu treats it as optional).

### 6.4 Saved plans

`SavedPlan` gains `replace`, `excludes`, `refresh_only` and `ephemeral_variables` (all
`#[serde(default)]`); `PlanSummary` gains the fields of 6.2. `variable_values` (`main.rs:2157`)
leaves ephemeral variables out of `config_digest` and `variable_digests`, and
`PlanSummary.variables` leaves out given ephemeral values (4.1). Plans bind the oxid version, so a
0.9 plan is refused by 0.10 as today, with no compatibility path to keep.

### 6.5 Plan JSON and the UI stream

Additive, each compared with OpenTofu 1.11.5: `resource_changes[].change.importing`,
`action_reason: "replace_by_request"`, `checks`, `resource_drift` in refresh-only plans,
`configuration...resources[].provisioners`, per-path `after_sensitive` in dynamic attributes, and
the provision UI messages. `variables` leaves out an ephemeral variable's given value and keeps
a defaulted one's default, as `tofu show -json` does.

### 6.6 Provenance, locks and telemetry

- Provisioners run under their instance's lock and log events without commands or output (4.2).
- Import blocks, taint, untaint, refresh-only apply and replace-provider each write a run row
  with design 0006's provenance and history rows with its run id.
- A lazy refusal is a `refused` run with code `unsupported`, as other refusals are.
- `local-exec` children get the provider child-environment hygiene of 0006 section 5.4 and keep
  oxid's database variables, so a nested oxid reads the same state; the run's locks, not the
  environment, fence it (4.2).

## 7. Errors

### 7.1 Messages

Every new refusal names the address, the construct, the file and line, and what to do. Where
OpenTofu has an error for the same case, oxid uses its summary and first sentence, checked in the
fixture tests.

### 7.2 Codes

As section 5.12. `unsupported` keeps its 0004 meaning (`next: ask_human`). Nothing in `src/`
raises it today (0.9's parse-time refusals are plain errors); 0.10 raises it as a `Refused` from
`refuse_unsupported`, `refuse_unsupported_destroy` and the ephemeral-resource refusal of 3.3.

## 8. Security requirements (MUST)

1. No value with `Marks::EPHEMERAL` is written to state (resource rows, history and the outputs
   table), the journal, a plan file, plan JSON, the errored file or its stderr fallback,
   `--log-file`, OTEL or a run row. The sink check works on typed values; before the provider
   is called, the path check and the byte scan run on the planned object and `user_config`, so
   a trip changes nothing; and every writer, `StateWriter` and the ones that bypass it
   (`set_output`, `save_upgraded_states`, the move update, `state recover`), scans for the
   run's noted ephemeral values, with the unsaved object redacted on a trip (4.1). Ephemeral
   values are masked where provider errors are built and in `mask_error`, so in the error shown
   and `runs.error_message`; the log and OTEL layers carry only that masked text and oxid's own
   value-free events (4.1).
2. A `local-exec` child never receives OTEL collector headers (0006 section 5.4); its output goes
   through the same masking as other output, and is suppressed when its configuration is
   sensitive or ephemeral. It does receive oxid's database variables: removing them would not
   fence a child running as the same user, and the run's locks refuse a nested run that touches
   this run's addresses (4.2).
3. `docs/state-and-safety.md` does not say yet that the configuration is trusted; track O adds
   that applying a configuration runs the programs its provisioners name, as `external` data
   sources already do, that a configuration from an untrusted source (or an agent asked to write
   one) must be reviewed before apply, that in 0.10 `local-exec` runs for agents too, so agent
   setups need their own review step, and that a provisioner inherits oxid's environment,
   database variables included. Agent-mode guardrails come in 0.11 (section 17).
4. Registry tokens go only to the registry host and port they belong to, over https (5.7).
5. Network mirror archives are checked against the lock file and the mirror's hashes; https only
   (5.8).
6. Nothing is written into a shared plugin cache's package directories (5.8).
7. `-show-sensitive` is accepted and has no effect anywhere (5.6).
8. Encrypted state is decrypted in memory only; a wrong key is refused (5.9).
9. Release artifacts are signed keyless and carry provenance; the image runs as a non-root user
   (section 9).

## 9. Distribution and ecosystem

### 9.1 Container image (C-39)

`Dockerfile` (new): `alpine` (pinned by digest) with `ca-certificates`, `git` and
`openssh-client` (module sources over git need them) and `/bin/sh` (`local-exec` needs it), plus
the release's static musl binary; user `oxid` (uid 10001), `WORKDIR /work`, entrypoint `oxid`.
Not distroless: it has no shell and no git. `release.yml` builds `linux/amd64` and `linux/arm64`
from the musl tarballs it already makes and pushes `ghcr.io/ops0-ai/oxid:vX.Y.Z` (and `:latest`
for a stable tag only, never for an rc). A smoke step runs `oxid version` and a `null_resource`
plan with a `local-exec` in the image.

### 9.2 Signatures, provenance, SBOM (C-40)

In `release.yml`: `cosign sign-blob` (keyless, GitHub OIDC) for each tarball, published as
`.sigstore.json` bundles next to the `.sha256` files; `cosign sign` for the image digest;
`actions/attest-build-provenance` for tarballs and image (SLSA provenance); an SBOM per target
from `cargo cyclonedx` attached and attested. `docs/` gains "Verifying a release" with the
`cosign verify-blob` and `gh attestation verify` commands. `install.sh` is unchanged (it still
checks the sha256). The workflow's `permissions` (`release.yml:8-9`, today `contents: write`
only) gain `id-token: write` (keyless signing and attestations), `packages: write` (pushing to
ghcr.io) and `attestations: write`.

### 9.3 Atlantis guide (C-42)

`integrations/atlantis/`: `repos.yaml` with a custom workflow (`oxid init -input=false`, `oxid
plan -input=false -out $PLANFILE`, `oxid show --json $PLANFILE`, `oxid apply $PLANFILE`), a
Dockerfile `FROM ghcr.io/ops0-ai/oxid` for the Atlantis image, and a README that says PostgreSQL
is required (plan and apply can run in different pods and the checkout is deleted after merge, so
SQLite in `.oxid/` is lost), and that saved-plan staleness checks are stricter than Terraform's. A
script replays the Atlantis command sequence against a local PostgreSQL in CI. That replay is the
release check; no real Atlantis deployment is tested (section 17).

### 9.4 Terragrunt (C-44): spike only

Two days, no code merged. Questions the spike answers, with a Terragrunt fixture of three units
and `terraform_binary = "oxid"`:

1. Which commands and flags Terragrunt runs (`init -backend-config=...`, `output -json`, version
   detection) and where oxid stops.
2. Whether Terragrunt's generated `backend` block plus `-backend-config`, which oxid refuses today
   by design so that environments do not share one state, can instead select an oxid workspace
   keyed by the backend `key` (one unit, one workspace, one database).
3. Whether `dependency` blocks work through `oxid output -json`.

Deliverable: a findings note to the owner with a recommendation and size for 0.11.

## 10. Test plan

### 10.1 Per-item tests

Listed with each item above; each new test file is owned by the track that writes it (section 11).

### 10.2 OpenTofu comparison

Every language and CLI fixture runs `tofu` 1.11.5 (on `PATH` locally and in CI,
`.github/workflows/ci.yml:119-125`) and oxid on the same directory, and compares, with
`tests/common/tofu.rs`'s helpers and `tests/e2e/modules_compat.sh`'s normalization: exit codes,
human plan text, `show -json` (`resource_changes`, `importing`, `action_reason`, `checks`,
`resource_drift`, sensitive paths), state after apply (`state export`, then `plans_no_changes`),
and warnings. Offline providers only: null, random, local, time, terraform_data. "Offline"
means no cloud account: both tools still download these providers from their registries on the
first `init`, so these tests need registry access (CI has network access today); a registry
outage fails them, and that is not an oxid regression.

### 10.3 The language probe set

The ~80 side-by-side cases of the language analysis are committed as fixtures for the items in
0.10 (cases 01 to 19, 26, 27, 31, 37, 49, 54, 71 to 73), each expected to match tofu. Track P
owns them (`tests/fixtures/probe/**`, run by `tests/language_probe_test.rs` with section 10.2's
helpers); it writes the fixtures from the interface commit on and makes them pass once C2, D and
E1 have merged.

### 10.4 Canary secrets

Extending design 0006's canary test: an ephemeral variable, a `terraform.applying`-gated value and
a sensitive `local-exec` environment carry canaries; after plan, `plan -out`, `show --json`,
apply, refresh-only apply, a failing provisioner and a failed state write, the canary is in none
of: the SQLite file and a PostgreSQL dump (every table, `outputs` and `resource_history`
included), plan files, the errored file `<working dir>/errored-<run_id>.json` and, with that file
made unwritable, the stderr fallback that prints it, `--log-file`, `TF_LOG_PATH`, OTEL export
(test collector), stdout or stderr (except a `local-exec`'s own output when not suppressed, which
the test excludes by not printing it), and `runs.error_message`.

Offline providers never echo configuration into their errors, so on their own they cannot show
that an echoed ephemeral value is masked. A fault in `StateWriter::provider_apply` would not
show it either: it sees only the planned object, while the configuration with its write-only
values stays inside `pm.apply_resource` (`engine.rs:8376-8390`), and errors built in
`journal.rs` are not masked. So the fault sits where real provider errors are converted: a
debug-build `OXID_TEST_FAULT=echo-config:<resource type>` (the existing mechanism, which
release builds compile out, next to `apply-diagnostic` at `protocol.rs:947` and `:1018`) adds
to ApplyResourceChange's response an error diagnostic whose detail is the msgpack configuration
actually sent, decoded to JSON. It then goes through `check_diagnostics_v5` / `_v6` and
`mask_run_secrets` like a real echo. The canary test runs with it and checks the canary is
masked in the error shown, in `runs.error_message`, in the log file and in OTEL. Track P owns the
test (`tests/ephemeral_canary_test.rs`); C1 adds the fault in `src/provider/protocol.rs`, which
C1 owns (section 11.1).

### 10.5 Upgrade

A 0.9.0 database (SQLite and PostgreSQL) used by 0.10 and then by 0.9.0 again: no migration, both
read every row. A 0.9.0 saved plan refused by 0.10 with the version message.

### 10.6 Corpus gate (release gate)

The 201 configurations at the pins of the 2026-12-21 run, with the same harness and offline stub.
Track O commits the harness as `tests/e2e/corpus.sh` and the case list as
`tests/e2e/corpus-cases.csv` (module, version, example), reusing `modules_compat.sh`'s
normalization. Run on 0.9.1 first for the baseline, then on 0.10.0-rc.1 and on stable. The gate
is the metrics table of section 1; its thresholds are hard gates for stable (section 17). A
configuration that newly differs or fails gets a row in the
release notes or a fix before stable.

### 10.7 Live

The existing live AWS and GCP runs (`tests/e2e/live/`) before rc.1 and before stable, plus one
rds-aurora apply with `master_password_wo` from an ephemeral variable, and one lambda module apply
with its `local-exec` packaging (inside the approved cloud test budget, cleaned up after).

## 11. Implementation: tracks

### 11.0 Interface commit (main session, before the tracks; about 2 days)

Sections 6.1 and 6.2 made real, plus the seams where one track's code calls into a file another
track owns, so that the tracks own disjoint files:

- The new types and fields with defaults; every struct literal updated (`parser.rs:383`,
  `dag/validation.rs:339`, `:425`, `:459`, `engine.rs:7859`, `src/config/yaml_converter.rs:13`
  and `:33`, which no track owns, `tests/eval_test.rs:834` and the other tests); `PlanOptions`
  with every `plan` caller converted; the `unsupported` list on nodes, empty; `Marks::EPHEMERAL`
  defined and never set; `Refused.details` (`src/state/error.rs`); `DestroyProvisioners` and the
  delete-path parameters of 4.2, passed empty.
- **Flag plumbing** in `src/main.rs`: `-replace`, `-refresh-only`, `-exclude`, `-exclude-file`,
  `-target-file` on `plan`, `apply` and the destroy command, and the no-op flags of 5.6, parsed
  into `PlanOptions` (and `cmd_destroy`'s arguments) and hidden from `--help` until their track
  merges. The engine ignores the new fields, so C2's CLI tests can drive them before E1 merges.
  (Shipped: all of them are visible in `--help` and built since 27d5dbd; see the end of this
  section.)
- **Seams with today's behaviour:** `refuse_unsupported` and `refuse_unsupported_destroy`
  (`engine.rs`, return `Ok`) called from `plan` and `cmd_destroy`; `assert_no_ephemeral_bytes`
  and `StateWriter::commit_keep_open` (`journal.rs`), the first called from `main.rs` by the
  plan-file writer, `store_outputs` before `set_output` and `state recover` before each
  `commit_change`, so C1 owns the check and E1 owns no part of it; `state::remote::prepare_tfstate`
  (`remote.rs`, wrapping `check_importable_tfstate`), with the four call sites (`main.rs:1558`,
  `:3434`, `:4662`, `builtin_provider.rs:279`) switched to it, so K fills it without touching
  B's or E1's files; the `json_ui` functions D fills (`provision_start`, `provision_progress`,
  `provision_complete`, `provision_errored`, the import and check messages, refresh-only
  drift), with their final signatures and empty bodies, called from where C1, C2 and E1 will
  call them.
- `src/agent/codes.rs` (the table, unused), `src/cli_json.rs` and `src/svchost.rs` stubs, each
  declared in both `src/lib.rs` and `src/main.rs`.

Behaviour identical to main except hidden flags that do nothing yet. Gates: fmt, clippy, the full
suite. As built: rather than being ignored, `-replace`, `-refresh-only` and `-exclude` were
refused right after argument parsing, before telemetry or state, in the words used when they
were unknown flags (`main` called `PlanOptions::refuse_unbuilt` in `engine.rs`, which `plan`
also called and C2 relaxed mode by mode; `main.rs` refused
them separately for a saved plan and for `cmd_destroy`, which E1 relaxed), and `-target-file`
and `-exclude-file` were read by `read_address_files` in `main.rs` (E1), so no flag was silently
ignored. **The modes shipped:** 27d5dbd removed `refuse_unbuilt` and the hidden flags.
`-replace`, `-refresh-only`, `-exclude`, `-exclude-file` and `-target-file` are visible on
`plan`, `apply` and the destroy command (with the combinations OpenTofu refuses still refused by
`check_plan_modes`), the destroy command's `-exclude` selects through `destroy_excluding`, and
`oxid refresh` is a visible command. With a saved plan, `-target`, `-target-file`, `-exclude`,
`-replace` and `-refresh-only` are refused, as the plan keeps its own.

### 11.1 Tracks

| Track | Owns | Scope | After | Size |
|---|---|---|---|---|
| A Parse | `src/hcl/parser.rs`, `src/hcl/json_parser.rs`, `src/hcl/mod.rs`, `src/config/loader.rs`, `src/config/validator.rs`, new `tests/language_parse_test.rs`, `tests/tf_json_test.rs`, `tests/modules_config_test.rs`, `tests/eval_test.rs` (first; B after it), and in `tests/cli_regressions_test.rs` only the assertion at `:3037` ("check blocks are not supported yet"), which E1 rebases over | Every construct of section 4 and the encryption block parsed into 6.1; parse-time refusals removed (section 3.2) except removed provisioner types, with the tests that assert them updated (`eval_test.rs:61` import and check, `:93` provisioners, `cli_regressions_test.rs:3037`); root ephemeral output and `enabled` with `count` refused at load; non-literal backend arguments recorded | interface | 4.5 d |
| B Evaluation and graph | `src/executor/eval.rs`, `src/executor/functions.rs`, `src/executor/funcspec.rs`, `src/executor/provider_functions.rs`, `src/executor/builtin_provider.rs`, `src/executor/unknown.rs`, `src/cty/*`, `src/dag/resource_graph.rs`, `src/dag/validation.rs`, new `tests/ephemeral_eval_test.rs`, `tests/modules_graph_test.rs`, `tests/functions_test.rs`, `tests/fixtures/functions/cases.txt`, `tests/eval_test.rs` (after A) | Ephemeral marks and noting ephemeral values with the run's secrets, the child variable sink (4.1), `ephemeralasnull`, `terraform.applying`, `self` in provisioner scope, graph edges from provisioner and connection configuration, `enabled` and import `id`/`for_each`, the destroy-provisioner reference rule, `enabled` expansion and null references, check nodes and scoped data, import expansion, ephemeral resource nodes and references and their refusal at expansion (3.3), the `unsupported` lists, deprecation collection, `provider::terraform::` functions; the `self` and `terraform.applying` assertions in `eval_test.rs` (`:607`, `:613`) updated | A (develops against the interface, rebases on A) | 8.5 d |
| C1 Engine: execution | `src/executor/engine.rs`, `src/executor/journal.rs`, `src/executor/objchange.rs`, new `src/executor/provisioner.rs`, `src/dag/walker.rs`, `src/provider/protocol.rs`, new `tests/provisioner_test.rs`, new `tests/ephemeral_test.rs`, `tests/lifecycle_test.rs` | `local-exec` create time with tainted-first writes and `commit_keep_open`, the create_before_destroy cases, `destroy_provisioners` and destroy time in every delete path (orphans whose block remains, `removed` blocks), `refuse_unsupported` (both), ephemeral sinks, `ephemeral_paths`, the pre-apply checks, the writer scans and the `UnsavedObject` redaction, `PlanSummary.variables`, the `echo-config` fault (`protocol.rs`), `enabled` orphans | B | 10 d |
| C2 Engine: planning modes | the same files as C1, new `tests/import_block_test.rs`, `tests/check_block_test.rs`, `tests/refresh_only_test.rs`, `tests/plan_time_expansion_test.rs` | Import blocks (with `has_changes`, the `Plan: N to import` line of `PlanSummary`'s `Display` and import-only apply), `-replace`, `-refresh-only` (fenced writes, gone objects as drift), `-exclude` in plan and in `destroy_addresses_in`, checks at plan and apply with the deferred check read and `check_reads`; CLI tests through the interface's flags | C1 | 8 d |
| D Output | `src/output/formatter.rs`, `src/output/json_ui.rs`, `tests/modules_plan_json_test.rs`, new `tests/plan_output_test.rs` | Fills the interface's `json_ui` stubs: import (`# x will be imported`, `importing`), replace-by-request, refresh-only drift and check text and JSON (the check read's two comment lines); provision UI messages and the suppressed and `quiet` lines; `provisioners` in configuration JSON; L-20. The `Plan:` summary line is C2's (`engine.rs:258`) | interface (fixtures from hand-built `PlanSummary`s), merges after C1 | 5 d |
| E1 CLI | `src/main.rs`, `tests/cli_regressions_test.rs`, `tests/saved_plan_test.rs`, `tests/tofu_cli_compat_test.rs` | Flags of 5.1 to 5.6 made visible and checked (`-target` with `-exclude`, file forms), `cmd_destroy`'s `-exclude` and refusal recording, `refresh`, `taint`, `untaint`, `state replace-provider`, `state migrate`, `import tfstate -`, saved-plan fields, `variable_values` without ephemeral variables and their saved-plan apply, the `enforced` checks, L-11 refusals in `existing_tfstate` and `check_state_imported`, root deprecation warnings | interface; merges after C2 and F | 7 d |
| E2 JSON and codes | `src/cli_json.rs`, `src/agent/codes.rs`, new `tests/json_output_test.rs`; `src/main.rs` after E1 has merged | Section 5.12. Payload structs and the code table from the interface on; the `main.rs` wiring (2 of the 5 days) only after E1 merges | interface; wiring after E1 | 5 d |
| F State | `src/state/backend.rs`, `sqlite.rs`, `postgres.rs`, `models.rs`, `migration.rs`, `tests/state_backend_test.rs`, `tests/pg_pool_env_test.rs` | `replace_provider` (fenced, long-form conversion), history and run words, `OXID_PG_POOL_MAX`, the migrate entry point | interface | 2.5 d |
| G Providers | `src/provider/registry.rs`, `manager.rs`, `install.rs`, `cache.rs`, `lockfile.rs`, `src/config/module_install.rs`, `src/svchost.rs`, new `tests/provider_install_test.rs`, `tests/module_install_test.rs` | 5.7, 5.8 (including the schema cache moved out of `manager.rs`), the readonly lock file | interface | 5 d |
| H Telemetry | `src/telemetry.rs`, `tests/telemetry_test.rs` | 5.10 | interface | 1.5 d |
| K Encryption and remote state | new `src/state/tofu_encryption.rs`, `src/state/remote.rs`, `Cargo.toml`, `Cargo.lock`, new `tests/tofu_encryption_test.rs`, `tests/remote_state_test.rs`, `tests/fixtures/encryption/**` | 5.9 decryption behind `prepare_tfstate`, the passphrase, `TF_ENCRYPTION`, L-11 refusal in `fetch_remote_state` | interface | 4 d |
| O Release and docs | new `Dockerfile`, `.github/workflows/release.yml`, `integrations/atlantis/**`, `tests/e2e/corpus.sh`, `tests/e2e/corpus-cases.csv`, `docs/*.md`, `CHANGELOG.md`, `README.md` | Section 9, the corpus harness, docs for every item (compatibility.md's "Not supported yet" list rewritten; `state-and-safety.md`'s trusted-configuration and agent warning; `postgresql.md`'s pooling limits), the Terragrunt spike | interface; docs finished last | 4.5 d |
| P Comparison and canary | new `tests/fixtures/probe/**`, new `tests/language_probe_test.rs`, new `tests/ephemeral_canary_test.rs` | Section 10.3's probe fixtures and section 10.4's canary test | interface; passes after C2, D and E1 merge | 3 d |

About 70.5 engineer-days (interface 2, A 4.5, B 8.5, C1 10, C2 8, D 5, E1 7, E2 5, F 2.5, G 5,
H 1.5, K 4, O 4.5, P 3). This reconciles with the items: the estimates of sections 4 and 5 add
to 61 days (section 4: 33, section 5: 28), and the interface (2), O (4.5: section 9, the corpus
harness, docs and the 2-day spike) and P (3) add 9.5. The critical path is the interface (2), A
(4.5), B (8.5), C1 (10), C2 (8), E1's rebase and merge on C2 (1), E2's `main.rs` wiring (2) and
the integration runs of sections 10.5 to 10.7 with the corpus gate (2): about 38 days. P's last
day runs beside E2's wiring. Everything else runs beside the path.

### 11.2 Merge order and gates

1. The interface commit lands first.
2. A, F, G, H, K, P (fixtures only) and O (without docs) run in parallel worktrees; their files
   are disjoint.
3. B rebases on A and merges. D develops from the interface and merges once C1 has.
4. C1, then C2 (same files, in sequence).
5. E1 develops from the interface, rebases on C2 and F, and merges. E2 develops its own files
   from the interface and adds its `main.rs` wiring after E1 has merged.
6. P makes its fixtures and the canary test pass on the integrated `main`. O finishes the docs
   and CHANGELOG last. The main session then runs section 10.5 to 10.7.

Each track's gates are those in AGENTS.md: fmt; clippy `--all-targets --all-features -D
warnings`; the full suite, with `OXID_TEST_PG_URL` for every track (AGENTS.md; CI fails a
PostgreSQL test without it), and each track's new tests that touch state run on both backends,
K's imports and `terraform_remote_state` reads in particular; the provider matrix's
local cases for C1, C2, G; the bench check for C1 and C2 (oxid-only regression). Each track's
change gets the four review passes, cold reviewers getting the diff, this design and the repo.

### 11.3 Stretch (only after every track above has merged, and only before the rc.1 cut)

- **Provider `for_each` (L-09)**, 4 days, touching A, B, C and E1's files: provider instances
  keyed `name.alias["k"]`, keys known before plan, the key stored in `provider_source`, removal of
  a key still used refused.
- **Early evaluation in module `source` and `version` (L-10)**, 3 days: root variables loaded
  before modules install, references limited to `var` and `local`, the resolved value pinned in
  `modules.lock.json` and re-checked.

Neither has a corpus case (both are root-only). Both are strictly opportunistic: neither delays
rc.1, and if either is not merged by the rc.1 cut, it moves to 0.11; release candidates carry
fixes only.

### 11.4 If the release slips

Cut in this order, each to 0.11: the stretch items; 5.9 decryption (keep the parse and the
warning, which is 1 day of A); `oxid state migrate` (keep the pool size);
L-14; E2's list of commands down to `state list`, `state show`, `show` without a plan, `drift` and
the error object. Never cut: lazy refusal, L-01, L-03, L-06, the canary tests, the corpus gate.

## 12. Release plan

1. Tracks merge on `main` as above, each green.
2. Corpus baseline on 0.9.1, then the full gate set, the corpus gate and the live runs on the
   integrated `main`.
3. **0.10.0-rc.1**, published as a GitHub pre-release (Homebrew and `install.sh` skip it; testers
   opt in with `OXID_VERSION=v0.10.0-rc.1`; the image is pushed with its rc tag only). CHANGELOG
   "Upgrading from 0.9" notes: provisioners now run, for agents too (guardrails come in 0.11);
   `enabled` changes addresses; commands that newly take `--json` print an error document on
   failure (existing `--json` formats are unchanged); provisioners inherit oxid's environment,
   database variables included; `TF_LOG` is read
   (provider stderr still needs `TF_LOG_PROVIDER` or `--verbose`); `encryption` with
   `enforced = true` refuses writes. (`-state`, `-state-out` and `-backup` were refused before
   too; only their message changes, so the note lists them under messages, not behaviour.)
4. Soak 3 days. If the soak has no findings, stable follows rc.1 directly. Fixes only; rc.2 (and
   rc.3) only if fixes are needed, each soaked again.
5. **0.10.0 stable** on the owner's go, after the corpus gate (its thresholds are hard gates) and
   the live runs pass on the final candidate. The docs site promotes it to Latest.

## 13. Out of scope

### 13.1 Done in 0.9.1 (not in this design)

What 0.9.1 fixes, from `git log main..worktree-agent-a7869a2f689c24cc6` (head 98cc5fd) and its
CHANGELOG: B1 (regex class end, b58c257), B2 (null sensitive attribute in a block, and sensitive
paths in plan JSON, 7e5a767), B3 (`lifecycle` bools given as strings, 8831e5e), B4
(`v`-prefixed module versions, 3cfea45; a `v`-prefixed provider version is refused, 5747083),
B6 (a template with an unknown part is not null, 7f6be45), B7 (output padding with null
outputs, 5cb1d84), B8 (provider name case in plan JSON, 5feb1b8), B9 (modules.json `./..`,
b727c4e), B10 (the no-configuration-files message, fe25fd8), L-19 (flush heredocs with strip
markers, 04243d6 and 98cc5fd), C-31 (an S3 backend with `role_arn` or `assume_role` is
**refused** by `init` and `sync`, not honoured, d2b0c42) and C-51 (`-json` on a command without
it fails in OpenTofu's words, 6f86350). No commit matches B5 (object attributes quoted in
provider-planned values): it is not fixed in 0.9.1 and is tracked as an open corpus bug until
it is. 0.10's corpus baseline is taken on 0.9.1 so that these do not count twice; honouring
`role_arn` and `assume_role` stays later.

### 13.2 Later, with reasons

| Item | Why not 0.10 | When |
|---|---|---|
| Ephemeral resources, Open/Renew/Close (L-02) | L; per-walk handle lifecycle on every exit path and deferred provider configuration; the corpus case is count-gated off (4.10) | 0.11 |
| `remote-exec`, `file`, `connection` (L-04) | An SSH client (bastions, agents, host keys) and WinRM are a large new surface; no corpus module uses them in core code; lazily refused (3.2) | later, on demand |
| Override files (L-12) | Many merge rules; refusal is explicit; mostly CI backend overrides that oxid does not use | 0.11 |
| `-generate-config-out` (L-08) | Needs an HCL writer from schema values and the schema's optional/computed flags | after import blocks settle |
| Windows (C-38) | Needs the go-plugin TCP transport with AutoMTLS and a Job Object watchdog; WSL works | 0.11 or later |
| `fmt` (C-04) | Byte-exact canonical formatting needs a golden corpus against `tofu fmt`; keeping `tofu fmt` costs nothing | 0.11 |
| `test` (C-06) | XL; `tofu test` never touches oxid state | later |
| `console` beyond stdin (C-05) | The stdin form is small but not asked for in this release; the REPL needs a line editor | 0.11 (stdin first) |
| `cloud` block, `backend "remote"` (C-37, L-22) | A product decision: oxid keeps its own state; the refusal message should name the migration (one line, can ride in O's docs) | never (message only) |
| oxid state in S3 or GCS (C-36) | Per-row locks and fencing need a transactional store | never; document managed PostgreSQL |
| Cost estimation (C-52) | Plan JSON works with existing tools | never built in |
| MCP server (C-27) | A separate proposal, after the JSON contract is stable for a release (design 0004 section 7.4) | separate design |
| Agent-mode envelope, detection and guardrails (0004 sections 3.1, 3.2, 3.4, 3.7) | Changes output and refuses deletes for every `OXID_AGENT_ID` user; builds on 5.12 | 0.11 |
| `providers lock`, `providers mirror`, `providers schema -json` (C-08 to C-10) | Useful, not blocking; registry installs already lock every platform's `zh:` hashes | 0.11 |
| Deposed objects (C-35) | M; a known limit with a documented manual path | 0.11 |
| gcs, azurerm, http state readers (C-30) | `tofu state pull \| oxid import tfstate -` covers them (5.5) | on demand |
| Multi-workspace import, `force-unlock`, `get`, multi-address `state rm`/`mv` (C-32, C-19, C-22, C-18) | Small conveniences with workarounds; kept out to hold scope | 0.11 |
| Encryption of oxid's own state (C-34) | Needs key management design; can reuse 5.9's key providers | later |
| Other key providers (`aws_kms`, `gcp_kms`, `openbao`, `external`) | Each needs a cloud SDK or a subprocess protocol; refused by name | 0.11 (aws_kms first) |
| Refinements, exact number literals (L-25, L-26) | Planned in design 0003 | per 0003 |
| `base64gzip` (L-18) | A byte-exact port of Go's flate; a wrong byte is a perpetual diff | later |
| Deferred-read display (corpus C1) | Needs the schema's computed flags in the deferred path (design 0005 out of scope) | 0.11 |

## 14. Complexity tracking

| Complexity | Why it is needed | Simpler alternative rejected because |
|---|---|---|
| Lazy refusal (unsupported lists on nodes, one check per plan) | One `count = 0` provisioner or unused variable blocks whole modules today | Supporting every construct fully: remote-exec and ephemeral resources are each larger than this release |
| Tainted-first write before create-time provisioners, and `commit_keep_open` for its second write | A crash between create and provisioner must not lose the provisioner, and for create_before_destroy must not lose the old object's `replace-destroy` op | Write once after the provisioner: a crash leaves a "created" object whose provisioner never ran, with no signal. A plain second `commit`: it clears the old object's op, and a crash leaks the object |
| `ephemeral_paths` on each change and a byte scan of the run's ephemeral values at the writers | A missed sink stores a secret in plain text; the writers see JSON strings, not marks, so a mark assertion there cannot work | Sink checks only: one missed path is a leak. Keeping typed values to the writers: `PlannedChange`, `RowWrite` and the plan body are JSON throughout, a rewrite larger than this release |
| `PlanOptions` replacing positional arguments | Three new plan modes; six positional parameters become unreadable | More parameters: every call site changes again for each mode |
| A cache layout shared with OpenTofu, and oxid's metadata moved out | Monorepos and CI with both tools share one cache | oxid's own layout: no sharing with tofu, the point of C-12 |
| `src/svchost.rs` | Discovery and tokens are needed by modules and providers | Calling `module_install::registry_token` from provider code: one more crossing between the provider and config layers, which already import each other (`install.rs:14`, `module_install.rs:24`); the new module does not remove those, it avoids adding to them |
| Two crypto dependencies | Decrypting OpenTofu state needs AES-GCM and PBKDF2 | Hand-written crypto: never |

## 15. Decisions where the analyses disagree, or where the source overrules them

| Topic | Analyses | Decision and reason |
|---|---|---|
| Ephemeral resources in 0.10 | language: 0.10 after L-01; corpus: needed for secrets-manager | **Lazy refusal only** (owner decision, section 17). secrets-manager's block is `count`-gated and off by default (section 2), so lazy refusal unblocks the atlantis example that keeps the default; the module's `examples/complete` turns it on, so corpus case 46 stays refused and counts toward the "at most 5". The full feature is the largest item and goes to 0.11. |
| Provisioners at plan only | corpus: "plan only needs them parsed" | **Parse and run.** Parsing alone would make `apply` silently skip `local-exec`, a wrong apply (constitution IV). |
| Where remote-exec is refused | language: "when an instance is about to be created" | **At plan**, before any change (3.2). Refusing at apply leaves a partial run. |
| `encryption` | language: never (keep refusing); CLI: parse and decrypt | **Parse, warn, decrypt pbkdf2/aes_gcm on import, refuse writes when enforced.** Refusing `validate` blocks OpenTofu users for a block that does not affect oxid's state; `enforced` is honoured fail-closed. |
| JSON for every command | CLI: the full 0004 envelope in 0.10 | **`--json` payloads and the error object now; envelope and guardrails in 0.11.** The envelope changes output for existing `OXID_AGENT_ID` users. |
| `TF_LOG` | 0006 deferred it over unmasked provider stderr | **oxid's own targets only; provider stderr needs `TF_LOG_PROVIDER` or `--verbose`.** |
| Shared cache safety | CLI: "cache verifies by hash, so sharing is safe" | **True for oxid, not for tofu:** oxid writes marker and schema files into package directories, which would change tofu's `h1:`; they move out (5.8). |
| `taint`/`untaint`, `show` state JSON | CLI: must / should | **In.** Both are small and fall out of `-replace` and E2's payloads. Other CLI "should" items go to 13.2. |
| `TF_CLI_ARGS` | n/a | Supported since 0.8 (`with_env_args`, `main.rs:635-678`); new flags work through it. |
| Corpus refused count | proposal: "42" | **42 confirmed** from `corpus.csv` (26 plus 16); 7 of them are 0.9.1 bugs, and 1 (case 46) stays refused in 0.10. |
| Ephemeral sinks | first draft of this design: `count`, `depends_on` and a check's `error_message` refuse | **tofu 1.11.5 overrules it:** `count` accepts ephemeral values and `error_message` only warns (section 2); `depends_on` holds references, not values. |
| `-replace` of a missing address, reason order | first draft of this design: a warning; requested before triggers | **tofu 1.11.5 overrules it:** no warning; triggers win over a request (section 2). |

## 16. Risks

- **The engine tracks are long** (C1 and C2, 18 days on one file). If C2 slips, `-exclude` and
  `-replace` (small) land first and import blocks last.
- **Provisioners change what apply does** for every configuration that has one and used another
  tool to run it. The CHANGELOG says so first.
- **Ephemeral sinks** are many; the path check and the byte scan at the writers are the backstop,
  and the canary test (with the `echo-config` fault) is their check. The byte scan skips values
  shorter than 8 bytes, which only the path check covers.
- **`local-exec` runs for agents in 0.10.** An agent that writes a configuration can run any
  program through it; the docs warn agent setups, and guardrails come in 0.11.
- **Crypto compatibility** rests on fixtures written by tofu; none is generated by oxid.
- **The corpus harness** depends on module registry pins and an offline stub; a flaky case is
  rerun once, and a change in a pinned module's tag is refused by the pin check.
- **OpenTofu has moved on** (1.12 and 1.13 are current; 1.11 is marked unmaintained in its docs).
  0.10 still follows 1.11.5 and 0.11 moves to 1.13 (section 17).

## 17. Decisions

The owner answered the open questions of the first draft on 2026-12-21. Each answer is applied
in the sections named.

| # | Question | Decision | Applied in |
|---|---|---|---|
| 1 | Target version | Follow OpenTofu 1.11.5 in 0.10; move to 1.13 in 0.11. | 1, 10.2, 16 |
| 2 | Ephemeral resources | Lazy refusal only in 0.10; the full feature in 0.11. | 3.2, 4.10, 13.2, 15 |
| 3 | Agent mode | `--json` payloads and codes in 0.10; the 0004 envelope, detection and guardrails in 0.11. | 5.12, 13.2 |
| 4 | Encryption | Accept the block with a warning; decrypt pbkdf2/aes_gcm on import; refuse writes only under `enforced = true`. | 5.9 |
| 5 | `TF_LOG` and provider stderr | `TF_LOG` raises oxid's own logs; provider stderr only with `TF_LOG_PROVIDER` or `--verbose`. | 5.10 |
| 6 | `-show-sensitive` | Accepted as a no-op: oxid never prints secrets on request. | 5.6, 8 |
| 7 | Image | Publish `ghcr.io/ops0-ai/oxid` (alpine) with keyless cosign signatures, build provenance and an SBOM. | 9.1, 9.2 |
| 8 | Provisioners and agents | `local-exec` runs for agents too in 0.10, and the docs warn agent setups; agent-mode guardrails (refusing deletes and `local-exec` without a human) come in 0.11. | 4.2, 8, 12, 16 |
| 9 | Release candidates | rc.1, then stable after a 3-day soak with no findings; rc.2 or rc.3 only if fixes are needed. | 12 |
| 10 | Corpus thresholds | Hard gates for stable. | 1, 10.6, 12 |
| 11 | Atlantis | The scripted command replay is enough; no real deployment is tested. | 9.3 |
| 12 | Terragrunt | A spike only in 0.10; the direction (for example one unit, one workspace) is decided after it. | 9.4 |
| 13 | Stretch | Provider `for_each` and early evaluation in module sources are strictly opportunistic and never delay rc.1. | 11.3 |
