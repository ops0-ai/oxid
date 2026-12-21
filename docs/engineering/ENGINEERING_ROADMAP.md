# Engineering roadmap and tracker

The single tracker for the enterprise-readiness initiative. Every row links to the audit that found it. Status is what has been verified, not what is planned: **Done** means merged with a regression test and an independent review.

Audits (Phase 0, 2026-12-14): [architecture](ARCHITECTURE_AUDIT.md), [core engine](CORE_ENGINE_AUDIT.md), [locking](DISTRIBUTED_LOCKING.md), [state consistency](STATE_CONSISTENCY.md), [execution recovery](EXECUTION_RECOVERY.md), [compatibility](PROVIDER_COMPATIBILITY.md), [security](SECURITY_THREAT_MODEL.md). Modules design: [0002](../design/0002-modules.md).

Release rule: no row marked P0 may be open when a version is tagged. A high overall pass rate does not offset a single P0.

## P0: can destroy, duplicate or lose track of infrastructure

| ID | Item | Found by | Track | Status |
|---|---|---|---|---|
| P0-1 | Duplicate `resource`/`data` blocks (and `*_override.tf`) created two real objects at one address | Core F1 | A | **Done** (1e26848, reviewed) |
| P0-2 | `for_each` over a list with repeated values created one address twice | Core F2 | A | **Done** (1e26848, 42209aa, reviewed) |
| P0-3 | `prevent_destroy` ignored when `count`/`for_each` shrinks | Core F3 | A | **Done** (1e26848, reviewed) |
| P0-4 | `sync` unlocked and non-transactional: can delete rows a running apply created; write errors ignored | Arch R1, Locking G2 | B | **Done** (53ecaa0..1ec0154, reviewed, PG + SQLite) |
| P0-5 | tfstate reader ignores `module` and `deposed`: wrong object in state, real resources untracked; v3 tfstate imports nothing | Compat 1, 4; Modules Track 0 | B | **Done** (53ecaa0..1ec0154, reviewed, PG + SQLite) |
| P0-6 | A run whose lock lapsed or was released can still save (no fencing check at write time) | Locking G1 | B | **Done** (53ecaa0..1ec0154, reviewed, PG + SQLite) |
| P0-7 | Postgres lock expiry uses client clocks; renewal failure does not stop the run; renewal can hang | Arch R3, R4; Locking G5, G6 | B | **Done** (53ecaa0..1ec0154, reviewed, PG + SQLite) |
| P0-8 | `create_before_destroy` not propagated to dependencies; old dependency destroyed while still in use | Core F5, Compat 2 | C | **Done** (7be43e3..4031eb5, reviewed, PG + SQLite) |
| P0-9 | Apply calls cut off at 600 s regardless of `timeouts`; slow creates (RDS, EKS) leave objects outside state | Arch R2, Core F6 | C | **Done** (7be43e3..4031eb5, reviewed, PG + SQLite) |

## P1

| ID | Item | Found by | Track | Status |
|---|---|---|---|---|
| P1-1 | In-place updates not journaled | Arch R5, Recovery 5 | B | **Done** (53ecaa0..1ec0154, reviewed, PG + SQLite) |
| P1-2 | Outputs saved after locks released, without a version check | Arch, Locking | B | **Done** (53ecaa0..1ec0154, reviewed, PG + SQLite) |
| P1-3 | `import tfstate`/`init` import hide failed rows and mark import done | Locking G3 | B | **Done** (53ecaa0..1ec0154, reviewed, PG + SQLite) |
| P1-4 | `oxid import <addr>` and `workspace delete` can erase a live run's journal/locks | Locking G4 | B | **Done** (53ecaa0..1ec0154, reviewed, PG + SQLite) |
| P1-5 | CBD replacements reported as delete-then-create in plan output and JSON | Compat 3 | C | **Done** (7be43e3..4031eb5, reviewed, PG + SQLite) |
| P1-6 | Provider `Stop` has no timeout; providers survive a `kill -9` of oxid | Recovery 6, 7 | C | **Done** (7be43e3..4031eb5, reviewed, PG + SQLite) |
| P1-7 | Plaintext secrets readable by the `oxid query` reader role | Security H-1 | D | **Done** (0ad2719..e286dd1, reviewed, PG + SQLite) |
| P1-8 | Postgres TLS not verified by default; encryption key travels over it | Security H-2 | D | **Done** (0ad2719..e286dd1, reviewed, PG + SQLite) |
| P1-9 | Provider signing keys come from the registry being checked | Security H-3 | D | **Done** (0ad2719..e286dd1, reviewed, PG + SQLite) |
| P1-10 | `oxid.db` and logs created with default permissions | Security, Arch | D | **Done** (0ad2719..e286dd1, reviewed, PG + SQLite) |
| P1-11 | Postgres tests silently pass when `OXID_TEST_PG_URL` is unset; no PG in CI | Arch | E | **Done** (6db7992..d3ce371; workflow not yet run on GitHub) |
| P1-12 | Saved plans (`-out`) cannot be applied; nothing binds apply to the reviewed plan | Arch, Security H-4 | F | **Done** (320e3e0..df3af13, reviewed, checked against Terraform compatible.go, PG + SQLite) |
| P1-13 | `try()` treated as a set when only a later argument is a set (Terraform keeps the first) | Review of Track A | C | **Done** (7be43e3..4031eb5, reviewed, PG + SQLite) |
| P1-14 | No `tfstate` export (no way back to Terraform) | Compat 5 | G | **Done** (3b356ca..482cf47, reviewed, tofu 1.11.5 + terraform 1.5.7 no-changes, PG + SQLite) |

## P2 and later

- Modules (design 0002, Phase 1 local, Phase 2 registry and git), `dynamic` blocks, `moved`/`import`/`removed` blocks, 71 missing built-in functions.
- Differential compatibility harness under `tests/compat/` with a generated matrix (design in the compatibility audit).
- Seeded randomized crash harness and the 15 new fault hooks (execution recovery audit).
- History rows for `state rm`/`mv` and schema-upgrade saves.
- Track B follow-ups (CHANGELOG "Known limits"): concurrent applies can overwrite each other's outputs (needs an outputs lock); concurrent `init` double import; `record_import` outside the import transaction; sync/import tfstate not re-fenced on `__workspace__`; PG session SETs behind PgBouncer transaction pooling and `statement_timeout` capping `oxid query`; old and new binaries mixed on one PG (bump schema version at release); `reap_dead_runs` busy errors not retried; expired-lock output fence test; fenced no-op save sends the unchanged object to the errored file; x ↔ x[0] move and journal cleanup unfenced.
- Apply-time plan check vs Terraform `compatible.go` (Track F review): null `dynamic` planned value is stricter than Terraform (accept anything, line 239); looser: set length growth, structural `dynamic` compare, refinements, extra keys; confirm the CreateThenDelete/DeleteThenCreate swap is never refused.
- Track D/F follow-ups: re-verify of old provider caches tested only at helper level; unredacted run error messages; saved-plan hash is integrity only (HMAC keyed in the backend later); copied state DB keeps its workspace id.
- Track G follow-ups: store output cty types (list/set outputs export as tuples; `output -json` typing); export does not write `dependencies`/`create_before_destroy`; `apply_uses_refreshed_values_of_unchanged_dependencies` flaked once under heavy load.
- Agent governance: identity, policy, approval, budgets (security H-4).
- Multi-workspace graph and cross-workspace execution; continuous reconciliation. Not started; design only after P0 and P1 close.
- Live cloud lifecycle matrix: AWS (approved: cheap resources, eu-central-1, $10 cap), Kubernetes on a throwaway local kind cluster, Azure and GCP blocked (no approved sandbox).

## Tracks

Tracks run one at a time on this laptop (one heavy build at a time), each in its own worktree, each merged only after an independent review approves it.

| Track | Scope | Files |
|---|---|---|
| A | Core engine P0 (duplicates, list `for_each`, `prevent_destroy`) | `src/hcl/`, `src/dag/resource_graph.rs`, `src/executor/engine.rs` |
| B | State safety (fencing, DB clock, renewal, sync/import, journal updates, outputs) | `src/state/`, `src/main.rs`, `src/executor/journal.rs`, `src/executor/engine.rs` |
| C | Execution ordering and provider lifecycle (CBD, timeouts, Stop, plan order) | `src/executor/engine.rs`, `src/provider/`, `src/output/` |
| D | Security (reader views, TLS, pinned keys, file modes) | `src/state/postgres*.rs`, `src/provider/registry.rs` |
| E | CI (Postgres service, fail-not-skip) | `.github/workflows/`, `tests/` |
| F | Saved-plan apply with integrity hash | `src/main.rs`, `src/planner/` |
| G | tfstate export | `src/state/`, `src/main.rs` |

## Modules (full support, design 0002, required for the release)

Decision (2026-12-15): the release ships with full module support (local, registry, git, https) so real registry modules run unchanged. Tracks run in order, one heavy build at a time.

| Track | Scope | Status |
|---|---|---|
| T1 | State addresses: parser, module-aware tfstate import/sync/export, `state mv`/`rm`/`list`, atomic multi-row moves | **Done** (370a485..0157e7f, reviewed) |
| T2 | Config tree and syntax: module calls, `dynamic`, `moved`/`removed`, lifecycle additions, template directives, argument expansion | **Done** (aa62d52..0b32dbf, reviewed 3x; try/can now re-raise unsupported/invalid errors) |
| T3 | Built-in functions (71 missing), IPv6 CIDR, plus the ~9 partly-implemented builtins found in T2 review | Done (fd05293..72c1be9; 16 cold reviews, 1510-case tofu corpus; closed 30+ secret leaks in marks/error masking, many pre-existing) |
| T4a | Typed value model: cty types, sets, typed unknowns, runtime marks, number precision, schema conversion at the provider boundary (design 0003, a7eafc1; ~29 d, 9 steps, user approved full scope 2026-12-16) | Step 0 done (e032d63: 1914-case corpus, gaps.txt 55); step 1 done (2453fe8..3f161d3: src/cty, 39 tests, 3 cold reviews); step 2 done (27b974e..29e33e4: typed provider boundary, 4 cold reviews); step 3 done (083bd71..7e4e591: typed evaluation, 29 gaps closed); step 4 done (b8df51a..4cbbbbb: 121 native functions, 20 gaps closed); agent-mode bug fixes merged (571a9d1); step 5 done (42963c2..584802a: runtime marks, marks.rs deleted, 2 leaks closed); v0.6.0 released 2026-12-17 (061b9c2, tag v0.6.0, binaries published, oxid.sh updated); steps 6–8 and modules in 0.7 |
| T4 | Module evaluation: inputs, outputs, `nullable`, deferred `validation`, sensitivity, `templatefile` | Done (5f0506c..f64a08e; dynamic, directives, expansion, templatefile at root) |

Release blockers carried into T4-T6 (from the T3 reviews; details in 0002-modules.md gaps):
- Typed value model: sets are not a distinct type (`for i, v in toset(...)` gives indexes), typed variables and conditionals lose cty types, `length()` of a list holding unknowns is unknown. Carry sensitivity on values (as OpenTofu does) in the same change, replacing the static marks analysis that took 16 review rounds to make sound.
- Inexact whole-number quotients (`ceil(length(x) / 3)`) raise Unsupported until values carry precision. Awaiting the user's call on an interim approximation.
- `for_each` with known keys and unknown values is refused (T5).
- Convert values to the schema type before provider RPCs (T6): closes derived secrets in provider text and the msgpack errors.
- `timestamp`/`uuid`/`bcrypt`/`plantimestamp` need the plan/apply phase (T6).
| T5 | Graph and expansion: module/data `count`/`for_each`, provider inheritance | In progress (0.7) |
| T6 | Engine: `moved`, `removed`, conditions, `replace_triggered_by`, `terraform_data`, `-target=module.x`, saved plans | Queued |
| T7 | Plan output (human and JSON) | Queued |
| T8 | Installer: registry, git, https, credentials, pins, security | Done (7ff7523..8f01136 rebased, 653656e; modules.json byte-identical to tofu get) |
| T9 | Dynamically typed attributes (azapi `body`) | Queued |
| T10 | Integration: lift the refusal, compatibility suite vs OpenTofu, CHANGELOG, docs | Queued |

## Live cloud QA findings (2026-12-15; AWS eu-central-1 run oxidqa-202612151730, GCP ops0-470113 run oxidqa-202612151158)

Reports: [AWS](CLOUD_TEST_MATRIX.md), [GCP](CLOUD_TEST_MATRIX_GCP.md). Fixes run as track Q after modules T2.

| ID | Finding | Severity | Status |
|---|---|---|---|
| Q-1 | `provider_meta` was sent as an object of nulls, so every Google create failed | High | **Done** (b753b05, verified live on GCP) |
| Q-2 | A value copied into a sensitive attribute is masked everywhere it appears (a bucket name, an SSM parameter's `name`, an output); on PG the apply then fails because no encryption key is set | Medium | **Done** (track Q; masking follows references; stored-sensitive outputs stay encrypted) |
| Q-3 | A nested block holding any sensitive attribute is printed whole as `(sensitive value)`, which hides real changes (GCP `attached_disk.source`) | Medium | **Done** (plan masks leaves; `state show`/`history` still mask the whole block) |
| Q-4 | Export leaves out schema sensitive marks, so `plan -refresh=false` in OpenTofu 1.11.5 shows a change that isn't there | Low | **Done** (export writes schema marks; OpenTofu 1.11.5 no changes, Terraform 1.5.7 plans marks-only updates) |
| Q-5 | The docs and the interrupt message say in-flight work finishes on Ctrl-C; in fact Stop cancels it, as in Terraform | Low (docs) | **Done** |
| Q-6 | Unchanged map entries are printed with `+` in plan and `state show` | Low | **Done** |
| Q-7 | Drift reports the computed `attachment_count 0 → 1` as a change; check against Terraform | Low | **Done** (documented: matches `terraform plan -refresh-only`) |
| Q-8 | Provider WARN lines print as raw JSON; progress counters don't start at 1; `-target` prints no warning; the stale saved-plan error says "Re-run apply" | Low | **Done** |
| Q-9 | No real AWS create took longer than 10 min (RDS about 5 min, EKS 7.5 min), so P0-9 is proven only by an 11-min `time_sleep` | Note | — |
| Q-11 | Track Q follow-ups: `oxid query` shows secrets of rows imported from Terraform 1.5 until the next apply (needs schema marks at import, in both backends); set-mark fix and L2 drift masking have no end-to-end test (no local provider with sets) | Low | Open |
| Q-10 | The ops0 destroy hook reads `OPS0_ALLOW_DESTROY` from the session environment, not the command; a full destroy through oxid on GCP is untested | Note | — |
