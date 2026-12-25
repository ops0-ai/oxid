# E2E Test Fixtures

End-to-end test fixtures for `oxid` CLI validation. Each directory contains a
complete infrastructure configuration in different formats.

## Fixtures

| Directory | Format | Providers | Tier |
|-----------|--------|-----------|------|
| `01-pure-hcl` | HCL only (.tf) | random, null, local | 1 (no creds) |
| `02-pure-tf-json` | JSON only (.tf.json) | random, null, local | 1 (no creds) |
| `03-mixed` | HCL + JSON | random, null, local | 1 (no creds) |
| `04-aws-hcl` | HCL only (.tf) | aws, random | 2 (AWS creds) |
| `05-aws-tf-json` | JSON only (.tf.json) | aws, random | 2 (AWS creds) |
| `06-aws-mixed` | HCL + JSON | aws, random | 2 (AWS creds) |
| `07-apply-destroy` | HCL only (.tf) | random, null | 1 (no creds) |
| `08-modules` | HCL, nested local modules | random, null, terraform_data | 1 (no creds) |

Also here:

- `provider_matrix.sh`: init, plan, apply, no-op plan and destroy for one small config per
  provider (and `modules`, the `08-modules` fixture), then a table.
- `modules_compat.sh`: real registry modules (`tests/fixtures/modules/compat/`), plan only and
  offline, compared with OpenTofu: `modules.json`, `validate`, the human plan and the plan JSON.
- `corpus.sh`: the module corpus, 261 configurations planned offline by oxid and OpenTofu
  1.11.5, the human plan and the plan JSON compared (`corpus-cases.csv`). 201 are public module
  examples; 60 are local fixtures under `corpus-local/` (module column `local`) for override
  files, provider `for_each`, ephemeral resources and variables, `import`, `removed`, `check` and
  `moved` blocks, on null, random, time, local and `terraform_data` only. A case is a "same plan"
  only when both the plan JSON and the human plan text match. `corpus.sh selftest` runs on every
  pull request; `.github/workflows/corpus.yml` runs the whole corpus weekly (and by hand before a
  release) and fails through `corpus.sh check results.csv` when a case that is a same plan in
  `corpus-baseline.csv` stops matching or the same-plan count drops. A new case needs a baseline
  row (its bucket when added). The registry rows of `corpus-baseline.csv` are the 0.10.0 run;
  replace them with the previous release's `results.csv` (case and bucket columns) after each
  release. The 0.10 release gate (`corpus.sh gate`) takes a 0.9.1 run that predates the local
  cases, so it now needs a baseline covering them.
- `corpus-local/` cases that do not plan the same yet (kept, bucket "planned with differences"):

  | Case | What differs |
  |---|---|
  | `ephemeral-random-password`, `ephemeral-count`, `ephemeral-as-null`, `ephemeral-module-output` | plan JSON: oxid leaves ephemeral resources out of `configuration`, `planned_values` and `resource_changes` (OpenTofu lists them, action `open`), and adds `ephemeral.random_password` to `references` |
  | `check-scoped-data` | plan JSON: oxid leaves the data source scoped to a `check` block out of `configuration` |
  | `import-with-replace`, `import-time-static` | human plan: for an import that must be replaced oxid prints no `# Warning: this will destroy the imported resource` line; in `import-with-replace` it hides the unchanged attributes OpenTofu lists, and in `import-time-static` OpenTofu's `rfc3339` line carries `# forces replacement` twice, oxid's once |
- `live/`: real registry modules applied to AWS and GCP by hand (creates resources; see its
  README).

## Running Tests

```bash
# Fast unit/integration tests only (e2e tests are #[ignore]'d)
cargo test

# Tier 1: no-credentials e2e (needs network for provider downloads)
cargo test -- --ignored

# Tier 1 + Tier 2: all e2e (needs AWS credentials)
OXID_E2E_AWS=1 cargo test -- --ignored

# Single fixture
cargo test -- --ignored e2e_03_mixed
```

## What Each Command Exercises

| Command | Network | What it tests |
|---------|---------|---------------|
| `validate` | No | Config parsing (.tf, .tf.json, mixed), variable resolution, DAG construction |
| `init` | Yes | Provider registry discovery, binary download, gRPC handshake |
| `plan` | Yes | Full pipeline: parse -> DAG -> provider schemas -> diff -> plan output |

## Design Notes

- **`NO_COLOR=1`** is set on every command so the `colored` crate outputs plain text, making `predicates::str::contains` assertions reliable.
- **Temp work dirs** (`TempDir`) give each test its own `.oxid/` — isolated SQLite state and provider cache. No shared state between tests.
- **Provider cache is not shared** between tests (each downloads independently). This is intentional for isolation but means `init` + `plan` tests are slower (~60MB for Tier 1 providers, ~400MB for AWS).
