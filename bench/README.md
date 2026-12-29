# Benchmarks and provider matrix

## Benchmarks

```bash
cargo build --release
bench/run.sh 100                      # oxid, terraform, tofu
bench/run.sh 1000 oxid tofu           # pick engines
bench/run.sh 10000 oxid              # release QA only, on a quiet machine
OXID_BIN=/path/to/oxid bench/run.sh 100
BENCH_REPEAT=5 bench/run.sh 1000 oxid # more runs per step (default 3)
BENCH_GEN_FLAGS=--no-indexed-refs BENCH_TAG=compat bench/run.sh 100
```

`bench/gen.py <N> <dir>` writes a `main.tf` of exactly N resource instances using only
`hashicorp/null`, `hashicorp/random` and `hashicorp/time` (no credentials), up to 10,000 and
more: 40% chains of depth 10 (each link references the predecessor's `.id`), 15% `count`
groups, 10% `for_each` groups, 5% `time_static`, the rest fan-out from a `random_pet` root
plus independent pets.

`run.sh` runs init, first apply, no-op plan (refresh on), no-op plan (refresh off), import and
destroy for each engine, `BENCH_REPEAT` times (default 3, at least 2), each time in a fresh
directory that is deleted afterwards (the logs are kept). Providers are downloaded in an untimed
warm-up (tf/tofu share `TF_PLUGIN_CACHE_DIR`; oxid gets a copied `.oxid/providers`), so no
timing includes provider downloads.

Run 1 measures and is not timed; runs 2 and later run every engine plain, as a user would, and
are timed (wall time is the median of those that passed; `(changes!)` marks a "no-op" plan that
still proposed changes, `(k/N passed)` a step that did not pass every run). Run 1 records:

- peak memory, twice: the total RSS of the step's process tree (engine and providers), sampled
  every 50 ms with `ps`, and the largest single process from `/usr/bin/time -l` (macOS) or `-v`
  (Linux), which is not the total footprint;
- database writes (oxid): with SQLite, the bytes the step wrote to the WAL (a reader holds a
  snapshot open during the step so the WAL is neither reused nor deleted) and whether
  `PRAGMA data_version` changed; with `OXID_DATABASE_URL`, the change of `pg_stat_database`'s
  `xact_commit` and `tup_inserted + tup_updated + tup_deleted` (needs `psql`; each run gets
  its own schema, `bench_<engine>_<run>`, dropped after it);
- lock wait (oxid): the `wait_ms` of the `lock.acquired` debug events, summed (`TF_LOG=DEBUG`
  to a file; binaries before 0.11.4 log no such event).

The import step (oxid only) exports the applied state (`state export`, not timed) and runs
`import tfstate` of it in a fresh initialised directory (and schema). The results file names the
machine, OS, repository commit, the oxid binary with its sha256 and version, and OpenTofu's
version. Results land in `bench/results/<date>-<size>[-tag].md`. Keep laptop runs small (100 to
1,000 resources); the 5,000 and 10,000 runs belong to release QA on a quiet machine.

### Baseline (oxid 0.4.4, 2026-12-12, Mac15,9, 16 CPUs)

The full config fails on oxid 0.4.4 at validation (`Error: Missing resource instance key`
for `random_id.cnt0[0].hex`, see `results/2026-12-12-100-full.md`). The comparable baseline
uses `--no-indexed-refs`, which only replaces that indexed reference in the `for_each`
groups with `each.key`. All three engines ran the same simplified config.

| N=1000 step | oxid | terraform 1.5.7 | tofu 1.11.5 |
| --- | ---: | ---: | ---: |
| init (providers cached) | 0.03s | 0.50s | 0.51s |
| first apply | 1.75s | 11.58s | 1.44s |
| no-op plan (refresh on) | 1.26s (changes!) | 1.04s | 0.92s |
| no-op plan (refresh off) | 0.89s (changes!) | 0.95s | 0.93s |
| destroy | 0.28s | 14.69s | 1.71s |

oxid's "no-op" plans propose replacing every `time_static` (perpetual diff bug), so its plan
numbers include that diff. N=100: `results/2026-12-12-100-compat.md`.

### v0.5 (parallel plan, schema cache, 2026-12-12)

Full config (indexed refs). oxid before = `feat/iaad-speed-security` before track C2
(`results/*-before.md`); after = `results/*-v0.5.md`. Wall-clock seconds, single run.

| step | N | oxid before | oxid after | terraform 1.5.7 | tofu 1.11.5 |
| --- | ---: | ---: | ---: | ---: | ---: |
| init | 1000 | 0.03 | 0.03 | 0.54 | 0.78 |
| first apply | 100 / 1000 / 5000 | 0.88 / 1.79 / 5.49 | 0.41 / 1.00 / 3.15 | 1.76 / 12.02 / 174.09 | 0.50 / 1.44 / 5.70 |
| no-op plan (refresh on) | 100 / 1000 / 5000 | 0.16 / 1.06 / 5.04 | 0.07 / 0.36 / 1.47 | 0.36 / 1.00 / 4.33 | 0.34 / 0.99 / 3.37 |
| no-op plan (refresh off) | 100 / 1000 / 5000 | 0.11 / 0.66 / 3.09 | 0.06 / 0.25 / 0.98 | 0.35 / 0.91 / 3.48 | 0.35 / 0.81 / 2.80 |
| destroy | 100 / 1000 / 5000 | 0.08 / 0.29 / 1.39 | 0.06 / 0.27 / 1.27 | 1.23 / 14.54 / 246.86 | 0.57 / 1.45 / 5.20 |

`oxid plan --refresh=false` with `hashicorp/aws` 6.32.1 and 20 `aws_ssm_parameter`: 1.9s
before, 0.65s with lazy per-type schema conversion only, 0.47s with the on-disk schema cache
(`.oxid-schema-p5` next to the binary, 5.4 MB protobuf).

## Provider matrix

```bash
tests/e2e/provider_matrix.sh                       # credential-free + third-party cases
E2E_AWS=1 E2E_LOCALSTACK=1 E2E_GCP=1 tests/e2e/provider_matrix.sh
tests/e2e/provider_matrix.sh random aws            # selected cases
```

Each case runs init, plan, apply, plan (must say "No changes") and destroy in a temp dir;
apply/destroy must actually touch resources. Cloud cases verify deletion with the aws /
gcloud / docker CLI, delete leftovers through the CLI, and the run ends with a sweep for
anything named `oxid-e2e-*`. Baseline: `results/provider-matrix-baseline.md`.
