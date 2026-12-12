# Benchmarks and provider matrix

## Benchmarks

```bash
cargo build --release
bench/run.sh 100                      # oxid, terraform, tofu
bench/run.sh 1000 oxid tofu           # pick engines
bench/run.sh 5000                     # optional large run
OXID_BIN=/path/to/oxid bench/run.sh 100
BENCH_GEN_FLAGS=--no-indexed-refs BENCH_TAG=compat bench/run.sh 100
```

`bench/gen.py <N> <dir>` writes a `main.tf` of exactly N resource instances using only
`hashicorp/null`, `hashicorp/random` and `hashicorp/time` (no credentials): 40% chains of
depth 10 (each link references the predecessor's `.id`), 15% `count` groups, 10% `for_each`
groups, 5% `time_static`, the rest fan-out from a `random_pet` root plus independent pets.

`run.sh` times init, first apply, no-op plan (refresh on), no-op plan (refresh off) and
destroy for each engine in its own fresh directory. Providers are downloaded in an untimed
warm-up (tf/tofu share `TF_PLUGIN_CACHE_DIR`; oxid gets a copied `.oxid/providers`), so no
timing includes provider downloads. Each step runs once; `(changes!)` marks a "no-op" plan
that still proposed changes. Results land in `bench/results/<date>-<size>[-tag].md`.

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
