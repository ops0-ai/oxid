# Benchmarks

Oxid against Terraform 1.17.3 and OpenTofu 1.13.11. Summary in the [README](../README.md#speed).

**The real-AWS benchmark is the one to quote.** Like-for-like runs in eu-central-1 with Oxid 0.5.1 (destroy refreshing, as the others do), the same provider binary, parallelism 5 and equal AWS API calls: [60 resources](../bench/results/2026-12-14-aws-fair-small.md), [300 resources](../bench/results/2026-12-14-aws-fair-large.md), harness in [`bench/aws-fair/`](../bench/aws-fair/README.md). Everything below that comes from earlier runs: synthetic providers that make no network calls (they measure engine overhead only), and an earlier 50-parameter AWS run that is superseded.

> **Read this first about the older runs below.** Not every row is like-for-like:
> - **destroy:** these rows were measured with Oxid 0.5.0, whose destroy did not refresh, re-plan or validate before destroying; Terraform and OpenTofu refresh and plan first. They are kept as measured, but they are not a fair comparison. Oxid 0.5.1 refreshes before destroying (`-refresh=false` skips it) and has not been re-measured.
> - **init vs Terraform:** Terraform 1.17.3 checks the registry on every `init` (network round-trips); Oxid and OpenTofu make no network calls. The init ratios against Terraform measure network latency, not the engine.
> - **plan and apply:** Oxid starts each provider once per command (Terraform and OpenTofu: three times on a plan), caches provider schemas on disk, and on a no-op plan makes 2 provider calls per resource where they make 4–5 (it skips `UpgradeResourceState` when the schema version is unchanged and validates only resources that change). Reading state from SQLite is not a factor.
> - **Terraform at scale:** Terraform 1.17.3 rewrites its whole state file after every resource, which we believe explains most of its 5,000-resource times; compare mainly against OpenTofu.
> - **The 50-parameter AWS run:** three runs from a laptop in a fixed engine order, with Oxid 0.5.0; superseded by the like-for-like runs linked above.

### Speed

Measured against current releases: Oxid 0.5.0, Terraform 1.17.3 and OpenTofu 1.13.11 on an Apple M3 Max (16 cores). Wall-clock seconds on the same generated configuration, providers already cached. 1,000 resources is the median of 5 runs; 5,000 and the dense configuration are one run each. Raw results are in [`bench/results/`](../bench/results/).

**1,000 resources**

| step | Oxid | Terraform | OpenTofu | Oxid vs Terraform | Oxid vs OpenTofu |
|---|---:|---:|---:|---:|---:|
| init | 0.07s | 0.62s | 0.06s | 8.9× | 0.9× (OpenTofu 0.01s ahead) |
| first apply | 1.05s | 10.92s | 1.38s | 10× | 1.3× |
| no-op plan | 0.36s | 0.93s | 0.89s | 2.6× | 2.5× |
| no-op plan, refresh off | 0.26s | 0.81s | 0.76s | 3.1× | 2.9× |
| destroy | 0.21s | 14.00s | 1.32s | 67× | 6.3× |

**5,000 resources**

| step | Oxid | Terraform | OpenTofu | Oxid vs Terraform | Oxid vs OpenTofu |
|---|---:|---:|---:|---:|---:|
| init | 0.08s | 1.09s | 0.13s | 14× | 1.6× |
| first apply | 3.51s | 148s | 5.68s | 42× | 1.6× |
| no-op plan | 1.46s | 3.39s | 3.38s | 2.3× | 2.3× |
| no-op plan, refresh off | 0.98s | 2.76s | 2.74s | 2.8× | 2.8× |
| destroy | 0.99s | 238s | 5.11s | 241× | 5.2× |

**1,000 resources, dense `count`/`for_each` cross-references** (`bench/gen.py --dense`)

| step | Oxid | Terraform | OpenTofu | Oxid vs Terraform | Oxid vs OpenTofu |
|---|---:|---:|---:|---:|---:|
| first apply | 1.00s | 9.54s | 2.25s | 9.5× | 2.3× |
| no-op plan | 0.38s | 0.90s | 0.90s | 2.4× | 2.4× |
| no-op plan, refresh off | 0.28s | 0.80s | 0.79s | 2.9× | 2.8× |
| no-op plan, `-target=null_resource.b[0]` | 0.05s | 0.42s | 0.41s | 8.4× | 8.2× |
| destroy | 0.23s | 12.18s | 2.15s | 53× | 9.3× |

The provider here (`null_resource` chains from `bench/gen.py`) makes no network calls, so these numbers measure the engine: parsing, graph walking, provider calls and state writes. Against a real cloud the API calls take most of the time, and the gap narrows. Reproduce with `bench/run.sh 1000 oxid terraform tofu` (add `BENCH_GEN_FLAGS=--dense BENCH_TARGET='null_resource.b[0]'` for the dense run). Every destroy was checked to leave no resources in state.

`-target=b[0]` plans only `a[0]` where Terraform and OpenTofu plan every instance of `a`, so part of the `-target` gap is doing less work.

**Against a real cloud: 50 SSM parameters in AWS Frankfurt (eu-central-1)**

Range over three runs (OpenTofu: two; its third `init` hung downloading the provider). Uses [`bench/aws`](../bench/aws/main.tf): `BENCH_SRC=bench/aws bench/run.sh 50 oxid terraform tofu`.

| step | Oxid | Terraform | OpenTofu |
|---|---:|---:|---:|
| init | 0.53–0.56s | 1.17–1.27s | 0.35s |
| first apply | 10.3–30.6s | 12.2–14.2s | 9.4–13.4s |
| no-op plan | 4.67–4.83s | 5.44–5.62s | 5.79–5.85s |
| no-op plan, refresh off | 1.14–1.26s | 2.14–2.31s | 2.09–2.22s |
| destroy | 3.0–14.4s | 12.2–19.8s | 13.4–31.2s |

Here AWS's own API time dominates: apply and destroy wait for AWS to confirm each change, and the three engines overlap from run to run (Oxid's 30.6s apply came from a run where individual creates took 1–5s each). Oxid's no-op plans stay ahead by a fixed per-command amount (fewer provider processes, a cached schema), which does not grow with state size.
