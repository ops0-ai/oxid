# Benchmark: 50 resources (2026-12-13)

- Machine: Mac15,9, 16 CPUs, 48 GB RAM, Darwin 25.5.0
- oxid: oxid 0.5.0
- terraform: Terraform v1.17.3
- tofu: OpenTofu v1.13.11
- Parallelism: defaults (terraform/tofu 10, oxid `--parallelism` 10)
- Config: `bench/aws` with n=50
- Provider downloads happen in an untimed warm-up; each step is a single wall-clock run.

| step | oxid | terraform | tofu |
| --- | ---: | ---: | ---: |
| init (providers cached) | 0.56s | 1.17s | n/a |
| first apply | 30.57s | 13.65s | n/a |
| no-op plan (refresh on) | 4.83s | 5.44s | n/a |
| no-op plan (refresh off) | 1.14s | 2.19s | n/a |
| destroy | 6.98s | 19.82s | n/a |

Copied by hand from the run's per-step results: `tofu init` hung for over 10 minutes at
"Installing hashicorp/aws v6.32.1 to the shared cache directory" (0% CPU, twice) and the run
was stopped, so OpenTofu has no third run. In this round individual SSM creates took 1-5s
each (no throttling or retries in the logs), against about 1s in the other rounds.
