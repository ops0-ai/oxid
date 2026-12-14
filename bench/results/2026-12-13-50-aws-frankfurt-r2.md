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
| init (providers cached) | 0.55s | 1.17s | 0.35s |
| first apply | 11.24s | 14.15s | 9.38s |
| no-op plan (refresh on) | 4.67s | 5.47s | 5.85s |
| no-op plan (refresh off) | 1.26s | 2.31s | 2.22s |
| destroy | 14.38s | 14.46s | 13.44s |
