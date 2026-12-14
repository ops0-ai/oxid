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
| init (providers cached) | 0.53s | 1.27s | 0.35s |
| first apply | 10.34s | 12.17s | 13.35s |
| no-op plan (refresh on) | 4.71s | 5.62s | 5.79s |
| no-op plan (refresh off) | 1.23s | 2.14s | 2.09s |
| destroy | 3.02s | 12.22s | 31.22s |
