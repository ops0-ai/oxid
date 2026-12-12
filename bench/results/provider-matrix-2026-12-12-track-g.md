# Provider matrix (2026-12-12, oxid 0.4.4)

Steps: init, plan, apply --auto-approve, plan (must say "No changes"), destroy --auto-approve.

| case | init | plan | apply | no-op plan | destroy | result |
| --- | --- | --- | --- | --- | --- | --- |
| random | PASS | PASS | PASS | PASS | PASS | PASS |
| noblock | PASS | PASS | PASS | PASS | PASS | PASS |
| indexed | PASS | PASS | PASS | PASS | PASS | PASS |
| null | PASS | PASS | PASS | PASS | PASS | PASS |
| time | PASS | PASS | PASS | PASS | PASS | PASS |
| tls | PASS | PASS | PASS | PASS | PASS | PASS |
| local | PASS | PASS | PASS | PASS | PASS | PASS |
| external | PASS | PASS | PASS | PASS | PASS | PASS |
| archive | PASS | PASS | PASS | PASS | PASS | PASS |
| shell | PASS | PASS | PASS | PASS | PASS | PASS |
| docker | PASS | PASS | PASS | PASS | PASS | PASS |
| aws | PASS | PASS | PASS | PASS | PASS | PASS |
| localstack | PASS | PASS | PASS | PASS | PASS | PASS |
| gcp | - | - | - | - | - | SKIP (E2E_GCP!=1) |

## Leftover check

- AWS SSM parameters named oxid-e2e-* in us-east-1: none
- Docker containers/networks named oxid-e2e-*: none 
