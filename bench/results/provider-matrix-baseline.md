# Provider matrix (2026-12-12, oxid 0.4.4)

Steps: init, plan, apply --auto-approve, plan (must say "No changes"), destroy --auto-approve.

| case | init | plan | apply | no-op plan | destroy | result |
| --- | --- | --- | --- | --- | --- | --- |
| random | PASS | PASS | PASS | PASS | PASS | PASS |
| noblock | PASS | PASS | FAIL | skip | PASS | FAIL |
| null | PASS | PASS | PASS | PASS | PASS | PASS |
| time | PASS | PASS | PASS | FAIL | PASS | FAIL |
| tls | PASS | PASS | PASS | FAIL | PASS | FAIL |
| local | PASS | PASS | PASS | FAIL | PASS | FAIL |
| external | PASS | PASS | PASS | FAIL | PASS | FAIL |
| shell | PASS | FAIL | FAIL | skip | PASS | FAIL |
| docker | PASS | FAIL | FAIL | skip | PASS | FAIL |
| aws | PASS | PASS | PASS | FAIL | PASS | FAIL |
| localstack | PASS | FAIL | FAIL | skip | PASS | FAIL |
| gcp | - | - | - | - | - | SKIP (gcloud ADC not configured) |

## Leftover check

- AWS SSM parameters named oxid-e2e-* in us-east-1: none
- GCS buckets named oxid-e2e-* in ops0-470113: none
- Docker containers/networks named oxid-e2e-*: none 

## Failures

### noblock: apply (exit 98)
```
exited 0 but created/destroyed nothing; last lines:
  → Using SQLite backend (.oxid/oxid.db)
No changes. Infrastructure is up-to-date.
No changes. Infrastructure is up-to-date.
```
### time: noop (exit 99)
```
  -/+ destroy and then create replacement
  # time_static.t must be replaced
  -/+ resource "time_static" "t" {
Plan: 0 to add, 1 to change, 0 to destroy.
```
### tls: noop (exit 99)
```
  ~ update in-place
  # tls_private_key.k will be updated in-place
  ~ resource "tls_private_key" "k" {
Plan: 0 to add, 1 to change, 0 to destroy.
```
### local: noop (exit 99)
```
  ~ update in-place
  # local_file.f will be updated in-place
  ~ resource "local_file" "f" {
Plan: 0 to add, 1 to change, 0 to destroy.
```
### external: noop (exit 99)
```
  -/+ destroy and then create replacement
  # null_resource.n must be replaced
  -/+ resource "null_resource" "n" {
      # triggers = {
          + "g" = ""
  # data.external.e will be read during apply
      + program     = ["sh", "-c", "echo '{"greeting":"hi"}'"]
      + id          = "-"
      + result      = {
          + "greeting" = "hi"
```
### shell: plan (exit 1)
```
Error: Failed to initialize provider hashicorp/shell
Caused by:
    Provider 'hashicorp/shell' not found in registry. Did you mean a non-hashicorp provider?
      - Check the source in required_providers (e.g. source = "gavinbunney/kubectl" or source = "cloudflare/cloudflare")
      - Verify the namespace at https://registry.terraform.io
```
### shell: apply (exit 1)
```
Error: Failed to initialize provider hashicorp/shell
Caused by:
    Provider 'hashicorp/shell' not found in registry. Did you mean a non-hashicorp provider?
      - Check the source in required_providers (e.g. source = "gavinbunney/kubectl" or source = "cloudflare/cloudflare")
      - Verify the namespace at https://registry.terraform.io
```
### docker: plan (exit 1)
```
Error: Failed to initialize provider hashicorp/docker
Caused by:
    Provider 'hashicorp/docker' not found in registry. Did you mean a non-hashicorp provider?
      - Check the source in required_providers (e.g. source = "gavinbunney/kubectl" or source = "cloudflare/cloudflare")
      - Verify the namespace at https://registry.terraform.io
```
### docker: apply (exit 1)
```
Error: Failed to initialize provider hashicorp/docker
Caused by:
    Provider 'hashicorp/docker' not found in registry. Did you mean a non-hashicorp provider?
      - Check the source in required_providers (e.g. source = "gavinbunney/kubectl" or source = "cloudflare/cloudflare")
      - Verify the namespace at https://registry.terraform.io
```
### aws: noop (exit 99)
```
  ~ update in-place
  # aws_ssm_parameter.p will be updated in-place
  ~ resource "aws_ssm_parameter" "p" {
      ~ value            = "oxid e2e by "
  # data.aws_caller_identity.me will be read during apply
      + account_id = "359375618857"
      + arn        = "arn:aws:iam::359375618857:user/oxid"
      + id         = "359375618857"
      + user_id    = "AIDAVHLDUYMU4SJUCH4KB"
Plan: 0 to add, 1 to change, 0 to destroy.
```
### localstack: plan (exit 1)
```
Error: Failed to configure provider hashicorp/aws
Caused by:
    Provider errors:
    string is required
```
### localstack: apply (exit 1)
```
Error: Failed to configure provider hashicorp/aws
Caused by:
    Provider errors:
    string is required
```

## Diagnosis (manual, from the logs above)

Command: `E2E_AWS=1 E2E_LOCALSTACK=1 E2E_GCP=1 tests/e2e/provider_matrix.sh` on oxid 0.4.4 (commit 3e29eb4).

1. **No `provider "x" {}` block => apply silently does nothing** (`noblock`). Exit 0, prints
   "No changes", state stays empty. Terraform treats provider blocks as optional.
2. **Non-hashicorp source ignored once a provider block exists** (`shell` = scottwinkler/shell,
   `docker` = kreuzwerker/docker). `init` honours `required_providers` (v0.4.4 fix), but
   plan/apply resolve `provider "shell" {}` to `hashicorp/shell`. Combined with (1), no
   third-party-namespace provider can currently create resources.
3. **Data-source attributes interpolate as empty strings** (`aws`, `external`):
   `"... ${data.aws_caller_identity.me.account_id}"` was stored as `"oxid e2e by "`;
   `data.external.e.result.greeting` became `""`. Every later plan shows a diff.
4. **Spurious in-place updates with no visible attribute change** (`tls`, `local`): likely a
   computed/sensitive attribute compared against null.
5. **`time_static` replaced on every plan** when a `provider "time" {}` block is present.
6. **Provider config bool -> string coercion missing** (`localstack`): aws provider v6
   declares `skip_metadata_api_check` as a string; Terraform converts `true` to `"true"`,
   oxid sends a bool and Configure fails with "string is required".
7. `gcp` skipped: `gcloud auth application-default print-access-token` fails on this machine
   (no ADC). Run `gcloud auth application-default login`, then `E2E_GCP=1`.

LocalStack note: `localstack/localstack:latest` now exits with "License activation failed"
without `LOCALSTACK_AUTH_TOKEN`; the script pins `4.4` (override with `LOCALSTACK_TAG`).
