# Live module checks

Real registry modules applied to real clouds with oxid: the step the offline comparison
(`tests/e2e/modules_compat.sh`) cannot cover. **These create real resources.** Run them by hand,
with credentials for the account or project, and always run `down` afterwards.

| Cloud | Config | What it creates (all cheap or free) |
| --- | --- | --- |
| AWS, eu-central-1 | `aws/main.tf` | VPC 6.9.0 (VPC, 2 public and 2 private subnets, route tables, internet gateway; no NAT gateway), security-group 6.0.0 (one group, two rules), s3-bucket 5.18.0 (versioned, encrypted, TLS-only policy), iam 6.12.0 `iam-role` (one role, no policies) |
| GCP, ops0-470113 | `gcp/main.tf` | network 18.4.0 (VPC network, 2 subnets in europe-west3, one firewall rule), cloud-storage 12.4.1 `simple_bucket` (one EU bucket) |

Every name starts with the run id (`oxid-live-xxxxxxxx`). On AWS every resource also carries the
tag `oxid-run = <run id>` (provider `default_tags`); on GCP the bucket has the label `oxid-run`
(networks, subnets and firewall rules take no labels, so they are found by name). The AWS
availability zones come from `data.aws_availability_zones`, so `count` sized by a data source is
exercised too.

## Run

```bash
cargo build --release
# AWS: credentials for the account, e.g. AWS_PROFILE=...
tests/e2e/live/run.sh aws up            # init, plan, apply, re-plan (must be "No changes"), inventory
RUN_ID=oxid-live-xxxxxxxx tests/e2e/live/run.sh aws inventory   # again, any time
RUN_ID=oxid-live-xxxxxxxx tests/e2e/live/run.sh aws down        # destroy, then check nothing is left

# GCP: gcloud application-default credentials for ops0-470113
tests/e2e/live/run.sh gcp up
RUN_ID=oxid-live-xxxxxxxx tests/e2e/live/run.sh gcp down
```

`up` prints the run id and the working copy (`~/.cache/oxid-e2e/live/<run id>/<cloud>`, or
`$OXID_LIVE_DIR`), which holds the state (`.oxid/`), the logs and two inventory files:

- `inventory.json`: every object in oxid's state, with its address, type, id and ARN;
- `inventory-cloud.txt`: what the cloud itself holds with the run's tag (AWS tagging API, and
  IAM roles by name) or name prefix (GCP networks, subnets, firewall rules, buckets).

`down` fails, listing them, if anything with the run id is left in the cloud; delete those by hand.
The AWS tagging API can list a resource for a few minutes after it is deleted: run `inventory`
again before deleting anything by hand.

`up` exits non-zero if the plan after apply shows any change; `replan.log` has that plan.
