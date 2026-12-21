# Cloud test matrix: AWS

A live lifecycle test of Oxid against real AWS. Every result below comes from a command that
was run, with its exit code. Logs, the inventory and the helper scripts are in
`/private/tmp/claude-501/oxidqa-202612151730/` on the test machine (`results.tsv` lists every
command, its exit code and its duration).

## Environment

| | |
|---|---|
| Run id | `oxidqa-202612151730`. Name prefix `oxidqa-202612151730-<case>-`; tags `oxid-qa-run=oxidqa-202612151730`, `owner=oxid-qa`, set through provider `default_tags` as well |
| Date | 2026-12-15, 17:30 to 19:00 UTC |
| Oxid | `482cf47` (main), `oxid 0.5.1`, release build |
| Region | eu-central-1 only (`AWS_REGION` set on every command, `region` in every provider block) |
| Account | 359375618857, IAM user `oxid` |
| Providers | hashicorp/aws 6.75.0, hashicorp/archive 2.8.1, hashicorp/time 0.14.2 |
| Other tools | OpenTofu 1.11.5, Terraform 1.5.7, aws-cli 2.33.22 |
| SQLite | `.oxid/oxid.db` in each case directory |
| PostgreSQL | `postgres://oxid:…@127.0.0.1:5433/oxid`, own schemas `oxidqa_202612151730_c1p` and `oxidqa_202612151730_c7` (via `OXID_DATABASE_SCHEMA`) |

## Results

Exit codes: `plan --detailed-exitcode` gives 0 for no changes and 2 for changes; 130 is an
interrupted run and 137 is `kill -9`.

Oxid commands run through the `r.sh` and `pg.sh` wrappers are in `results.tsv`, with their full
output in `logs/`. Two scripts ran oxid directly, and their output is under `logs/` too:

- `c6-crash.sh`: `c6-init.out`, and `c6-apply.out` for the killed apply;
- `ctrlc.sh`: `ctrlc-ox.out`.

A few facts come only from the shell output of commands run during the session and were not
saved to a file:

- AWS CLI readbacks:
  - the visibility timeout and tags;
  - the DB showing `creating`, and the list of run DBs showing only `c6-db`;
  - the cluster `ACTIVE`;
  - the old bucket and policy returning 404;
  - the SNS tags after `apply stale3`;
- the `tofu` and `terraform` init exit codes and plan timings;
- the exit codes of the Ctrl-C comparison.

The rows say where that is the case. The final state of every object is in the saved cleanup
logs.

| # | Case | Backend | Result | Duration | Evidence (command → exit code) |
|---|---|---|---|---|---|
| 1 | Core lifecycle: init, plan, apply (13 resources: S3, IAM role/policy/attachment, SQS, SNS, DynamoDB, log group, SSM, secret and version, KMS, Lambda from `archive_file`) | SQLite | pass | 8s / 10s / 39s | `init` → 0, `plan --detailed-exitcode` → 2, `apply` → 0 (13 added) |
| 1 | Re-plan shows no changes | SQLite | pass | 17s | `plan --detailed-exitcode` → 0 |
| 1 | In-place update (tags, SQS visibility 30→60) | SQLite | pass | 30s | `apply tfplan` → 0 (2 changed); re-plan → 0; AWS reads `VisibilityTimeout=60`, `env=v2` |
| 1 | Forced replacement (bucket name), `create_before_destroy` on the dependent IAM policy | SQLite | pass | 32s | `apply` → 0 (3 added, 1 changed, 3 destroyed). Bucket planned `+/-` (CBD inherited, as Terraform does), policy `+/-`, attachment `-/+`; new objects were created before the deposed ones were destroyed; old bucket `HeadBucket` 404, old policy `NoSuchEntity`; re-plan → 0 |
| 1 | `-target aws_sqs_queue.q` | SQLite | pass | 6s | `apply -target` → 0 (1 changed); the next full plan → 2 (the untargeted bucket change still pending) |
| 1 | Destroy | SQLite | pass | 61s | `destroy` → 0 (13 destroyed); secret and Lambda gone; KMS key `PendingDeletion` |
| 1 | Core lifecycle (same steps) | PG | **fail**, then pass with a workaround | 41s apply | `apply` → **1**: "sensitive output "bucket" was not stored … OXID_STATE_ENCRYPTION_KEY is not set" (bug 1). The plan right after still showed `+ bucket = (sensitive value)` (→ 2). With `output "bucket"` removed: no-change plan → 0, update → 0, re-plan → 0, replace → 0, re-plan → 0, `-target` → 0, destroy → 0 |
| 2 | Network: VPC, 2 subnets, IGW, 2 route tables + routes + associations, SG + rules, NAT + EIP, t4g.nano + 1 GiB gp3 EBS + attachment | SQLite | pass | plan 9s, apply 120s, destroy 81s | `plan` → 2, `apply` → 0 (18 added, NAT 1m44s), no-change `plan` → 0, `destroy` → 0. NAT lived about 5 minutes (create started 18:00:31, deleted 18:05:16) |
| 3 | Drift: out-of-band `aws sqs tag-queue env=drifted` | SQLite | pass | 17s / 9s / 14s | `drift` → 2 (`tags.env: "v1" → "drifted"`), `plan` → 2, `apply` → 0, `plan` → 0, AWS tag back to `v1` |
| 4 | Import: queue created with the AWS CLI, `import resource` | SQLite | pass | 8s | `import resource aws_sqs_queue.imp <url>` → 0. First plan → 2 (`max_message_size 1048576 -> 262144`); `tofu plan` with an `import` block shows the same diff (a provider default versus the newer AWS default, not an Oxid bug). With `max_message_size = 1048576` in config, plan → 0 |
| 5 | Slow create, RDS db.t4g.micro without `timeouts` | SQLite | pass (but under 10 min) | 5m01s create | `apply` → 0, tracked in state, destroy → 0 |
| 5 | Slow create, RDS with `timeouts { create = "40m" }` | SQLite | pass (but under 10 min) | 5m12s create | `apply` → 0, `plan` → 0, `destroy` → 0 |
| 5 | Slow create past 10 min (P0-9): one `ApplyResourceChange` lasting 11 min (`time_sleep` `create_duration = "11m"`) | SQLite | pass | 661s | `apply` → 0 (1 added, "Total time: 11m"), `plan` → 0, `state list` shows it |
| 5 | EKS cluster create, uninterrupted | SQLite | pass (7m30s, under 10 min) | cluster 7m30s, node group 1m58s | `apply` → 0 (see case 10) |
| 6 | Crash safety: `kill -9` 60s into the RDS create | SQLite | pass | — | apply → 137. The next `plan` warned that the dead process's 5 locks were released and its run marked crashed, and listed `aws_db_instance.db (create …): it may exist in reality but is not in state`. `apply` → 1 "Refusing to create aws_db_instance.db". The AWS CLI showed the DB `creating`; after `available`, `import resource aws_db_instance.db oxidqa-202612151730-c6-db` → 0. AWS has exactly one run DB, and it is in state. Plan after import → 2 (`apply_immediately`, `password`, `engine_version "16.13" -> "16"`: OpenTofu plans the same diff after import). `destroy` → 0 |
| 7 | Two applies at once, disjoint resources (`-target time_sleep.a` and `-target time_sleep.b`, 45 s each, started 3 s apart) | PG | pass | 51s / 48s | both → 0, overlapping |
| 7 | Two applies at once, same resource | PG | pass | 51s / 2s | first → 0; second → 1 "Error acquiring the state lock: aws_sqs_queue.a is locked by …" |
| 7 | Same, second with `--lock-timeout=3m` | PG | pass | 50s / 50s | first → 0; second waited, then → 1 "aws_sqs_queue.a changed in state after this plan was made" |
| 7 | Import and sync while an apply holds locks | PG | pass | 3s / 0s | `import resource aws_sqs_queue.c` (an address no run holds) → 0; `sync --state-file` (whole workspace) → 1 "aws_sqs_queue.a is locked by …"; the holding apply → 0; plan afterwards → 0 |
| 8 | `plan -out` then `apply <file>` | SQLite | pass | 15s / 30s | `plan -out=tfplan` → 0, `apply tfplan` → 0 (2 changed). This is the same run as the case 1 in-place update |
| 8 | Saved plan after another run changed a resource it changes | SQLite | pass | 0s | `apply stale1` → 1 "aws_sns_topic.t changed in state after this plan was made" |
| 8 | Saved plan after a config edit | SQLite | pass | 0s | `apply stale2` → 1 "Saved plan is stale: the configuration or a variable value changed" |
| 8 | Saved plan after a change made only in AWS (SNS tag edited with the CLI) | SQLite | applied, not refused | 3s | Sequence: tag `oob=yes` with the CLI, then `plan -out=stale3` → 0 (so this plan already removes `oob`), then tag `env=oob2` with the CLI (after the plan), then `apply stale3` → 0. The SNS tags ended as `env=v2` and the run tags, `oob` removed (shell readback). As in Terraform, a saved plan is checked against state and config, not the live cloud |
| 9 | `state export` then `tofu plan -detailed-exitcode` | SQLite | pass | plan 20s (timed in the shell) | `state export -out=…` → 0; `tofu init` → 0 (shell output); `tofu plan -detailed-exitcode` → 0 "No changes" |
| 9 | Same with Terraform 1.5.7 | SQLite | pass | plan 23s (timed in the shell) | `terraform init` → 0 (shell output); `terraform plan -detailed-exitcode` → 0 "No changes" |
| 10 | EKS: 1 cluster, 1 × t4g.small node group (AL2023 ARM) | SQLite | pass | apply 575s, plan 11s, destroy 607s | `apply` → 0 (2 added; the network and IAM were already in place), no-change `plan` → 0, `destroy` → 0. Cluster lived 18:00 to 18:22 |
| 10 | (first attempt, interrupted on purpose) | SQLite | see notes | 331s | The run was paused on request at 17:51 with one SIGINT (apply → 130); the cluster was saved `tainted`; `destroy -target aws_eks_cluster.c` → 0 once it was ACTIVE |
| — | Azure | — | **blocked** | — | no approved sandbox |
| — | GCP | — | **pending** | — | another run covers it |

## Bugs and findings

### 1. A non-secret value copied into a sensitive attribute becomes "sensitive" everywhere, and breaks PG applies

**Severity: medium.** On PostgreSQL this fails an apply that Terraform and OpenTofu complete.

When an attribute's value is passed into a schema-sensitive attribute (here `aws_ssm_parameter.value`),
Oxid masks that value wherever else it appears:

- the source attribute (`aws_s3_bucket.b.bucket`);
- unrelated literals that contain it (the SSM parameter `name`);
- an output that only references the source attribute (`output "bucket"`).

On SQLite this only over-masks. On PostgreSQL the output is treated as a sensitive output, so the
apply exits 1 with `sensitive output "bucket" was not stored: … OXID_STATE_ENCRYPTION_KEY is not set`.
The resources are saved; only the output is lost. The plain value still shows in the
`Refreshing state... [id=…]` lines, so the masking is not even consistent. Terraform marks values as sensitive by reference, not by value, so it would not mask them. This
was not run under Terraform here.

Repro (plan only, nothing is created):

```hcl
provider "aws" { region = "eu-central-1" }
resource "aws_s3_bucket" "b" { bucket = "oxidqa-202612151730-repro1" }
resource "aws_ssm_parameter" "p" {
  name  = "/oxidqa-202612151730-repro1/bucket"
  type  = "String"
  value = aws_s3_bucket.b.bucket
}
output "bucket" { value = aws_s3_bucket.b.bucket }
```

`oxid init && oxid plan` → 0, and shows `bucket = (sensitive value)` on the bucket, `name = (sensitive value)`
on the parameter, and `+ bucket = (sensitive value)` under outputs. With `OXID_DATABASE_URL` set
and no `OXID_STATE_ENCRYPTION_KEY`, `oxid apply` fails the same way. That was seen in case 1 on PG: `c1p-apply` → 1, after all 13
resources were created. The repro itself was only planned, not applied.

### 2. Docs: Ctrl-C does not let in-flight provider calls finish

**Severity: low (docs).** Behaviour matches Terraform.

`docs/state-and-safety.md` says "Ctrl-C finishes in-flight work, saves it and releases the locks".
In practice the first interrupt sends the provider Stop. Oxid's own interrupt message
(`src/state/lock.rs`) promises the same as the docs: "asking providers to stop operations in
progress, and letting them finish (nothing new starts)". The provider does not finish, though:
a long create fails with `context canceled`.
During the EKS create this left the cluster `tainted` in state while AWS kept building it.

Side by side, one SIGINT 20 s into a 2-minute `time_sleep` create (`ctrlc.sh`). The error
text is in `logs/ctrlc-*.out`; the exit codes and state listings come from the script's stdout:

- `terraform apply` → 1, "Original Error: context canceled", nothing in state;
- `oxid apply` → 130, "Create time sleep error: Original Error: context canceled", nothing in state.

Both cancel the call at once, so the behaviour matches Terraform. Only the docs and the interrupt
message are wrong. Both should say that the first Ctrl-C asks providers to stop, and that an object a provider
reports half-created is kept as `tainted`. Nothing is lost: the cluster was in state, and
`oxid destroy -target` removed it.

### 3. Plan and `state show` print unchanged map entries with `+`

**Severity: low (display).**

`oxid state show aws_db_instance.db` prints `tags_all = { + "owner" = "oxid-qa" … }` with `+`
markers. So does the `tags_all` of an in-place update (`aws_ssm_parameter.p` in the case 1
replacement plan), although nothing in the map changes. It reads as a tag being added. Seen after
an import (case 6) and in update plans (case 1).

### 4. `oxid drift` reports computed-attribute changes as drift (observation)

After the first apply, `oxid drift` listed `aws_iam_policy.pol attachment_count: 0 → 1`. Nobody
changed that attribute: the count went up when the attachment was created in the same apply.
This was not compared with Terraform's `plan -refresh-only`.

### Not Oxid bugs (recorded so they are not re-filed)

- An imported SQS queue plans `max_message_size 1048576 -> 262144`: OpenTofu shows the same diff
  (AWS now defaults to 1 MiB, the provider schema to 256 KiB).
- An imported RDS instance plans `apply_immediately`, `password` and `engine_version "16.13" -> "16"`:
  OpenTofu shows the same diff.
- A saved plan applies after a change made only in AWS: Terraform behaves the same.
- The Resource Groups Tagging API keeps listing deleted resources (a `deleted` NAT, a `terminated`
  instance, deleted volumes and SG rules) for some time after deletion.

## Cost

On-demand Frankfurt prices and the measured lifetimes:

| Item | Lifetime | Estimate |
|---|---|---|
| EKS control plane (2 clusters) | 0.23 h + 0.37 h at $0.10/h | $0.06 |
| EKS node group, 1 × t4g.small + 20 GB EBS | about 0.21 h | $0.005 |
| RDS db.t4g.micro, 20 GB gp3 (3 instances, one at a time) | about 0.45 h in total | $0.02 |
| NAT gateway + EIP | about 0.08 h | $0.005 |
| t4g.nano + EBS | about 0.08 h | < $0.001 |
| Secrets Manager (2 secrets) | about 0.4 h in total | < $0.001 |
| KMS (2 keys, now pending deletion) | 7-day waiting period | ≤ $0.47 worst case |
| Requests (S3, SQS, SNS, DynamoDB, Lambda, CloudWatch) | — | about $0.01 |
| **Total** | | **about $0.10, at most $0.60** with the worst-case KMS charge (cap: $50) |

Each heavy resource was destroyed well within the one-hour limit:

- EKS #1: 17:45 to 18:00. EKS #2: 18:00 to 18:22.
- RDS #1: 17:46 to 17:57. RDS #2: about 18:10 to 18:17. RDS #3 (crash test): 18:22 to 18:30.
- NAT: 18:00 to 18:05.

## Cleanup verification

Every AWS case was destroyed through Oxid (each case's destroy → 0). The case 5 `time_sleep`
(`c5c`) was left in its local SQLite state: it has no cloud object. The AWS CLI sweep that followed
found nothing left to delete, so no `aws … delete` call was made.

**Inventory check.** Every inventoried id was checked directly with the AWS CLI (`verify.py`,
saved in `logs/verify-inventory2.out`). The inventory has 138 rows:

| Rows | What they are |
|---|---|
| 87 | ids from Oxid's logs |
| 44 | tag-sweep ARNs |
| 2 | queues created with the AWS CLI |
| 2 | manual rows: the interrupted EKS cluster and the killed RDS |
| 3 | cost notes |

`verify.py` counts any failing AWS CLI call as GONE, and it checks RDS ids of the `db-…` form
by a name that never matches. So its RDS result rests on the name-based tag-sweep rows and the
broad empty RDS check below. They cover 96
distinct objects:

```
checked=96 still_existing=0
GONE                   80 objects
KMS-PENDING-DELETION   c1s   aws_kms_key   e8789257-51b7-483a-8a6b-af5208c22240
KMS-PENDING-DELETION   c1p   aws_kms_key   b21733a8-05fa-4eb9-8a23-9a5bea0a58a1
N/A(parent gone)       14 objects: 4 route table associations, 2 routes, 1 volume attachment, 7 time_sleep
```

`verify.py` has no check for the types in the 14 `N/A` rows. Their VPC, route table or instance
is gone, and `time_sleep` exists only in Oxid's state.

The first version of this check, run at 18:43, missed six objects. The inventory parser recorded
`create`, `replace` and `update` events but not `replace-create`, so the bucket, policy and
attachment created by each case 1 replacement were never inventoried. This was a one-line
harness fix. After it, the inventory was backfilled from every saved log and the check was run
again; the six are gone. The second check also covers 9 more objects that arrived through later
tag sweeps, for 96 in all against 81.

**Tag query and broad checks** (`final-checks.sh`, saved in `logs/final-checks.out`, 18:57 UTC).
The tag query (`resourcegroupstaggingapi get-resources --tag-filters Key=oxid-qa-run,Values=oxidqa-202612151730`)
is **not empty**: the tagging index keeps deleted resources for a while. Each hit was checked
directly:

```
nat-09c03972fd8ef1e85: deleted
i-06cb60567e3abefef: terminated
vol-0508545f99100c644, vol-0357c5dc6836edf84: InvalidVolume.NotFound
sgr-0050e3f6b5cda2949, sgr-0eba82c45dbffa445: InvalidSecurityGroupRuleId.NotFound
b21733a8-05fa-4eb9-8a23-9a5bea0a58a1: PendingDeletion 2026-12-22T12:08:30-06:00
e8789257-51b7-483a-8a6b-af5208c22240: PendingDeletion 2026-12-22T12:01:32-06:00
```

Broad checks by run tag, or by the exact run prefix, in eu-central-1 all came back empty:

- RDS instances and subnet groups, and EKS clusters;
- IAM roles and local IAM policies;
- EIPs, ENIs, VPCs, live instances, and NAT gateways not `deleted`;
- S3 buckets, SQS queues, secrets, and `/aws/lambda/` log groups.

**Expected leftovers:** the two KMS keys, pending deletion until 2026-12-22 (the 7-day minimum).
Outside AWS, the local PostgreSQL schemas `oxidqa_202612151730_c1p` and `oxidqa_202612151730_c7`
remain, holding empty states, and so do the local SQLite files in the case directories.

## Notes on the run

- The coordinator paused the run at 17:51 UTC while destroy authorization was confirmed.
  The EKS apply was then in flight and got one SIGINT, so it would start nothing new (the
  node group). Destroys resumed at 17:55 under `OPS0_ALLOW_DESTROY=1`. It was set on each
  destroy command line, never in the wrapper scripts or globally.
- No real AWS create passed 10 minutes: RDS db.t4g.micro took about 5 minutes and the EKS
  cluster 7m30s. The 11-minute `time_sleep` call is what covers P0-9. A real AWS create past
  10 minutes is still untested.
- During migration, the PostgreSQL backend runs a best-effort
  `CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA public` and ignores its errors
  (`src/state/postgres.rs`). The tests set no encryption key and stored no sensitive output.
