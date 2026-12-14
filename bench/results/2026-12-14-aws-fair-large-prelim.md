# Real-AWS benchmark: large (300 resources, eu-central-1), 2026-12-14

> **Preliminary, one probe round. Do not publish these as results.**
>
> - **First apply:** void on every engine. EC2 throttled `CreateSubnet` (`RequestLimitExceeded`,
>   HTTP 503; 1–3 retries per engine) at `-parallelism=10`, because 24 subnets are created at
>   once.
> - **Oxid change step:** invalid. Oxid (4d545b1) replaced 9 security-group rules whose only
>   change was a tag. The provider lists `region` in RequiresReplace, and Oxid replaces when
>   any path is listed, even if its value did not change. Terraform and OpenTofu updated all
>   30 resources in place. This is an engine bug, fixed separately.
> - The full rerun will use the fixed binary.

- Machine: Mac15,9, 16 CPUs, Darwin 25.5.0
- oxid: oxid 0.5.0 (4d545b1, sha256 33ed94924788d468…); terraform: Terraform v1.17.3; tofu: OpenTofu v1.13.11
- Providers (one binary for every engine, from the mirror): aws/6.32.1 ; aws sha256 ac99ec7c2fe6138e…
- Lock-file hashes: h1:j691GxEePvwjhYV08mwgTLD/CiCG4YHdZOXL+gV6qt0= 
- Rounds: 1; modes: oxid oxidcold terraform tofu; seed 51086582; cool-downs: 30s steps, 120s engines, 300s rounds
- Destroy variant: default (oxid destroy refreshes: yes)
- Parallelism 10 for every engine; every timed step logs with TF_LOG_PROVIDER=trace; change step: TF_VAR_rev=2 (30 changed, 0 added, 0 destroyed)
- AWS account: ****8857 (masked), region eu-central-1; before the run: 1 VPCs (quota 5), 1 internet gateways (quota 5)
- round 1 order: oxid oxidcold terraform tofu; RTT to ssm.eu-central-1: 184 ms
- round 1 oxid: prefix `oxb-oxid-l-r1-5f0b`
- sweep oxb-oxid-l-r1-5f0b: direct checks clean, tagging API still listed (index lag; ARNs not published): 87 ec2 security-group-rule 3 ec2 subnet
- round 1 oxidcold: prefix `oxb-oxidcold-l-r1-9c09`
- sweep oxb-oxidcold-l-r1-9c09: direct checks clean, tagging API still listed (index lag; ARNs not published): 87 ec2 security-group-rule 3 ec2 subnet
- round 1 terraform: prefix `oxb-terraform-l-r1-3499`
- sweep oxb-terraform-l-r1-3499: direct checks clean, tagging API still listed (index lag; ARNs not published): 78 ec2 security-group-rule 1 ec2 subnet
- round 1 tofu: prefix `oxb-tofu-l-r1-66e2`
- sweep oxb-tofu-l-r1-66e2: direct checks clean, tagging API still listed (index lag; ARNs not published): 78 ec2 security-group-rule 1 ec2 subnet

## Wall time: median (min–max, n valid runs)

| step | oxid | oxidcold | terraform | tofu |
| --- | ---: | ---: | ---: | ---: |
| init | 0.41s (n=1) | 0.40s (n=1) | 0.72s (n=1) | 0.67s (n=1) |
| apply | – | – | – | – |
| plan | 12.55s (n=1) | 12.92s (n=1) | 13.35s (n=1) | 13.69s (n=1) |
| plan_norefresh | 1.31s (n=1) | 1.51s (n=1) | 2.51s (n=1) | 3.47s (n=1) |
| change | – | – | 17.26s (n=1) | 17.90s (n=1) |
| destroy (default) | 30.82s (n=1) | 30.74s (n=1) | 35.19s (n=1) | 32.44s (n=1) |
| steps left out (void/invalid/fail) | 2 | 2 | 1 | 1 |

## Provider RPCs per step (median over valid runs; * = varied)

**init**

| RPC | oxid | oxidcold | terraform | tofu |
| --- | ---: | ---: | ---: | ---: |

**apply**

| RPC | oxid | oxidcold | terraform | tofu |
| --- | ---: | ---: | ---: | ---: |

**plan**

| RPC | oxid | oxidcold | terraform | tofu |
| --- | ---: | ---: | ---: | ---: |
| Configure | 1 | 1 | 1 | 1 |
| GetProviderSchema | 0 | 1 | 1 | 1 |
| GetResourceIdentitySchemas | 0 | 0 | 1 | 1 |
| PlanResourceChange | 300 | 300 | 300 | 300 |
| PrepareProviderConfig | 0 | 0 | 2 | 2 |
| ReadResource | 300 | 300 | 300 | 300 |
| Stop | 1 | 1 | 0 | 0 |
| UpgradeResourceState | 0 | 0 | 300 | 300 |
| ValidateResourceTypeConfig | 0 | 0 | 600 | 600 |
| provider starts | 1 | 1 | 3 | 3 |
| AWS API calls | 529 | 529 | 529 | 529 |
| HTTP 4xx/5xx | 18 | 18 | 18 | 18 |

**plan_norefresh**

| RPC | oxid | oxidcold | terraform | tofu |
| --- | ---: | ---: | ---: | ---: |
| Configure | 1 | 1 | 1 | 1 |
| GetProviderSchema | 0 | 1 | 1 | 1 |
| GetResourceIdentitySchemas | 0 | 0 | 1 | 1 |
| PlanResourceChange | 300 | 300 | 300 | 300 |
| PrepareProviderConfig | 0 | 0 | 2 | 2 |
| Stop | 1 | 1 | 0 | 0 |
| UpgradeResourceState | 0 | 0 | 300 | 300 |
| ValidateResourceTypeConfig | 0 | 0 | 600 | 600 |
| provider starts | 1 | 1 | 3 | 3 |
| AWS API calls | 1 | 1 | 1 | 1 |

**change**

| RPC | oxid | oxidcold | terraform | tofu |
| --- | ---: | ---: | ---: | ---: |
| ApplyResourceChange | – | – | 30 | 30 |
| Configure | – | – | 2 | 2 |
| GetProviderSchema | – | – | 1 | 1 |
| GetResourceIdentitySchemas | – | – | 1 | 1 |
| PlanResourceChange | – | – | 330 | 330 |
| PrepareProviderConfig | – | – | 3 | 3 |
| ReadResource | – | – | 300 | 300 |
| UpgradeResourceState | – | – | 330 | 330 |
| ValidateResourceTypeConfig | – | – | 630 | 630 |
| provider starts | – | – | 4 | 4 |
| AWS API calls | – | – | 605 | 605 |
| HTTP 4xx/5xx | – | – | 18 | 18 |

**destroy (default)**

| RPC | oxid | oxidcold | terraform | tofu |
| --- | ---: | ---: | ---: | ---: |
| ApplyResourceChange | 300 | 300 | 300 | 300 |
| Configure | 1 | 1 | 3 | 3 |
| GetProviderSchema | 0 | 1 | 1 | 1 |
| GetResourceIdentitySchemas | 0 | 0 | 1 | 1 |
| PlanResourceChange | 300 | 300 | 600 | 600 |
| PrepareProviderConfig | 0 | 0 | 4 | 4 |
| ReadResource | 300 | 300 | 300 | 300 |
| Stop | 1 | 1 | 0 | 0 |
| UpgradeResourceState | 0 | 0 | 900 | 900 |
| ValidateResourceTypeConfig | 0 | 0 | 600 | 600 |
| provider starts | 1 | 1 | 5 | 5 |
| AWS API calls | 1027 | 1027 | 1029 | 1029 |
| HTTP 4xx/5xx | 78 | 78 | 78 | 78 |

## AWS API calls per step and operation (median over valid runs)

<details><summary>plan</summary>

| operation | oxid | oxidcold | terraform | tofu |
| --- | ---: | ---: | ---: | ---: |
| ec2.DescribeInternetGateways | 3 | 3 | 3 | 3 |
| ec2.DescribeNetworkAcls | 3 | 3 | 3 | 3 |
| ec2.DescribeRouteTables | 30 | 30 | 30 | 30 |
| ec2.DescribeSecurityGroupRules | 78 | 78 | 78 | 78 |
| ec2.DescribeSecurityGroups | 42 | 42 | 42 | 42 |
| ec2.DescribeSubnets | 18 | 18 | 18 | 18 |
| ec2.DescribeVpcAttribute | 9 | 9 | 9 | 9 |
| ec2.DescribeVpcs | 3 | 3 | 3 | 3 |
| iam.GetPolicy | 15 | 15 | 15 | 15 |
| iam.GetPolicyVersion | 15 | 15 | 15 | 15 |
| iam.GetRole | 15 | 15 | 15 | 15 |
| iam.ListAttachedRolePolicies | 30 | 30 | 30 | 30 |
| iam.ListRolePolicies | 15 | 15 | 15 | 15 |
| logs.DescribeLogGroups | 39 | 39 | 39 | 39 |
| logs.ListTagsForResource | 39 | 39 | 39 | 39 |
| s3-control.ListTagsForResource | 3 | 3 | 3 | 3 |
| s3.GetBucketAccelerateConfiguration | 3 | 3 | 3 | 3 |
| s3.GetBucketAcl | 3 | 3 | 3 | 3 |
| s3.GetBucketCors | 3 | 3 | 3 | 3 |
| s3.GetBucketEncryption | 3 | 3 | 3 | 3 |
| s3.GetBucketLifecycleConfiguration | 3 | 3 | 3 | 3 |
| s3.GetBucketLogging | 3 | 3 | 3 | 3 |
| s3.GetBucketPolicy | 3 | 3 | 3 | 3 |
| s3.GetBucketReplication | 3 | 3 | 3 | 3 |
| s3.GetBucketRequestPayment | 3 | 3 | 3 | 3 |
| s3.GetBucketVersioning | 3 | 3 | 3 | 3 |
| s3.GetBucketWebsite | 3 | 3 | 3 | 3 |
| s3.GetObjectLockConfiguration | 3 | 3 | 3 | 3 |
| s3.GetPublicAccessBlock | 3 | 3 | 3 | 3 |
| s3.HeadBucket | 6 | 6 | 6 | 6 |
| ssm.DescribeParameters | 42 | 42 | 42 | 42 |
| ssm.GetParameter | 42 | 42 | 42 | 42 |
| ssm.ListTagsForResource | 42 | 42 | 42 | 42 |
| sts.GetCallerIdentity | 1 | 1 | 1 | 1 |

</details>

<details><summary>plan_norefresh</summary>

| operation | oxid | oxidcold | terraform | tofu |
| --- | ---: | ---: | ---: | ---: |
| sts.GetCallerIdentity | 1 | 1 | 1 | 1 |

</details>

<details><summary>change</summary>

| operation | oxid | oxidcold | terraform | tofu |
| --- | ---: | ---: | ---: | ---: |
| ec2.CreateTags | – | – | 18 | 18 |
| ec2.DescribeInternetGateways | – | – | 3 | 3 |
| ec2.DescribeNetworkAcls | – | – | 3 | 3 |
| ec2.DescribeRouteTables | – | – | 30 | 30 |
| ec2.DescribeSecurityGroupRules | – | – | 78 | 78 |
| ec2.DescribeSecurityGroups | – | – | 54 | 54 |
| ec2.DescribeSubnets | – | – | 21 | 21 |
| ec2.DescribeVpcAttribute | – | – | 9 | 9 |
| ec2.DescribeVpcs | – | – | 3 | 3 |
| iam.GetPolicy | – | – | 18 | 18 |
| iam.GetPolicyVersion | – | – | 18 | 18 |
| iam.GetRole | – | – | 15 | 15 |
| iam.ListAttachedRolePolicies | – | – | 30 | 30 |
| iam.ListRolePolicies | – | – | 15 | 15 |
| iam.TagPolicy | – | – | 3 | 3 |
| logs.DescribeLogGroups | – | – | 42 | 42 |
| logs.ListTagsForResource | – | – | 42 | 42 |
| logs.TagResource | – | – | 3 | 3 |
| s3-control.ListTagsForResource | – | – | 3 | 3 |
| s3.GetBucketAccelerateConfiguration | – | – | 3 | 3 |
| s3.GetBucketAcl | – | – | 3 | 3 |
| s3.GetBucketCors | – | – | 3 | 3 |
| s3.GetBucketEncryption | – | – | 3 | 3 |
| s3.GetBucketLifecycleConfiguration | – | – | 3 | 3 |
| s3.GetBucketLogging | – | – | 3 | 3 |
| s3.GetBucketPolicy | – | – | 3 | 3 |
| s3.GetBucketReplication | – | – | 3 | 3 |
| s3.GetBucketRequestPayment | – | – | 3 | 3 |
| s3.GetBucketVersioning | – | – | 3 | 3 |
| s3.GetBucketWebsite | – | – | 3 | 3 |
| s3.GetObjectLockConfiguration | – | – | 3 | 3 |
| s3.GetPublicAccessBlock | – | – | 3 | 3 |
| s3.HeadBucket | – | – | 6 | 6 |
| ssm.AddTagsToResource | – | – | 6 | 6 |
| ssm.DescribeParameters | – | – | 48 | 48 |
| ssm.GetParameter | – | – | 48 | 48 |
| ssm.ListTagsForResource | – | – | 48 | 48 |
| sts.GetCallerIdentity | – | – | 2 | 2 |

</details>

<details><summary>destroy (default)</summary>

| operation | oxid | oxidcold | terraform | tofu |
| --- | ---: | ---: | ---: | ---: |
| ec2.DeleteInternetGateway | 3 | 3 | 3 | 3 |
| ec2.DeleteRoute | 3 | 3 | 3 | 3 |
| ec2.DeleteRouteTable | 6 | 6 | 6 | 6 |
| ec2.DeleteSecurityGroup | 39 | 39 | 39 | 39 |
| ec2.DeleteSubnet | 18 | 18 | 18 | 18 |
| ec2.DeleteVpc | 3 | 3 | 3 | 3 |
| ec2.DescribeInternetGateways | 6 | 6 | 6 | 6 |
| ec2.DescribeNetworkAcls | 3 | 3 | 3 | 3 |
| ec2.DescribeNetworkInterfaces | 57 | 57 | 57 | 57 |
| ec2.DescribeRouteTables | 72 | 72 | 72 | 72 |
| ec2.DescribeSecurityGroupRules | 78 | 78 | 78 | 78 |
| ec2.DescribeSecurityGroups | 81 | 81 | 81 | 81 |
| ec2.DescribeSubnets | 18 | 18 | 18 | 18 |
| ec2.DescribeVpcAttribute | 9 | 9 | 9 | 9 |
| ec2.DescribeVpcs | 6 | 6 | 6 | 6 |
| ec2.DetachInternetGateway | 3 | 3 | 3 | 3 |
| ec2.DisassociateRouteTable | 18 | 18 | 18 | 18 |
| ec2.RevokeSecurityGroupEgress | 39 | 39 | 39 | 39 |
| ec2.RevokeSecurityGroupIngress | 39 | 39 | 39 | 39 |
| iam.DeletePolicy | 15 | 15 | 15 | 15 |
| iam.DeleteRole | 15 | 15 | 15 | 15 |
| iam.DetachRolePolicy | 15 | 15 | 15 | 15 |
| iam.GetPolicy | 15 | 15 | 15 | 15 |
| iam.GetPolicyVersion | 15 | 15 | 15 | 15 |
| iam.GetRole | 15 | 15 | 15 | 15 |
| iam.ListAttachedRolePolicies | 45 | 45 | 45 | 45 |
| iam.ListInstanceProfilesForRole | 15 | 15 | 15 | 15 |
| iam.ListPolicyVersions | 15 | 15 | 15 | 15 |
| iam.ListRolePolicies | 15 | 15 | 15 | 15 |
| logs.DeleteLogGroup | 39 | 39 | 39 | 39 |
| logs.DescribeLogGroups | 39 | 39 | 39 | 39 |
| logs.ListTagsForResource | 39 | 39 | 39 | 39 |
| s3-control.ListTagsForResource | 3 | 3 | 3 | 3 |
| s3.DeleteBucket | 3 | 3 | 3 | 3 |
| s3.DeletePublicAccessBlock | 3 | 3 | 3 | 3 |
| s3.GetBucketAccelerateConfiguration | 3 | 3 | 3 | 3 |
| s3.GetBucketAcl | 3 | 3 | 3 | 3 |
| s3.GetBucketCors | 3 | 3 | 3 | 3 |
| s3.GetBucketEncryption | 3 | 3 | 3 | 3 |
| s3.GetBucketLifecycleConfiguration | 3 | 3 | 3 | 3 |
| s3.GetBucketLogging | 3 | 3 | 3 | 3 |
| s3.GetBucketPolicy | 3 | 3 | 3 | 3 |
| s3.GetBucketReplication | 3 | 3 | 3 | 3 |
| s3.GetBucketRequestPayment | 3 | 3 | 3 | 3 |
| s3.GetBucketVersioning | 3 | 3 | 3 | 3 |
| s3.GetBucketWebsite | 3 | 3 | 3 | 3 |
| s3.GetObjectLockConfiguration | 3 | 3 | 3 | 3 |
| s3.GetPublicAccessBlock | 6 | 6 | 6 | 6 |
| s3.HeadBucket | 9 | 9 | 9 | 9 |
| ssm.DeleteParameter | 42 | 42 | 42 | 42 |
| ssm.DescribeParameters | 42 | 42 | 42 | 42 |
| ssm.GetParameter | 42 | 42 | 42 | 42 |
| ssm.ListTagsForResource | 42 | 42 | 42 | 42 |
| sts.GetCallerIdentity | 1 | 1 | 3 | 3 |

</details>

## Void, invalid and failed steps

| round | mode | step | status | secs | throttles | SDK retries (operations) | note |
| ---: | --- | --- | --- | ---: | ---: | ---: | --- |
| 1 | oxid | apply | void | 41.95 | 3 | 3 {"EC2/CreateSubnet": 3} | throttling or SDK retries in the provider log |
| 1 | oxid | change | invalid | 14.58 | 0 | 0 {} | expected 'Resources: 0 added, 30 changed, 0 destroyed' |
| 1 | oxidcold | apply | void | 45.78 | 3 | 3 {"EC2/CreateSubnet": 3} | throttling or SDK retries in the provider log |
| 1 | oxidcold | change | invalid | 15.34 | 0 | 0 {} | expected 'Resources: 0 added, 30 changed, 0 destroyed' |
| 1 | terraform | apply | void | 48.14 | 1 | 1 {"EC2/CreateSubnet": 1} | throttling or SDK retries in the provider log |
| 1 | tofu | apply | void | 43.33 | 2 | 2 {"CloudWatch Logs/PutRetentionPolicy": 1, "EC2/CreateSubnet": 1} | throttling or SDK retries in the provider log |

## What is and isn't the same work

From the Terraform, OpenTofu and Oxid architecture reviews (2026-12-13). Read every number
above with these in mind.

- **Same work:** one ReadResource per managed resource on refresh; on apply one
  PlanResourceChange per resource plus a re-plan before each create or in-place update
  (replacements differ: in the offline self-test Oxid made 30 PlanResourceChange calls
  against 24 for 2 replacements; the AWS change step has none);
  parallelism 10 on every engine; the same `registry.terraform.io/hashicorp/aws` 6.32.1
  binary (filesystem mirror, one lock file); a lock-file hash check on every command. No data
  sources in the config, so `-refresh=false` means the same thing on every engine.
- **Different, in Oxid's favour (structural, disclosed, not neutralized):**
  - Oxid starts each provider once per command; Terraform and OpenTofu start it 3 times per
    plan, 4 per apply and 5 per default destroy (schema, validate, plan and apply walks).
    With AWS each extra start costs about 0.15–0.2 s, and Configure runs again in each.
  - Oxid keeps provider schemas in an on-disk cache. The **oxid** column ran with the cache
    written by the untimed warm-up; the **oxidcold** column deleted it before every step.
    Compute headline ratios from oxidcold.
  - Oxid calls UpgradeResourceState only when the stored schema version changed, calls
    ValidateResourceConfig only for resources that change, and never calls
    ValidateProviderConfig. Terraform and OpenTofu call all three every time, so they catch
    some configuration errors Oxid does not. The RPC table shows each count.
- **Destroy:** rows labelled `default` ran every engine's default destroy. Unless Oxid's
  destroy refreshes (see the meta section), Oxid's default destroy does **not** refresh,
  while Terraform's and OpenTofu's do, so those rows compare different amounts of AWS work.
  Rows labelled `tf/tofu -refresh=false` remove that refresh (and the second
  PlanResourceChange per resource that comes with it) but not the extra provider starts
  or UpgradeResourceState (2 per resource), measured offline.
- **init:** Terraform and OpenTofu install from a filesystem mirror (a symlink, no
  registry call). Oxid's provider directory was hard-linked from the same mirror before
  timing, so Oxid's init only re-hashes the package and creates its database.
- **State:** Terraform 1.17 rewrites the whole `terraform.tfstate` after every resource
  (OpenTofu writes it once, Oxid writes one SQLite row per resource). At these sizes AWS
  API time dominates, but it is part of Terraform's apply and destroy times.
- **Logging:** every timed step ran with `TF_LOG_PROVIDER=trace` (Terraform/OpenTofu to
  `TF_LOG_PATH`, Oxid with `-v` to stderr), because throttling and retries are only visible
  in those logs. Logging slows every engine, not necessarily equally;
  `bench/aws-fair/README.md` gives the offline measurement of that overhead.
- **AWS waits:** IAM propagation retries, S3 existence waits and VPC/IGW delete polling are
  provider-side and identical for every engine. They dominate apply and destroy, so expect
  overlapping ranges there. A speed-up is claimed only where ranges do not overlap.
- **Void runs:** any step whose provider log shows throttling or an SDK retry is void and
  left out of the medians (listed below, with the retried operations; the wall-time table
  counts them per mode, because dropping them can favour the engine whose burst caused the
  throttling). Invalid runs (a no-op plan that was not
  "No changes", wrong change counts, a failed command) are also left out.
