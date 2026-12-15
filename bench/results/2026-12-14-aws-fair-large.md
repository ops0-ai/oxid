# Real-AWS benchmark: large (300 resources, eu-central-1), 2026-12-14

## Safe summary

Quote these statements; everything else in this report is supporting detail.

- **Setup:** 300 free AWS resources in eu-central-1, 3 rounds (see the order note),
  parallelism 5 on every engine, from a laptop with an RTT of 156–170 ms.
- **Where Oxid (cold schema cache) is faster:** the ranges below do not overlap. Median of
  3 runs.
  - refresh-off no-op plan: 1.80 s, against 2.82 s (Terraform) and 2.33 s (OpenTofu);
  - 10% in-place change (apply): 24.88 s, against 27.73 s and 27.68 s;
  - destroy, every engine refreshing first: 55.36 s, against 59.72 s and 56.99 s. The gap
    to OpenTofu is about 0.5 s between ranges.
  - first apply: 68.05 s, against 72.02 s for Terraform.
- **Ties:** first apply against OpenTofu (70.12 s), and the refreshing no-op plan (22.04 s,
  against 22.14 s and 22.81 s). AWS API time dominates.
- **Equal work:** every engine made the same AWS API calls per step, apart from 2 extra STS
  calls per destroy for Terraform and OpenTofu and a few retries. ReadResource,
  PlanResourceChange and ApplyResourceChange were also equal, except on destroy (one
  PlanResourceChange per resource for Oxid, two for the others).
- **Caveats:**
  - 3 runs per engine, with partial order balance (the order note);
  - some gaps are about 0.5 s (the statistics note);
  - init is not compared;
  - Oxid's first applies hit more EC2 throttling than the others (below).

## Run metadata

- Machine: Mac15,9, 16 CPUs, Darwin 25.5.0
- oxid: 0.5.0 built from a5d2123 (includes the replace fix e7e4cef; its source is identical to the v0.5.1 tag, which changed only the version string: `git diff a5d2123 v0.5.1 -- src` is empty), binary sha256 56aa489a28ee4ada…; terraform: Terraform v1.17.3; tofu: OpenTofu v1.13.11
- Providers (one binary for every engine, from the mirror): aws/6.32.1 ; aws sha256 ac99ec7c2fe6138e…
- Lock-file hashes: h1:j691GxEePvwjhYV08mwgTLD/CiCG4YHdZOXL+gV6qt0= 
- Rounds: 3 (three one-round invocations); modes: oxid oxidcold terraform tofu; cool-downs: 30s steps, 120s engines, 300s rounds
- Destroy variant: default (oxid destroy refreshes: yes)
- Parallelism 5 for every engine; every timed step logs with TF_LOG_PROVIDER=trace; change step: TF_VAR_rev=2 (30 changed, 0 added, 0 destroyed)
- AWS account: ****8857 (masked), region eu-central-1; before the run: 1 VPCs (quota 5), 1 internet gateways (quota 5)
- **Binary:** the line above names the source commit of the Oxid binary.
- **Retries on first apply (EC2 `CreateSubnet` throttling):**
  - share of applies that hit at least one retry: Oxid modes 4 of 6, Terraform 1 of 3,
    OpenTofu 0 of 3;
  - Oxid appears to burst `CreateSubnet` harder, which costs Oxid time;
  - no step exceeded 5 retries.
- **Void rule changed after round 1:**
  - Round 1 was written under the original rule, which voided any step with an SDK retry.
    That rule voided 3 first applies (oxid, oxidcold, terraform).
  - The rule was then changed: only steps with more than 5 retries, or failed steps, are
    void. `stats.py` re-judged round 1 and re-admitted those 3 steps.
  - The "excluding steps with any SDK retry" table is what the original rule gives.
- **Order:** rounds 1 and 2 drew the same order by chance (oxidcold, terraform, tofu,
  oxid), so oxidcold ran first in 2 of 3 rounds. Round 3 ran the exact reverse.
- **Cool-downs between rounds:** the rounds were three separate invocations with no 300 s
  round cool-down between them.
  - Round 1 ended 33 s before the small run started.
  - Round 2 started 15 s after the small run ended.
  - Round 3 started 38 s after round 2 ended.
- round 1: separate invocation, seed 356640084
- round 1 order: oxidcold terraform tofu oxid; RTT to ssm.eu-central-1: 157 ms
- round 1 oxidcold: prefix `oxb-oxidcold-l-r1-4aec`
- sweep oxb-oxidcold-l-r1-4aec: direct checks clean, tagging API still listed (index lag; ARNs not published):  78 ec2 security-group-rule 1 ec2 subnet 
- round 1 terraform: prefix `oxb-terraform-l-r1-d12a`
- sweep oxb-terraform-l-r1-d12a: direct checks clean, tagging API still listed (index lag; ARNs not published):  78 ec2 security-group-rule 1 ec2 subnet 
- round 1 tofu: prefix `oxb-tofu-l-r1-a399`
- sweep oxb-tofu-l-r1-a399: direct checks clean, tagging API still listed (index lag; ARNs not published):  78 ec2 security-group-rule 
- round 1 oxid: prefix `oxb-oxid-l-r1-e3ee`
- sweep oxb-oxid-l-r1-e3ee: direct checks clean, tagging API still listed (index lag; ARNs not published):  78 ec2 security-group-rule 4 ec2 subnet 
- round 2: separate invocation, seed 899457918
- round 2 order: oxidcold terraform tofu oxid; RTT to ssm.eu-central-1: 170 ms
- round 2 oxidcold: prefix `oxb-oxidcold-l-r1-3601`
- sweep oxb-oxidcold-l-r1-3601: direct checks clean, tagging API still listed (index lag; ARNs not published):  78 ec2 security-group-rule 
- round 2 terraform: prefix `oxb-terraform-l-r1-e4a4`
- sweep oxb-terraform-l-r1-e4a4: direct checks clean, tagging API still listed (index lag; ARNs not published):  78 ec2 security-group-rule 
- round 2 tofu: prefix `oxb-tofu-l-r1-ba0a`
- sweep oxb-tofu-l-r1-ba0a: direct checks clean, tagging API still listed (index lag; ARNs not published):  78 ec2 security-group-rule 
- round 2 oxid: prefix `oxb-oxid-l-r1-c98a`
- sweep oxb-oxid-l-r1-c98a: direct checks clean, tagging API still listed (index lag; ARNs not published):  78 ec2 security-group-rule 3 ec2 subnet 
- round 3: separate invocation, seed 264507893, order fixed with ORDER (reverse of rounds 1-2)
- round 3 order: oxid tofu terraform oxidcold; RTT to ssm.eu-central-1: 156 ms
- round 3 oxid: prefix `oxb-oxid-l-r1-0e9c`
- sweep oxb-oxid-l-r1-0e9c: direct checks clean, tagging API still listed (index lag; ARNs not published):  78 ec2 security-group-rule 
- round 3 tofu: prefix `oxb-tofu-l-r1-5b5e`
- sweep oxb-tofu-l-r1-5b5e: direct checks clean, tagging API still listed (index lag; ARNs not published):  78 ec2 security-group-rule 
- round 3 terraform: prefix `oxb-terraform-l-r1-b08b`
- sweep oxb-terraform-l-r1-b08b: direct checks clean, tagging API still listed (index lag; ARNs not published):  78 ec2 security-group-rule 
- round 3 oxidcold: prefix `oxb-oxidcold-l-r1-93d4`
- sweep oxb-oxidcold-l-r1-93d4: direct checks clean, tagging API still listed (index lag; ARNs not published):  78 ec2 security-group-rule 1 ec2 subnet 

## Wall time: median (min–max, n valid runs), all valid steps

Steps with up to 5 SDK retries are included; their retries are listed in the next table.

| step | oxidcold | terraform | tofu | oxid |
| --- | ---: | ---: | ---: | ---: |
| init | 0.40s (0.36–0.40, n=3) | 0.67s (0.66–0.67, n=3) | 0.67s (0.67–0.68, n=3) | 0.36s (0.36–0.41, n=3) |
| apply | 68.05s (67.03–70.75, n=3) | 72.02s (71.58–73.08, n=3) | 70.12s (69.49–70.25, n=3) | 70.29s (67.47–70.67, n=3) |
| plan | 22.04s (21.42–22.65, n=3) | 22.14s (22.00–23.00, n=3) | 22.81s (22.20–22.90, n=3) | 21.58s (21.51–22.75, n=3) |
| plan_norefresh | 1.80s (1.50–1.84, n=3) | 2.82s (2.65–3.05, n=3) | 2.33s (2.25–2.44, n=3) | 1.43s (1.34–1.55, n=3) |
| change | 24.88s (24.05–25.47, n=3) | 27.73s (27.51–28.55, n=3) | 27.68s (27.35–30.90, n=3) | 24.66s (24.16–25.13, n=3) |
| destroy (default) | 55.36s (54.01–55.85, n=3) | 59.72s (59.66–60.56, n=3) | 56.99s (56.40–57.10, n=3) | 54.50s (54.15–55.06, n=3) |

## Wall time excluding steps with any SDK retry

| step | oxidcold | terraform | tofu | oxid |
| --- | ---: | ---: | ---: | ---: |
| init | 0.40s (0.36–0.40, n=3) | 0.67s (0.66–0.67, n=3) | 0.67s (0.67–0.68, n=3) | 0.36s (0.36–0.41, n=3) |
| apply | 68.05s (n=1) | 71.80s (71.58–72.02, n=2) | 70.12s (69.49–70.25, n=3) | 67.47s (n=1) |
| plan | 22.04s (21.42–22.65, n=3) | 22.14s (22.00–23.00, n=3) | 22.81s (22.20–22.90, n=3) | 21.58s (21.51–22.75, n=3) |
| plan_norefresh | 1.80s (1.50–1.84, n=3) | 2.82s (2.65–3.05, n=3) | 2.33s (2.25–2.44, n=3) | 1.43s (1.34–1.55, n=3) |
| change | 24.88s (24.05–25.47, n=3) | 27.73s (27.51–28.55, n=3) | 27.52s (27.35–27.68, n=2) | 24.66s (24.16–25.13, n=3) |
| destroy (default) | 55.36s (54.01–55.85, n=3) | 59.72s (59.66–60.56, n=3) | 56.99s (56.40–57.10, n=3) | 54.50s (54.15–55.06, n=3) |

## SDK retries per step (valid runs: per-run counts; retried operations)

| step | oxidcold | terraform | tofu | oxid |
| --- | ---: | ---: | ---: | ---: |
| init | 0/0/0 | 0/0/0 | 0/0/0 | 0/0/0 |
| apply | 1/0/1 (EC2/CreateSubnet×2) | 1/0/0 (EC2/CreateSubnet×1) | 0/0/0 | 4/3/0 (EC2/CreateSubnet×7) |
| plan | 0/0/0 | 0/0/0 | 0/0/0 | 0/0/0 |
| plan_norefresh | 0/0/0 | 0/0/0 | 0/0/0 | 0/0/0 |
| change | 0/0/0 | 0/0/0 | 0/0/1 (S3/HeadBucket×1) | 0/0/0 |
| destroy (default) | 0/0/0 | 0/0/0 | 0/0/0 | 0/0/0 |

Steps left out (void/invalid/fail): oxidcold 0, terraform 0, tofu 0, oxid 0

## Provider RPCs per step (median over valid runs; * = varied)

**init**

| RPC | oxidcold | terraform | tofu | oxid |
| --- | ---: | ---: | ---: | ---: |

**apply**

| RPC | oxidcold | terraform | tofu | oxid |
| --- | ---: | ---: | ---: | ---: |
| ApplyResourceChange | 300 | 300 | 300 | 300 |
| Configure | 1 | 2 | 2 | 1 |
| GetProviderSchema | 1 | 1 | 1 | 0 |
| GetResourceIdentitySchemas | 0 | 1 | 1 | 0 |
| PlanResourceChange | 600 | 600 | 600 | 600 |
| PrepareProviderConfig | 0 | 3 | 3 | 0 |
| Stop | 1 | 0 | 0 | 1 |
| ValidateResourceTypeConfig | 300 | 900 | 900 | 300 |
| provider starts | 1 | 4 | 4 | 1 |
| AWS API calls | 1103* | 1103* | 1103 | 1105* |
| HTTP 4xx/5xx | 58* | 57* | 57 | 60* |

**plan**

| RPC | oxidcold | terraform | tofu | oxid |
| --- | ---: | ---: | ---: | ---: |
| Configure | 1 | 1 | 1 | 1 |
| GetProviderSchema | 1 | 1 | 1 | 0 |
| GetResourceIdentitySchemas | 0 | 1 | 1 | 0 |
| PlanResourceChange | 300 | 300 | 300 | 300 |
| PrepareProviderConfig | 0 | 2 | 2 | 0 |
| ReadResource | 300 | 300 | 300 | 300 |
| Stop | 1 | 0 | 0 | 1 |
| UpgradeResourceState | 0 | 300 | 300 | 0 |
| ValidateResourceTypeConfig | 0 | 600 | 600 | 0 |
| provider starts | 1 | 3 | 3 | 1 |
| AWS API calls | 529 | 529 | 529 | 529 |
| HTTP 4xx/5xx | 18 | 18 | 18 | 18 |

**plan_norefresh**

| RPC | oxidcold | terraform | tofu | oxid |
| --- | ---: | ---: | ---: | ---: |
| Configure | 1 | 1 | 1 | 1 |
| GetProviderSchema | 1 | 1 | 1 | 0 |
| GetResourceIdentitySchemas | 0 | 1 | 1 | 0 |
| PlanResourceChange | 300 | 300 | 300 | 300 |
| PrepareProviderConfig | 0 | 2 | 2 | 0 |
| Stop | 1 | 0 | 0 | 1 |
| UpgradeResourceState | 0 | 300 | 300 | 0 |
| ValidateResourceTypeConfig | 0 | 600 | 600 | 0 |
| provider starts | 1 | 3 | 3 | 1 |
| AWS API calls | 1 | 1 | 1 | 1 |

**change**

| RPC | oxidcold | terraform | tofu | oxid |
| --- | ---: | ---: | ---: | ---: |
| ApplyResourceChange | 30 | 30 | 30 | 30 |
| Configure | 1 | 2 | 2 | 1 |
| GetProviderSchema | 1 | 1 | 1 | 0 |
| GetResourceIdentitySchemas | 0 | 1 | 1 | 0 |
| PlanResourceChange | 330 | 330 | 330 | 330 |
| PrepareProviderConfig | 0 | 3 | 3 | 0 |
| ReadResource | 300 | 300 | 300 | 300 |
| Stop | 1 | 0 | 0 | 1 |
| UpgradeResourceState | 0 | 330 | 330 | 0 |
| ValidateResourceTypeConfig | 30 | 630 | 630 | 30 |
| provider starts | 1 | 4 | 4 | 1 |
| AWS API calls | 604 | 605 | 605* | 604 |
| HTTP 4xx/5xx | 18 | 18 | 18 | 18 |

**destroy (default)**

| RPC | oxidcold | terraform | tofu | oxid |
| --- | ---: | ---: | ---: | ---: |
| ApplyResourceChange | 300 | 300 | 300 | 300 |
| Configure | 1 | 3 | 3 | 1 |
| GetProviderSchema | 1 | 1 | 1 | 0 |
| GetResourceIdentitySchemas | 0 | 1 | 1 | 0 |
| PlanResourceChange | 300 | 600 | 600 | 300 |
| PrepareProviderConfig | 0 | 4 | 4 | 0 |
| ReadResource | 300 | 300 | 300 | 300 |
| Stop | 1 | 0 | 0 | 1 |
| UpgradeResourceState | 0 | 900 | 900 | 0 |
| ValidateResourceTypeConfig | 0 | 600 | 600 | 0 |
| provider starts | 1 | 5 | 5 | 1 |
| AWS API calls | 1027 | 1029 | 1029 | 1027 |
| HTTP 4xx/5xx | 78 | 78 | 78 | 78 |

## AWS API calls per step and operation (median over valid runs)

<details><summary>apply</summary>

| operation | oxidcold | terraform | tofu | oxid |
| --- | ---: | ---: | ---: | ---: |
| ec2.AssociateRouteTable | 18 | 18 | 18 | 18 |
| ec2.AttachInternetGateway | 3 | 3 | 3 | 3 |
| ec2.AuthorizeSecurityGroupEgress | 39 | 39 | 39 | 39 |
| ec2.AuthorizeSecurityGroupIngress | 39 | 39 | 39 | 39 |
| ec2.CreateInternetGateway | 3 | 3 | 3 | 3 |
| ec2.CreateRoute | 3 | 3 | 3 | 3 |
| ec2.CreateRouteTable | 6 | 6 | 6 | 6 |
| ec2.CreateSecurityGroup | 39 | 39 | 39 | 39 |
| ec2.CreateSubnet | 19* | 18* | 18 | 21* |
| ec2.CreateVpc | 3 | 3 | 3 | 3 |
| ec2.DescribeInternetGateways | 6 | 6 | 6 | 6 |
| ec2.DescribeNetworkAcls | 3 | 3 | 3 | 3 |
| ec2.DescribeRouteTables | 69 | 69 | 69 | 69 |
| ec2.DescribeSecurityGroups | 198 | 198 | 198 | 198 |
| ec2.DescribeSubnets | 36 | 36 | 36 | 36 |
| ec2.DescribeVpcAttribute | 12 | 12 | 12 | 12 |
| ec2.DescribeVpcs | 6 | 6 | 6 | 6 |
| ec2.ModifyVpcAttribute | 3 | 3 | 3 | 3 |
| ec2.RevokeSecurityGroupEgress | 78 | 78 | 78 | 78 |
| iam.AttachRolePolicy | 15 | 15 | 15 | 15 |
| iam.CreatePolicy | 15 | 15 | 15 | 15 |
| iam.CreateRole | 15 | 15 | 15 | 15 |
| iam.GetPolicy | 15 | 15 | 15 | 15 |
| iam.GetPolicyVersion | 15 | 15 | 15 | 15 |
| iam.GetRole | 15 | 15 | 15 | 15 |
| iam.ListAttachedRolePolicies | 30 | 30 | 30 | 30 |
| iam.ListRolePolicies | 15 | 15 | 15 | 15 |
| logs.CreateLogGroup | 39 | 39 | 39 | 39 |
| logs.DescribeLogGroups | 39 | 39 | 39 | 39 |
| logs.ListTagsForResource | 39 | 39 | 39 | 39 |
| logs.PutRetentionPolicy | 39 | 39 | 39 | 39 |
| s3-control.ListTagsForResource | 3 | 3 | 3 | 3 |
| s3.CreateBucket | 3 | 3 | 3 | 3 |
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
| s3.PutPublicAccessBlock | 3 | 3 | 3 | 3 |
| ssm.DescribeParameters | 42 | 42 | 42 | 42 |
| ssm.GetParameter | 42 | 42 | 42 | 42 |
| ssm.ListTagsForResource | 42 | 42 | 42 | 42 |
| ssm.PutParameter | 42 | 42 | 42 | 42 |
| sts.GetCallerIdentity | 1 | 2 | 2 | 1 |

</details>

<details><summary>plan</summary>

| operation | oxidcold | terraform | tofu | oxid |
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

| operation | oxidcold | terraform | tofu | oxid |
| --- | ---: | ---: | ---: | ---: |
| sts.GetCallerIdentity | 1 | 1 | 1 | 1 |

</details>

<details><summary>change</summary>

| operation | oxidcold | terraform | tofu | oxid |
| --- | ---: | ---: | ---: | ---: |
| ec2.CreateTags | 18 | 18 | 18 | 18 |
| ec2.DescribeInternetGateways | 3 | 3 | 3 | 3 |
| ec2.DescribeNetworkAcls | 3 | 3 | 3 | 3 |
| ec2.DescribeRouteTables | 30 | 30 | 30 | 30 |
| ec2.DescribeSecurityGroupRules | 78 | 78 | 78 | 78 |
| ec2.DescribeSecurityGroups | 54 | 54 | 54 | 54 |
| ec2.DescribeSubnets | 21 | 21 | 21 | 21 |
| ec2.DescribeVpcAttribute | 9 | 9 | 9 | 9 |
| ec2.DescribeVpcs | 3 | 3 | 3 | 3 |
| iam.GetPolicy | 18 | 18 | 18 | 18 |
| iam.GetPolicyVersion | 18 | 18 | 18 | 18 |
| iam.GetRole | 15 | 15 | 15 | 15 |
| iam.ListAttachedRolePolicies | 30 | 30 | 30 | 30 |
| iam.ListRolePolicies | 15 | 15 | 15 | 15 |
| iam.TagPolicy | 3 | 3 | 3 | 3 |
| logs.DescribeLogGroups | 42 | 42 | 42 | 42 |
| logs.ListTagsForResource | 42 | 42 | 42 | 42 |
| logs.TagResource | 3 | 3 | 3 | 3 |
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
| s3.HeadBucket | 6 | 6 | 6* | 6 |
| ssm.AddTagsToResource | 6 | 6 | 6 | 6 |
| ssm.DescribeParameters | 48 | 48 | 48 | 48 |
| ssm.GetParameter | 48 | 48 | 48 | 48 |
| ssm.ListTagsForResource | 48 | 48 | 48 | 48 |
| sts.GetCallerIdentity | 1 | 2 | 2 | 1 |

</details>

<details><summary>destroy (default)</summary>

| operation | oxidcold | terraform | tofu | oxid |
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
| sts.GetCallerIdentity | 1 | 3 | 3 | 1 |

</details>

## Void, invalid and failed steps

None.

## What is and isn't the same work

Based on the Terraform, OpenTofu and Oxid architecture reviews (2026-12-13). Read every
number above with these points in mind.

- **Same work:**
  - one ReadResource per managed resource on every refresh, destroy included when every
    engine's destroy refreshes;
  - on apply, one PlanResourceChange per resource, plus a re-plan before each create or
    in-place update. Replacements differ: in the offline self-test Oxid made 30
    PlanResourceChange calls against 24 for 2 replacements; the AWS change step has none;
  - the same parallelism on every engine (the value is in the metadata above);
  - the same `registry.terraform.io/hashicorp/aws` 6.32.1 binary, from a filesystem mirror,
    with one lock file. OpenTofu's init logs that it "calculated lock file checksums locally"
    and rewrites its lock entry, but the `h1:` hash stays identical;
  - a lock-file hash check on every command;
  - no data sources in the config, so `-refresh=false` means the same thing on every engine.
- **Different, in Oxid's favour (structural, disclosed, not neutralized):**
  - Oxid starts each provider once per command. Terraform and OpenTofu start it 3 times per
    plan, 4 per apply and 5 per destroy (schema, validate, plan and apply walks), and call
    Configure (one STS GetCallerIdentity) again in each. The time this costs was not
    measured separately here.
  - Oxid keeps provider schemas in an on-disk cache. The **oxid** column ran with the cache
    written by the untimed warm-up; the **oxidcold** column deleted it before every step.
    Quote headline numbers from oxidcold.
  - Oxid calls UpgradeResourceState only when the stored schema version changed, calls
    ValidateResourceConfig only for resources that change, and never calls
    ValidateProviderConfig. Terraform and OpenTofu call all three every time, so they catch
    some configuration errors Oxid does not. The RPC tables show each count.
- **Destroy:** rows labelled `default` ran every engine's default destroy. When the metadata
  says Oxid's destroy refreshes, every engine refreshed (equal ReadResource), and the
  remaining differences are in the RPC table:
  - provider starts: 1 against 5;
  - PlanResourceChange: 1 against 2 per resource;
  - UpgradeResourceState: 0 against 3 per resource;
  - STS GetCallerIdentity: 1 against 3.

  Rows labelled `-refresh=false` (if any) skip the refresh on the engines named.
- **init is not like-for-like:**
  - Terraform and OpenTofu install from the filesystem mirror inside the timed step (a
    symlink, no registry call).
  - Oxid's provider directory was hard-linked from the same mirror before timing, so its
    timed init only re-hashes the package and creates its database.
  - No init lead is claimed.
- **State:** Terraform 1.17 rewrote the whole state file after every resource in the
  reviews' offline traces. OpenTofu wrote it once, and Oxid writes one SQLite row per
  resource. How much time this costs on AWS was not measured here.
- **Logging:**
  - Every timed step ran with `TF_LOG_PROVIDER=trace`: Terraform and OpenTofu log to
    `TF_LOG_PATH`, and Oxid runs with `-v` and stderr goes to a file. Throttling and retries
    are only visible in those logs.
  - Logging slows every engine, not necessarily equally. The overhead was measured offline
    only (`bench/aws-fair/README.md`), not on AWS.
- **AWS waits:** IAM propagation retries, S3 existence waits and VPC/IGW delete polling are
  provider-side and the same for every engine. They dominate apply and destroy, so expect
  the ranges to overlap there. A speed-up is claimed only where the ranges do not overlap.
- **Retries and void steps:**
  - A step with more than 5 SDK retries, or a failed command, is void and left out of the
    medians. Steps with 5 retries or fewer are kept.
  - The retries table lists each run's retry count and the operations retried, per engine.
  - The "excluding steps with any SDK retry" table shows the medians without those steps.
  - Invalid steps (a no-op plan without "No changes", wrong change counts) are also left
    out.
- **Statistics:** two samples from the same distribution fail to overlap by chance:
  - with 3 runs per side: 1 time in 20 in a given direction (1 in 10 either way);
  - with 4 runs per side: 1 time in 70 (1 in 35 either way).

  Some of the non-overlapping gaps are only about 0.5 s, so treat them as indications, not
  proof.
