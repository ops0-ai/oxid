# Real-AWS benchmark: small (60 resources, eu-central-1), 2026-12-14

## Safe summary

Quote these statements; everything else in this report is supporting detail.

- **Setup:** 60 free AWS resources in eu-central-1, 4 rounds in a balanced randomized order,
  parallelism 5 on every engine, from a laptop with an RTT of 153–211 ms.
- **Where Oxid (cold schema cache) is faster:** the ranges below do not overlap with
  Terraform 1.17.3's or OpenTofu 1.13.11's. Median of 4 runs.
  - refresh-off no-op plan: 1.44 s, against 2.25 s (Terraform) and 2.20 s (OpenTofu);
  - 10% in-place change (apply): 8.98 s, against 11.50 s and 11.45 s;
  - destroy, every engine refreshing first: 15.01 s, against 18.75 s and 18.48 s.
- **Ties:** first apply (27.38 s, against 28.08 s and 26.86 s) and the refreshing no-op
  plan (7.75 s, against 8.14 s and 7.93 s) overlap. AWS API time dominates both.
- **Equal work:** every engine made the same AWS API calls per step, apart from 2 extra STS
  calls per destroy for Terraform and OpenTofu. They also made the same ReadResource,
  PlanResourceChange and ApplyResourceChange calls, except on destroy.
- **Where Oxid makes fewer calls:**
  - on destroy, one PlanResourceChange per resource instead of two;
  - no UpgradeResourceState or ValidateResourceConfig on unchanged resources;
  - one provider process per command instead of 3–5.

  See "What is and isn't the same work".
- **Caveats:**
  - 4 runs per engine; some of the gaps are about 0.5 s (see the statistics note);
  - init is not compared (not like-for-like);
  - Oxid's first applies hit more EC2 throttling than the others (below).

## Run metadata

- Machine: Mac15,9, 16 CPUs, Darwin 25.5.0
- oxid: 0.5.0 built from a5d2123 (includes the replace fix e7e4cef; its source is identical to the v0.5.1 tag, which changed only the version string: `git diff a5d2123 v0.5.1 -- src` is empty), binary sha256 56aa489a28ee4ada…; terraform: Terraform v1.17.3; tofu: OpenTofu v1.13.11
- Providers (one binary for every engine, from the mirror): aws/6.32.1 ; aws sha256 ac99ec7c2fe6138e…
- Lock-file hashes: h1:j691GxEePvwjhYV08mwgTLD/CiCG4YHdZOXL+gV6qt0= 
- Rounds: 4; modes: oxid oxidcold terraform tofu; seed 742187438; cool-downs: 30s steps, 120s engines, 300s rounds
- Destroy variant: default (oxid destroy refreshes: yes)
- Parallelism 5 for every engine; every timed step logs with TF_LOG_PROVIDER=trace; change step: TF_VAR_rev=2 (6 changed, 0 added, 0 destroyed)
- AWS account: ****8857 (masked), region eu-central-1; before the run: 1 VPCs (quota 5), 1 internet gateways (quota 5)
- **Binary:** the line above names the source commit of the Oxid binary. Repo HEAD at run time
  (76b7820) differed only in benchmark scripts.
- **Retries on first apply (EC2 `CreateSubnet` throttling):**
  - share of applies that hit at least one retry: Oxid modes 8 of 8, Terraform 0 of 4,
    OpenTofu 1 of 4;
  - Oxid appears to burst `CreateSubnet` harder, which costs Oxid time (SDK backoff);
  - no step exceeded 5 retries, so none were void;
  - the excluding-retries table shows the effect.
- **Order and cool-downs:** this run started 33 s after the first large run ended, not
  after the 300 s round cool-down.
- round 1 order: oxid oxidcold tofu terraform; RTT to ssm.eu-central-1: 161 ms
- round 1 oxid: prefix `oxb-oxid-s-r1-dab2`
- sweep oxb-oxid-s-r1-dab2: direct checks clean, tagging API still listed (index lag; ARNs not published):  10 ec2 security-group-rule 1 ec2 subnet 
- round 1 oxidcold: prefix `oxb-oxidcold-s-r1-6cec`
- sweep oxb-oxidcold-s-r1-6cec: direct checks clean, tagging API still listed (index lag; ARNs not published):  10 ec2 security-group-rule 1 ec2 subnet 
- round 1 tofu: prefix `oxb-tofu-s-r1-be1a`
- sweep oxb-tofu-s-r1-be1a: direct checks clean, tagging API still listed (index lag; ARNs not published):  10 ec2 security-group-rule 1 ec2 subnet 
- round 1 terraform: prefix `oxb-terraform-s-r1-b03f`
- sweep oxb-terraform-s-r1-b03f: direct checks clean, tagging API still listed (index lag; ARNs not published):  10 ec2 security-group-rule 
- round 2 order: terraform tofu oxidcold oxid; RTT to ssm.eu-central-1: 153 ms
- round 2 terraform: prefix `oxb-terraform-s-r2-1a70`
- sweep oxb-terraform-s-r2-1a70: direct checks clean, tagging API still listed (index lag; ARNs not published):  10 ec2 security-group-rule 
- round 2 tofu: prefix `oxb-tofu-s-r2-e943`
- sweep oxb-tofu-s-r2-e943: direct checks clean, tagging API still listed (index lag; ARNs not published):  10 ec2 security-group-rule 
- round 2 oxidcold: prefix `oxb-oxidcold-s-r2-e91c`
- sweep oxb-oxidcold-s-r2-e91c: direct checks clean, tagging API still listed (index lag; ARNs not published):  10 ec2 security-group-rule 2 ec2 subnet 
- round 2 oxid: prefix `oxb-oxid-s-r2-e141`
- sweep oxb-oxid-s-r2-e141: direct checks clean, tagging API still listed (index lag; ARNs not published):  10 ec2 security-group-rule 1 ec2 subnet 
- round 3 order: oxidcold terraform oxid tofu; RTT to ssm.eu-central-1: 211 ms
- round 3 oxidcold: prefix `oxb-oxidcold-s-r3-c859`
- sweep oxb-oxidcold-s-r3-c859: direct checks clean, tagging API still listed (index lag; ARNs not published):  10 ec2 security-group-rule 2 ec2 subnet 
- round 3 terraform: prefix `oxb-terraform-s-r3-85f5`
- sweep oxb-terraform-s-r3-85f5: direct checks clean, tagging API still listed (index lag; ARNs not published):  10 ec2 security-group-rule 
- round 3 oxid: prefix `oxb-oxid-s-r3-4031`
- sweep oxb-oxid-s-r3-4031: direct checks clean, tagging API still listed (index lag; ARNs not published):  10 ec2 security-group-rule 1 ec2 subnet 
- round 3 tofu: prefix `oxb-tofu-s-r3-9e2f`
- sweep oxb-tofu-s-r3-9e2f: direct checks clean, tagging API still listed (index lag; ARNs not published):  10 ec2 security-group-rule 
- round 4 order: tofu oxid terraform oxidcold; RTT to ssm.eu-central-1: 177 ms
- round 4 tofu: prefix `oxb-tofu-s-r4-74c4`
- sweep oxb-tofu-s-r4-74c4: direct checks clean, tagging API still listed (index lag; ARNs not published):  10 ec2 security-group-rule 
- round 4 oxid: prefix `oxb-oxid-s-r4-6b3e`
- sweep oxb-oxid-s-r4-6b3e: direct checks clean, tagging API still listed (index lag; ARNs not published):  10 ec2 security-group-rule 1 ec2 subnet 
- round 4 terraform: prefix `oxb-terraform-s-r4-00b7`
- sweep oxb-terraform-s-r4-00b7: direct checks clean, tagging API still listed (index lag; ARNs not published):  10 ec2 security-group-rule 
- round 4 oxidcold: prefix `oxb-oxidcold-s-r4-a844`
- sweep oxb-oxidcold-s-r4-a844: direct checks clean, tagging API still listed (index lag; ARNs not published):  10 ec2 security-group-rule 1 ec2 subnet 

## Wall time: median (min–max, n valid runs), all valid steps

Steps with up to 5 SDK retries are included; their retries are listed in the next table.

| step | oxid | oxidcold | tofu | terraform |
| --- | ---: | ---: | ---: | ---: |
| init | 0.37s (0.37–0.40, n=4) | 0.38s (0.36–0.40, n=4) | 0.66s (0.66–0.71, n=4) | 0.68s (0.65–0.70, n=4) |
| apply | 25.69s (25.01–26.30, n=4) | 27.38s (25.57–28.23, n=4) | 26.86s (25.81–29.58, n=4) | 28.08s (27.57–28.97, n=4) |
| plan | 7.83s (7.18–8.11, n=4) | 7.75s (7.28–8.33, n=4) | 7.93s (7.84–8.04, n=4) | 8.14s (8.02–8.33, n=4) |
| plan_norefresh | 1.23s (1.20–1.36, n=4) | 1.44s (1.37–1.61, n=4) | 2.20s (2.11–2.23, n=4) | 2.25s (2.20–2.55, n=4) |
| change | 8.02s (7.70–8.46, n=4) | 8.98s (7.99–9.81, n=4) | 11.45s (10.34–11.84, n=4) | 11.50s (11.04–13.23, n=4) |
| destroy (default) | 14.84s (14.60–15.43, n=4) | 15.01s (14.63–16.02, n=4) | 18.48s (17.94–18.95, n=4) | 18.75s (18.44–19.64, n=4) |

## Wall time excluding steps with any SDK retry

| step | oxid | oxidcold | tofu | terraform |
| --- | ---: | ---: | ---: | ---: |
| init | 0.37s (0.37–0.40, n=4) | 0.38s (0.36–0.40, n=4) | 0.66s (0.66–0.71, n=4) | 0.68s (0.65–0.70, n=4) |
| apply | – | – | 26.24s (25.81–27.48, n=3) | 28.08s (27.57–28.97, n=4) |
| plan | 7.83s (7.18–8.11, n=4) | 7.75s (7.28–8.33, n=4) | 7.93s (7.84–8.04, n=4) | 8.14s (8.02–8.33, n=4) |
| plan_norefresh | 1.23s (1.20–1.36, n=4) | 1.44s (1.37–1.61, n=4) | 2.20s (2.11–2.23, n=4) | 2.25s (2.20–2.55, n=4) |
| change | 8.02s (7.70–8.46, n=4) | 8.98s (7.99–9.81, n=4) | 11.45s (10.34–11.84, n=4) | 11.50s (11.04–13.23, n=4) |
| destroy (default) | 14.84s (14.60–15.43, n=4) | 15.01s (14.63–16.02, n=4) | 18.48s (17.94–18.95, n=4) | 18.75s (18.44–19.64, n=4) |

## SDK retries per step (valid runs: per-run counts; retried operations)

| step | oxid | oxidcold | tofu | terraform |
| --- | ---: | ---: | ---: | ---: |
| init | 0/0/0/0 | 0/0/0/0 | 0/0/0/0 | 0/0/0/0 |
| apply | 1/1/1/1 (EC2/CreateSubnet×4) | 1/2/2/1 (EC2/CreateSubnet×6) | 1/0/0/0 (EC2/CreateSubnet×1) | 0/0/0/0 |
| plan | 0/0/0/0 | 0/0/0/0 | 0/0/0/0 | 0/0/0/0 |
| plan_norefresh | 0/0/0/0 | 0/0/0/0 | 0/0/0/0 | 0/0/0/0 |
| change | 0/0/0/0 | 0/0/0/0 | 0/0/0/0 | 0/0/0/0 |
| destroy (default) | 0/0/0/0 | 0/0/0/0 | 0/0/0/0 | 0/0/0/0 |

Steps left out (void/invalid/fail): oxid 0, oxidcold 0, tofu 0, terraform 0

## Provider RPCs per step (median over valid runs; * = varied)

**init**

| RPC | oxid | oxidcold | tofu | terraform |
| --- | ---: | ---: | ---: | ---: |

**apply**

| RPC | oxid | oxidcold | tofu | terraform |
| --- | ---: | ---: | ---: | ---: |
| ApplyResourceChange | 60 | 60 | 60 | 60 |
| Configure | 1 | 1 | 2 | 2 |
| GetProviderSchema | 0 | 1 | 1 | 1 |
| GetResourceIdentitySchemas | 0 | 0 | 1 | 1 |
| PlanResourceChange | 120 | 120 | 120 | 120 |
| PrepareProviderConfig | 0 | 0 | 3 | 3 |
| Stop | 1 | 1 | 0 | 0 |
| ValidateResourceTypeConfig | 60 | 60 | 180 | 180 |
| provider starts | 1 | 1 | 4 | 4 |
| AWS API calls | 225 | 225.5* | 225* | 225 |
| HTTP 4xx/5xx | 12 | 12.5* | 11* | 11 |

**plan**

| RPC | oxid | oxidcold | tofu | terraform |
| --- | ---: | ---: | ---: | ---: |
| Configure | 1 | 1 | 1 | 1 |
| GetProviderSchema | 0 | 1 | 1 | 1 |
| GetResourceIdentitySchemas | 0 | 0 | 1 | 1 |
| PlanResourceChange | 60 | 60 | 60 | 60 |
| PrepareProviderConfig | 0 | 0 | 2 | 2 |
| ReadResource | 60 | 60 | 60 | 60 |
| Stop | 1 | 1 | 0 | 0 |
| UpgradeResourceState | 0 | 0 | 60 | 60 |
| ValidateResourceTypeConfig | 0 | 0 | 120 | 120 |
| provider starts | 1 | 1 | 3 | 3 |
| AWS API calls | 113 | 113 | 113 | 113 |
| HTTP 4xx/5xx | 6 | 6 | 6 | 6 |

**plan_norefresh**

| RPC | oxid | oxidcold | tofu | terraform |
| --- | ---: | ---: | ---: | ---: |
| Configure | 1 | 1 | 1 | 1 |
| GetProviderSchema | 0 | 1 | 1 | 1 |
| GetResourceIdentitySchemas | 0 | 0 | 1 | 1 |
| PlanResourceChange | 60 | 60 | 60 | 60 |
| PrepareProviderConfig | 0 | 0 | 2 | 2 |
| Stop | 1 | 1 | 0 | 0 |
| UpgradeResourceState | 0 | 0 | 60 | 60 |
| ValidateResourceTypeConfig | 0 | 0 | 120 | 120 |
| provider starts | 1 | 1 | 3 | 3 |
| AWS API calls | 1 | 1 | 1 | 1 |

**change**

| RPC | oxid | oxidcold | tofu | terraform |
| --- | ---: | ---: | ---: | ---: |
| ApplyResourceChange | 6 | 6 | 6 | 6 |
| Configure | 1 | 1 | 2 | 2 |
| GetProviderSchema | 0 | 1 | 1 | 1 |
| GetResourceIdentitySchemas | 0 | 0 | 1 | 1 |
| PlanResourceChange | 66 | 66 | 66 | 66 |
| PrepareProviderConfig | 0 | 0 | 3 | 3 |
| ReadResource | 60 | 60 | 60 | 60 |
| Stop | 1 | 1 | 0 | 0 |
| UpgradeResourceState | 0 | 0 | 66 | 66 |
| ValidateResourceTypeConfig | 6 | 6 | 126 | 126 |
| provider starts | 1 | 1 | 4 | 4 |
| AWS API calls | 127 | 127 | 128 | 128 |
| HTTP 4xx/5xx | 6 | 6 | 6 | 6 |

**destroy (default)**

| RPC | oxid | oxidcold | tofu | terraform |
| --- | ---: | ---: | ---: | ---: |
| ApplyResourceChange | 60 | 60 | 60 | 60 |
| Configure | 1 | 1 | 3 | 3 |
| GetProviderSchema | 0 | 1 | 1 | 1 |
| GetResourceIdentitySchemas | 0 | 0 | 1 | 1 |
| PlanResourceChange | 60 | 60 | 120 | 120 |
| PrepareProviderConfig | 0 | 0 | 4 | 4 |
| ReadResource | 60 | 60 | 60 | 60 |
| Stop | 1 | 1 | 0 | 0 |
| UpgradeResourceState | 0 | 0 | 180 | 180 |
| ValidateResourceTypeConfig | 0 | 0 | 120 | 120 |
| provider starts | 1 | 1 | 5 | 5 |
| AWS API calls | 223 | 223 | 225 | 225 |
| HTTP 4xx/5xx | 18 | 18 | 18 | 18 |

## AWS API calls per step and operation (median over valid runs)

<details><summary>apply</summary>

| operation | oxid | oxidcold | tofu | terraform |
| --- | ---: | ---: | ---: | ---: |
| ec2.AssociateRouteTable | 6 | 6 | 6 | 6 |
| ec2.AttachInternetGateway | 1 | 1 | 1 | 1 |
| ec2.AuthorizeSecurityGroupEgress | 5 | 5 | 5 | 5 |
| ec2.AuthorizeSecurityGroupIngress | 5 | 5 | 5 | 5 |
| ec2.CreateInternetGateway | 1 | 1 | 1 | 1 |
| ec2.CreateRoute | 1 | 1 | 1 | 1 |
| ec2.CreateRouteTable | 2 | 2 | 2 | 2 |
| ec2.CreateSecurityGroup | 5 | 5 | 5 | 5 |
| ec2.CreateSubnet | 7 | 7.5* | 6* | 6 |
| ec2.CreateVpc | 1 | 1 | 1 | 1 |
| ec2.DescribeInternetGateways | 2 | 2 | 2 | 2 |
| ec2.DescribeNetworkAcls | 1 | 1 | 1 | 1 |
| ec2.DescribeRouteTables | 23 | 23 | 23 | 23 |
| ec2.DescribeSecurityGroups | 26 | 26 | 26 | 26 |
| ec2.DescribeSubnets | 12 | 12 | 12 | 12 |
| ec2.DescribeVpcAttribute | 4 | 4 | 4 | 4 |
| ec2.DescribeVpcs | 2 | 2 | 2 | 2 |
| ec2.ModifyVpcAttribute | 1 | 1 | 1 | 1 |
| ec2.RevokeSecurityGroupEgress | 10 | 10 | 10 | 10 |
| iam.AttachRolePolicy | 5 | 5 | 5 | 5 |
| iam.CreatePolicy | 5 | 5 | 5 | 5 |
| iam.CreateRole | 5 | 5 | 5 | 5 |
| iam.GetPolicy | 5 | 5 | 5 | 5 |
| iam.GetPolicyVersion | 5 | 5 | 5 | 5 |
| iam.GetRole | 5 | 5 | 5 | 5 |
| iam.ListAttachedRolePolicies | 10 | 10 | 10 | 10 |
| iam.ListRolePolicies | 5 | 5 | 5 | 5 |
| logs.CreateLogGroup | 5 | 5 | 5 | 5 |
| logs.DescribeLogGroups | 5 | 5 | 5 | 5 |
| logs.ListTagsForResource | 5 | 5 | 5 | 5 |
| logs.PutRetentionPolicy | 5 | 5 | 5 | 5 |
| s3-control.ListTagsForResource | 1 | 1 | 1 | 1 |
| s3.CreateBucket | 1 | 1 | 1 | 1 |
| s3.GetBucketAccelerateConfiguration | 1 | 1 | 1 | 1 |
| s3.GetBucketAcl | 1 | 1 | 1 | 1 |
| s3.GetBucketCors | 1 | 1 | 1 | 1 |
| s3.GetBucketEncryption | 1 | 1 | 1 | 1 |
| s3.GetBucketLifecycleConfiguration | 1 | 1 | 1 | 1 |
| s3.GetBucketLogging | 1 | 1 | 1 | 1 |
| s3.GetBucketPolicy | 1 | 1 | 1 | 1 |
| s3.GetBucketReplication | 1 | 1 | 1 | 1 |
| s3.GetBucketRequestPayment | 1 | 1 | 1 | 1 |
| s3.GetBucketVersioning | 1 | 1 | 1 | 1 |
| s3.GetBucketWebsite | 1 | 1 | 1 | 1 |
| s3.GetObjectLockConfiguration | 1 | 1 | 1 | 1 |
| s3.GetPublicAccessBlock | 2 | 2 | 2 | 2 |
| s3.HeadBucket | 3 | 3 | 3 | 3 |
| s3.PutPublicAccessBlock | 1 | 1 | 1 | 1 |
| ssm.DescribeParameters | 6 | 6 | 6 | 6 |
| ssm.GetParameter | 6 | 6 | 6 | 6 |
| ssm.ListTagsForResource | 6 | 6 | 6 | 6 |
| ssm.PutParameter | 6 | 6 | 6 | 6 |
| sts.GetCallerIdentity | 1 | 1 | 2 | 2 |

</details>

<details><summary>plan</summary>

| operation | oxid | oxidcold | tofu | terraform |
| --- | ---: | ---: | ---: | ---: |
| ec2.DescribeInternetGateways | 1 | 1 | 1 | 1 |
| ec2.DescribeNetworkAcls | 1 | 1 | 1 | 1 |
| ec2.DescribeRouteTables | 10 | 10 | 10 | 10 |
| ec2.DescribeSecurityGroupRules | 10 | 10 | 10 | 10 |
| ec2.DescribeSecurityGroups | 6 | 6 | 6 | 6 |
| ec2.DescribeSubnets | 6 | 6 | 6 | 6 |
| ec2.DescribeVpcAttribute | 3 | 3 | 3 | 3 |
| ec2.DescribeVpcs | 1 | 1 | 1 | 1 |
| iam.GetPolicy | 5 | 5 | 5 | 5 |
| iam.GetPolicyVersion | 5 | 5 | 5 | 5 |
| iam.GetRole | 5 | 5 | 5 | 5 |
| iam.ListAttachedRolePolicies | 10 | 10 | 10 | 10 |
| iam.ListRolePolicies | 5 | 5 | 5 | 5 |
| logs.DescribeLogGroups | 5 | 5 | 5 | 5 |
| logs.ListTagsForResource | 5 | 5 | 5 | 5 |
| s3-control.ListTagsForResource | 1 | 1 | 1 | 1 |
| s3.GetBucketAccelerateConfiguration | 1 | 1 | 1 | 1 |
| s3.GetBucketAcl | 1 | 1 | 1 | 1 |
| s3.GetBucketCors | 1 | 1 | 1 | 1 |
| s3.GetBucketEncryption | 1 | 1 | 1 | 1 |
| s3.GetBucketLifecycleConfiguration | 1 | 1 | 1 | 1 |
| s3.GetBucketLogging | 1 | 1 | 1 | 1 |
| s3.GetBucketPolicy | 1 | 1 | 1 | 1 |
| s3.GetBucketReplication | 1 | 1 | 1 | 1 |
| s3.GetBucketRequestPayment | 1 | 1 | 1 | 1 |
| s3.GetBucketVersioning | 1 | 1 | 1 | 1 |
| s3.GetBucketWebsite | 1 | 1 | 1 | 1 |
| s3.GetObjectLockConfiguration | 1 | 1 | 1 | 1 |
| s3.GetPublicAccessBlock | 1 | 1 | 1 | 1 |
| s3.HeadBucket | 2 | 2 | 2 | 2 |
| ssm.DescribeParameters | 6 | 6 | 6 | 6 |
| ssm.GetParameter | 6 | 6 | 6 | 6 |
| ssm.ListTagsForResource | 6 | 6 | 6 | 6 |
| sts.GetCallerIdentity | 1 | 1 | 1 | 1 |

</details>

<details><summary>plan_norefresh</summary>

| operation | oxid | oxidcold | tofu | terraform |
| --- | ---: | ---: | ---: | ---: |
| sts.GetCallerIdentity | 1 | 1 | 1 | 1 |

</details>

<details><summary>change</summary>

| operation | oxid | oxidcold | tofu | terraform |
| --- | ---: | ---: | ---: | ---: |
| ec2.CreateTags | 4 | 4 | 4 | 4 |
| ec2.DescribeInternetGateways | 1 | 1 | 1 | 1 |
| ec2.DescribeNetworkAcls | 1 | 1 | 1 | 1 |
| ec2.DescribeRouteTables | 10 | 10 | 10 | 10 |
| ec2.DescribeSecurityGroupRules | 10 | 10 | 10 | 10 |
| ec2.DescribeSecurityGroups | 8 | 8 | 8 | 8 |
| ec2.DescribeSubnets | 7 | 7 | 7 | 7 |
| ec2.DescribeVpcAttribute | 3 | 3 | 3 | 3 |
| ec2.DescribeVpcs | 1 | 1 | 1 | 1 |
| iam.GetPolicy | 5 | 5 | 5 | 5 |
| iam.GetPolicyVersion | 5 | 5 | 5 | 5 |
| iam.GetRole | 5 | 5 | 5 | 5 |
| iam.ListAttachedRolePolicies | 10 | 10 | 10 | 10 |
| iam.ListRolePolicies | 5 | 5 | 5 | 5 |
| logs.DescribeLogGroups | 6 | 6 | 6 | 6 |
| logs.ListTagsForResource | 6 | 6 | 6 | 6 |
| logs.TagResource | 1 | 1 | 1 | 1 |
| s3-control.ListTagsForResource | 1 | 1 | 1 | 1 |
| s3.GetBucketAccelerateConfiguration | 1 | 1 | 1 | 1 |
| s3.GetBucketAcl | 1 | 1 | 1 | 1 |
| s3.GetBucketCors | 1 | 1 | 1 | 1 |
| s3.GetBucketEncryption | 1 | 1 | 1 | 1 |
| s3.GetBucketLifecycleConfiguration | 1 | 1 | 1 | 1 |
| s3.GetBucketLogging | 1 | 1 | 1 | 1 |
| s3.GetBucketPolicy | 1 | 1 | 1 | 1 |
| s3.GetBucketReplication | 1 | 1 | 1 | 1 |
| s3.GetBucketRequestPayment | 1 | 1 | 1 | 1 |
| s3.GetBucketVersioning | 1 | 1 | 1 | 1 |
| s3.GetBucketWebsite | 1 | 1 | 1 | 1 |
| s3.GetObjectLockConfiguration | 1 | 1 | 1 | 1 |
| s3.GetPublicAccessBlock | 1 | 1 | 1 | 1 |
| s3.HeadBucket | 2 | 2 | 2 | 2 |
| ssm.AddTagsToResource | 1 | 1 | 1 | 1 |
| ssm.DescribeParameters | 7 | 7 | 7 | 7 |
| ssm.GetParameter | 7 | 7 | 7 | 7 |
| ssm.ListTagsForResource | 7 | 7 | 7 | 7 |
| sts.GetCallerIdentity | 1 | 1 | 2 | 2 |

</details>

<details><summary>destroy (default)</summary>

| operation | oxid | oxidcold | tofu | terraform |
| --- | ---: | ---: | ---: | ---: |
| ec2.DeleteInternetGateway | 1 | 1 | 1 | 1 |
| ec2.DeleteRoute | 1 | 1 | 1 | 1 |
| ec2.DeleteRouteTable | 2 | 2 | 2 | 2 |
| ec2.DeleteSecurityGroup | 5 | 5 | 5 | 5 |
| ec2.DeleteSubnet | 6 | 6 | 6 | 6 |
| ec2.DeleteVpc | 1 | 1 | 1 | 1 |
| ec2.DescribeInternetGateways | 2 | 2 | 2 | 2 |
| ec2.DescribeNetworkAcls | 1 | 1 | 1 | 1 |
| ec2.DescribeNetworkInterfaces | 11 | 11 | 11 | 11 |
| ec2.DescribeRouteTables | 24 | 24 | 24 | 24 |
| ec2.DescribeSecurityGroupRules | 10 | 10 | 10 | 10 |
| ec2.DescribeSecurityGroups | 11 | 11 | 11 | 11 |
| ec2.DescribeSubnets | 6 | 6 | 6 | 6 |
| ec2.DescribeVpcAttribute | 3 | 3 | 3 | 3 |
| ec2.DescribeVpcs | 2 | 2 | 2 | 2 |
| ec2.DetachInternetGateway | 1 | 1 | 1 | 1 |
| ec2.DisassociateRouteTable | 6 | 6 | 6 | 6 |
| ec2.RevokeSecurityGroupEgress | 5 | 5 | 5 | 5 |
| ec2.RevokeSecurityGroupIngress | 5 | 5 | 5 | 5 |
| iam.DeletePolicy | 5 | 5 | 5 | 5 |
| iam.DeleteRole | 5 | 5 | 5 | 5 |
| iam.DetachRolePolicy | 5 | 5 | 5 | 5 |
| iam.GetPolicy | 5 | 5 | 5 | 5 |
| iam.GetPolicyVersion | 5 | 5 | 5 | 5 |
| iam.GetRole | 5 | 5 | 5 | 5 |
| iam.ListAttachedRolePolicies | 15 | 15 | 15 | 15 |
| iam.ListInstanceProfilesForRole | 5 | 5 | 5 | 5 |
| iam.ListPolicyVersions | 5 | 5 | 5 | 5 |
| iam.ListRolePolicies | 5 | 5 | 5 | 5 |
| logs.DeleteLogGroup | 5 | 5 | 5 | 5 |
| logs.DescribeLogGroups | 5 | 5 | 5 | 5 |
| logs.ListTagsForResource | 5 | 5 | 5 | 5 |
| s3-control.ListTagsForResource | 1 | 1 | 1 | 1 |
| s3.DeleteBucket | 1 | 1 | 1 | 1 |
| s3.DeletePublicAccessBlock | 1 | 1 | 1 | 1 |
| s3.GetBucketAccelerateConfiguration | 1 | 1 | 1 | 1 |
| s3.GetBucketAcl | 1 | 1 | 1 | 1 |
| s3.GetBucketCors | 1 | 1 | 1 | 1 |
| s3.GetBucketEncryption | 1 | 1 | 1 | 1 |
| s3.GetBucketLifecycleConfiguration | 1 | 1 | 1 | 1 |
| s3.GetBucketLogging | 1 | 1 | 1 | 1 |
| s3.GetBucketPolicy | 1 | 1 | 1 | 1 |
| s3.GetBucketReplication | 1 | 1 | 1 | 1 |
| s3.GetBucketRequestPayment | 1 | 1 | 1 | 1 |
| s3.GetBucketVersioning | 1 | 1 | 1 | 1 |
| s3.GetBucketWebsite | 1 | 1 | 1 | 1 |
| s3.GetObjectLockConfiguration | 1 | 1 | 1 | 1 |
| s3.GetPublicAccessBlock | 2 | 2 | 2 | 2 |
| s3.HeadBucket | 3 | 3 | 3 | 3 |
| ssm.DeleteParameter | 6 | 6 | 6 | 6 |
| ssm.DescribeParameters | 6 | 6 | 6 | 6 |
| ssm.GetParameter | 6 | 6 | 6 | 6 |
| ssm.ListTagsForResource | 6 | 6 | 6 | 6 |
| sts.GetCallerIdentity | 1 | 1 | 3 | 3 |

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
