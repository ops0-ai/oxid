# Real-AWS benchmark: small (60 resources, eu-central-1), 2026-12-14

- Machine: Mac15,9, 16 CPUs, Darwin 25.5.0
- oxid: oxid 0.5.0 (76b7820, sha256 56aa489a28ee4ada…); terraform: Terraform v1.17.3; tofu: OpenTofu v1.13.11
- Providers (one binary for every engine, from the mirror): aws/6.32.1 ; aws sha256 ac99ec7c2fe6138e…
- Lock-file hashes: h1:j691GxEePvwjhYV08mwgTLD/CiCG4YHdZOXL+gV6qt0= 
- Rounds: 4; modes: oxid oxidcold terraform tofu; seed 742187438; cool-downs: 30s steps, 120s engines, 300s rounds
- Destroy variant: default (oxid destroy refreshes: yes)
- Parallelism 5 for every engine; every timed step logs with TF_LOG_PROVIDER=trace; change step: TF_VAR_rev=2 (6 changed, 0 added, 0 destroyed)
- AWS account: ****8857 (masked), region eu-central-1; before the run: 1 VPCs (quota 5), 1 internet gateways (quota 5)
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
- **Void runs:** a step with more than 5 SDK retries is void and left out of the medians.
  Steps with fewer retries (EC2 throttled CreateSubnet for every engine, even at
  parallelism 5) are kept; the retries table lists them per engine, and a second table gives
  medians without any retried step (listed below, with the retried operations; the wall-time table
  counts them per mode, because dropping them can favour the engine whose burst caused the
  throttling). Invalid runs (a no-op plan that was not
  "No changes", wrong change counts, a failed command) are also left out.
