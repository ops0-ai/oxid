# QA: oxid 0.7.1 against a public module corpus (2026-12-18)

Oxid 0.7.1 (`target/release/oxid`) against OpenTofu 1.11.5, plan only, offline, on 74 example
configurations from 42 widely used registry modules (every version pinned to the registry's
latest on 2026-12-18). Nothing was created and no real credential was used.

## Summary

| class | cases | meaning |
| --- | --- | --- |
| MATCH | 20 | init (modules.json), validate, human plan and normalised plan JSON identical |
| DIFF | 14 | both plan; output differs. 4 are **P0** (oxid plans something different, or installs a different module, without an error); 10 are display / JSON only |
| OXID-REFUSED | 27 | oxid errors where tofu gets further. 16 of these tofu plans fully; in 11 tofu itself then stops on an API the offline stub does not answer (marked "tofu then env-fails"), so oxid is blocked first either way |
| BOTH-FAIL | 13 | both stop at the same place: an un-stubbed cloud API (Route 53, Google, Azure AAD) or a bug in the example itself |
| OXID-CRASH / PANIC | 0 | no panic, stack overflow or crash in any oxid log |

P0 first, then the refusals ranked by how many of the 42 modules they block:

| rank | id | root cause | kind | modules (cases) |
| --- | --- | --- | --- | --- |
| P0 | A | data source in a `for_each` instance deferred to apply when `each.value` holds any unknown, though the data source's own config is known | bug, wrong plan | 3: vpc, ec2-instance, ecs (vpc-complete, ec2-complete, ecs-complete) |
| P0 | B | module `version = "X.0.0"` resolves to the floating registry tag `X` (latest X.y.z code) | bug, wrong module installed | 2: cloudposse s3-bucket, cloudposse ecs-alb-service-task |
| 1 | R1 | `provisioner` blocks refused | feature gap | 8: lambda, s3-bucket, autoscaling, cloudfront, apigateway-v2, eventbridge, step-functions, secrets-manager (12 cases) |
| 2 | R2 | `ephemeral` variables (`*_wo` write-only inputs) and `ephemeral` blocks refused | feature gap | 4 now, 5 next: rds, rds-aurora, atlantis, avm-res-keyvault-vault; secrets-manager after R1 (6 cases) |
| 3 | R3 | `count`/`for_each` reading a planned resource attribute that is known at plan (`time_sleep.this[0].triggers[...]`) refused as unknown | bug/gap (known for eks in design 0002) | 2: eks, iam (irsa example) (3 cases) |
| 4 | R4 | `moved { from = r.x  to = r.x[0] }` with `count` refused: "Moved object still exists" | bug | 2: avm-res-resources-resourcegroup, avm-res-storage-storageaccount (every AVM example using Azure/avm-utl-naming 0.3.0) |
| 5 | R5 | a key repeated in an object constructor is a parse error (HCL keeps the last) | bug (parser) | 2: alb, google network |
| 6 | R6 | `concat()` of `list(object)` with an empty `distinct([])` result | bug (type unification) | 1: google iam (its `modules/helper`, used by 19 of 23 submodules) (2 cases) |
| 7 | R7 | `log(6, 2)` refused: "oxid does not reproduce Go's math.Log" | feature gap | 1: cloudposse ecs-alb-service-task (via cloudposse dynamic-subnets) |
| - | C1 | data source deferred to apply: unset non-computed arguments and absent blocks shown `(known after apply)`; set elements in config order, not sorted | bug, display/JSON | 9: vpc, eks, iam, ec2-instance, ecs, sqs, sns, ecr, cloudposse s3-bucket |
| - | C2 | "Changes to Outputs" padding ignores outputs whose value is null | display | 1: key-pair |
| - | C3 | plan JSON `configuration.provider_config`: implied provider keyed by the deepest module, tofu by the outermost one that declares it | JSON | 2: google network, project-factory |
| - | C4 | plan JSON `variables`: oxid writes the type-converted value, tofu the raw input | JSON | 1: cloudposse ecs-container-definition |
| - | C5 | `validate` does not check provider block arguments against the provider schema (only `plan` does) | validate | 1: cloudposse label |

Two more things showed up outside the plans:
- `oxid init` hung for over 13 minutes on a GitHub CDN connection that stalled while it downloaded
  hashicorp/helm (eks-karpenter), and then finished. Provider downloads use `reqwest::Client::new()`
  (`src/provider/registry.rs:141`), which has no connect or read timeout. Tofu stalled the same way
  several times in this run, so the network caused the stall, but oxid has nothing to recover with.
- Most oxid plans warn `terraform.provider_meta ... is ignored: oxid does not send it to providers`.
  This limitation is already known; it changed no plan.

## P0: wrong plan without an error

### A. Data source deferred because `each.value` holds an unknown

OpenTofu reads a data source at plan unless its own evaluated configuration holds an unknown, or it
`depends_on` something with pending changes. Oxid also defers every data-source instance whose
`for_each` element (`each.value`, at the resource or the module call) contains an unknown, even
where the data source never reads that part. Everything downstream then turns `(known after apply)`.

```hcl
resource "null_resource" "a" {}
locals { m = { x = { name = "known", other = null_resource.a.id } } }
data "null_data_source" "d" {
  for_each = local.m
  inputs   = { k = each.value.name }   # reads only the known part
}
output "o" { value = data.null_data_source.d["x"].outputs["k"] }
```

- tofu: reads the data source at plan, `+ o = "known"`
- oxid: `data.null_data_source.d["x"]: Will be read during apply (depends on a resource with changes pending)`, `+ o = (known after apply)`

A module `for_each` does the same (`module "m" { for_each = { x = { id = null_resource.a.id } } }`
with a data source in the child that uses none of its inputs). A plain module input set to an
unknown value does not trigger it: that case matches.

In the corpus:
- vpc-complete: the `aws_vpc_endpoint.service_name` of 6 endpoints is unknown. The `endpoints` map
  carries an unknown `policy`.
- ec2-complete: in `module.ec2_multiple`, `ami` is unknown on 3 instances. The module's `for_each`
  values carry `subnet_id` from `module.vpc`.
- ecs-complete: `container_definitions`, `assume_role_policy` and `awslogs-region` in
  `module.ecs.module.service[*]` are unknown (443 differing plan lines).

### B. Exact module version resolved to a floating registry tag

cloudposse pushes moving major tags (`v1`, `v2`) to GitHub, and registry.opentofu.org lists them as
versions `1` and `2`. With `version = "1.0.0"`, OpenTofu installs `1.0.0`. Oxid installs `1`, which
is tag `v1`, the same commit as `v1.3.0`. That module's nested calls then differ as well.

```hcl
module "vpc" {
  source  = "cloudposse/vpc/aws"
  version = "2.0.0"
  ipv4_primary_cidr_block = "10.0.0.0/16"
}
```

- tofu `.terraform/modules/modules.json`: `{"Key":"vpc","Version":"2.0.0"}`
- oxid: `Downloading registry.opentofu.org/cloudposse/vpc/aws 2 for vpc...`, `{"Key":"vpc","Version":"2"}`, plus two submodules (`vpc.eigw_label`, `vpc.igw_label`) that 2.0.0 does not have

In the corpus:
- cp-s3-complete: `cloudposse/iam-system-user/aws` `1.0.0` was installed as `1`, so it pulled
  `ssm-parameter-store` 0.13.0 where tofu pulls 0.10.0. The plan still differed only cosmetically,
  but the installed code is not the code that was pinned.
- cp-ecs-alb-svc: `cloudposse/vpc/aws` `2.0.0` was installed as `2`.

`git ls-remote --tags https://github.com/cloudposse/terraform-aws-iam-system-user` shows that
`v1` and `v1.3.0` are the same commit (`debf81e`), while `1.0.0` is `7069480`.

## Refusals (ranked by modules blocked)

### R1. `provisioner` blocks (8 modules, 12 cases)

```hcl
resource "null_resource" "a" {
  provisioner "local-exec" { command = "echo hi" }
}
```

oxid: `Error: ./main.tf: in resource "null_resource" "a" block / Caused by: provisioner blocks are
not supported yet` (at init, so no later step runs). Tofu plans 1 to add.

terraform-aws-modules/lambda's own `package.tf` has `null_resource.archive` with a local-exec. That
blocks every lambda example, and every example that calls the lambda module: s3-bucket
notification, cloudfront, apigateway-v2, eventbridge, step-functions and secrets-manager. Several
examples also have their own `null_resource.download_package`. The autoscaling example puts a
local-exec on `aws_iam_service_linked_role`. Of the requested modules this is the largest blocker.

### R2. Ephemeral values (4 modules now, 5 behind R1)

```hcl
variable "password" {
  type      = string
  default   = null
  ephemeral = true
}
output "o" { value = 1 }
```

oxid: `Error: ./main.tf: in variable "password" block / Caused by: variable "password": `ephemeral`
is not supported by oxid`. Tofu plans.

The rds (`password_wo`), rds-aurora (`master_password_wo`) and avm-res-keyvault-vault
(`secrets_value_wo`) modules declare write-only inputs this way. terraform-aws-modules/secrets-manager
2.2.0 has an `ephemeral` block, and calling it from atlantis fails with
`.terraform/modules/secrets_manager/main.tf: unknown top-level block type `ephemeral``.

### R3. `count` reading a planned attribute that is known at plan (2 modules, 3 cases)

```hcl
resource "null_resource" "a" {
  triggers = { version = "1.33" }
}
resource "null_resource" "b" {
  count = null_resource.a.triggers["version"] == null ? 1 : 0
}
```

oxid: `Error: null_resource.b: `count` depends on values that are not known until apply`. Tofu
plans: the planned `triggers` value is known.

In eks, `module.eks_managed_node_group[*]` gets
`kubernetes_version = time_sleep.this[0].triggers["kubernetes_version"]` (`node_groups.tf:288`), and
`data.aws_eks_cluster_versions.this` has `count = var.create && var.kubernetes_version == null ? 1 : 0`.
That refuses eks-managed-node-group, karpenter, and iam's iam-role-for-service-accounts example,
which builds an EKS cluster. Design 0002 already lists eks plan as a known gap.

### R4. `moved` from `x` to `x[0]` (2 modules; every AVM example using avm-utl-naming)

```hcl
moved {
  from = null_resource.a
  to   = null_resource.a[0]
}
resource "null_resource" "a" {
  count = 1          # also with count = 0
}
```

oxid: `Error: Moved object still exists: This statement declares a move from null_resource.a, but
that resource is still declared. Change your configuration so that this resource will be declared as
null_resource.a[0] instead.` Tofu plans `null_resource.a[0]` (or "No changes" with `count = 0`).

This is the standard way to add `count` to an existing resource. Azure/avm-utl-naming 0.3.0
(`main.tf:1-9`) does it, and the default examples of avm-res-resources-resourcegroup and
avm-res-storage-storageaccount call it. Tofu planned both offline. Oxid refuses both.

### R5. Repeated key in an object constructor (2 modules)

```hcl
output "o" {
  value = { port = 80, name = "x", port = 81 }
}
```

oxid: `Error: Failed to parse HCL in: ./main.tf ... = invalid object item; expected unique object
key; found redefined object key`. Tofu: `+ o = { name = "x", port = 81 }`.

alb `examples/complete-alb/main.tf:478` sets `port` twice in `target_groups.ex-instance`. google
network `examples/global-network-firewall-policy/main.tf:266` sets `dest_ip_ranges` twice. The
parse error stops oxid at init.

### R6. `concat()` with an empty `distinct()` result (1 module, 2 cases)

```hcl
output "o" { value = concat(distinct([{ k = "n" }]), distinct([])) }
```

oxid: `Error: in output "o" / Caused by: 0: in call to concat() 1: a list of dynamic cannot hold a
object`. Tofu: `+ o = [{ k = "n" }]`.

terraform-google-iam `modules/helper/main.tf:53` computes
`all_bindings = concat(local.bindings_by_role, local.bindings_by_conditions)`, and
`bindings_by_conditions` is empty when `conditional_bindings = []` (the default). 19 of the 23
iam submodules call the helper, and the project and storage_bucket examples are refused here. The
other helper-based examples were not run. member_iam matches: it does not call the helper.

### R7. `log()` with an inexact result (1 module)

```hcl
output "o" { value = ceil(log(6, 2)) }
```

oxid: `Error: in output "o" / Caused by: 0: in call to ceil() 1: in call to log() 2: log(6, 2): oxid
does not reproduce Go's math.Log`. Tofu: `+ o = 3`.

cloudposse/dynamic-subnets computes `required_ipv4_subnet_bits` this way, and the
ecs-alb-service-task example calls it.

## Display and JSON differences (no refusal)

### C1. Planned value of a data source deferred to apply (9 modules)

```hcl
resource "null_resource" "a" {}
data "aws_iam_policy_document" "p" {
  statement {
    actions   = ["s3:PutObject", "s3:GetObject"]
    resources = [null_resource.a.id]
  }
}
```

(The AWS provider runs with fake keys and the `skip_*` settings.)

| | OpenTofu | oxid |
| --- | --- | --- |
| attributes shown | only `id`, `json`, `minified_json` | also `override_json`, `override_policy_documents`, `policy_id`, `source_json`, `source_policy_documents`, `version`, all `(known after apply)` |
| `actions` order | sorted: `s3:GetObject`, `s3:PutObject` | config order: `s3:PutObject`, `s3:GetObject` |

Elsewhere in the corpus:
- `data.aws_subnet`, `data.aws_vpc_endpoint_service` and `data.aws_ssm_parameter` gain
  `filter (known after apply)` and `timeouts (known after apply)`.
- `tls_certificate` gains `content` and `verify_chain`.
- A `statement` built by a `dynamic` block over an unknown collection shows as
  `statement (known after apply)`.

Tofu builds this value from the configuration: an argument the configuration leaves unset is null
unless the schema marks it computed, and set elements are sorted. A later expression that reads
`data.x.version` gets null in tofu and unknown in oxid.

### C2. Output padding

```hcl
output "a" { value = 1 }
output "a_much_longer_output_name" { value = null }
```

| | line |
| --- | --- |
| tofu | `  + a                         = 1` (padded to the null output's name) |
| oxid | `  + a = 1` |

key-pair complete has 15 lines like this.

### C3. `configuration.provider_config` key for implied providers in nested modules

In gnet-secondary, tofu writes `module.vpc-secondary-ranges:google-beta` (constraint
`>= 4.64.0, < 9.0.0`), and oxid writes `module.vpc-secondary-ranges.module.vpc:google-beta`
(`>= 6.19.0, < 9.0.0`). Each resource's `provider_config_key` follows its tool's key.
project-factory simple_project differs the same way for `google` and `null`, in 144 JSON lines.

### C4. Plan JSON `variables` holds converted values

In cp-ecs-containerdef, `container_environment` has type `list(object({ value = string }))` and the
tfvars give `value = true` and `value = 42`. Tofu's plan JSON keeps `true` and `42`, oxid writes
`"true"` and `"42"`. Oxid also adds the optional attribute `restartAttemptPeriod: null` to
`restart_policy`.

### C5. `validate` and provider arguments

```hcl
provider "aws" {
  region                 = "eu-west-1"
  skip_get_ec2_platforms = true
}
data "aws_partition" "p" {}
```

| | `validate` |
| --- | --- |
| tofu | `Error: Unsupported argument ... "skip_get_ec2_platforms" is not expected here` |
| oxid | `✓ Configuration is valid.` (exit 0) |

Oxid rejects the argument only at plan (`unsupported provider argument or block
`skip_get_ec2_platforms``). This affects cloudposse label's autoscalinggroup example.

## Method

- Each module repo was shallow-cloned at its registry tag, and each example dir was run in place, so
  `source = "../../"` resolves. Two copies were used: one for tofu, one for oxid.
  - Per copy: `init`, `validate`, `plan -out=p`, then `show -json p` (oxid: `show --json p`).
  - Before `oxid init`, tofu's `.terraform.lock.hcl` was copied into the oxid copy, so both tools
    use the same provider versions.
- Normalisation and comparisons are the ones in `tests/e2e/modules_compat.sh`: its `actions()` and
  `normalize()` code was extracted verbatim.
- Offline, as in `modules_compat.sh`:
  - Credentials: fake AWS keys, a fake Google token, fake ARM client secret.
  - `AWS_ENDPOINT_URL` points every AWS service at a local stub.
  - After init, `HTTPS_PROXY=127.0.0.1:9` is set, so any other request fails.
- The stub was extended beyond the e2e script's STS and SSM answers, so it now also returns:
  - EC2 `DescribeAvailabilityZones`, `DescribeImages`, `DescribeVpcEndpointServices` and
    `DescribeRegions`
  - SSM: a JSON value for `.../recommended`
  - ECR/ECR Public `GetAuthorizationToken`
  - S3 `ListBuckets`
- Inputs:
  - Required variables with no default got placeholders by name and type
    (`zz_oxidqa.auto.tfvars.json`).
  - cloudposse `fixtures.*.tfvars` files were auto-loaded.
  - `AWS_REGION=eu-west-1` was set on the second pass.
- Cases whose tofu init failed for network reasons (GitHub CDN stalls) were rerun. A local
  filesystem mirror was used for tofu's providers.
- Azure: azurerm configured offline for the resource-group and storage-account examples (tofu
  planned both). For vnet and key vault it needs an AAD token, so those are BOTH-FAIL (or refused
  first by oxid).
- All runs used `nice -n 15`, one case at a time.

Column legend:
- init: `modules.json` comparison, then the tofu and oxid exit codes. A `DIFF` there is usually
  only that oxid stopped at init. The real diffs are cp-s3-complete and cp-ecs-alb-svc (cause B).
- validate and plan: tofu and oxid exit codes.
- plan text and plan JSON: `match`, or `DIFF(n)` with n the number of differing lines.

## Corpus

| # | case | module @ version / example | init (modules.json / exit t,o) | validate t/o | plan t/o | plan text | plan JSON | class | cause | note |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | vpc-simple | terraform-aws-modules/vpc/aws 6.9.0, `examples/simple` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 2 | vpc-complete | terraform-aws-modules/vpc/aws 6.9.0, `examples/complete` | match/00 | 0/0 | 0/0 | DIFF(228) | DIFF(1379) | DIFF (P0 wrong plan) | A, C1 | 6 `module.vpc_endpoints.data.aws_vpc_endpoint_service.this[*]` read during apply in oxid, at plan in tofu; so every `aws_vpc_endpoint.service_name` is `(known after apply)` in oxid instead of `com.amazonaws.eu-west-1.*` |
| 3 | vpc-ipv6-dualstack | terraform-aws-modules/vpc/aws 6.9.0, `examples/ipv6-dualstack` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 4 | vpc-network-acls | terraform-aws-modules/vpc/aws 6.9.0, `examples/network-acls` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 5 | eks-managed-ng | terraform-aws-modules/eks/aws 21.30.2, `examples/eks-managed-node-group` | match/00 | 0/0 | 0/1 | - | - | OXID-REFUSED | R3 | `module.eks_al2023.module.eks_managed_node_group["example"].data.aws_eks_cluster_versions.this: count depends on values that are not known until apply`; tofu plans 106 to add |
| 6 | eks-auto-mode | terraform-aws-modules/eks/aws 21.30.2, `examples/eks-auto-mode` | match/00 | 0/0 | 0/0 | DIFF(56) | DIFF(610) | DIFF (display/JSON) | C1 | deferred `tls_certificate` shows `content`/`verify_chain`; deferred policy documents show unset optional args as unknown and set elements in config order |
| 7 | eks-karpenter | terraform-aws-modules/eks/aws 21.30.2, `examples/karpenter` | match/00 | 0/0 | 1/1 | - | - | OXID-REFUSED (tofu then env-fails) | R3 | oxid: same `count` refusal as eks-managed-ng; tofu: helm OCI login to public.ecr.aws (network) |
| 8 | rds-complete-postgres | terraform-aws-modules/rds/aws 7.2.2, `examples/complete-postgres` | DIFF(141)/01 | 0/1 | 0/1 | - | - | OXID-REFUSED | R2 | `variable "password_wo": ephemeral is not supported by oxid` (init) |
| 9 | rds-complete-mysql | terraform-aws-modules/rds/aws 7.2.2, `examples/complete-mysql` | DIFF(129)/01 | 0/1 | 0/1 | - | - | OXID-REFUSED | R2 | same as rds-complete-postgres |
| 10 | aurora-postgresql | terraform-aws-modules/rds-aurora/aws 10.4.2, `examples/postgresql` | DIFF(27)/01 | 0/1 | 0/1 | - | - | OXID-REFUSED | R2 | `variable "master_password_wo": ephemeral is not supported` |
| 11 | aurora-serverless | terraform-aws-modules/rds-aurora/aws 10.4.2, `examples/serverless` | DIFF(27)/01 | 0/1 | 1/1 | - | - | OXID-REFUSED (tofu then env-fails) | R2 | oxid as aurora-postgresql; tofu: RDS DescribeDBEngineVersions not stubbed |
| 12 | lambda-simple | terraform-aws-modules/lambda/aws 8.13.4, `examples/simple` | DIFF(15)/01 | 0/1 | 0/1 | - | - | OXID-REFUSED | R1 | `../../package.tf: in resource "null_resource" "archive": provisioner blocks are not supported yet` |
| 13 | lambda-function-url | terraform-aws-modules/lambda/aws 8.13.4, `examples/function-url` | DIFF(21)/01 | 0/1 | 0/1 | - | - | OXID-REFUSED | R1 | same |
| 14 | lambda-alias | terraform-aws-modules/lambda/aws 8.13.4, `examples/alias` | DIFF(39)/01 | 0/1 | 1/1 | - | - | OXID-REFUSED (tofu then env-fails) | R1 | tofu: Organizations API not stubbed |
| 15 | alb-complete-alb | terraform-aws-modules/alb/aws 10.5.1, `examples/complete-alb` | DIFF(63)/01 | 0/1 | 1/1 | - | - | OXID-REFUSED (tofu then env-fails) | R5 | HCL parse error main.tf:478 `port` defined twice in one object; tofu: Route 53 ListHostedZones not stubbed |
| 16 | alb-complete-nlb | terraform-aws-modules/alb/aws 10.5.1, `examples/complete-nlb` | match/00 | 0/0 | 1/1 | - | - | BOTH-FAIL |  | Route 53 ListHostedZones (`data.aws_route53_zone`) needs the API; same error in both |
| 17 | s3-complete | terraform-aws-modules/s3-bucket/aws 5.18.0, `examples/complete` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 18 | s3-object | terraform-aws-modules/s3-bucket/aws 5.18.0, `examples/object` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 19 | s3-notification | terraform-aws-modules/s3-bucket/aws 5.18.0, `examples/notification` | DIFF(75)/01 | 0/1 | 0/1 | - | - | OXID-REFUSED | R1 | `null_resource.download_package` local-exec (and lambda module) |
| 20 | iam-role | terraform-aws-modules/iam/aws 6.12.0, `examples/iam-role` | match/00 | 0/0 | 0/0 | DIFF(6) | DIFF(101) | DIFF (display/JSON) | C1 | deferred policy document: unset args unknown, set order |
| 21 | iam-user | terraform-aws-modules/iam/aws 6.12.0, `examples/iam-user` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 22 | iam-policy | terraform-aws-modules/iam/aws 6.12.0, `examples/iam-policy` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 23 | iam-irsa | terraform-aws-modules/iam/aws 6.12.0, `examples/iam-role-for-service-accounts` | match/00 | 0/0 | 0/1 | - | - | OXID-REFUSED | R3 | example builds an EKS cluster: same `count` refusal |
| 24 | iam-group | terraform-aws-modules/iam/aws 6.12.0, `examples/iam-group` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 25 | sg-complete | terraform-aws-modules/security-group/aws 6.0.0, `examples/complete` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 26 | ec2-complete | terraform-aws-modules/ec2-instance/aws 6.4.1, `examples/complete` | match/00 | 0/0 | 0/0 | DIFF(99) | DIFF(525) | DIFF (P0 wrong plan) | A, C1 | in `module.ec2_multiple[*]` (module `for_each`) `data.aws_ssm_parameter.this` and `data.aws_partition.current` are read during apply; `ami` becomes `(known after apply)` on 3 instances (tofu: the SSM value) |
| 27 | asg-complete | terraform-aws-modules/autoscaling/aws 9.3.2, `examples/complete` | DIFF(105)/01 | 0/1 | 0/1 | - | - | OXID-REFUSED | R1 | `aws_iam_service_linked_role.autoscaling` has a local-exec provisioner |
| 28 | ecs-complete | terraform-aws-modules/ecs/aws 7.9.0, `examples/complete` | match/00 | 0/0 | 0/0 | DIFF(443) | DIFF(1261) | DIFF (P0 wrong plan) | A, C1 | data sources inside `module.ecs.module.service[*]` (module `for_each`) read during apply: `container_definitions`, `assume_role_policy` and `awslogs-region` become `(known after apply)` (443 plan lines) |
| 29 | ecs-fargate | terraform-aws-modules/ecs/aws 7.9.0, `examples/fargate` | match/00 | 0/0 | 0/0 | DIFF(4) | DIFF(30) | DIFF (display) | C1 | deferred `data.aws_subnet`: `filter`/`timeouts` blocks shown `(known after apply)` |
| 30 | cloudfront-complete | terraform-aws-modules/cloudfront/aws 6.8.0, `examples/complete` | DIFF(75)/01 | 0/1 | 1/1 | - | - | OXID-REFUSED (tofu then env-fails) | R1 | tofu: Route 53 API |
| 31 | dynamodb-basic | terraform-aws-modules/dynamodb-table/aws 5.5.3, `examples/basic` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 32 | dynamodb-autoscaling | terraform-aws-modules/dynamodb-table/aws 5.5.3, `examples/autoscaling` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 33 | sqs-complete | terraform-aws-modules/sqs/aws 5.2.2, `examples/complete` | match/00 | 0/0 | 0/0 | DIFF(8) | DIFF(36) | DIFF (display/JSON) | C1 |  |
| 34 | sns-complete | terraform-aws-modules/sns/aws 7.2.0, `examples/complete` | match/00 | 0/0 | 0/0 | DIFF(42) | DIFF(396) | DIFF (display/JSON) | C1 | set order of `actions` in deferred policy documents |
| 35 | kms-complete | terraform-aws-modules/kms/aws 4.2.2, `examples/complete` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 36 | acm-dns | terraform-aws-modules/acm/aws 6.3.1, `examples/complete-dns-validation` | match/00 | 0/0 | 1/1 | - | - | BOTH-FAIL |  | Route 53 API |
| 37 | route53-complete | terraform-aws-modules/route53/aws 6.5.1, `examples/complete` | match/00 | 0/0 | 1/1 | - | - | BOTH-FAIL |  | both: `for_each` on `aws_route53_resolver_rule` unknown at plan (the example needs targeted apply); same error |
| 38 | apigwv2-http | terraform-aws-modules/apigateway-v2/aws 6.1.1, `examples/complete-http` | DIFF(57)/01 | 0/1 | 1/1 | - | - | OXID-REFUSED (tofu then env-fails) | R1 | tofu: lambda git module/route53 |
| 39 | eventbridge-complete | terraform-aws-modules/eventbridge/aws 4.4.1, `examples/complete` | DIFF(75)/01 | 0/1 | 1/1 | - | - | OXID-REFUSED (tofu then env-fails) | R1 | tofu: EC2 DescribeVpcs not stubbed |
| 40 | eventbridge-schedules | terraform-aws-modules/eventbridge/aws 4.4.1, `examples/with-schedules` | DIFF(21)/01 | 0/1 | 0/1 | - | - | OXID-REFUSED | R1 |  |
| 41 | sfn-complete | terraform-aws-modules/step-functions/aws 5.1.1, `examples/complete` | DIFF(39)/01 | 0/1 | 1/1 | - | - | OXID-REFUSED (tofu then env-fails) | R1 | tofu: SFN ValidateStateMachineDefinition API |
| 42 | atlantis-github | terraform-aws-modules/atlantis/aws 5.1.2, `examples/github-complete` | DIFF(69)/01 | 0/1 | 1/1 | - | - | OXID-REFUSED (tofu then env-fails) | R2 | `.terraform/modules/secrets_manager/main.tf: unknown top-level block type ephemeral`; tofu: GitHub API |
| 43 | ecr-complete | terraform-aws-modules/ecr/aws 3.2.1, `examples/complete` | match/00 | 0/0 | 0/0 | DIFF(14) | DIFF(190) | DIFF (display/JSON) | C1 |  |
| 44 | cloudwatch-cis | terraform-aws-modules/cloudwatch/aws 6.0.0, `examples/cis-alarms` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 45 | cloudwatch-logmetric | terraform-aws-modules/cloudwatch/aws 6.0.0, `examples/complete-log-metric-filter-and-alarm` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 46 | secrets-complete | terraform-aws-modules/secrets-manager/aws 2.2.0, `examples/complete` | DIFF(39)/01 | 0/1 | 0/1 | - | - | OXID-REFUSED | R1 (then R2) | lambda provisioner first; the module's own `ephemeral` block is next |
| 47 | keypair-complete | terraform-aws-modules/key-pair/aws 3.0.1, `examples/complete` | match/00 | 0/0 | 0/0 | DIFF(30) | match | DIFF (display) | C2 | Changes to Outputs padded to 38 (null outputs) in tofu, 29 in oxid |
| 48 | cp-label-complete | cloudposse/label/null 0.25.0, `examples/complete` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 49 | cp-label-asg | cloudposse/label/null 0.25.0, `examples/autoscalinggroup` | match/00 | 1/0 | 1/1 | - | - | BOTH-FAIL + validate DIFF | C5 | plan: both reject `skip_get_ec2_platforms` (removed provider arg); validate: tofu exit 1, oxid 0 |
| 50 | cp-s3-complete | cloudposse/s3-bucket/aws 4.15.0, `examples/complete` | DIFF(12)/00 | 0/0 | 0/0 | DIFF(39) | DIFF(678) | DIFF (P0 wrong module) | B, C1 | nested `cloudposse/iam-system-user/aws` `version = "1.0.0"` installed as `1` (git tag v1 = v1.3.0), which pulls `ssm-parameter-store` 0.13.0 instead of 0.10.0 |
| 51 | cp-ecs-containerdef | cloudposse/ecs-container-definition/aws 0.61.2, `examples/complete` | match/00 | 0/0 | 0/0 | match | DIFF(9) | DIFF (JSON only) | C4 | plan JSON `variables.container_environment`: tofu keeps `true`/`42`, oxid `"true"`/`"42"`; `restart_policy` gains `restartAttemptPeriod: null` |
| 52 | cp-ecs-containerdef-multi | cloudposse/ecs-container-definition/aws 0.61.2, `examples/multiple_definitions` | match/00 | 0/0 | 0/0 | match | match | MATCH |  | (needed AWS_REGION) |
| 53 | cp-ecs-alb-svc | cloudposse/ecs-alb-service-task/aws 1.0.0, `examples/complete` | DIFF(14)/00 | 0/0 | 0/1 | - | - | OXID-REFUSED | R7, B | `log(6, 2): oxid does not reproduce Go's math.Log` (dynamic-subnets); also `cloudposse/vpc/aws` `2.0.0` installed as `2` |
| 54 | cp-ecs-cluster | cloudposse/ecs-cluster/aws 2.0.1, `examples/complete` | match/00 | 0/0 | 1/1 | - | - | BOTH-FAIL |  | same `Null condition` on `var.enabled` (example expects fixtures it does not ship) |
| 55 | gnet-basic-custom | terraform-google-modules/network/google 18.4.0, `examples/basic_custom_mode` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 56 | gnet-secondary | terraform-google-modules/network/google 18.4.0, `examples/secondary_ranges` | match/00 | 0/0 | 0/0 | match | DIFF(8) | DIFF (JSON only) | C3 | `configuration.provider_config` key `module.vpc-secondary-ranges:google-beta` vs oxid `module.vpc-secondary-ranges.module.vpc:google-beta` |
| 57 | gnet-routes | terraform-google-modules/network/google 18.4.0, `examples/routes` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 58 | gnet-fw-policy | terraform-google-modules/network/google 18.4.0, `examples/global-network-firewall-policy` | DIFF(27)/01 | 0/1 | 1/1 | - | - | OXID-REFUSED (tofu then env-fails) | R5 | HCL parse error main.tf:266 `dest_ip_ranges` twice; tofu: cloudresourcemanager API |
| 59 | gke-simple-regional | terraform-google-modules/kubernetes-engine/google 47.2.0, `examples/simple_regional` | match/00 | 0/0 | 1/1 | - | - | BOTH-FAIL |  | Google compute/container APIs (zones, server config) |
| 60 | gke-autopilot-public | terraform-google-modules/kubernetes-engine/google 47.2.0, `examples/simple_autopilot_public` | match/00 | 0/0 | 1/1 | - | - | BOTH-FAIL |  | Google APIs |
| 61 | gke-node-pool | terraform-google-modules/kubernetes-engine/google 47.2.0, `examples/node_pool` | match/00 | 0/0 | 1/1 | - | - | BOTH-FAIL |  | Google APIs (oxid); placeholder `zones = []` (tofu) |
| 62 | gcs-simple | terraform-google-modules/cloud-storage/google 12.4.1, `examples/simple_bucket` | match/00 | 0/0 | 1/1 | - | - | BOTH-FAIL |  | GCS project service account API |
| 63 | gcs-multiple | terraform-google-modules/cloud-storage/google 12.4.1, `examples/multiple_buckets` | match/01 | 1/1 | 1/1 | - | - | BOTH-FAIL |  | example pins cloud-storage `~> 11.0`, which lacks `ip_filter`; oxid reports at init, tofu at validate |
| 64 | pf-simple | terraform-google-modules/project-factory/google 18.4.0, `examples/simple_project` | match/00 | 0/0 | 0/0 | match | DIFF(144) | DIFF (JSON only) | C3 | `configuration.provider_config` keys for implied google/null providers in nested modules |
| 65 | pf-project-services | terraform-google-modules/project-factory/google 18.4.0, `examples/project_services` | match/00 | 0/0 | 1/1 | - | - | BOTH-FAIL |  | identical provider validation error (`bigquery-json.googleapis.com`) |
| 66 | sql-postgres-public | terraform-google-modules/sql-db/google 28.4.0, `examples/postgresql-public` | match/00 | 0/0 | 1/1 | - | - | BOTH-FAIL |  | compute zones API (oxid); tofu: example's sensitive output (oxid enforces the same rule, checked separately) |
| 67 | sql-mysql-public | terraform-google-modules/sql-db/google 28.4.0, `examples/mysql-public` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 68 | giam-project | terraform-google-modules/iam/google 8.3.0, `examples/project` | match/00 | 0/0 | 0/1 | - | - | OXID-REFUSED | R6 | `in call to concat(): a list of dynamic cannot hold a object` in `modules/helper` |
| 69 | giam-storage | terraform-google-modules/iam/google 8.3.0, `examples/storage_bucket` | match/00 | 0/0 | 0/1 | - | - | OXID-REFUSED | R6 | same |
| 70 | giam-member | terraform-google-modules/iam/google 8.3.0, `examples/member_iam` | match/00 | 0/0 | 0/0 | match | match | MATCH |  |  |
| 71 | avm-rg-default | Azure/avm-res-resources-resourcegroup/azurerm 0.5.0, `examples/default` | match/00 | 0/0 | 0/1 | - | - | OXID-REFUSED | R4 | `Moved object still exists: ... move from random_string.first_letter ... declared as random_string.first_letter[0]` (Azure/avm-utl-naming 0.3.0); tofu plans |
| 72 | avm-sa-default | Azure/avm-res-storage-storageaccount/azurerm 0.11.2, `examples/default` | match/00 | 0/0 | 0/1 | - | - | OXID-REFUSED | R4 | same |
| 73 | avm-vnet-default | Azure/avm-res-network-virtualnetwork/azurerm 0.23.0, `examples/default` | match/00 | 0/0 | 1/1 | - | - | BOTH-FAIL |  | azurerm needs an AAD token at configure (login.microsoftonline.com) |
| 74 | avm-kv-default | Azure/avm-res-keyvault-vault/azurerm 0.13.2, `examples/default` | DIFF(51)/01 | 0/1 | 1/1 | - | - | OXID-REFUSED (tofu then env-fails) | R2 | `variable "secrets_value_wo": ephemeral`; tofu: AAD token |

## Rerun on main (0.7.2 pre-rc.1)

The same 74 cases, rerun the same evening against `target/release/oxid` built from main at
`b18dfad` (the binary still reports `oxid v0.7.1`). OpenTofu 1.11.5, plan only, offline, fake
credentials, same module versions. Every case was run; none was skipped.

### Regressions

**None.** No case is worse than in the first run: nothing that matched now differs, nothing that
planned is now refused, no display/JSON diff grew (every one has the same or a smaller line count),
and no oxid log has a panic, stack overflow or crash.

One new wrong-plan finding shows up. It is not a regression: its only case (avm-sa-default) was
refused by R4 before, so the first run never reached it. It does belong next to the P0s:

**N1 (P0, wrong plan): data source read at plan though its module `depends_on` a module whose call
references a resource with pending changes.**

```hcl
# ./b/main.tf
variable "id" {}
resource "null_resource" "a" { triggers = { id = var.id } }

# ./child/main.tf
data "null_data_source" "d" { inputs = { k = "known" } }
output "k" { value = data.null_data_source.d.outputs["k"] }

# ./main.tf
resource "null_resource" "root" {}
module "b" {
  source = "./b"
  count  = 0
  id     = null_resource.root.id
}
module "m" {
  source     = "./child"
  depends_on = [module.b]
}
output "o" { value = module.m.k }
```

- tofu: `module.m.data.null_data_source.d will be read during apply`, `+ o = (known after apply)`
- oxid: `module.m.data.null_data_source.d: Read complete after 0s`, `+ o = "known"`

Oxid matches tofu if `module.b` has no `count` (or `id = "x"`), if `depends_on` names a resource, or
if `module.m` has a `for_each`. It differs only when the module named in `depends_on` has no
instances and its call reads a resource with pending changes. OpenTofu still defers the read then.
In the corpus: avm-res-storage-storageaccount
`main.containers.tf` has `depends_on = [module.blob_service]`, and `module.blob_service` has
`count = var.blob_properties != null ? 1 : 0` (0 here) and `storage_account_id = azapi_resource.this.id`.
So `module.this.module.containers["blob_container0"].data.azapi_client_config.telemetry[0]` is
read at plan in oxid and deferred in tofu.

### Old vs new

| class | first run | rerun |
| --- | --- | --- |
| MATCH | 20 | 22 |
| DIFF, P0 (wrong plan / wrong module) | 4 | 1 (N1, new) |
| DIFF, display / JSON only | 10 | 18 |
| OXID-REFUSED | 27 | 18 (12 provisioner, 6 ephemeral: all 0.8 scope) |
| BOTH-FAIL (same un-stubbed API or example bug) | 13 | 15 |
| OXID-CRASH / PANIC | 0 | 0 |

Per case (plan text / plan JSON are differing line counts; only changed cases have a note):

| # | case | first run | rerun | plan text / JSON now | change |
|---|---|---|---|---|---|
| 1 | vpc-simple | MATCH | MATCH | match / match | identical |
| 2 | vpc-complete | DIFF P0 (A, C1) | DIFF display (C1) | 24 / 450 (was 228 / 1379) | A fixed: the 6 `aws_vpc_endpoint_service` reads happen at plan and every `service_name` matches |
| 3 | vpc-ipv6-dualstack | MATCH | MATCH | match / match | identical |
| 4 | vpc-network-acls | MATCH | MATCH | match / match | identical |
| 5 | eks-managed-ng | REFUSED (R3) | DIFF display (C1) | 56 / 610 | R3 fixed: plans 106 to add, as tofu; only C1 set order |
| 6 | eks-auto-mode | DIFF display (C1) | DIFF display (C1) | 56 / 610 | identical |
| 7 | eks-karpenter | REFUSED (R3), tofu env-fails | BOTH-FAIL | - | R3 fixed: both stop at the same helm OCI login to public.ecr.aws |
| 8 | rds-complete-postgres | REFUSED (R2) | REFUSED (R2) | - | identical (ephemeral) |
| 9 | rds-complete-mysql | REFUSED (R2) | REFUSED (R2) | - | identical (ephemeral) |
| 10 | aurora-postgresql | REFUSED (R2) | REFUSED (R2) | - | identical (ephemeral) |
| 11 | aurora-serverless | REFUSED (R2) | REFUSED (R2) | - | identical (ephemeral) |
| 12 | lambda-simple | REFUSED (R1) | REFUSED (R1) | - | identical (provisioner) |
| 13 | lambda-function-url | REFUSED (R1) | REFUSED (R1) | - | identical (provisioner) |
| 14 | lambda-alias | REFUSED (R1) | REFUSED (R1) | - | identical (provisioner) |
| 15 | alb-complete-alb | REFUSED (R5), tofu env-fails | REFUSED (R1), tofu env-fails | - | R5 fixed: the repeated `port` key parses; oxid now stops on the example's `null_resource.download_package` provisioner (tofu: Route 53 not stubbed) |
| 16 | alb-complete-nlb | BOTH-FAIL | BOTH-FAIL | - | identical (Route 53) |
| 17 | s3-complete | MATCH | MATCH | match / match | identical |
| 18 | s3-object | MATCH | MATCH | match / match | identical |
| 19 | s3-notification | REFUSED (R1) | REFUSED (R1) | - | identical (provisioner) |
| 20 | iam-role | DIFF display (C1) | DIFF display (C1) | 6 / 101 | identical |
| 21 | iam-user | MATCH | MATCH | match / match | identical |
| 22 | iam-policy | MATCH | MATCH | match / match | identical |
| 23 | iam-irsa | REFUSED (R3) | DIFF display (C1) | 212 / 2531 | R3 fixed: plans 126 to add, as tofu; the diff is C1 only |
| 24 | iam-group | MATCH | MATCH | match / match | identical |
| 25 | sg-complete | MATCH | MATCH | match / match | identical |
| 26 | ec2-complete | DIFF P0 (A, C1) | DIFF display (C1) | 24 / 168 (was 99 / 525) | A fixed: `ami` on the 3 `ec2_multiple` instances matches; left: `filter`/`timeouts` blocks of deferred `aws_subnet` |
| 27 | asg-complete | REFUSED (R1) | REFUSED (R1) | - | identical (provisioner) |
| 28 | ecs-complete | DIFF P0 (A, C1) | DIFF display (C1) | 20 / 14 (was 443 / 1261) | A fixed |
| 29 | ecs-fargate | DIFF display (C1) | DIFF display (C1) | 4 / 30 | identical |
| 30 | cloudfront-complete | REFUSED (R1), tofu env-fails | same | - | identical (provisioner) |
| 31 | dynamodb-basic | MATCH | MATCH | match / match | identical |
| 32 | dynamodb-autoscaling | MATCH | MATCH | match / match | identical |
| 33 | sqs-complete | DIFF display (C1) | DIFF display (C1) | 8 / 36 | identical |
| 34 | sns-complete | DIFF display (C1) | DIFF display (C1) | 42 / 396 | identical |
| 35 | kms-complete | MATCH | MATCH | match / match | identical |
| 36 | acm-dns | BOTH-FAIL | BOTH-FAIL | - | identical (Route 53) |
| 37 | route53-complete | BOTH-FAIL | BOTH-FAIL | - | identical (`for_each` unknown, as tofu) |
| 38 | apigwv2-http | REFUSED (R1), tofu env-fails | same | - | identical (provisioner) |
| 39 | eventbridge-complete | REFUSED (R1), tofu env-fails | same | - | identical (provisioner) |
| 40 | eventbridge-schedules | REFUSED (R1) | REFUSED (R1) | - | identical (provisioner) |
| 41 | sfn-complete | REFUSED (R1), tofu env-fails | same | - | identical (provisioner) |
| 42 | atlantis-github | REFUSED (R2), tofu env-fails | same | - | identical (`ephemeral` block; tofu: GitHub API) |
| 43 | ecr-complete | DIFF display (C1) | DIFF display (C1) | 14 / 190 | identical |
| 44 | cloudwatch-cis | MATCH | MATCH | match / match | identical |
| 45 | cloudwatch-logmetric | MATCH | MATCH | match / match | identical |
| 46 | secrets-complete | REFUSED (R1, then R2) | same | - | identical (provisioner) |
| 47 | keypair-complete | DIFF display (C2) | DIFF display (C2) | 30 / match | identical |
| 48 | cp-label-complete | MATCH | MATCH | match / match | identical |
| 49 | cp-label-asg | BOTH-FAIL + validate DIFF (C5) | same | - | identical: oxid `validate` still exits 0 |
| 50 | cp-s3-complete | DIFF P0 (B, C1) | DIFF display (C1) | 39 / 672 (was 39 / 678) | B fixed: modules.json matches (`iam-system-user` 1.0.0, `ssm-parameter-store` 0.10.0) |
| 51 | cp-ecs-containerdef | DIFF JSON (C4) | DIFF JSON (C4) | match / 9 | identical |
| 52 | cp-ecs-containerdef-multi | MATCH | MATCH | match / match | identical |
| 53 | cp-ecs-alb-svc | REFUSED (R7, B) | DIFF display/JSON | 2 / 10 | R7 and B fixed: modules.json matches (`vpc` 2.0.0), plans. The 2 plan lines are a `timestamp()` value (taken 2 s apart). JSON is that plus C4 (`"true"`/`"42"` in `variables`) |
| 54 | cp-ecs-cluster | BOTH-FAIL | BOTH-FAIL | - | identical (`Null condition`) |
| 55 | gnet-basic-custom | MATCH | MATCH | match / match | identical |
| 56 | gnet-secondary | DIFF JSON (C3) | DIFF JSON (C3) | match / 8 | identical |
| 57 | gnet-routes | MATCH | MATCH | match / match | identical |
| 58 | gnet-fw-policy | REFUSED (R5), tofu env-fails | BOTH-FAIL | - | R5 fixed: both now stop at the same `data.google_project` call to cloudresourcemanager |
| 59 | gke-simple-regional | BOTH-FAIL | BOTH-FAIL | - | identical (Google APIs) |
| 60 | gke-autopilot-public | BOTH-FAIL | BOTH-FAIL | - | identical |
| 61 | gke-node-pool | BOTH-FAIL | BOTH-FAIL | - | identical |
| 62 | gcs-simple | BOTH-FAIL | BOTH-FAIL | - | identical |
| 63 | gcs-multiple | BOTH-FAIL | BOTH-FAIL | - | identical (`ip_filter`; oxid at init, tofu at validate) |
| 64 | pf-simple | DIFF JSON (C3) | DIFF JSON (C3) | match / 144 | identical |
| 65 | pf-project-services | BOTH-FAIL | BOTH-FAIL | - | identical |
| 66 | sql-postgres-public | BOTH-FAIL | BOTH-FAIL | - | identical |
| 67 | sql-mysql-public | MATCH | MATCH | match / match | identical |
| 68 | giam-project | REFUSED (R6) | MATCH | match / match | R6 fixed |
| 69 | giam-storage | REFUSED (R6) | MATCH | match / match | R6 fixed |
| 70 | giam-member | MATCH | MATCH | match / match | identical |
| 71 | avm-rg-default | REFUSED (R4) | DIFF display (C6) | 16 / 50 | R4 fixed: plans as tofu. Left: `timestamp()` values and C6 |
| 72 | avm-sa-default | REFUSED (R4) | DIFF P0 (N1, C6) | 45 / 333 | R4 fixed. Left: N1 (one `azapi_client_config` read at plan), C6, `timestamp()` |
| 73 | avm-vnet-default | BOTH-FAIL | BOTH-FAIL | - | identical (AAD token) |
| 74 | avm-kv-default | REFUSED (R2), tofu env-fails | same | - | identical (ephemeral) |

"Display only" was checked per case, not assumed. For every DIFF case, the removed and added plan
lines were compared as multisets, ignoring whitespace and `(known after apply)` lines. Nothing was
left over except what the table names: C2 padding, set order, `timestamp()` values, and the C6/N1
lines in the AVM cases. A known value that turns unknown would have been left over. None did.

New display difference:
- **C6**: in azapi resources (avm-rg, avm-sa), the keys of the object-typed `retry` attribute are
  quoted in oxid (`+ "error_message_regex" = [`), unquoted in tofu (`+ error_message_regex = [`).
- Minor: provider `ERROR` log lines that oxid forwards into its plan output keep ANSI color codes
  under `NO_COLOR=1`, in 15 logs (for example eks-karpenter, `[31mERROR[0m Response contains
  error diagnostic`). It is not known whether the first run had this too.

### Old findings: fixed or still present

Each was checked with the minimal repro from the first run (oxid against tofu), then in the corpus.

| id | status | evidence |
| --- | --- | --- |
| P0 A (data source deferred by `each.value` unknown) | **fixed** | resource `for_each` repro and module `for_each` repro: both `+ o = "known"`, as tofu. vpc-complete, ec2-complete and ecs-complete: no known value becomes unknown any more |
| P0 B (exact module version resolved to floating tag) | **fixed** | the `cloudposse/vpc/aws` `2.0.0` repro: modules.json `vpc 2.0.0`, as tofu. cp-s3-complete and cp-ecs-alb-svc modules.json match |
| R3 (`count` on a planned attribute known at plan) | **fixed** | repro plans as tofu. eks-managed-ng and iam-irsa plan 106 and 126 to add, as tofu. eks-karpenter reaches tofu's own helm failure |
| R4 (`moved` x -> x[0]) | **fixed** | repro with `count = 1` plans `null_resource.a[0]`, and with `count = 0` gives "No changes", as tofu. avm-rg and avm-sa plan |
| R5 (repeated object key) | **fixed** | repro gives `{ name = "x", port = 81 }`, as tofu. gnet-fw-policy now fails where tofu fails. alb-complete-alb parses and then hits R1 |
| R6 (`concat` with empty `distinct`) | **fixed** | repro gives `[{ k = "n" }]`. giam-project and giam-storage MATCH |
| R7 (`log()`) | **fixed** | `ceil(log(6, 2))` = 3, as tofu. cp-ecs-alb-svc plans |
| init download timeouts | in code, not exercised | `src/provider/registry.rs:149` and `src/config/module_install.rs:442` set connect and read timeouts. No oxid download stalled in this run, so they never fired. Tofu stalled 4 times on the GitHub CDN |
| C1 (deferred data source: unset args unknown, set order) | still present | same 9 modules, same line counts |
| C2 (output padding with null outputs) | still present | repro and keypair-complete unchanged |
| C3 (implied provider config key) | still present | gnet-secondary 8, pf-simple 144 JSON lines, unchanged |
| C4 (plan JSON `variables` converted) | still present | cp-ecs-containerdef. Now also cp-ecs-alb-svc, which plans for the first time |
| C5 (`validate` skips provider arguments) | still present | repro: tofu validate exit 1, oxid exit 0 `✓ Configuration is valid.` |

Expected refusals (0.8 scope), counted:
- `provisioner`: 12 cases. These are the 11 of the first run plus alb-complete-alb, which used to
  stop at R5 first.
- `ephemeral`: 6 cases, the same 6.

### Not run, or run differently

- Every case ran. Two needed a second attempt for tofu-side network reasons only:
  - pf-simple: tofu could not reach the registry once.
  - atlantis-github: tofu stalled downloading integrations/github from the GitHub CDN.
  On the rerun both give the first run's result.
- Method changes from the first run, none of which touch what oxid sees:
  - The AWS stub was rebuilt from the method notes (the original stub was not kept). It answers
    STS, EC2 `DescribeAvailabilityZones`/`DescribeImages`/`DescribeVpcEndpointServices`/`DescribeRegions`,
    SSM `GetParameter` (JSON for `.../recommended`), ECR/ECR Public `GetAuthorizationToken` and S3
    `ListBuckets`.
  - Placeholders for required variables were regenerated (by name and type), and
    `fixtures.us-east-2.tfvars` was auto-loaded for cloudposse.
  - `AWS_REGION=eu-west-1` was set from the start.
  - Tofu installed providers from a filesystem mirror built from the provider cache. Its h1 hashes
    were checked against a registry download (`aws` 6.75.0: identical). The mirror was given to
    tofu only; oxid got an empty CLI config.
  - Two cases ran at a time, under `nice -n 15`.
- Not checked: whether N1 already existed in 0.7.1. That needs an older build, and the
  installed binaries are 0.6.0 and older (0.6.0 refuses modules).

## Rerun on 0.8.0-rc.2 candidate (2510f97)

The same 74 cases on 2026-12-20, against `target/release/oxid` built (`cargo build --release -j 2`)
from `release/0.8` at `2510f97`. That is v0.8.0-rc.1 plus the `depends_on` data-source deferral fix
(`c2a17b7`, `0d94f69`, `8c7930f`: per-resource barrier nodes). The binary still reports
`oxid v0.8.0-rc.1`. OpenTofu 1.11.5. Plan only (init, validate, `plan -out`, show), offline, fake
credentials, same module versions. Every case ran; none was skipped.

### Regressions

**None.** Against the baseline ("Rerun on main (0.7.2 pre-rc.1)" above), 73 cases are in the same
class with the same plan text and JSON diff line counts. The one change is avm-sa-default, which
improves (N1 fixed). Checked on every case:
- No panic, stack overflow or crash in any oxid log (rc.2 candidate or rc.1).
- No `Circular dependency` error in any oxid log.
- Plan totals: in all 41 cases where both tools plan, the `Plan:` line is the same in both.
- Deferred reads: in all 41 cases, oxid and tofu defer the same number of data sources to apply
  (`will be read during apply`). The only case where rc.1 and the candidate differ is avm-sa-default
  (rc.1: 0, candidate: 1, tofu: 1).
- Display-only diffs: in every DIFF case, the removed and added plan lines were compared as
  multisets. The comparison ignored whitespace, quoted object keys (C6), timestamps and
  `(known after apply)` lines. Nothing was left over in any case, so no known value turned unknown.
- rc.1 against the candidate: the human plans are identical in 71 cases. The other 3 differ only
  in `timestamp()` values (cp-ecs-alb-svc, avm-rg-default) or in the N1 fix (avm-sa-default).

### Old vs new

| class | baseline rerun | rc.2 candidate |
| --- | --- | --- |
| MATCH | 22 | 22 |
| DIFF, P0 (wrong plan / wrong module) | 1 (N1) | 0 |
| DIFF, display / JSON only | 18 | 19 |
| OXID-REFUSED | 18 (12 provisioner, 6 ephemeral) | 18 (same cases) |
| BOTH-FAIL | 15 | 15 |
| OXID-CRASH / PANIC | 0 | 0 |

### Changed case: avm-sa-default (improvement)

Class: DIFF P0 (N1, C6) became DIFF display (C1, C6). Plan text went from 45 to 35 differing lines,
and the plan JSON from 333 to 287.

The candidate now plans, as tofu does:

```
  # module.this.module.containers["blob_container0"].data.azapi_client_config.telemetry[0] will be read during apply
  # (depends on a resource or a module with changes pending)
 <= data "azapi_client_config" "telemetry" {
      + id                       = (known after apply)
      ...
-      + parent_id                 = "/subscriptions/ID"        (rc.1)
+      + parent_id                 = (known after apply)        (rc.2 candidate, = tofu)
```

What is left against tofu:
- `timestamp()` values.
- C6, quoted `retry` keys: `+ "error_message_regex" = [` where tofu has `+ error_message_regex = [`.
- One C1 line on the deferred read: `+ timeouts (known after apply)`, which tofu does not show.

Root cause of the fix: `data_deps` (`src/executor/engine.rs:3515`) now calls
`resource_graph::data_waits` (`src/dag/resource_graph.rs:1341`). `data_waits` counts a `depends_on`
that names a module call with no instances (`module.blob_service`, `count = 0`) by what the call's
arguments read (`azapi_resource.this.id`). Before, it counted only the call's instances, and this
call has none. Barrier nodes are added by `order_data_waits` (`src/dag/resource_graph.rs:999`).

### N1

**Fixed.** The minimal repro from the baseline (module `b` with `count = 0` reading
`null_resource.root.id`, and module `m` with `depends_on = [module.b]`):

| | result |
| --- | --- |
| tofu 1.11.5 | `module.m.data.null_data_source.d will be read during apply`, `+ o = (known after apply)` |
| rc.2 candidate | `module.m.data.null_data_source.d: Will be read during apply (depends on a resource with changes pending)`, `+ o = (known after apply)` |
| v0.8.0-rc.1 (release binary) | `Read complete after 0s [id=static]`, `+ o = "known"` (still wrong) |

In the corpus, avm-sa-default now defers the `azapi_client_config.telemetry[0]` read, as tofu does
(see above).

### Timing

The baseline recorded no timings, so this compares the candidate with the v0.8.0-rc.1 release
binary for darwin-arm64:
- It was fetched with `gh release download v0.8.0-rc.1 -R ops0-ai/oxid -p 'oxid-darwin-arm64*'`.
- The tarball's sha256 is `0da52e13...283aa8`. It matches both the release asset digest and the
  `.sha256` file.

Each case ran `oxid plan` three times in the same directory: the candidate, then rc.1, then the
candidate again. Times are wall time, under `nice -n 15`, two cases at a time. The candidate's
first run pays the cold start (OS file cache and provider schema load). The rc.1 run and the
candidate's second run are the fair pair.

**No case is more than 20% slower.**
- No case has both candidate runs more than 20% over rc.1.
- Each case where one run was over 20% was re-timed serially, alternating the two binaries three
  times each:
  - ec2-complete: rc.1 0.86-0.88 s, candidate 0.88-0.91 s, ignoring rc.1's own cold first run of
    2.13 s.
  - cp-s3-complete: rc.1 20.4-26.6 s, candidate 23.0-26.9 s. Both are noisy; this case is slow in
    both.
  - gnet-routes: 0.19-0.22 s in both.
  - The rest (gnet-basic-custom, gnet-secondary, gke-simple-regional, gcs-simple) were over only
    on the candidate's cold first run.
- Totals over the 74 cases: rc.1 217.8 s, candidate 204.0 s on its second run (211.1 s on its first).

Another cargo build (another worktree) was running on the laptop during part of the run, so the
numbers carry some noise.

### Per case

| # | case | baseline rerun | rc.2 candidate | plan text / JSON | oxid plan s: rc.2 1st / rc.1 / rc.2 2nd |
|---|---|---|---|---|---|
| 1 | vpc-simple | MATCH | MATCH | match / match | 0.73 / 0.65 / 0.64 |
| 2 | vpc-complete | DIFF (display/JSON) | DIFF (display/JSON) | 24 / 450 | 0.80 / 0.76 / 0.83 |
| 3 | vpc-ipv6-dualstack | MATCH | MATCH | match / match | 0.64 / 0.66 / 0.67 |
| 4 | vpc-network-acls | MATCH | MATCH | match / match | 0.68 / 0.66 / 0.65 |
| 5 | eks-managed-ng | DIFF (display/JSON) | DIFF (display/JSON) | 56 / 610 | 0.84 / 0.85 / 0.84 |
| 6 | eks-auto-mode | DIFF (display/JSON) | DIFF (display/JSON) | 56 / 610 | 0.82 / 0.80 / 0.80 |
| 7 | eks-karpenter | BOTH-FAIL | BOTH-FAIL | - | 1.00 / 0.84 / 0.68 |
| 8 | rds-complete-postgres | OXID-REFUSED | OXID-REFUSED | - | 0.03 / 0.03 / 0.03 |
| 9 | rds-complete-mysql | OXID-REFUSED | OXID-REFUSED | - | 0.02 / 0.03 / 0.02 |
| 10 | aurora-postgresql | OXID-REFUSED | OXID-REFUSED | - | 0.02 / 0.02 / 0.02 |
| 11 | aurora-serverless | OXID-REFUSED (tofu then env-fails) | OXID-REFUSED (tofu then env-fails) | - | 0.02 / 0.02 / 0.02 |
| 12 | lambda-simple | OXID-REFUSED | OXID-REFUSED | - | 0.02 / 0.03 / 0.02 |
| 13 | lambda-function-url | OXID-REFUSED | OXID-REFUSED | - | 0.02 / 0.02 / 0.02 |
| 14 | lambda-alias | OXID-REFUSED (tofu then env-fails) | OXID-REFUSED (tofu then env-fails) | - | 0.02 / 0.02 / 0.02 |
| 15 | alb-complete-alb | OXID-REFUSED (tofu then env-fails) | OXID-REFUSED (tofu then env-fails) | - | 0.02 / 0.03 / 0.02 |
| 16 | alb-complete-nlb | BOTH-FAIL | BOTH-FAIL | - | 0.67 / 0.85 / 0.71 |
| 17 | s3-complete | MATCH | MATCH | match / match | 0.66 / 0.70 / 0.68 |
| 18 | s3-object | MATCH | MATCH | match / match | 0.60 / 0.65 / 0.60 |
| 19 | s3-notification | OXID-REFUSED | OXID-REFUSED | - | 0.02 / 0.02 / 0.02 |
| 20 | iam-role | DIFF (display/JSON) | DIFF (display/JSON) | 6 / 101 | 0.62 / 0.66 / 0.61 |
| 21 | iam-user | MATCH | MATCH | match / match | 0.60 / 0.59 / 0.59 |
| 22 | iam-policy | MATCH | MATCH | match / match | 0.60 / 0.57 / 0.56 |
| 23 | iam-irsa | DIFF (display/JSON) | DIFF (display/JSON) | 212 / 2531 | 1.03 / 0.86 / 0.85 |
| 24 | iam-group | MATCH | MATCH | match / match | 0.66 / 0.70 / 0.62 |
| 25 | sg-complete | MATCH | MATCH | match / match | 0.67 / 0.92 / 0.68 |
| 26 | ec2-complete | DIFF (display/JSON) | DIFF (display/JSON) | 24 / 168 | 0.93 / 1.05 / 1.49 |
| 27 | asg-complete | OXID-REFUSED | OXID-REFUSED | - | 0.02 / 0.02 / 0.02 |
| 28 | ecs-complete | DIFF (display/JSON) | DIFF (display/JSON) | 20 / 14 | 0.95 / 0.92 / 0.93 |
| 29 | ecs-fargate | DIFF (display/JSON) | DIFF (display/JSON) | 4 / 30 | 0.84 / 0.74 / 0.78 |
| 30 | cloudfront-complete | OXID-REFUSED (tofu then env-fails) | OXID-REFUSED (tofu then env-fails) | - | 0.02 / 0.02 / 0.02 |
| 31 | dynamodb-basic | MATCH | MATCH | match / match | 0.62 / 0.61 / 0.62 |
| 32 | dynamodb-autoscaling | MATCH | MATCH | match / match | 0.61 / 0.61 / 0.62 |
| 33 | sqs-complete | DIFF (display/JSON) | DIFF (display/JSON) | 8 / 36 | 0.63 / 0.65 / 0.62 |
| 34 | sns-complete | DIFF (display/JSON) | DIFF (display/JSON) | 42 / 396 | 0.62 / 0.69 / 0.61 |
| 35 | kms-complete | MATCH | MATCH | match / match | 0.70 / 0.64 / 0.63 |
| 36 | acm-dns | BOTH-FAIL | BOTH-FAIL | - | 0.61 / 0.63 / 0.61 |
| 37 | route53-complete | BOTH-FAIL | BOTH-FAIL | - | 0.77 / 0.69 / 0.66 |
| 38 | apigwv2-http | OXID-REFUSED (tofu then env-fails) | OXID-REFUSED (tofu then env-fails) | - | 0.02 / 0.02 / 0.02 |
| 39 | eventbridge-complete | OXID-REFUSED (tofu then env-fails) | OXID-REFUSED (tofu then env-fails) | - | 0.02 / 0.02 / 0.02 |
| 40 | eventbridge-schedules | OXID-REFUSED | OXID-REFUSED | - | 0.02 / 0.02 / 0.02 |
| 41 | sfn-complete | OXID-REFUSED (tofu then env-fails) | OXID-REFUSED (tofu then env-fails) | - | 0.02 / 0.03 / 0.02 |
| 42 | atlantis-github | OXID-REFUSED (tofu then env-fails) | OXID-REFUSED (tofu then env-fails) | - | 0.02 / 0.02 / 0.02 |
| 43 | ecr-complete | DIFF (display/JSON) | DIFF (display/JSON) | 14 / 190 | 0.62 / 0.63 / 0.61 |
| 44 | cloudwatch-cis | MATCH | MATCH | match / match | 0.62 / 0.65 / 0.63 |
| 45 | cloudwatch-logmetric | MATCH | MATCH | match / match | 0.61 / 0.61 / 0.60 |
| 46 | secrets-complete | OXID-REFUSED | OXID-REFUSED | - | 0.02 / 0.02 / 0.02 |
| 47 | keypair-complete | DIFF (display/JSON) | DIFF (display/JSON) | 30 / match | 0.60 / 0.60 / 0.60 |
| 48 | cp-label-complete | MATCH | MATCH | match / match | 0.36 / 0.34 / 0.32 |
| 49 | cp-label-asg | BOTH-FAIL + validate DIFF (C5) | BOTH-FAIL + validate DIFF (C5) | - | 0.57 / 0.57 / 0.58 |
| 50 | cp-s3-complete | DIFF (display/JSON) | DIFF (display/JSON) | 39 / 672 | 28.63 / 23.33 / 25.31 |
| 51 | cp-ecs-containerdef | DIFF (display/JSON) | DIFF (display/JSON) | match / 9 | 0.61 / 0.67 / 0.62 |
| 52 | cp-ecs-containerdef-multi | MATCH | MATCH | match / match | 0.61 / 0.61 / 0.63 |
| 53 | cp-ecs-alb-svc | DIFF (display/JSON) | DIFF (display/JSON) | 2 / 10 | 0.84 / 0.87 / 0.83 |
| 54 | cp-ecs-cluster | BOTH-FAIL | BOTH-FAIL | - | 0.79 / 0.74 / 0.75 |
| 55 | gnet-basic-custom | MATCH | MATCH | match / match | 1.27 / 0.16 / 0.15 |
| 56 | gnet-secondary | DIFF (display/JSON) | DIFF (display/JSON) | match / 8 | 1.65 / 0.26 / 0.24 |
| 57 | gnet-routes | MATCH | MATCH | match / match | 0.21 / 0.21 / 0.27 |
| 58 | gnet-fw-policy | BOTH-FAIL | BOTH-FAIL | - | 0.34 / 0.33 / 0.31 |
| 59 | gke-simple-regional | BOTH-FAIL | BOTH-FAIL | - | 0.83 / 0.26 / 0.25 |
| 60 | gke-autopilot-public | BOTH-FAIL | BOTH-FAIL | - | 0.37 / 0.35 / 0.33 |
| 61 | gke-node-pool | BOTH-FAIL | BOTH-FAIL | - | 0.31 / 0.29 / 0.28 |
| 62 | gcs-simple | BOTH-FAIL | BOTH-FAIL | - | 1.29 / 0.16 / 0.16 |
| 63 | gcs-multiple | BOTH-FAIL | BOTH-FAIL | - | 0.02 / 0.07 / 0.02 |
| 64 | pf-simple | DIFF (display/JSON) | DIFF (display/JSON) | match / 144 | 0.26 / 0.22 / 0.20 |
| 65 | pf-project-services | BOTH-FAIL | BOTH-FAIL | - | 0.17 / 0.33 / 0.17 |
| 66 | sql-postgres-public | BOTH-FAIL | BOTH-FAIL | - | 0.18 / 0.33 / 0.19 |
| 67 | sql-mysql-public | MATCH | MATCH | match / match | 0.19 / 0.35 / 0.19 |
| 68 | giam-project | MATCH | MATCH | match / match | 0.17 / 0.35 / 0.16 |
| 69 | giam-storage | MATCH | MATCH | match / match | 0.17 / 0.34 / 0.17 |
| 70 | giam-member | MATCH | MATCH | match / match | 0.17 / 0.33 / 0.16 |
| 71 | avm-rg-default | DIFF (display/JSON) | DIFF (display/JSON) | 16 / 50 | 56.35 / 62.36 / 58.90 |
| 72 | avm-sa-default | DIFF P0 (N1) | DIFF (display/JSON) **(changed)** | 35 / 287 | 77.10 / 86.84 / 76.28 |
| 73 | avm-vnet-default | BOTH-FAIL | BOTH-FAIL | - | 17.14 / 15.40 / 15.34 |
| 74 | avm-kv-default | OXID-REFUSED (tofu then env-fails) | OXID-REFUSED (tofu then env-fails) | - | 0.02 / 0.02 / 0.01 |

The plan text / JSON column gives differing line counts. The time column is seconds, as described
under Timing. Every DIFF case keeps the cause given in the baseline table (C1, C2, C3, C4, C6,
`timestamp()`), with the same line counts, except avm-sa-default.

Old findings unchanged: R1 (provisioner, 12 cases) and R2 (ephemeral, 6 cases) still refuse, as
the 0.8 scope expects. C1-C6 are still present with the same counts. C5 is still present:
cp-label-asg `validate` exits 0 in oxid and 1 in tofu.

The minor baseline finding about ANSI codes in forwarded provider `ERROR` lines under `NO_COLOR=1`
is gone: no oxid plan log, from rc.1 or the candidate, contains an escape character.

### Not run, or run differently

- Every case ran. Three were rerun because of harness problems, never oxid problems:
  - eks-karpenter, first run: oxid init failed with
    `Provider registry.opentofu.org/hashicorp/helm v3.3.0 does not match any checksum`. Tofu's
    filesystem mirror had been built from oxid's provider cache. That cache holds oxid's own
    `.oxid-schema-p6` and `.oxid-verified` files, so tofu hashed them into its lock file. With
    them removed, tofu's h1 equals oxid's (`h1:JOepgsq...`). On the rerun, both stop at the
    helm OCI login, as in the baseline.
  - ec2-complete and cp-ecs-alb-svc, first run: tofu failed too (BOTH-FAIL), because of the
    rebuilt stub. Its `DescribeImages` image name did not match the example's
    `name_regex = "^al2023-ami-2023.*-x86_64"`. Its AZs were always eu-west-1, while
    cp-ecs-alb-svc's fixtures use us-east-2. The stub now names the image
    `al2023-ami-2023.6...-x86_64` and answers EC2 calls in the region of the request's SigV4
    scope. All AWS cases (1-54) were rerun with that stub. The table shows that run, and every
    AWS result matches the baseline. The Google and Azure cases (55-74) come from the first run;
    they do not use the AWS stub.
- Method, as before: the module repos were shallow-cloned at their registry tags, with separate
  copies for tofu and oxid. Tofu's `.terraform.lock.hcl` was copied into the oxid copy. The
  `actions()` and `normalize()` code was extracted verbatim from `tests/e2e/modules_compat.sh`.
  Fake AWS, Google and ARM credentials were used, with `AWS_ENDPOINT_URL` set to a local stub and
  `HTTPS_PROXY=127.0.0.1:9` set after init. `AWS_REGION=eu-west-1`. Placeholders were regenerated
  by name and type, and cloudposse's `fixtures.us-east-2.tfvars` files were auto-loaded (the
  placeholders they define were dropped).
- Tofu installed from a filesystem mirror. It was built from the tofu plugin cache and, with oxid's
  marker files removed, from oxid's provider cache (aws 6.75.0, as before). Oxid used a copy of the
  oxid e2e provider cache and an empty CLI configuration.
- Not run: `apply`, `destroy` and `plan -destroy` (by design).
