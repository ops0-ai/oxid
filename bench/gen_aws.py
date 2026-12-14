#!/usr/bin/env python3
"""Generate the real-AWS benchmark config (eu-central-1, free resources only).

Usage: bench/gen_aws.py [--offline] <small|large> <out_dir>

small = 60 resources (1 VPC), large = 300 (3 VPCs). Writes <out_dir>/main.tf and
<out_dir>/expect.env (resource and change counts the runner checks).

Every resource is free: VPC, internet gateway (no traffic), subnets, route tables, a
default route, associations, security groups with SG->SG rules, IAM roles, policies and
attachments, empty S3 buckets (force_destroy) with a public access block, empty log groups
(1-day retention) and String SSM parameters holding IDs. No NAT, EIP, public IPv4, KMS,
flow logs, compute or data sources.

Variables: `prefix` (unique per engine and run; used in every name) and `rev` (default "1").
Setting TF_VAR_rev=2 retags 10% of the resources in place, spread evenly over the
taggable types. CIDRs and AZs are literals; the only function used is jsonencode.

--offline adds skip_* flags to the provider so `plan` works with fake credentials and no
network (for checking the config; never use it for a timed run).
"""
import os
import sys

SIZES = {  # envs (VPCs), tiers per env, tiers per env with IAM
    "small": (1, 5, 5),  # 20 + 5*5 + 3*5 = 60
    "large": (3, 13, 5),  # 3 * (20 + 5*13 + 3*5) = 300
}
AZS = ["eu-central-1a", "eu-central-1b", "eu-central-1c"]
UNTAGGABLE = {
    "aws_route",
    "aws_route_table_association",
    "aws_s3_bucket_public_access_block",
    "aws_iam_role_policy_attachment",
}


def body(attrs):
    return "".join(f"  {k} = {v}\n" for k, v in attrs)


def generate(size, offline):
    envs, tiers, iam_tiers = SIZES[size]
    res = []  # [type, name, [(attr, hcl)]]

    def r(rtype, name, *attrs):
        res.append([rtype, name, list(attrs)])

    for e in range(envs):
        p, net = f"e{e}", f"10.{100 + e}"
        vpc = f"aws_vpc.{p}"
        r("aws_vpc", p, ("cidr_block", f'"{net}.0.0/16"'), ("enable_dns_hostnames", "true"),
          ("tags", f'{{ Name = "${{var.prefix}}-{p}" }}'))
        r("aws_internet_gateway", p, ("vpc_id", f"{vpc}.id"))
        subnets = {"pub": [], "priv": []}
        for kind, base in (("pub", 0), ("priv", 10)):
            for i, az in enumerate(AZS):
                n = f"{p}_{kind}{i}"
                r("aws_subnet", n, ("vpc_id", f"{vpc}.id"), ("cidr_block", f'"{net}.{base + i}.0/24"'),
                  ("availability_zone", f'"{az}"'))
                subnets[kind].append(f"aws_subnet.{n}.id")
        for kind in ("pub", "priv"):
            r("aws_route_table", f"{p}_{kind}", ("vpc_id", f"{vpc}.id"))
        r("aws_route", f"{p}_default", ("route_table_id", f"aws_route_table.{p}_pub.id"),
          ("destination_cidr_block", '"0.0.0.0/0"'), ("gateway_id", f"aws_internet_gateway.{p}.id"))
        for kind in ("pub", "priv"):
            for i in range(len(AZS)):
                r("aws_route_table_association", f"{p}_{kind}{i}", ("subnet_id", f"aws_subnet.{p}_{kind}{i}.id"),
                  ("route_table_id", f"aws_route_table.{p}_{kind}.id"))
        r("aws_s3_bucket", p, ("bucket", f'"${{var.prefix}}-{p}"'), ("force_destroy", "true"))
        r("aws_s3_bucket_public_access_block", p, ("bucket", f"aws_s3_bucket.{p}.id"),
          *[(k, "true") for k in ("block_public_acls", "block_public_policy", "ignore_public_acls",
                                  "restrict_public_buckets")])
        r("aws_ssm_parameter", f"{p}_net", ("name", f'"/${{var.prefix}}/{p}/net"'), ("type", '"String"'),
          ("value", f'jsonencode({{ vpc = {vpc}.id, public = [{", ".join(subnets["pub"])}], '
                    f'private = [{", ".join(subnets["priv"])}] }})'))
        for t in range(tiers):
            n, sg = f"{p}_t{t}", f"aws_security_group.{p}_t{t}"
            r("aws_security_group", n, ("name", f'"${{var.prefix}}-{p}-t{t}"'),
              ("description", '"oxid bench"'), ("vpc_id", f"{vpc}.id"))
            # SG->SG chain: tier t accepts from tier t-1 and sends to tier t+1.
            src = ("cidr_ipv4", f"{vpc}.cidr_block") if t == 0 else \
                ("referenced_security_group_id", f"aws_security_group.{p}_t{t - 1}.id")
            r("aws_vpc_security_group_ingress_rule", n, ("security_group_id", f"{sg}.id"), src,
              ("ip_protocol", '"tcp"'), ("from_port", str(8000 + t)), ("to_port", str(8000 + t)))
            if t < tiers - 1:
                r("aws_vpc_security_group_egress_rule", n, ("security_group_id", f"{sg}.id"),
                  ("referenced_security_group_id", f"aws_security_group.{p}_t{t + 1}.id"),
                  ("ip_protocol", '"tcp"'), ("from_port", str(8001 + t)), ("to_port", str(8001 + t)))
            else:
                r("aws_vpc_security_group_egress_rule", n, ("security_group_id", f"{sg}.id"),
                  ("cidr_ipv4", '"0.0.0.0/0"'), ("ip_protocol", '"-1"'))
            r("aws_cloudwatch_log_group", n, ("name", f'"/${{var.prefix}}/{p}/t{t}"'), ("retention_in_days", "1"))
            r("aws_ssm_parameter", n, ("name", f'"/${{var.prefix}}/{p}/t{t}/sg"'), ("type", '"String"'),
              ("value", f"{sg}.id"))
            if t < iam_tiers:
                r("aws_iam_role", n, ("name", f'"${{var.prefix}}-{p}-t{t}"'),
                  ("assume_role_policy", 'jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", '
                                         'Action = "sts:AssumeRole", Principal = { Service = "ecs-tasks.amazonaws.com" } }] })'))
                r("aws_iam_policy", n, ("name", f'"${{var.prefix}}-{p}-t{t}"'),
                  ("policy", 'jsonencode({ Version = "2012-10-17", Statement = ['
                             f'{{ Effect = "Allow", Action = ["logs:PutLogEvents"], Resource = "${{aws_cloudwatch_log_group.{n}.arn}}:*" }}, '
                             f'{{ Effect = "Allow", Action = ["ssm:GetParameter"], Resource = aws_ssm_parameter.{n}.arn }}, '
                             f'{{ Effect = "Allow", Action = ["s3:GetObject"], Resource = "${{aws_s3_bucket.{p}.arn}}/*" }}] }})'))
                r("aws_iam_role_policy_attachment", n, ("role", f"aws_iam_role.{n}.name"),
                  ("policy_arn", f"aws_iam_policy.{n}.arn"))

    # The 10% change: a `rev` tag on every k-th taggable resource (emission order).
    taggable = [x for x in res if x[0] not in UNTAGGABLE]
    changed = round(len(res) / 10)
    for j in range(changed):
        x = taggable[(2 * j + 1) * len(taggable) // (2 * changed)]
        if any(a[0] == "tags" for a in x[2]):  # merge into the existing tags map
            x[2] = [(k, v[:-2] + ", rev = var.rev }" if k == "tags" else v) for k, v in x[2]]
        else:
            x[2].append(("tags", "{ rev = var.rev }"))

    skip = "".join(f"  {k} = true\n" for k in ("skip_credentials_validation", "skip_requesting_account_id",
                                                "skip_metadata_api_check")) if offline else ""
    out = [
        f"# Generated by bench/gen_aws.py {size}: {len(res)} resources, {changed} change with TF_VAR_rev=2.\n",
        'terraform {\n  required_providers {\n'
        '    # Full address so OpenTofu runs the same HashiCorp-built binary as Terraform and Oxid.\n'
        '    aws = { source = "registry.terraform.io/hashicorp/aws", version = "6.32.1" }\n  }\n}\n\n',
        'variable "prefix" {\n  type = string\n}\n\n',
        'variable "rev" {\n  type    = string\n  default = "1"\n}\n\n',
        'provider "aws" {\n  region = "eu-central-1"\n' + skip +
        '  default_tags {\n    tags = { bench = "oxid-bench", run = var.prefix }\n  }\n}\n',
    ]
    for rtype, name, attrs in res:
        out.append(f'\nresource "{rtype}" "{name}" {{\n{body(attrs)}}}\n')
    return "".join(out), len(res), changed


def main():
    args = sys.argv[1:]
    offline = "--offline" in args
    args = [a for a in args if a != "--offline"]
    if len(args) != 2 or args[0] not in SIZES:
        sys.exit(__doc__)
    text, total, changed = generate(args[0], offline)
    os.makedirs(args[1], exist_ok=True)
    with open(os.path.join(args[1], "main.tf"), "w") as f:
        f.write(text)
    with open(os.path.join(args[1], "expect.env"), "w") as f:
        f.write(f"EXPECT_TOTAL={total}\nEXPECT_ADD=0\nEXPECT_CHANGED={changed}\nEXPECT_DESTROYED=0\n")
    print(f"{args[1]}/main.tf: {total} resources, {changed} change with TF_VAR_rev=2")


if __name__ == "__main__":
    main()
