# Live AWS check of real registry modules (eu-central-1). Cheap resources only: a VPC with
# public and private subnets (no NAT gateway), a security group, an S3 bucket, an IAM role.
# Every name starts with var.run_id and every resource is tagged oxid-run = var.run_id.
terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "6.75.0" }
  }
}

variable "run_id" {
  type = string
  validation {
    condition     = can(regex("^oxid-live-[a-z0-9]{6,12}$", var.run_id))
    error_message = "run_id must look like oxid-live-<6 to 12 lowercase letters or digits>."
  }
}

provider "aws" {
  region = "eu-central-1"
  default_tags {
    tags = { oxid-run = var.run_id }
  }
}

# The data-source expansion: count and for_each sized from a data source read at plan.
data "aws_availability_zones" "available" {
  state = "available"
}

locals {
  azs  = slice(sort(data.aws_availability_zones.available.names), 0, 2)
  tags = { oxid-run = var.run_id }
}

module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "6.9.0"

  name            = var.run_id
  cidr            = "10.99.0.0/16"
  azs             = local.azs
  public_subnets  = ["10.99.1.0/24", "10.99.2.0/24"]
  private_subnets = ["10.99.11.0/24", "10.99.12.0/24"]

  enable_nat_gateway = false
  tags               = local.tags
}

module "sg" {
  source  = "terraform-aws-modules/security-group/aws"
  version = "6.0.0"

  name        = "${var.run_id}-sg"
  description = "oxid live check"
  vpc_id      = module.vpc.vpc_id
  ingress_rules = {
    https = {
      from_port = 443
      to_port   = 443
      cidr_ipv4 = module.vpc.vpc_cidr_block
    }
  }
  egress_rules = {
    all = {
      ip_protocol = "-1"
      cidr_ipv4   = "0.0.0.0/0"
    }
  }
  tags = local.tags
}

module "bucket" {
  source  = "terraform-aws-modules/s3-bucket/aws"
  version = "5.18.0"

  bucket        = "${var.run_id}-bucket"
  force_destroy = true
  versioning    = { enabled = true }
  server_side_encryption_configuration = {
    rule = {
      apply_server_side_encryption_by_default = { sse_algorithm = "AES256" }
    }
  }
  attach_deny_insecure_transport_policy = true
  tags                                  = local.tags
}

module "role" {
  source  = "terraform-aws-modules/iam/aws//modules/iam-role"
  version = "6.12.0"

  name = "${var.run_id}-role"
  trust_policy_permissions = {
    ec2 = {
      actions    = ["sts:AssumeRole"]
      principals = [{ type = "Service", identifiers = ["ec2.amazonaws.com"] }]
    }
  }
  tags = local.tags
}

output "vpc_id" { value = module.vpc.vpc_id }
output "private_subnets" { value = module.vpc.private_subnets }
output "security_group_id" { value = module.sg.id }
output "bucket" { value = module.bucket.s3_bucket_id }
output "role_arn" { value = module.role.arn }
