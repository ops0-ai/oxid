terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "6.75.0" }
  }
}

# Offline: fake credentials, no account lookup; STS (aws_caller_identity) and SSM (parameters)
# are the stub modules_compat.sh starts, so no request reaches AWS.
variable "aws_stub_endpoint" {
  type    = string
  default = "http://127.0.0.1:9"
}

provider "aws" {
  region                      = "eu-central-1"
  access_key                  = "AKIAOXIDCOMPATFAKE00"
  secret_key                  = "oxid-compat-fake-secret"
  skip_credentials_validation = true
  skip_requesting_account_id  = true
  skip_metadata_api_check     = true
  skip_region_validation      = true
  endpoints {
    sts = var.aws_stub_endpoint
    ssm = var.aws_stub_endpoint
  }
}

module "role" {
  source  = "terraform-aws-modules/iam/aws//modules/iam-role"
  version = "6.12.0"

  name = "oxid-compat-role"
  trust_policy_permissions = {
    ec2 = {
      actions = ["sts:AssumeRole"]
      principals = [{
        type        = "Service"
        identifiers = ["ec2.amazonaws.com"]
      }]
    }
  }
  policies = {
    ReadOnly = "arn:aws:iam::aws:policy/ReadOnlyAccess"
  }
  create_instance_profile = true
  tags                    = { Project = "oxid-compat" }
}

output "role_name" { value = module.role.name }
output "instance_profile" { value = module.role.instance_profile_name }
