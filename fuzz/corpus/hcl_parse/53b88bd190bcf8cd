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

module "sg" {
  source  = "terraform-aws-modules/security-group/aws"
  version = "6.0.0"

  name        = "oxid-compat"
  description = "oxid compat"
  vpc_id      = "vpc-0123456789abcdef0"

  ingress_rules = {
    https = {
      from_port = 443
      to_port   = 443
      cidr_ipv4 = "10.0.0.0/16"
    }
    app = {
      from_port   = 8080
      to_port     = 8090
      description = "app"
      cidr_ipv4   = "10.1.0.0/16"
    }
  }
  egress_rules = {
    all = {
      ip_protocol = "-1"
      cidr_ipv4   = "0.0.0.0/0"
    }
  }
  tags = { Project = "oxid-compat" }
}

module "http_80" {
  source  = "terraform-aws-modules/security-group/aws//modules/http-80"
  version = "6.0.0"

  name              = "oxid-compat-http"
  vpc_id            = "vpc-0123456789abcdef0"
  ingress_cidr_ipv4 = { anywhere = "0.0.0.0/0" }
}

output "sg_id" { value = module.sg.id }
output "http_arn" { value = module.http_80.arn }
