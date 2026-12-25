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

module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "6.9.0"

  name = "oxid-compat"
  cidr = "10.0.0.0/16"

  azs              = ["eu-central-1a", "eu-central-1b"]
  public_subnets   = ["10.0.1.0/24", "10.0.2.0/24"]
  private_subnets  = ["10.0.11.0/24", "10.0.12.0/24"]
  database_subnets = ["10.0.21.0/24", "10.0.22.0/24"]

  enable_nat_gateway = true
  single_nat_gateway = true

  tags = { Project = "oxid-compat" }
}

output "vpc_id" { value = module.vpc.vpc_id }
output "private_subnets" { value = module.vpc.private_subnets }
output "azs" { value = module.vpc.azs }
