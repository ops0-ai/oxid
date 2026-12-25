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

module "bucket" {
  source  = "terraform-aws-modules/s3-bucket/aws"
  version = "5.18.0"

  bucket = "oxid-compat-bucket-0001"

  versioning = { enabled = true }
  server_side_encryption_configuration = {
    rule = {
      apply_server_side_encryption_by_default = { sse_algorithm = "AES256" }
    }
  }
  lifecycle_rule = [{
    id      = "expire"
    enabled = true
    expiration = { days = 30 }
  }]
  attach_deny_insecure_transport_policy = true
  attach_require_latest_tls_policy      = true
  tags                                  = { Project = "oxid-compat" }
}

output "bucket_id" { value = module.bucket.s3_bucket_id }
output "bucket_region" { value = module.bucket.s3_bucket_region }
