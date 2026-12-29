# Degraded: a provider not in a lock file yet, and a registry module not installed yet.
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "~> 3.0" }
  }
}

module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "5.1.0"
}

resource "null_resource" "a" {}
