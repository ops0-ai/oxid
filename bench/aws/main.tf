# Real-cloud benchmark: N free SSM String parameters in Frankfurt (eu-central-1).
# Run with BENCH_SRC=bench/aws bench/run.sh <N> oxid terraform tofu
terraform {
  required_providers {
    aws = { source = "hashicorp/aws", version = "6.32.1" }
  }
}

variable "n" {
  type    = number
  default = 50
}

provider "aws" {
  region = "eu-central-1"
}

resource "aws_ssm_parameter" "p" {
  count = var.n
  name  = "/oxid-bench/p${count.index}"
  type  = "String"
  value = "v${count.index}"
}
