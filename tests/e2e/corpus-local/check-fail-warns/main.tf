terraform {
  required_providers {
    null = {
      source  = "hashicorp/null"
      version = "3.3.2"
    }
  }
}


variable "env" {
  default = "dev"
}

resource "null_resource" "a" {}

check "always_fails" {
  assert {
    condition     = var.env == "prod"
    error_message = "one is not two"
  }
}
