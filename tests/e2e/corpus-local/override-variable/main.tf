terraform {
  required_providers {
    null = {
      source  = "hashicorp/null"
      version = "3.3.2"
    }
  }
}


variable "name" {
  type    = string
  default = "base"
}

resource "null_resource" "a" {
  triggers = { name = var.name }
}
