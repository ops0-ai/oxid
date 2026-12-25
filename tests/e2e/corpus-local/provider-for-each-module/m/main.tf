terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


variable "label" {}

resource "random_string" "s" {
  length = 6
  keepers = {
    label = var.label
  }
}
