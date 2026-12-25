terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


variable "name" {
  default = "corpus"
}

resource "random_pet" "a" {
  prefix = var.name
}

check "name_set" {
  assert {
    condition     = length(var.name) > 0
    error_message = "name is empty"
  }
}
