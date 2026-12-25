terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


module "m" {
  source = "./m"
}

ephemeral "random_password" "q" {
  length = length(module.m.secret)
}

resource "random_pet" "a" {}
