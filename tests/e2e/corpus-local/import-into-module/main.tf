terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


import {
  to = module.m.random_uuid.u
  id = "0b7d6d0e-8a3e-4b55-9a8b-1b0f2f9c9e11"
}

module "m" {
  source = "./m"
}
