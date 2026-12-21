terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "= 3.9.1" }
  }
}
module "m" { source = "./m" }
import {
  to = module.m.random_id.r
  id = "p-9hUg"
}
