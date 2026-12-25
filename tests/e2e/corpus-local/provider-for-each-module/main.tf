terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


locals {
  keys = toset(["x", "y"])
}

provider "random" {
  alias    = "k"
  for_each = local.keys
}

module "m" {
  source   = "./m"
  for_each = local.keys
  providers = {
    random = random.k[each.key]
  }
  label = each.key
}
