terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


locals {
  regions = toset(["a", "b"])
}

provider "random" {
  alias    = "r"
  for_each = local.regions
}

resource "random_pet" "p" {
  for_each = local.regions
  provider = random.r[each.key]
  prefix   = each.key
}
