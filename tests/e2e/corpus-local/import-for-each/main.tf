terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


locals {
  ints = {
    a = "3,1,10"
    b = "7,1,10"
  }
}

import {
  for_each = local.ints
  to       = random_integer.n[each.key]
  id       = each.value
}

resource "random_integer" "n" {
  for_each = local.ints
  min      = 1
  max      = 10
}
