terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "= 3.9.1" }
  }
}
locals { ids = { a = "p-9hUg", b = "AAAAAA" } }
import {
  for_each = local.ids
  to = random_id.r[each.key]
  id = each.value
}
resource "random_id" "r" {
  for_each = local.ids
  byte_length = 4
}
