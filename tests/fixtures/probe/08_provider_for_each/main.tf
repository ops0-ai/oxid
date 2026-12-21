terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "= 3.9.1" }
  }
}
locals { regions = toset(["a", "b"]) }
provider "random" {
  alias    = "by"
  for_each = local.regions
}
resource "random_id" "r" {
  for_each    = local.regions
  provider    = random.by[each.key]
  byte_length = 4
}
