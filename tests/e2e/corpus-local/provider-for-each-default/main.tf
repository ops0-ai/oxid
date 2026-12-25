terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


provider "random" {}

provider "random" {
  alias    = "extra"
  for_each = toset(["a"])
}

resource "random_id" "default" {
  byte_length = 2
}

resource "random_id" "extra" {
  for_each    = toset(["a"])
  provider    = random.extra[each.key]
  byte_length = 3
}
