terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


removed {
  from = module.old
  lifecycle {
    destroy = false
  }
}

resource "random_pet" "a" {}
