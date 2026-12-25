terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


resource "random_pet" "new" {}

moved {
  from = random_pet.old
  to   = random_pet.new
}
