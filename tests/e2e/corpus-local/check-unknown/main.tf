terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


resource "random_pet" "a" {}

check "pet_named" {
  assert {
    condition     = random_pet.a.id != ""
    error_message = "no pet"
  }
}
