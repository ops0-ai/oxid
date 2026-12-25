terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


removed {
  from = random_pet.old
}

resource "random_pet" "new" {
  length = 3
}
