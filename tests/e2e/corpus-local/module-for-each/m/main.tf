terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


variable "length" {
  type = number
}

resource "random_pet" "p" {
  length = var.length
}

output "pet" {
  value = random_pet.p.id
}
