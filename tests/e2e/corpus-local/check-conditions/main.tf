terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


variable "length" {
  type    = number
  default = 3

  validation {
    condition     = var.length > 0
    error_message = "length must be positive"
  }
}

resource "random_pet" "a" {
  length = var.length

  lifecycle {
    precondition {
      condition     = var.length < 10
      error_message = "too long"
    }
    postcondition {
      condition     = self.length == var.length
      error_message = "length changed"
    }
  }
}

output "pet" {
  value = random_pet.a.id

  precondition {
    condition     = var.length == 3
    error_message = "not three"
  }
}
