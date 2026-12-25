terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


variable "pw" {
  type      = string
  sensitive = true
  default   = "hunter2"
}

resource "terraform_data" "a" {
  input = { pw = var.pw, plain = "visible" }
}

resource "random_password" "p" {
  length = 12
}

output "pw" {
  value     = random_password.p.result
  sensitive = true
}
