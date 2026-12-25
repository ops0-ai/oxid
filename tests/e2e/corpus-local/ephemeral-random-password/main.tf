terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
    null = {
      source  = "hashicorp/null"
      version = "3.3.2"
    }
  }
}


ephemeral "random_password" "p" {
  length = 16
}

resource "null_resource" "a" {
  triggers = { fixed = "x" }
}
