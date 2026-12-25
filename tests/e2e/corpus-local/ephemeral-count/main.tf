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
  count  = 2
  length = 8 + count.index
}

resource "null_resource" "a" {
  count = 2
}
