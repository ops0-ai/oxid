terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


ephemeral "random_password" "p" {
  length = 10
}

resource "terraform_data" "a" {
  input = ephemeralasnull(ephemeral.random_password.p.result)
}
