terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


import {
  to = random_uuid.u
  id = "6a2c6bdb-3c34-4a3f-9d57-5ad13c4cc0a7"
}

resource "random_uuid" "u" {}
