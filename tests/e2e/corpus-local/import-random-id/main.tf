terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


import {
  to = random_id.i
  id = "p-9hUg"
}

resource "random_id" "i" {
  byte_length = 4
}
