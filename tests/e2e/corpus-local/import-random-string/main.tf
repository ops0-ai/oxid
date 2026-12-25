terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


import {
  to = random_string.s
  id = "abcdef"
}

resource "random_string" "s" {
  length = 6
}
