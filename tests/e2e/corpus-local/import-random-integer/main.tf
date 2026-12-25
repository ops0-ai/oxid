terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


import {
  to = random_integer.n
  id = "15,1,20"
}

resource "random_integer" "n" {
  min = 1
  max = 20
}
