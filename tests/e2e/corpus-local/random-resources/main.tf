terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


resource "random_pet" "pet" {
  length    = 2
  separator = "_"
}

resource "random_shuffle" "s" {
  input        = ["a", "b", "c", "d"]
  result_count = 2
}

resource "random_bytes" "b" {
  length = 8
}

resource "random_password" "p" {
  length      = 20
  min_upper   = 2
  min_special = 1
  keepers = {
    v = "1"
  }
}
