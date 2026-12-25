terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


variable "min" {
  default = 2
}

variable "max" {
  default = 9
}

import {
  to = random_integer.n
  id = "5,${var.min},${var.max}"
}

resource "random_integer" "n" {
  min = var.min
  max = var.max
}
