terraform {
  required_providers {
    time = {
      source  = "hashicorp/time"
      version = "0.14.2"
    }
  }
}


import {
  to = time_static.t
  id = "2024-01-01T00:00:00Z"
}

resource "time_static" "t" {}
