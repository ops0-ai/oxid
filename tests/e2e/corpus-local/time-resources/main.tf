terraform {
  required_providers {
    time = {
      source  = "hashicorp/time"
      version = "0.14.2"
    }
  }
}


resource "time_static" "s" {}

resource "time_offset" "o" {
  base_rfc3339 = "2025-06-01T00:00:00Z"
  offset_hours = 6
}

resource "time_rotating" "r" {
  rfc3339       = "2025-06-01T00:00:00Z"
  rotation_days = 30
}

resource "time_sleep" "w" {
  create_duration = "1s"
}
