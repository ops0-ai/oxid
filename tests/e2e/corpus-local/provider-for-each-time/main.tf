terraform {
  required_providers {
    time = {
      source  = "hashicorp/time"
      version = "0.14.2"
    }
  }
}


provider "time" {
  alias    = "t"
  for_each = toset(["one", "two"])
}

resource "time_offset" "o" {
  for_each     = toset(["one", "two"])
  provider     = time.t[each.key]
  offset_days  = 1
  base_rfc3339 = "2025-01-01T00:00:00Z"
}
