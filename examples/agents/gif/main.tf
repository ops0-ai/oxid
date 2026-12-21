# The workspace in demo.gif: two resources, each slow to change (4 s), so overlap is visible.
terraform {
  required_providers {
    time = { source = "hashicorp/time", version = "0.13.1" }
  }
}

variable "key" {
  type    = number
  default = 1
}

resource "time_sleep" "key" {
  create_duration = "4s"
  triggers        = { version = var.key }
}

resource "time_sleep" "cache" {
  create_duration = "4s"
}
