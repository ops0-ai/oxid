variable "name" {
  default = "over"
}

variable "n" {
  type = number
}

locals {
  b = "local-b-over"
  c = "local-c-over"
}

resource "terraform_data" "r" {
  input = "over-input"
  lifecycle {
    create_before_destroy = true
  }
}

resource "terraform_data" "counted" {
  count = 3
}

module "m" {
  x = "over-x"
}

output "o" {
  value = "over-output"
}
