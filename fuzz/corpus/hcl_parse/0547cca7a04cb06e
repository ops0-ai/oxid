variable "name" {
  type    = string
  default = "base"
}

variable "n" {
  default = "2"
}

locals {
  a = "local-a"
  b = "local-b"
}

locals {
  c = "local-c"
}

resource "terraform_data" "r" {
  input            = "base-input"
  triggers_replace = ["base"]
  lifecycle {
    ignore_changes        = [triggers_replace]
    create_before_destroy = false
  }
}

resource "terraform_data" "counted" {
  count = 1
  input = "${var.name}-${local.a}-${local.b}-${local.c}"
}

resource "terraform_data" "j" {
  input = { k = "v" }
}

module "m" {
  source = "./mod"
  x      = "base-x"
}

output "o" {
  value = "base-output"
}

output "n" {
  value = var.n
}

output "m" {
  value = module.m.y
}
