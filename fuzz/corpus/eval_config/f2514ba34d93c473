variable "name" {
  default = "a-default"
}

module "b" {
  source = "../b"
  value  = var.name
}

resource "null_resource" "a" {}
