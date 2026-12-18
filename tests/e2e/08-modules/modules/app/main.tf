variable "name" {
  type = string
}

variable "replicas" {
  type    = number
  default = 1
}

module "naming" {
  source = "../naming"
  count  = var.replicas
  prefix = "${var.name}-${count.index}"
}

resource "null_resource" "app" {
  triggers = {
    members = join(",", module.naming[*].name)
  }
}

resource "terraform_data" "config" {
  input = {
    name    = var.name
    members = module.naming[*].name
  }
}

output "members" {
  value = module.naming[*].name
}
