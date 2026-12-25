variable "name" {}

variable "ids" {
  type = list(string)
}

resource "terraform_data" "a" {
  input = "${var.name}-${length(var.ids)}"
}

module "leaf" {
  source = "../leaf"
  in     = terraform_data.a.id
}

output "name" {
  value = "${var.name}:${module.leaf.out}"
}
