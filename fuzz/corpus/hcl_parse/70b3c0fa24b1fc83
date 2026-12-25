variable "name" {}
variable "net_ids" {}

resource "null_resource" "a" {
  triggers = {
    name = var.name
    nets = join(",", var.net_ids)
  }
}

module "leaf" {
  source = "../leaf"
  in     = null_resource.a.id
}

output "name" {
  value = "${var.name}:${module.leaf.out != "" ? "ok" : "empty"}"
}
