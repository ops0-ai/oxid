variable "index" {}

resource "null_resource" "n" {
  triggers = { i = var.index }
}

data "null_data_source" "info" {
  inputs = { i = var.index }
}

output "id" {
  value = null_resource.n.id
}
