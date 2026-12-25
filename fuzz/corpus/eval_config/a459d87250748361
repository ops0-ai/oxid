variable "in" {}

resource "null_resource" "l" {
  triggers = { in = var.in }
}

output "out" {
  value = null_resource.l.id
}

resource "time_static" "t" {
  triggers = { in = var.in }
}
