variable "name" {
  type = string
}

resource "terraform_data" "inner" {
  input = "child-${var.name}"
}

output "out" {
  value = terraform_data.inner.output
}
