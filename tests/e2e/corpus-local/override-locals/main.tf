locals {
  a = "one"
  b = "two"
}

resource "terraform_data" "a" {
  input = [local.a, local.b]
}
