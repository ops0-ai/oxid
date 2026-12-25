variable "name" {}

resource "terraform_data" "b" {
  input = "b-${var.name}"
}
