variable "name" {}

resource "terraform_data" "a" {
  input = "a-${var.name}"
}
