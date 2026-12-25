variable "index" {
  type = number
}

resource "terraform_data" "a" {
  input = var.index * 10
}
