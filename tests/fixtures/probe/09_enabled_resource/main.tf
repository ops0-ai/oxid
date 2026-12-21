variable "on" { default = false }
resource "terraform_data" "a" {
  input = "x"
  lifecycle { enabled = var.on }
}
resource "terraform_data" "b" { input = "y" }
