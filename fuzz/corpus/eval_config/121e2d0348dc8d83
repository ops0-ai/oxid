variable "p" { default = "state.tfstate" }
terraform {
  backend "local" { path = var.p }
}
resource "terraform_data" "a" { input = "x" }
