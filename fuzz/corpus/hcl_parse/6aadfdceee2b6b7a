terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "= 3.9.1" }
  }
}
variable "make" { default = false }
ephemeral "random_password" "p" {
  count  = var.make ? 1 : 0
  length = 12
}
locals { n = var.make ? length(ephemeral.random_password.p[0].result) : 0 }
resource "terraform_data" "a" { input = "x" }
