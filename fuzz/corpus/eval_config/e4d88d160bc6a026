terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "= 3.9.1" }
  }
}
ephemeral "random_password" "p" { length = 12 }
locals { n = length(ephemeral.random_password.p.result) }
resource "terraform_data" "a" { input = "x" }
