# Ready: built-in resources only, the local backend, nothing to install.
terraform {
  backend "local" {
    path = "terraform.tfstate"
  }
}

resource "terraform_data" "a" {
  input = "a"
}
