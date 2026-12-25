terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
    null = {
      source  = "hashicorp/null"
      version = "3.3.2"
    }
  }
}


resource "random_pet" "a" {}

resource "null_resource" "b" {
  triggers   = { pet = random_pet.a.id }
  depends_on = [random_pet.a]
}

resource "terraform_data" "c" {
  input      = null_resource.b.id
  depends_on = [null_resource.b]
}
