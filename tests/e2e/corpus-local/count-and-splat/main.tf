terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


resource "random_integer" "n" {
  count = 3
  min   = count.index
  max   = count.index + 10
}

resource "terraform_data" "all" {
  input = random_integer.n[*].result
}
