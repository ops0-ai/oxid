terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


resource "random_id" "rev" {
  byte_length = 2
}

resource "terraform_data" "a" {
  input            = "x"
  triggers_replace = [random_id.rev.hex]

  lifecycle {
    replace_triggered_by = [random_id.rev]
  }
}
