terraform {
  required_providers {
    null = {
      source  = "hashicorp/null"
      version = "3.3.2"
    }
  }
}


resource "null_resource" "a" {
  triggers = { always = "1" }

  provisioner "local-exec" {
    command = "echo hello"
  }
}
