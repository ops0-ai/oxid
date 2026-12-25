terraform {
  required_providers {
    null = {
      source  = "hashicorp/null"
      version = "3.3.2"
    }
  }
}


resource "null_resource" "c" {}

moved {
  from = null_resource.a
  to   = null_resource.b
}

moved {
  from = null_resource.b
  to   = null_resource.c
}
