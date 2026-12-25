terraform {
  required_providers {
    null = {
      source  = "hashicorp/null"
      version = "3.3.2"
    }
  }
}


removed {
  from = null_resource.gone
  lifecycle {
    destroy = false
  }
}

resource "null_resource" "kept" {}
