terraform {
  required_providers {
    null = {
      source  = "hashicorp/null"
      version = "3.3.2"
    }
  }
}


removed {
  from = null_resource.old
  lifecycle {
    destroy = false
  }
}

resource "null_resource" "new" {}
