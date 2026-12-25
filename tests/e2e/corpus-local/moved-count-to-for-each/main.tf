terraform {
  required_providers {
    null = {
      source  = "hashicorp/null"
      version = "3.3.2"
    }
  }
}


resource "null_resource" "x" {
  for_each = toset(["a", "b"])
}

moved {
  from = null_resource.x[0]
  to   = null_resource.x["a"]
}

moved {
  from = null_resource.x[1]
  to   = null_resource.x["b"]
}
