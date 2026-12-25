terraform {
  required_providers {
    null = {
      source  = "hashicorp/null"
      version = "3.3.2"
    }
  }
}


module "a" {
  source = "./a"
}

module "b" {
  source = "./b"
}

moved {
  from = module.a.null_resource.x
  to   = module.b.null_resource.x
}
