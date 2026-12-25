terraform {
  required_providers {
    null = {
      source  = "hashicorp/null"
      version = "3.3.2"
    }
  }
}


module "m" {
  source = "./m"
}

moved {
  from = null_resource.x
  to   = module.m.null_resource.x
}
