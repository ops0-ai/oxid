terraform {
  required_providers {
    null = {
      source  = "hashicorp/null"
      version = "3.3.2"
    }
  }
}


module "m" {
  source   = "./m"
  for_each = toset(["one"])
}

moved {
  from = module.m
  to   = module.m["one"]
}
