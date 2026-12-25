terraform {
  required_providers {
    null = {
      source  = "hashicorp/null"
      version = "3.3.2"
    }
  }
}


module "new" {
  source = "./m"
}

moved {
  from = module.old
  to   = module.new
}
