terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


module "m" {
  source   = "./m"
  for_each = { a = 2, b = 3 }
  length   = each.value
}

output "pets" {
  value = { for k, m in module.m : k => m.pet }
}
