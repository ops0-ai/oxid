# Nested local modules: a for_each call whose module calls another with count, a direct call
# of the inner module, and outputs read through both levels. No credentials needed.
terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "3.7.2" }
    null   = { source = "hashicorp/null", version = "3.2.4" }
  }
}

module "app" {
  source   = "./modules/app"
  for_each = toset(["blue", "green"])

  name     = each.key
  replicas = 2
}

module "shared" {
  source = "./modules/naming"
  prefix = "shared"
}

output "app_members" {
  value = { for k, m in module.app : k => m.members }
}

output "shared_name" {
  value = module.shared.name
}
