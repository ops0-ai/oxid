variable "names" {
  default = ["x", "y"]
}

module "net" {
  source = "./modules/net"
  count  = 2
  prefix = "n${count.index}"
}

module "app" {
  source   = "./modules/app"
  for_each = toset(var.names)
  name     = each.key
  net_ids  = module.net[*].id
}

output "ids" {
  value = module.net[*].id
}

output "apps" {
  value = { for k, a in module.app : k => a.name }
}
