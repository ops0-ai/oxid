variable "names" {
  default = ["a", "b"]
}

resource "null_resource" "cnt" {
  count = 3
}

resource "null_resource" "gone" {}

resource "null_resource" "keep" {
  triggers = { a = "1" }
}

resource "terraform_data" "trig" {
  input            = "one"
  triggers_replace = "x"
}

resource "null_resource" "rtb" {
  triggers   = { t = "1" }
  depends_on = [null_resource.keep]
  lifecycle {
    replace_triggered_by = [terraform_data.trig.output, null_resource.cnt[0]]
  }
}

resource "null_resource" "m1" {}

resource "null_resource" "into" {}

resource "null_resource" "lost" {}

resource "null_resource" "forgetme" {
  triggers = { a = "b" }
}

module "net" {
  source = "./modules/net"
  count  = 11
  index  = count.index
}

module "app" {
  source   = "./modules/app"
  for_each = toset(var.names)
  name     = each.key
  ids      = module.net[*].id
}

module "old" {
  source = "./modules/leaf"
  in     = "x"
}

output "ids" {
  value = module.net[*].id
}

output "apps" {
  value = { for k, a in module.app : k => a.name }
}

output "secret" {
  value     = "s3cr3t"
  sensitive = true
}

output "dropme" {
  value = "x"
}

output "keepid" {
  value = null_resource.keep.id
}
