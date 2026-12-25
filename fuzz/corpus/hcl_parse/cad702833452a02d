variable "names" {
  default = ["a"]
}

resource "null_resource" "cnt" {
  count = 2
}

resource "null_resource" "keep" {
  triggers = { a = "2", b = "3" }
}

resource "terraform_data" "trig" {
  input            = "two"
  triggers_replace = "x"
}

resource "null_resource" "rtb" {
  triggers   = { t = "2" }
  depends_on = [null_resource.keep]
  lifecycle {
    replace_triggered_by = [terraform_data.trig.output, null_resource.cnt[0]]
  }
}

moved {
  from = null_resource.m1
  to   = null_resource.m2
}

resource "null_resource" "m2" {}

moved {
  from = null_resource.into
  to   = module.app["a"].null_resource.into
}

moved {
  from = null_resource.lost
  to   = null_resource.found
}

removed {
  from = null_resource.forgetme
  lifecycle {
    destroy = false
  }
}

data "local_file" "late" {
  filename = "${path.module}/${null_resource.keep.id}.txt"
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

output "late" {
  value       = data.local_file.late.content
  description = "read at apply"
  depends_on  = [null_resource.rtb]
}

output "keepid" {
  value = null_resource.keep.id
}
