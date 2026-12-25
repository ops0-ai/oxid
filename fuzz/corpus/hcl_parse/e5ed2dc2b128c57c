terraform {
  required_providers {
    null = { source = "hashicorp/null" }
  }
}

variable "v" { default = "a" }
variable "m" { default = { a = { b = 1 } } }
variable "l" { default = [1, 2] }
locals { l = "x" }
resource "null_resource" "x" {}
resource "null_resource" "c" { count = 2 }
resource "null_resource" "f" { for_each = toset(["k"]) }
data "null_data_source" "d" { inputs = { a = "b" } }

data "local_file" "lf" {
  filename   = "${path.module}/main.tf"
  depends_on = [null_resource.f]
}
module "c" { source = "./m" }
module "cc" {
  source = "./m"
  count  = 2
}
module "fe" {
  source   = "./m"
  for_each = toset(["k"])
  i        = each.key
}
output "r01" { value = var.v }
output "r02" { value = var.m.a.b }
output "r03" { value = var.l[0] }
output "r04" { value = local.l }
output "r05" { value = null_resource.x.id }
output "r06" { value = null_resource.x }
output "r07" { value = null_resource.c[0].id }
output "r08" { value = null_resource.c[1] }
output "r09" { value = null_resource.c[*].id }
output "r10" { value = null_resource.f["k"].id }
output "r11" { value = data.null_data_source.d.outputs }
output "r12" { value = data.null_data_source.d.outputs["a"] }
output "r13" { value = module.c.o }
output "r14" { value = module.c }
output "r15" { value = module.cc[0].o }
output "r16" { value = module.cc[1] }
output "r17" { value = module.fe["k"].o }
output "r18" { value = module.cc[*].o }
output "r19" { value = "${var.v}-${local.l}-${var.v}" }
output "r20" { value = join(",", [var.v, null_resource.x.id, var.v]) }
output "r21" { value = path.module }
output "r22" { value = terraform.workspace }
output "r23" { value = [for k, v in var.m : v if k != var.v] }
output "r25" { value = { k = var.v, (local.l) = 1 } }
output "r26" { value = ["a", 1] }
output "r27" { value = { a = 1 } }
output "r28" { value = null_resource.c[var.l[0]].id }
output "r29" { value = "lit" }
output "r30" { value = 3 }
output "r31" { value = null }
output "r32" { value = tolist(["a"]) }
output "r33" { value = "%{ if var.v == "a" }y%{ endif }" }
output "r36" {
  value = <<EOT
heredoc ${var.v}
EOT
}
output "r37" { value = jsonencode({}) }
output "r38" { value = jsonencode([]) }
variable "anyv" {
  type    = any
  default = 1
}
