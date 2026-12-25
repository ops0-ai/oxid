variable "a" { type = string }
variable "pw" { type = string }
variable "n" {
  type     = string
  default  = "dflt"
  nullable = false
}
variable "o" {
  type    = object({ name = string, size = optional(number, 3) })
  default = { name = "d" }
}
variable "num" {
  type    = number
  default = 1
  validation {
    condition     = var.num > 0
    error_message = "num must be positive, got ${var.num}."
  }
}
variable "s" {
  type      = string
  default   = "sec"
  sensitive = true
}
variable "anything" {
  default = null
}

locals {
  l = "${var.a}-${var.n}"
}

module "inner" {
  source = "./inner"
  v      = "${var.a}!"
}

output "a" { value = var.a }
output "l" { value = local.l }
output "o" { value = var.o }
output "num" { value = var.num }
output "pw" {
  value     = var.pw
  sensitive = true
}
output "pwplain" { value = var.pw }
output "s" { value = var.s }
output "mod" { value = path.module }
output "root" { value = path.root }
output "ws" { value = terraform.workspace }
output "inner" { value = module.inner.v }
output "anything" { value = var.anything }
output "tpl" { value = templatefile("${path.module}/t.tpl", { items = ["p", "q"], name = var.a }) }
