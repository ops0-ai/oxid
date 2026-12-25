# Module evaluation (design 0002, T4): every value modules_eval_test.rs checks was recorded with
# `tofu console` (OpenTofu 1.11.5) in this directory.
variable "pw" {
  type      = string
  default   = "hunter2"
  sensitive = true
}

locals {
  names = ["a", "b"]
}

module "c" {
  source = "./modules/c"
  a      = "x"
  pw     = var.pw
  n      = null
  o      = { name = "z" }
  num    = "5"
}

module "cnt" {
  source = "./modules/c"
  count  = 2
  a      = "c${count.index}"
  pw     = "p"
}

module "fe" {
  source   = "./modules/c"
  for_each = { k1 = "v1", k2 = "v2" }
  a        = each.value
  pw       = each.key
}

module "chain" {
  source = "./modules/c"
  a      = module.c.l
  pw     = module.fe["k1"].a
}
