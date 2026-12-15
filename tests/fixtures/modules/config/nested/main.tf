variable "greeting" {
  default = "from-default"
}

module "a" {
  source = "./modules/a"
  name   = var.greeting
}
