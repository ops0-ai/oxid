# Accepted parity fixture (design 0010, 8.4): built-in terraform_data only, so neither engine
# downloads a provider; count, for_each, a local module and a sensitive variable.
variable "secret" {
  type      = string
  sensitive = true
  default   = "not-a-secret"
}

variable "greeting" {
  type    = string
  default = "hello"
}

resource "terraform_data" "counted" {
  count = 2
  input = "${var.greeting}-${count.index}"
}

resource "terraform_data" "each" {
  for_each = toset(["a", "b"])
  input    = { key = each.key, first = terraform_data.counted[0].output }
}

resource "terraform_data" "secret" {
  input = var.secret
}

module "child" {
  source = "./modules/child"
  name   = var.greeting
}

output "child" {
  value = module.child.out
}

output "secret" {
  value     = var.secret
  sensitive = true
}
