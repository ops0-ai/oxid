terraform {
  required_providers {
    null = {
      source  = "hashicorp/null"
      version = "3.3.2"
    }
  }
}


variable "envs" {
  type    = map(string)
  default = { dev = "d", prod = "p" }
}

provider "null" {
  alias    = "e"
  for_each = var.envs
}

resource "null_resource" "a" {
  for_each = var.envs
  provider = null.e[each.key]
  triggers = { short = each.value }
}
