variable "token" {
  type      = string
  ephemeral = true
  default   = "not-a-secret"
}

locals {
  token_length = length(var.token)
}

resource "terraform_data" "a" {
  input = "plain"
}
