variable "secret" {
  type      = string
  ephemeral = true
}

resource "terraform_data" "a" {
  input = "uses-no-secret"
}
