# Configuration the function corpus is evaluated in, by `tofu console` (scripts/gen-function-corpus.py)
# and by oxid (tests/functions_test.rs). Paths in the cases are relative to this directory.

# Unknown until apply: `terraform_data.u.output`.
resource "terraform_data" "u" {
  input = "x"
}

variable "s" {
  default   = "secret"
  sensitive = true
}

variable "sl" {
  default   = ["a", "b"]
  sensitive = true
}

variable "n" {
  default   = 41
  sensitive = true
}

variable "short" {
  default   = "ab"
  sensitive = true
}

locals {
  m = { a = var.s, b = "pub" }
  l = ["pub", var.s]
  k = "x"
  nl = [{ a = ["x", "y"] }, { a = ["z", "w"] }]
  no = [{ a = { b = "x" } }, { a = { b = "z" } }]
}
