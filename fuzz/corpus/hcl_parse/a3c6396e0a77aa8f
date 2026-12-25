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

# Typed variables: the default is converted to the type, with `optional` defaults applied.
variable "ln" {
  type    = list(number)
  default = [1, "2"]
}

variable "ss" {
  type    = set(string)
  default = ["b", "a", "b"]
}

variable "mn" {
  type    = map(number)
  default = { a = 1, b = "2" }
}

variable "obj" {
  type = object({
    a = string
    b = optional(number, 7)
    c = optional(list(string))
    d = optional(object({ e = optional(string, "x") }), {})
  })
  default = { a = "x" }
}

variable "objs" {
  type    = list(object({ name = string, size = optional(number, 1) }))
  default = [{ name = "a" }, { name = "b", size = 3 }]
}
