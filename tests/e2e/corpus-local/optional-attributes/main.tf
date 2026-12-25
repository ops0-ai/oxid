variable "svc" {
  type = object({
    name    = string
    port    = optional(number, 8080)
    tags    = optional(map(string), {})
    enabled = optional(bool)
  })
  default = { name = "web" }
}

resource "terraform_data" "a" {
  input = var.svc
}
