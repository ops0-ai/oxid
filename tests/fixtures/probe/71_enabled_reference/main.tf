resource "terraform_data" "a" {
  input = "x"
  lifecycle { enabled = false }
}
output "o" { value = terraform_data.a == null ? "null" : "set" }
