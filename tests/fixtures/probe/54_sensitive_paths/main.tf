variable "pw" {
  default   = "hunter2"
  sensitive = true
}
resource "terraform_data" "a" {
  input = { k = upper(var.pw), plain = "p", l = [var.pw, "x"] }
}
resource "terraform_data" "b" {
  for_each = toset(["a"])
  input = "${each.key}-${base64encode(var.pw)}"
}
output "o" {
  value = terraform_data.a.input.plain
}
