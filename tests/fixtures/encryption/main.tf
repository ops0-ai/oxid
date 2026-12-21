resource "terraform_data" "a" {
  input = "hello"
}

resource "terraform_data" "b" {
  count = 2
  input = { index = count.index, from = terraform_data.a.output }
}

output "greeting" {
  value = terraform_data.a.output
}

output "secret" {
  value     = "s3cr3t"
  sensitive = true
}
