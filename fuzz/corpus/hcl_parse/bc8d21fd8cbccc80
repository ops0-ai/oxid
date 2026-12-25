terraform {
  required_providers {
    local = { source = "hashicorp/local", version = "= 2.9.1" }
  }
}
check "c" {
  data "local_file" "f" { filename = "${path.module}/nope.txt" }
  assert {
    condition     = data.local_file.f.content != ""
    error_message = "empty"
  }
}
resource "terraform_data" "a" { input = "x" }
