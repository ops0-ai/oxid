terraform {
  required_providers {
    local = {
      source  = "hashicorp/local"
      version = "2.9.1"
    }
    null = {
      source  = "hashicorp/null"
      version = "3.3.2"
    }
  }
}


check "file_present" {
  data "local_file" "f" {
    filename = "${path.module}/hello.txt"
  }

  assert {
    condition     = data.local_file.f.content == "hello\n"
    error_message = "unexpected content"
  }
}

resource "null_resource" "a" {}
