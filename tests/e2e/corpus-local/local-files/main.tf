terraform {
  required_providers {
    local = {
      source  = "hashicorp/local"
      version = "2.9.1"
    }
  }
}


resource "local_file" "a" {
  filename = "${path.module}/out/a.txt"
  content  = "hello ${upper("corpus")}\n"
}

resource "local_sensitive_file" "b" {
  filename        = "${path.module}/out/b.txt"
  content         = "secret"
  file_permission = "0600"
}

data "local_file" "in" {
  filename = "${path.module}/in.txt"
}

output "in" {
  value = trimspace(data.local_file.in.content)
}
