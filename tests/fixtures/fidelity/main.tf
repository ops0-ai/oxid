# The configuration each engine's fixture state is written from (generate.sh): count, for_each,
# a sensitive value, attributes a provider's schema marks sensitive (random_password,
# local_sensitive_file), a tainted object, provider private data and create_before_destroy. None
# of the local providers (null, local, random) has resource identity or write-only attributes
# yet, so no fixture holds them; `fidelity_test` crafts identity. No
# engine leaves a deposed object here (a destroy-time provisioner does not run for one), so
# `crafted/deposed.tfstate` holds one, in the form both write.
terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.1.1" }
    random = { source = "hashicorp/random", version = "3.6.3" }
    local  = { source = "hashicorp/local", version = "2.5.2" }
  }
}

variable "gen" {
  default = "1"
}

variable "secret" {
  default   = "fixture-secret-value"
  sensitive = true
}

resource "terraform_data" "c" {
  count = 2
  input = "c${count.index}"
}

resource "terraform_data" "e" {
  for_each = toset(["a", "b"])
  input    = each.key
}

resource "terraform_data" "s" {
  input = var.secret
}

resource "terraform_data" "t" {
  input = "t"
}

resource "random_password" "pw" {
  length = 16
}

resource "local_sensitive_file" "f" {
  filename = "${path.module}/secret.txt"
  content  = random_password.pw.result
}

resource "null_resource" "p" {
  triggers = { k = "v" }
}

resource "terraform_data" "d" {
  input            = var.gen
  triggers_replace = var.gen
  lifecycle {
    create_before_destroy = true
  }
}

output "o" {
  value = terraform_data.c[0].output
}

output "obj" {
  value = { a = 1, b = [true, false] }
}

output "so" {
  value     = var.secret
  sensitive = true
}
