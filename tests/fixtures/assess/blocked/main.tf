# Blocked: a lock file whose version fails the constraint, an unsupported state encryption
# method and a construct apply refuses.
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "~> 3.0" }
  }
  encryption {
    key_provider "pbkdf2" "k" {
      passphrase = "a-passphrase-of-length"
    }
    method "aes_cbc" "m" {
      keys = key_provider.pbkdf2.k
    }
    state {
      method = method.aes_cbc.m
    }
  }
}

locals {
  gz = base64gzip("x")
}

resource "null_resource" "a" {
  triggers = { gz = local.gz }
}
