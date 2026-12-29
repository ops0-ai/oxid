terraform {
  encryption {
    key_provider "pbkdf2" "k" {
      passphrase = "base-passphrase-0123456789"
    }
    method "aes_gcm" "m" {
      keys = key_provider.pbkdf2.k
    }
    state {
      method   = method.aes_gcm.m
      enforced = true
    }
  }
}
resource "terraform_data" "r" {
  input = "x"
}
