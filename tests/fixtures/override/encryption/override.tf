terraform {
  encryption {
    key_provider "pbkdf2" "k" {
      passphrase = "override-passphrase-0123456789"
    }
    key_provider "pbkdf2" "k2" {
      passphrase = "second-passphrase-0123456789"
    }
    method "aes_gcm" "m2" {
      keys = key_provider.pbkdf2.k2
    }
    state {
      method = method.aes_gcm.m2
      fallback {
        method = method.aes_gcm.m
      }
    }
  }
}
