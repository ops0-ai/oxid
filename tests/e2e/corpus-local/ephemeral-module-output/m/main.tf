terraform {
  required_providers {
    random = {
      source  = "hashicorp/random"
      version = "3.9.1"
    }
  }
}


ephemeral "random_password" "p" {
  length = 12
}

output "secret" {
  value     = ephemeral.random_password.p.result
  ephemeral = true
}
