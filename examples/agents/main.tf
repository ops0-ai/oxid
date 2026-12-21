# One workspace, two AI agents. Local providers only: nothing leaves this machine.

terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "3.7.2" }
    time   = { source = "hashicorp/time", version = "0.13.1" }
  }
}

variable "token_version" {
  type    = number
  default = 1
}

variable "cache_size" {
  type    = string
  default = "small"
}

# Agent A's area: the API token. The sleep stands in for a slow real-world rotation.
resource "time_sleep" "token_rotation" {
  create_duration = "5s"
  triggers        = { version = var.token_version }
}

resource "random_password" "api_token" {
  length  = 24
  special = false
  keepers = { version = time_sleep.token_rotation.triggers["version"] }
}

# Agent B's area: the cache, also slow to create.
resource "time_sleep" "cache_warmup" {
  create_duration = "5s"
}

resource "terraform_data" "cache" {
  input      = var.cache_size
  depends_on = [time_sleep.cache_warmup]
}

# Reads both: a saved plan for it goes stale when either changes.
resource "terraform_data" "app_config" {
  input = {
    cache         = terraform_data.cache.output
    token_version = random_password.api_token.keepers["version"]
  }
}
