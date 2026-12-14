# Credential-free fixture for checking run.sh and the RPC counter without AWS:
#   BENCH_SRC=bench/aws-fair/selftest REAL_AWS=0 ROUNDS=1 COOL_STEP=0 COOL_ENGINE=0 COOL_ROUND=0 \
#     bench/aws-fair/run.sh selftest
# 20 resources; TF_VAR_rev=2 replaces null_resource.b[0] and b[1] (see expect.env).
terraform {
  required_providers {
    null   = { source = "registry.terraform.io/hashicorp/null", version = "3.2.4" }
    random = { source = "registry.terraform.io/hashicorp/random", version = "3.7.2" }
  }
}

variable "prefix" {
  type = string
}

variable "rev" {
  type    = string
  default = "1"
}

resource "random_id" "a" {
  count       = 10
  byte_length = 4
  prefix      = "${var.prefix}-"
}

resource "null_resource" "b" {
  count    = 10
  triggers = { id = random_id.a[count.index].hex, rev = count.index < 2 ? var.rev : "1" }
}
