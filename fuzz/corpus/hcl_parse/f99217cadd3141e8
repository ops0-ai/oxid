terraform {
  required_providers {
    terraform = { source = "terraform.io/builtin/terraform" }
  }
}
output "a" { value = provider::terraform::encode_tfvars({ x = 1, y = "s" }) }
output "b" { value = provider::terraform::decode_tfvars("x = 1") }
output "c" { value = provider::terraform::encode_expr([1, "a"]) }
