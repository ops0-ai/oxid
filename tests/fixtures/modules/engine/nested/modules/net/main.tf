variable "prefix" {}

resource "random_id" "id" {
  byte_length = 4
  prefix      = "${var.prefix}-"
}

output "id" {
  value = random_id.id.hex
}
