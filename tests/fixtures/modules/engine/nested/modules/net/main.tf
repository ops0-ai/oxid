variable "prefix" {}

resource "random_id" "id" {
  byte_length = 4
  prefix      = "${var.prefix}-"
}

output "id" {
  value = random_id.id.hex
}

resource "local_file" "f" {
  filename = "${path.module}/out-${var.prefix}.txt"
  content  = random_id.id.hex
}
