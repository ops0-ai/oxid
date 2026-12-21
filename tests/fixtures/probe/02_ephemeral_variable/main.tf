variable "tok" {
  type      = string
  ephemeral = true
  default   = "s3cr3t"
}
locals { l = upper(var.tok) }
output "x" {
  value     = "ok"
}
