variable "tok" {
  type      = string
  ephemeral = true
  default   = "s3cr3t"
}
locals { l = upper(var.tok) }
# count may read an ephemeral value (section 4.1).
resource "terraform_data" "a" { count = length(local.l) > 0 ? 1 : 0 }
output "x" {
  value     = "ok"
}
