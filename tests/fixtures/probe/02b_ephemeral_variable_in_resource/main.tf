variable "tok" {
  type      = string
  ephemeral = true
  default   = "s3cr3t"
}
resource "terraform_data" "a" { input = var.tok }
