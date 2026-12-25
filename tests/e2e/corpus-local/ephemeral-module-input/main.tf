variable "secret" {
  type      = string
  ephemeral = true
  default   = "s3cret"
}

module "m" {
  source = "./m"
  secret = var.secret
}
