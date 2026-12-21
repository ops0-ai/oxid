variable "min" { default = 5 }
variable "n" {
  default = 3
  validation {
    condition     = var.n >= var.min
    error_message = "n must be >= min (${var.min})"
  }
}
