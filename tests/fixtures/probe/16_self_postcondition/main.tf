resource "terraform_data" "a" {
  input = "x"
  lifecycle {
    postcondition {
      condition     = self.input == "x"
      error_message = "bad"
    }
  }
}
