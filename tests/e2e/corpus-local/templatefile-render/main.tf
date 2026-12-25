resource "terraform_data" "a" {
  input = templatefile("${path.module}/t.tftpl", { names = ["a", "b"], port = 80 })
}
