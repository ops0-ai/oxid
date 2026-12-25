locals { t = "hello $${name}" }
output "a" { value = templatestring(local.t, { name = "w" }) }
