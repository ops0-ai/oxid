locals {
  items = { a = 1, b = 2, c = 3 }
  odd   = { for k, v in local.items : k => v if v % 2 == 1 }
  list  = [for k in sort(keys(local.items)) : upper(k)]
  group = { for k, v in local.items : (v > 1 ? "big" : "small") => k... }
}

resource "terraform_data" "a" {
  for_each = local.odd
  input    = { key = each.key, list = local.list, group = local.group }
}
