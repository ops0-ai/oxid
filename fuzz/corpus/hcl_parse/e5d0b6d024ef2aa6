# Calls cloudposse/terraform-null-label 0.25.0, vendored unchanged under modules/label
# (Apache-2.0, see its LICENSE). Its main.tf breaks a conditional across lines inside an
# object `for`, which hcl-edit before 0.10.1 rejected.

module "label" {
  source           = "./modules/label"
  namespace        = "eg"
  stage            = "prod"
  name             = "app"
  attributes       = ["Blue", "blue", "x!y"]
  delimiter        = "-"
  label_value_case = "title"
  tags             = { Team = "core" }
  descriptor_formats = {
    stack = { format = "%v/%v", labels = ["stage", "name"] }
  }
}

module "child" {
  source     = "./modules/label"
  context    = module.label.context
  name       = "db"
  attributes = ["replica"]
}
