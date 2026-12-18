module "label" {
  source  = "cloudposse/label/null"
  version = "0.25.0"

  namespace  = "ox"
  stage      = "dev"
  name       = "compat"
  attributes = ["a", "b"]
  tags       = { Project = "oxid-compat" }
}

module "child_label" {
  source  = "cloudposse/label/null"
  version = "0.25.0"

  context    = module.label.context
  attributes = ["child"]
  delimiter  = "_"
}

output "id" { value = module.label.id }
output "tags" { value = module.label.tags }
output "child_id" { value = module.child_label.id }
output "child_context" { value = module.child_label.normalized_context }
