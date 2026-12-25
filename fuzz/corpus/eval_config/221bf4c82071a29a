module "files" {
  source  = "hashicorp/dir/template"
  version = "1.0.2"

  base_dir      = "${path.module}/files"
  template_vars = { name = "oxid" }
}

output "files" { value = module.files.files }
output "content_types" { value = { for k, f in module.files.files : k => f.content_type } }
