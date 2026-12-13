pub mod json_parser;
pub mod parser;

use std::collections::HashMap;
use std::path::Path;

use anyhow::{Context, Result};

use crate::config::types::{Expression, Value, WorkspaceConfig};

/// Parse all .tf and .tf.json files in a directory into a unified WorkspaceConfig.
/// A single `.tf`/`.tf.json` file is loaded alone, with the `.tfvars` of its directory.
pub fn parse_directory(path: &Path) -> Result<WorkspaceConfig> {
    let mut workspace = WorkspaceConfig::default();

    let (dir, all_entries): (&Path, Vec<std::path::PathBuf>) = match path.is_file() {
        true => (
            path.parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
            vec![path.to_path_buf()],
        ),
        false => (
            path,
            std::fs::read_dir(path)
                .with_context(|| format!("Failed to read directory: {}", path.display()))?
                .filter_map(|e| e.ok())
                .map(|e| e.path())
                .collect(),
        ),
    };

    // Collect .tf files (native HCL)
    let mut tf_files: Vec<std::path::PathBuf> = all_entries
        .iter()
        .filter(|p| p.extension().map(|e| e == "tf").unwrap_or(false))
        .cloned()
        .collect();
    tf_files.sort();

    // Collect .tf.json files
    let mut tf_json_files: Vec<std::path::PathBuf> = all_entries
        .iter()
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .map(|n| n.ends_with(".tf.json"))
                .unwrap_or(false)
        })
        .cloned()
        .collect();
    tf_json_files.sort();

    if tf_files.is_empty() && tf_json_files.is_empty() {
        anyhow::bail!(
            "No .tf or .tf.json files found in directory: {}",
            dir.display()
        );
    }

    // Parse .tf files first, then .tf.json files (matches Terraform behavior)
    for file in &tf_files {
        tracing::debug!("Parsing HCL file: {}", file.display());
        let content = std::fs::read_to_string(file)?;
        let partial = parser::parse_hcl(&content, file)?;
        merge_workspace(&mut workspace, partial);
    }

    for file in &tf_json_files {
        tracing::debug!("Parsing tf.json file: {}", file.display());
        let content = std::fs::read_to_string(file)?;
        let partial = json_parser::parse_tf_json(&content, file)?;
        merge_workspace(&mut workspace, partial);
    }

    workspace.resolve_provider_sources();

    // Load .tfvars files and apply them to variable defaults.
    // Precedence (highest to lowest):
    //   1. TF_VAR_xxx environment variables
    //   2. terraform.tfvars (if present)
    //   3. *.auto.tfvars (alphabetical)
    //   4. Variable defaults from .tf files
    let tfvars = load_tfvars(dir)?;
    apply_tfvars(&mut workspace, &tfvars);

    // Apply TF_VAR_xxx environment variables (highest precedence)
    apply_env_vars(&mut workspace)?;

    Ok(workspace)
}

/// Load variable values from .tfvars files in the directory.
fn load_tfvars(dir: &Path) -> Result<HashMap<String, Expression>> {
    let mut values = HashMap::new();

    // Load terraform.tfvars if present
    let default_tfvars = dir.join("terraform.tfvars");
    if default_tfvars.exists() {
        tracing::info!("Loading {}", default_tfvars.display());
        let parsed = parse_tfvars_file(&default_tfvars)?;
        values.extend(parsed);
    }

    // Load *.auto.tfvars files (alphabetical order)
    let entries = std::fs::read_dir(dir)?;
    let mut auto_files: Vec<std::path::PathBuf> = entries
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .map(|n| n.ends_with(".auto.tfvars"))
                .unwrap_or(false)
        })
        .collect();
    auto_files.sort();

    for file in &auto_files {
        tracing::info!("Loading {}", file.display());
        let parsed = parse_tfvars_file(file)?;
        values.extend(parsed);
    }

    Ok(values)
}

/// Parse a single .tfvars file into a map of variable name → Expression.
/// .tfvars files are HCL-formatted key-value assignments.
fn parse_tfvars_file(path: &Path) -> Result<HashMap<String, Expression>> {
    let content =
        std::fs::read_to_string(path).context(format!("Failed to read {}", path.display()))?;
    let body: hcl::Body =
        hcl::from_str(&content).context(format!("Failed to parse {}", path.display()))?;

    let mut values = HashMap::new();
    for attr in body.attributes() {
        let name = attr.key().to_string();
        let expr = parser::hcl_expr_to_expression(attr.expr())
            .with_context(|| format!("{}: variable `{}`", path.display(), name))?;
        values.insert(name, expr);
    }

    Ok(values)
}

/// Apply tfvars values to workspace variables by overriding their defaults.
fn apply_tfvars(workspace: &mut WorkspaceConfig, tfvars: &HashMap<String, Expression>) {
    for var in &mut workspace.variables {
        if let Some(value) = tfvars.get(&var.name) {
            // As in Terraform, null for a `nullable = false` variable means its default
            // (none: the null is refused when variables are evaluated).
            if !var.nullable && var.default.is_some() && *value == Expression::Literal(Value::Null)
            {
                continue;
            }
            var.default = Some(value.clone());
        }
    }
}

/// Apply TF_VAR_xxx environment variables to workspace variables. As in Terraform, the
/// value is a raw string unless the variable has a collection, structural or `any` type,
/// when it is parsed as an HCL expression (`TF_VAR_ids='["a","b"]'`).
fn apply_env_vars(workspace: &mut WorkspaceConfig) -> Result<()> {
    for var in &mut workspace.variables {
        let env_key = format!("TF_VAR_{}", var.name);
        if let Ok(env_val) = std::env::var(&env_key) {
            let structural = var.var_type.as_deref().is_some_and(|t| {
                ["list", "set", "map", "object", "tuple", "any"]
                    .iter()
                    .any(|k| t.trim_start().starts_with(k))
            });
            var.default = Some(if structural {
                parser::parse_expression_str(&env_val)
                    .with_context(|| format!("{}: invalid value", env_key))?
            } else {
                Expression::Literal(Value::String(env_val))
            });
        }
    }
    Ok(())
}

/// Merge a partial workspace config into the main one.
fn merge_workspace(main: &mut WorkspaceConfig, partial: WorkspaceConfig) {
    main.providers.extend(partial.providers);
    main.resources.extend(partial.resources);
    main.data_sources.extend(partial.data_sources);
    main.modules.extend(partial.modules);
    main.variables.extend(partial.variables);
    main.outputs.extend(partial.outputs);
    main.locals.extend(partial.locals);

    if main.terraform_settings.is_none() {
        main.terraform_settings = partial.terraform_settings;
    } else if let Some(partial_tf) = partial.terraform_settings {
        if let Some(ref mut main_tf) = main.terraform_settings {
            main_tf
                .required_providers
                .extend(partial_tf.required_providers);
            if main_tf.required_version.is_none() {
                main_tf.required_version = partial_tf.required_version;
            }
            if main_tf.backend.is_none() {
                main_tf.backend = partial_tf.backend;
            }
        }
    }
}
