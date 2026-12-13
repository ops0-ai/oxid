use std::path::Path;

use anyhow::Result;

use crate::config::types::WorkspaceConfig;

/// Detection result for config format.
#[derive(Debug, PartialEq)]
pub enum ConfigMode {
    Hcl,
    Yaml,
}

/// HCL when the path has .tf or .tf.json files (other files, such as a stray .yaml, are not
/// read, as in Terraform); otherwise YAML.
pub fn detect_mode(path: &Path) -> ConfigMode {
    match has_tf_files(path) {
        true => ConfigMode::Hcl,
        false => ConfigMode::Yaml,
    }
}

/// Load configuration from a path, auto-detecting the format.
///
/// - If .tf files exist → HCL mode (parse .tf files into WorkspaceConfig)
/// - Otherwise → YAML mode (parse .yaml/.yml into WorkspaceConfig)
pub fn load_workspace(path: &Path) -> Result<WorkspaceConfig> {
    let mut workspace = load_any(path)?;
    let dir = match path.is_file() {
        true => path.parent().unwrap_or(Path::new(".")),
        false => path,
    };
    workspace.root_dir = match dir.as_os_str().is_empty() {
        true => ".".to_string(),
        false => dir.to_string_lossy().into_owned(),
    };
    // Nothing runs module contents yet: refuse instead of silently planning without them.
    if let Some(m) = workspace.modules.first() {
        anyhow::bail!(
            "module \"{}\": modules are not supported yet ({} module block(s) in the configuration)",
            m.name,
            workspace.modules.len()
        );
    }
    warn_required_version(&workspace);
    Ok(workspace)
}

/// The OpenTofu release whose language and behaviour oxid follows.
pub const OPENTOFU_LANGUAGE_VERSION: &str = "1.11.5";

/// `required_version` constrains the Terraform/OpenTofu CLI, which oxid is not, so it is not
/// enforced (that would refuse configs needing Terraform 1.12+); a constraint that OpenTofu
/// 1.11.5 does not meet is reported, since the config may use language oxid lacks.
fn warn_required_version(workspace: &WorkspaceConfig) {
    let Some(req) = workspace
        .terraform_settings
        .as_ref()
        .and_then(|t| t.required_version.as_deref())
    else {
        return;
    };
    let versions = [OPENTOFU_LANGUAGE_VERSION.to_string()];
    if crate::provider::registry::select_version(&versions, req, None).is_err() {
        eprintln!(
            "warning: required_version = \"{req}\" does not allow OpenTofu {OPENTOFU_LANGUAGE_VERSION}, \
             whose language oxid follows; oxid does not enforce it, so check that the \
             configuration needs nothing oxid lacks"
        );
    }
}

/// Whether `path` holds any configuration oxid would load.
pub fn has_config(path: &Path) -> bool {
    has_tf_files(path) || has_yaml_files(path)
}

fn load_any(path: &Path) -> Result<WorkspaceConfig> {
    let mode = detect_mode(path);

    match mode {
        ConfigMode::Hcl => {
            tracing::info!("Detected HCL mode (.tf files)");
            crate::hcl::parse_directory(path)
        }
        ConfigMode::Yaml => {
            tracing::info!("Detected YAML mode (.yaml files)");
            let yaml_config = crate::config::parser::load_config(&path.to_string_lossy())?;
            crate::config::yaml_converter::yaml_to_workspace(&yaml_config)
        }
    }
}

fn has_tf_files(path: &Path) -> bool {
    if path.is_file() {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        return path.extension().map(|e| e == "tf").unwrap_or(false) || name.ends_with(".tf.json");
    }
    if path.is_dir() {
        if let Ok(entries) = std::fs::read_dir(path) {
            return entries.filter_map(|e| e.ok()).any(|e| {
                let p = e.path();
                let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
                p.extension().map(|ext| ext == "tf").unwrap_or(false) || name.ends_with(".tf.json")
            });
        }
    }
    false
}

fn has_yaml_files(path: &Path) -> bool {
    if path.is_file() {
        return path
            .extension()
            .map(|e| e == "yaml" || e == "yml")
            .unwrap_or(false);
    }
    if path.is_dir() {
        if let Ok(entries) = std::fs::read_dir(path) {
            return entries.filter_map(|e| e.ok()).any(|e| {
                e.path()
                    .extension()
                    .map(|ext| ext == "yaml" || ext == "yml")
                    .unwrap_or(false)
            });
        }
    }
    false
}
