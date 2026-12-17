use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use crate::config::module_source;
use crate::config::types::{Expression, ModuleRef, Value, WorkspaceConfig};

/// Detection result for config format.
#[derive(Debug, PartialEq)]
pub enum ConfigMode {
    Hcl,
    Yaml,
}

/// HCL when the path has .tf, .tf.json, .tofu or .tofu.json files (other files, such as a stray .yaml, are not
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
///
/// Module calls are refused: nothing runs module contents yet. Debug builds skip that
/// refusal with `OXID_TEST_FAULT=allow-modules:load`, for tests of the tracks building it.
pub fn load_workspace(path: &Path) -> Result<WorkspaceConfig> {
    load(path, !crate::executor::test_fault("allow-modules", "load"))
}

/// [`load_workspace`] without the refusal of module calls: the configuration with the
/// modules it calls loaded into each `ModuleRef::child`, recursively.
pub fn load_tree(path: &Path) -> Result<WorkspaceConfig> {
    load(path, false)
}

/// How deep module calls may nest.
const MAX_MODULE_DEPTH: usize = 64;

fn load(path: &Path, refuse_modules: bool) -> Result<WorkspaceConfig> {
    let mut workspace = load_any(path)?;
    let dir = match path.is_file() {
        true => path.parent().unwrap_or(Path::new(".")),
        false => path,
    };
    workspace.root_dir = match dir.as_os_str().is_empty() {
        true => ".".to_string(),
        false => dir.to_string_lossy().into_owned(),
    };
    if let Some(m) = workspace.modules.first() {
        if refuse_modules {
            anyhow::bail!(
                "module \"{}\": modules are not supported yet ({} module block(s) in the configuration)",
                m.name,
                workspace.modules.len()
            );
        }
        if detect_mode(path) == ConfigMode::Yaml {
            anyhow::bail!(
                "module \"{}\": modules in YAML configurations are not supported",
                m.name
            );
        }
        let root_dir = PathBuf::from(&workspace.root_dir);
        let root = root_dir
            .canonicalize()
            .with_context(|| format!("reading {}", root_dir.display()))?;
        load_children(&mut workspace, &root_dir, "", None, &mut vec![root])?;
    }
    refuse_unsupported(&workspace, "")?;
    warn_required_version(&workspace);
    warn_provider_meta(&workspace, "");
    Ok(workspace)
}

/// Load the child of every module call in `workspace` (the module at `dir` and
/// `module_path`, in the remote package at `package_root` if any), recursively. `stack` holds
/// the canonical directories being loaded, the root's first, to refuse a cycle.
fn load_children(
    workspace: &mut WorkspaceConfig,
    dir: &Path,
    module_path: &str,
    package_root: Option<&Path>,
    stack: &mut Vec<PathBuf>,
) -> Result<()> {
    let root_dir = workspace.root_dir.clone();
    for m in &mut workspace.modules {
        let addr = match module_path {
            "" => format!("module.{}", m.name),
            parent => format!("{parent}.module.{}", m.name),
        };
        // The modules.json key: call names joined by `.`.
        let key = addr
            .strip_prefix("module.")
            .unwrap_or(&addr)
            .replace(".module.", ".");
        let (child_dir, child_package) =
            module_source::resolve_module(&m.source, m.version.as_deref(), dir, package_root, &key)
                .with_context(|| addr.clone())?;
        m.dir = child_dir;
        let canonical = m
            .dir
            .canonicalize()
            .ok()
            .filter(|d| d.is_dir())
            .with_context(|| {
                format!(
                    "{addr}: source \"{}\": no module directory at {}",
                    module_source::redact(&m.source),
                    m.dir.display()
                )
            })?;
        if stack.contains(&canonical) {
            anyhow::bail!(
                "{addr}: source \"{}\": module cycle: {} is already being loaded by a caller",
                module_source::redact(&m.source),
                m.dir.display()
            );
        }
        if stack.len() > MAX_MODULE_DEPTH {
            anyhow::bail!("{addr}: module calls nest deeper than {MAX_MODULE_DEPTH}");
        }
        let mut child = crate::hcl::parse_module_dir(&m.dir).with_context(|| addr.clone())?;
        check_arguments(m, &child).with_context(|| addr.clone())?;
        child.root_dir = root_dir.clone();
        stack.push(canonical);
        load_children(&mut child, &m.dir, &addr, child_package.as_deref(), stack)?;
        stack.pop();
        m.child = Some(Box::new(child));
    }
    Ok(())
}

/// The arguments of the call `m` against the variables of its module `child`, as OpenTofu checks
/// them before evaluating: a variable without a default needs an argument, and every argument
/// needs a variable.
fn check_arguments(m: &ModuleRef, child: &WorkspaceConfig) -> Result<()> {
    let declared = |name: &str| child.variables.iter().any(|v| v.name == name);
    if let Some(v) = child
        .variables
        .iter()
        .find(|v| v.default.is_none() && !m.variables.contains_key(&v.name))
    {
        anyhow::bail!(
            "Missing required argument: The argument \"{}\" is required, but no definition was \
             found.",
            v.name
        );
    }
    let mut args: Vec<&String> = m.variables.keys().collect();
    args.sort();
    if let Some(a) = args.into_iter().find(|a| !declared(a)) {
        anyhow::bail!("Unsupported argument: An argument named \"{a}\" is not expected here.");
    }
    Ok(())
}

/// Refuse, in `workspace` and the modules it calls, what oxid parses but does not run yet,
/// rather than plan without it (design 0002, section 8).
fn refuse_unsupported(workspace: &WorkspaceConfig, module_path: &str) -> Result<()> {
    let at = match module_path {
        "" => String::new(),
        m => format!("{m}: "),
    };
    for v in &workspace.variables {
        let declared = match v.from_input {
            true => &v.config_default,
            false => &v.default,
        };
        if !v.nullable && declared == &Some(Expression::Literal(Value::Null)) {
            anyhow::bail!(
                "{at}variable \"{}\": Invalid default value for variable: A null default value \
                 is not valid when nullable=false.",
                v.name
            );
        }
    }
    if !workspace.moved.is_empty() {
        anyhow::bail!("{at}`moved` blocks are not supported yet");
    }
    if !workspace.removed.is_empty() {
        anyhow::bail!("{at}`removed` blocks are not supported yet");
    }
    for (r, data) in workspace
        .resources
        .iter()
        .map(|r| (r, ""))
        .chain(workspace.data_sources.iter().map(|r| (r, "data.")))
    {
        let addr = format!("{data}{}.{}", r.resource_type, r.name);
        let lc = &r.lifecycle;
        if !lc.preconditions.is_empty() || !lc.postconditions.is_empty() {
            anyhow::bail!(
                "{at}{addr}: lifecycle precondition and postcondition blocks are not supported yet"
            );
        }
        if !lc.replace_triggered_by.is_empty() {
            anyhow::bail!("{at}{addr}: lifecycle.replace_triggered_by is not supported yet");
        }
        if let Some(p) = lc.ignore_changes.iter().find(|p| p.contains(['.', '['])) {
            anyhow::bail!(
                "{at}{addr}: lifecycle.ignore_changes: only top-level attribute names are supported yet, got `{p}`"
            );
        }
    }
    for m in &workspace.modules {
        if let Some(child) = &m.child {
            let addr = match module_path {
                "" => format!("module.{}", m.name),
                parent => format!("{parent}.module.{}", m.name),
            };
            refuse_unsupported(child, &addr)?;
        }
    }
    Ok(())
}

/// The map keys in `v` (not inside nested expressions, which `walk` reaches) that are templates.
pub(crate) fn template_keys(v: &Value, out: &mut Vec<String>) {
    match v {
        Value::List(items) => items.iter().for_each(|i| template_keys(i, out)),
        Value::Map(entries) => {
            for (k, i) in entries {
                if k.contains("${") || k.contains("%{") {
                    out.push(k.clone());
                }
                template_keys(i, out);
            }
        }
        _ => {}
    }
}

/// `provider_meta` is accepted but its values are not sent to providers: say so, once per module.
fn warn_provider_meta(workspace: &WorkspaceConfig, module_path: &str) {
    if workspace
        .terraform_settings
        .as_ref()
        .is_some_and(|t| t.provider_meta)
    {
        let at = match module_path {
            "" => String::new(),
            m => format!("{m}: "),
        };
        eprintln!(
            "warning: {at}terraform.provider_meta is ignored: oxid does not send it to providers"
        );
    }
    for m in &workspace.modules {
        if let Some(child) = &m.child {
            let addr = match module_path {
                "" => format!("module.{}", m.name),
                parent => format!("{parent}.module.{}", m.name),
            };
            warn_provider_meta(child, &addr);
        }
    }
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
    let is_config = |p: &Path| {
        p.file_name()
            .and_then(|n| n.to_str())
            .is_some_and(crate::hcl::is_config_file)
    };
    if path.is_file() {
        return is_config(path);
    }
    if path.is_dir() {
        if let Ok(entries) = std::fs::read_dir(path) {
            return entries.filter_map(|e| e.ok()).any(|e| is_config(&e.path()));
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
