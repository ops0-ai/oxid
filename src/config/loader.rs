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

/// Load configuration from a path, auto-detecting the format, with the modules it calls loaded
/// into each `ModuleRef::child`, recursively.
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
    if let Some(m) = workspace.modules.first() {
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
    warn_provider_meta(&workspace);
    warn_encryption(&workspace);
    Ok(workspace)
}

/// How deep module calls may nest.
const MAX_MODULE_DEPTH: usize = 64;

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
    if let Some(o) = (workspace.outputs.iter()).find(|o| o.ephemeral && module_path.is_empty()) {
        anyhow::bail!(
            "output \"{}\": Invalid output configuration: Root modules are not allowed to have \
             outputs defined as ephemeral",
            o.name
        );
    }
    if !module_path.is_empty() && !workspace.imports.is_empty() {
        anyhow::bail!(
            "{at}Invalid import configuration: An import block was detected in \"{module_path}\". \
             Import blocks are only allowed in the root module."
        );
    }
    refuse_enabled_with_repetition(workspace, &at)?;
    refuse_unbuilt(workspace, &at)?;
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

/// `lifecycle { enabled }` beside `count` or `for_each`, refused with OpenTofu's words.
fn refuse_enabled_with_repetition(workspace: &WorkspaceConfig, at: &str) -> Result<()> {
    let blocks = [
        ("resource", "resources", &workspace.resources),
        ("data", "data sources", &workspace.data_sources),
        ("ephemeral", "ephemeral resources", &workspace.ephemerals),
    ];
    let mut objects: Vec<(String, &str, bool, bool, bool)> = blocks
        .iter()
        .flat_map(|(kind, noun, list)| {
            list.iter().map(move |r| {
                (
                    format!("{kind} \"{}\" \"{}\"", r.resource_type, r.name),
                    *noun,
                    r.lifecycle.enabled.is_some(),
                    r.count.is_some(),
                    r.for_each.is_some(),
                )
            })
        })
        .collect();
    objects.extend(workspace.modules.iter().map(|m| {
        (
            format!("module \"{}\"", m.name),
            "module instances",
            m.enabled.is_some(),
            m.count.is_some(),
            m.for_each.is_some(),
        )
    }));
    for (what, noun, enabled, count, for_each) in objects {
        let verb = match noun {
            "module instances" => "should",
            _ => "may",
        };
        let (first, second) = match (enabled, count, for_each) {
            (true, true, _) => ("count", "enabled"),
            (true, _, true) => ("enabled", "for_each"),
            _ => continue,
        };
        anyhow::bail!(
            "{at}{what}: Invalid combination of \"{first}\" and \"{second}\": The \"{first}\" and \
             \"{second}\" meta-arguments are mutually-exclusive. Only one {verb} be used to be \
             explicit about the number of {noun} to be created."
        );
    }
    Ok(())
}

/// What oxid parses but does not run yet, refused before any command starts, so that no plan
/// or apply runs without it (design 0007, section 3: the refusal moves to the plan once the
/// track that builds each construct fills `refuse_unsupported` in the engine, and that track
/// deletes its line here).
fn refuse_unbuilt(workspace: &WorkspaceConfig, at: &str) -> Result<()> {
    let resource = |r: &crate::config::types::ResourceConfig, kind: &str| {
        format!("{at}{kind} \"{}\" \"{}\"", r.resource_type, r.name)
    };
    // Track C1 (provisioners, section 4.2).
    if let Some(r) = workspace
        .resources
        .iter()
        .find(|r| !r.provisioners.is_empty())
    {
        anyhow::bail!(
            "{}: provisioner blocks are not supported yet (provisioner \"{}\")",
            resource(r, "resource"),
            r.provisioners[0].provisioner_type
        );
    }
    if let Some(r) = workspace
        .removed
        .iter()
        .find(|r| !r.provisioners.is_empty())
    {
        anyhow::bail!(
            "{at}removed {{ from = {} }}: provisioner blocks are not supported yet",
            r.from
        );
    }
    // Tracks B and C1 (ephemeral values, section 4.1).
    if let Some(v) = workspace.variables.iter().find(|v| v.ephemeral) {
        anyhow::bail!(
            "{at}variable \"{}\": `ephemeral` is not supported yet",
            v.name
        );
    }
    if let Some(o) = workspace.outputs.iter().find(|o| o.ephemeral) {
        anyhow::bail!(
            "{at}output \"{}\": `ephemeral` is not supported yet",
            o.name
        );
    }
    // Track B (`enabled`, section 4.5).
    let enabled = [
        ("resource", &workspace.resources),
        ("data", &workspace.data_sources),
        ("ephemeral", &workspace.ephemerals),
    ]
    .into_iter()
    .find_map(|(kind, list)| {
        (list.iter())
            .find(|r| r.lifecycle.enabled.is_some())
            .map(|r| resource(r, kind))
    })
    .or_else(|| {
        (workspace.modules.iter())
            .find(|m| m.enabled.is_some())
            .map(|m| format!("{at}module \"{}\"", m.name))
    });
    if let Some(what) = enabled {
        anyhow::bail!("{what}: `lifecycle {{ enabled }}` is not supported yet");
    }
    // Tracks B and C2 (sections 4.3 and 4.4).
    if let Some(c) = workspace.checks.first() {
        anyhow::bail!(
            "{at}check \"{}\": `check` blocks are not supported yet",
            c.name
        );
    }
    if !workspace.imports.is_empty() {
        anyhow::bail!("{at}`import` blocks are not supported yet");
    }
    // Track B (ephemeral resources, section 4.10).
    if let Some(e) = workspace.ephemerals.first() {
        anyhow::bail!(
            "{}: `ephemeral` resource blocks are not supported yet",
            resource(e, "ephemeral")
        );
    }
    Ok(())
}

/// `encryption` describes OpenTofu's files, not oxid's: say so once.
fn warn_encryption(workspace: &WorkspaceConfig) {
    if (workspace.terraform_settings.as_ref()).is_some_and(|t| t.encryption.is_some()) {
        eprintln!(
            "warning: terraform.encryption describes how OpenTofu encrypts its state and plan \
             files; it does not encrypt oxid's state database or plan files"
        );
    }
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

/// `provider_meta` is accepted but its values are not sent to providers: say so, once, naming
/// the first module that has it (most registry modules for AWS and Google do).
fn warn_provider_meta(workspace: &WorkspaceConfig) {
    fn collect(ws: &WorkspaceConfig, path: &str, out: &mut Vec<String>) {
        if ws
            .terraform_settings
            .as_ref()
            .is_some_and(|t| t.provider_meta)
        {
            out.push(match path {
                "" => "the root module".to_string(),
                p => p.to_string(),
            });
        }
        for m in &ws.modules {
            if let Some(child) = &m.child {
                let addr = match path {
                    "" => format!("module.{}", m.name),
                    parent => format!("{parent}.module.{}", m.name),
                };
                collect(child, &addr, out);
            }
        }
    }
    let mut with = Vec::new();
    collect(workspace, "", &mut with);
    let at = match with.as_slice() {
        [] => return,
        [one] => one.clone(),
        [first, rest @ ..] => format!("{first} and {} other module(s)", rest.len()),
    };
    eprintln!(
        "warning: terraform.provider_meta (in {at}) is ignored: oxid does not send it to providers"
    );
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
