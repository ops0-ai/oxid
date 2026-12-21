pub mod json_parser;
pub mod parser;

use std::collections::HashMap;
use std::path::Path;

use anyhow::{Context, Result};

use crate::config::types::{Expression, Value, WorkspaceConfig};

/// Parse all .tf, .tf.json, .tofu and .tofu.json files in a directory into a unified
/// WorkspaceConfig. A single config file is loaded alone, with the `.tfvars` of its directory.
/// This is the root module: it reads variable values (see [`parse_module_dir`]).
pub fn parse_directory(path: &Path) -> Result<WorkspaceConfig> {
    let mut workspace = parse_module_dir(path)?;
    let dir = match path.is_file() {
        true => path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new(".")),
        false => path,
    };

    // Variable values, lowest to highest precedence (as in Terraform): defaults,
    // TF_VAR_* environment variables, terraform.tfvars, terraform.tfvars.json, then
    // *.auto.tfvars / *.auto.tfvars.json in lexical order, then -var and -var-file in
    // command-line order.
    let mut values = env_var_values(&workspace)?;
    for file in tfvars_files(dir)? {
        tracing::info!("Loading {}", file.display());
        values.extend(parse_tfvars_file(&file)?);
    }
    for cli_var in CLI_VARS.get().into_iter().flatten() {
        match cli_var {
            CliVar::File(file) => values.extend(parse_tfvars_file(file)?),
            CliVar::Var(arg) => {
                let (name, raw) = arg
                    .split_once('=')
                    .with_context(|| format!("-var '{arg}': expected NAME=VALUE"))?;
                let var = workspace
                    .variables
                    .iter()
                    .find(|v| v.name == name)
                    .with_context(|| format!("-var '{arg}': no variable \"{name}\" is declared"))?;
                values.insert(name.to_string(), raw_value(var, raw, "-var")?);
            }
        }
    }
    apply_tfvars(&mut workspace, &values);
    refuse_enforced_encryption(&workspace)?;

    Ok(workspace)
}

/// `encryption` with `enforced = true` asks that nothing be written unencrypted, and oxid's
/// database is not encrypted by it. Until the commands that write refuse it (design 0007,
/// section 5.9), it is refused for every command that reads the root configuration.
fn refuse_enforced_encryption(workspace: &WorkspaceConfig) -> Result<()> {
    let Some(enc) = (workspace.terraform_settings.as_ref()).and_then(|t| t.encryption.as_ref())
    else {
        return Ok(());
    };
    let mut targets: Vec<(String, &crate::config::types::EncryptionTarget)> = Vec::new();
    targets.extend(enc.state.iter().map(|t| ("state".to_string(), t)));
    targets.extend(enc.plan.iter().map(|t| ("plan".to_string(), t)));
    targets.extend(
        (enc.remote_state_default.iter())
            .map(|t| ("remote_state_data_sources.default".to_string(), t)),
    );
    targets.extend((enc.remote_state_data_sources.iter()).map(|(a, t)| {
        (
            format!("remote_state_data_sources.remote_state_data_source \"{a}\""),
            t,
        )
    }));
    if let Some((name, _)) = targets.iter().find(|(_, t)| t.enforced) {
        anyhow::bail!(
            "terraform.encryption.{name}: `enforced = true` is not supported yet: oxid keeps \
             state and plans in its own database and files, which this block does not encrypt"
        );
    }
    Ok(())
}

/// The configuration of one module directory (or single file), without variable values:
/// only the root module reads `.tfvars`, `TF_VAR_*` and `-var` ([`parse_directory`]).
pub fn parse_module_dir(path: &Path) -> Result<WorkspaceConfig> {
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

    let (tf_files, tf_json_files) = config_files(&all_entries);

    if tf_files.is_empty() && tf_json_files.is_empty() {
        anyhow::bail!(
            "No .tf, .tf.json, .tofu or .tofu.json files found in directory: {}",
            dir.display()
        );
    }

    // Terraform merges these into the other files; loading them as ordinary files would
    // declare their blocks twice.
    if let Some(file) = tf_files
        .iter()
        .chain(&tf_json_files)
        .find(|p| is_override_file(p))
    {
        anyhow::bail!(
            "{}: override files are not supported yet (Terraform merges `override.tf` and \
             `*_override.tf` files into the configuration). Move its contents into the blocks \
             it overrides.",
            file.display()
        );
    }

    // Parse native files first, then JSON files (matches Terraform behavior)
    let mut declared = HashMap::new();
    for file in &tf_files {
        tracing::debug!("Parsing HCL file: {}", file.display());
        let content = std::fs::read_to_string(file)?;
        let (body, lines) = parser::hcl_body(&content, file)?;
        check_declarations(&mut declared, &body, &lines.blocks, file)?;
        merge_workspace(&mut workspace, parser::parse_hcl_body(body, file, &lines)?)
            .with_context(|| file.display().to_string())?;
    }

    for file in &tf_json_files {
        tracing::debug!("Parsing tf.json file: {}", file.display());
        let content = std::fs::read_to_string(file)?;
        let body = json_parser::tf_json_body(&content, file)?;
        check_declarations(&mut declared, &body, &[], file)?;
        let lines = parser::Lines::default();
        merge_workspace(&mut workspace, parser::parse_hcl_body(body, file, &lines)?)
            .with_context(|| file.display().to_string())?;
    }

    workspace.resolve_provider_sources();
    Ok(workspace)
}

/// Whether `name` is a configuration file: `.tf`, `.tofu`, `.tf.json` or `.tofu.json`.
pub fn is_config_file(name: &str) -> bool {
    [".tf", ".tofu", ".tf.json", ".tofu.json"]
        .iter()
        .any(|ext| name.ends_with(ext))
}

/// Whether `path` is a Terraform override file (`override.tf`, `x_override.tf`, and the
/// `.tf.json` / `.tofu` / `.tofu.json` forms).
fn is_override_file(path: &Path) -> bool {
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    let name = name.strip_suffix(".json").unwrap_or(name);
    let stem = name
        .strip_suffix(".tf")
        .or_else(|| name.strip_suffix(".tofu"))
        .unwrap_or(name);
    stem == "override" || stem.ends_with("_override")
}

/// Refuse a second declaration of a resource, data source, variable, output, local value or
/// provider configuration (same alias), as Terraform does. `declared` maps each name seen so
/// far to where it was declared; `lines` holds the line of each top-level block (none for JSON).
fn check_declarations(
    declared: &mut HashMap<String, String>,
    body: &hcl::Body,
    lines: &[usize],
    file: &Path,
) -> Result<()> {
    for (i, structure) in body.iter().enumerate() {
        let hcl::Structure::Block(block) = structure else {
            continue;
        };
        let at = match lines.get(i) {
            Some(line) => format!("{}:{}", file.display(), line),
            None => file.display().to_string(),
        };
        let labels: Vec<&str> = block.labels().iter().map(|l| l.as_str()).collect();
        // (key, headline, what was declared, rule)
        let mut names: Vec<(String, String, String, &str)> = Vec::new();
        match (block.identifier(), labels.as_slice()) {
            ("resource", [t, n, ..]) => names.push((
                format!("resource.{t}.{n}"),
                format!("Duplicate resource \"{t}\" configuration"),
                format!("A {t} resource named \"{n}\" was already declared"),
                "Resource names must be unique per type in each module.",
            )),
            ("data", [t, n, ..]) => names.push((
                format!("data.{t}.{n}"),
                format!("Duplicate data \"{t}\" configuration"),
                format!("A {t} data resource named \"{n}\" was already declared"),
                "Resource names must be unique per type in each module.",
            )),
            ("ephemeral", [t, n, ..]) => names.push((
                format!("ephemeral.{t}.{n}"),
                format!("Duplicate ephemeral resource \"{t}\" configuration"),
                format!("A {t} ephemeral resource named \"{n}\" was already declared"),
                "Resource names must be unique per type in each module.",
            )),
            ("check", [n, ..]) => {
                names.push((
                    format!("check.{n}"),
                    format!("Duplicate check \"{n}\" configuration"),
                    format!("A check block named \"{n}\" was already declared"),
                    "Check blocks must be unique within each module.",
                ));
                // A scoped data source shares the module's data source names.
                for d in block.body().blocks().filter(|d| d.identifier() == "data") {
                    if let [t, n, ..] = d.labels() {
                        let (t, n) = (t.as_str(), n.as_str());
                        names.push((
                            format!("data.{t}.{n}"),
                            format!("Duplicate data \"{t}\" configuration"),
                            format!("A {t} data resource named \"{n}\" was already declared"),
                            "Resource names must be unique per type in each module, including \
                             within check blocks.",
                        ));
                    }
                }
            }
            ("variable", [n, ..]) => names.push((
                format!("variable.{n}"),
                "Duplicate variable declaration".into(),
                format!("A variable named \"{n}\" was already declared"),
                "Variable names must be unique within a module.",
            )),
            ("module", [n, ..]) => names.push((
                format!("module.{n}"),
                "Duplicate module call".into(),
                format!("A module call named \"{n}\" was already defined"),
                "Module calls must have unique names within a module.",
            )),
            ("output", [n, ..]) => names.push((
                format!("output.{n}"),
                "Duplicate output definition".into(),
                format!("An output named \"{n}\" was already defined"),
                "Output names must be unique within a module.",
            )),
            ("locals", _) => {
                for attr in block.body().attributes() {
                    let n = attr.key();
                    names.push((
                        format!("local.{n}"),
                        "Duplicate local value definition".into(),
                        format!("A local value named \"{n}\" was already defined"),
                        "Local value names must be unique within a module.",
                    ));
                }
            }
            ("provider", [n, ..]) => {
                let alias = block.body().attributes().find(|a| a.key() == "alias");
                names.push(match alias.map(|a| a.expr()) {
                    Some(e) => {
                        let a = match e {
                            hcl::Expression::String(s) => s.clone(),
                            other => other.to_string(),
                        };
                        (
                            format!("provider.{n}.{a}"),
                            "Duplicate provider configuration".into(),
                            format!(
                                "A provider configuration for \"{n}\" with alias \"{a}\" was \
                                 already given"
                            ),
                            "Each configuration for the same provider must have a distinct alias.",
                        )
                    }
                    None => (
                        format!("provider.{n}"),
                        "Duplicate provider configuration".into(),
                        format!(
                            "A default (non-aliased) provider configuration for \"{n}\" was \
                             already given"
                        ),
                        "If multiple configurations are required, set the \"alias\" argument \
                         for alternative configurations.",
                    ),
                });
            }
            _ => {}
        }
        for (key, headline, what, rule) in names {
            if let Some(prev) = declared.get(&key) {
                anyhow::bail!("{at}: {headline}: {what} at {prev}. {rule}");
            }
            declared.insert(key, at.clone());
        }
    }
    Ok(())
}

/// The native-syntax and JSON config files among `entries`, each sorted. As in OpenTofu, `x.tofu`
/// replaces `x.tf` and `x.tofu.json` replaces `x.tf.json` (only the same syntax: `x.tofu` beside
/// `x.tf.json` loads both).
fn config_files(
    entries: &[std::path::PathBuf],
) -> (Vec<std::path::PathBuf>, Vec<std::path::PathBuf>) {
    let name = |p: &std::path::PathBuf| {
        p.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("")
            .to_string()
    };
    let names: std::collections::HashSet<String> = entries.iter().map(name).collect();
    let pick = |tf_ext: &str, tofu_ext: &str| {
        let mut files: Vec<std::path::PathBuf> = entries
            .iter()
            .filter(|p| {
                let n = name(p);
                match n.strip_suffix(tf_ext) {
                    Some(stem) => !names.contains(&format!("{stem}{tofu_ext}")),
                    None => n.ends_with(tofu_ext),
                }
            })
            .cloned()
            .collect();
        files.sort();
        files
    };
    (pick(".tf", ".tofu"), pick(".tf.json", ".tofu.json"))
}

/// The variable files Terraform loads automatically, in precedence order (lowest first).
fn tfvars_files(dir: &Path) -> Result<Vec<std::path::PathBuf>> {
    let mut files: Vec<std::path::PathBuf> = ["terraform.tfvars", "terraform.tfvars.json"]
        .iter()
        .map(|n| dir.join(n))
        .filter(|p| p.is_file())
        .collect();
    let mut auto_files: Vec<std::path::PathBuf> = std::fs::read_dir(dir)?
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(".auto.tfvars") || n.ends_with(".auto.tfvars.json"))
        })
        .collect();
    auto_files.sort();
    files.extend(auto_files);
    Ok(files)
}

/// Parse a single .tfvars file (HCL assignments) or .tfvars.json file (a JSON object)
/// into a map of variable name → Expression.
fn parse_tfvars_file(path: &Path) -> Result<HashMap<String, Expression>> {
    let content =
        std::fs::read_to_string(path).context(format!("Failed to read {}", path.display()))?;
    if path.extension().is_some_and(|e| e == "json") {
        let obj: serde_json::Map<String, serde_json::Value> = serde_json::from_str(&content)
            .context(format!("Failed to parse {}", path.display()))?;
        return Ok(obj
            .into_iter()
            .map(|(k, v)| (k, Expression::Literal(json_to_value(v))))
            .collect());
    }
    let body =
        parser::parse_body(&content).context(format!("Failed to parse {}", path.display()))?;

    let mut values = HashMap::new();
    for attr in body.attributes() {
        let name = attr.key().to_string();
        let expr = parser::hcl_expr_to_expression(attr.expr())
            .and_then(|e| parser::check_constant(&e).map(|_| e))
            .with_context(|| format!("{}: variable `{}`", path.display(), name))?;
        values.insert(name, expr);
    }

    Ok(values)
}

/// A JSON value as a literal: strings in .tfvars.json are not templates, as in Terraform.
fn json_to_value(v: serde_json::Value) -> Value {
    match v {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(b),
        serde_json::Value::Number(n) => match (n.as_i64(), n.as_u64()) {
            (Some(i), _) => Value::Int(i.into()),
            (_, Some(u)) => Value::Int(u.into()),
            _ => Value::Float(n.as_f64().unwrap_or_default()),
        },
        serde_json::Value::String(s) => Value::String(s),
        serde_json::Value::Array(a) => Value::List(a.into_iter().map(json_to_value).collect()),
        serde_json::Value::Object(o) => {
            // Map keys are kept as template source; a JSON key is literal.
            Value::Map(
                o.into_iter()
                    .map(|(k, v)| (parser::escape_template(&k), json_to_value(v)))
                    .collect(),
            )
        }
    }
}

/// Apply variable values (env and files, merged) to workspace variables by overriding their
/// defaults.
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
            var.from_input = true;
        }
    }
}

/// A `-var` or `-var-file` from the command line.
#[derive(Debug, Clone)]
pub enum CliVar {
    Var(String),
    File(std::path::PathBuf),
}

static CLI_VARS: std::sync::OnceLock<Vec<CliVar>> = std::sync::OnceLock::new();

/// Set once by the CLI before any configuration is loaded; library callers and tests leave it unset.
pub fn set_cli_vars(vars: Vec<CliVar>) {
    let _ = CLI_VARS.set(vars);
}

/// The `-var` and `-var-file` options set by [`set_cli_vars`], in command-line order.
pub fn cli_vars() -> &'static [CliVar] {
    CLI_VARS.get().map_or(&[], Vec::as_slice)
}

/// A raw string from the command line or environment: a string, unless the variable has a
/// collection, structural or `any` type, when it is parsed as an HCL expression, as in Terraform.
fn raw_value(
    var: &crate::config::types::VariableConfig,
    raw: &str,
    from: &str,
) -> Result<Expression> {
    let structural = var.var_type.as_deref().is_some_and(|t| {
        ["list", "set", "map", "object", "tuple", "any"]
            .iter()
            .any(|k| t.trim_start().starts_with(k))
    });
    Ok(if structural {
        let parsed = parser::parse_expression_str(raw);
        // OpenTofu shows no source of a sensitive value, only what is wrong with it.
        let parsed = match (parsed, var.sensitive) {
            (Err(e), true) => anyhow::bail!(
                "{from}: Invalid expression for var.{} (source code not available): {}",
                var.name,
                match e.downcast_ref::<hcl::Error>() {
                    Some(hcl::Error::Parse(p)) => p.message().to_string(),
                    _ => "invalid syntax".to_string(),
                }
            ),
            (parsed, _) => parsed.with_context(|| format!("{from}: invalid value"))?,
        };
        parser::check_constant(&parsed).with_context(|| format!("{from}: invalid value"))?;
        parsed
    } else {
        Expression::Literal(Value::String(raw.to_string()))
    })
}

/// Values of `TF_VAR_*` environment variables. As in Terraform, the value is a raw string
/// unless the variable has a collection, structural or `any` type, when it is parsed as an
/// HCL expression (`TF_VAR_ids='["a","b"]'`).
fn env_var_values(workspace: &WorkspaceConfig) -> Result<HashMap<String, Expression>> {
    let mut values = HashMap::new();
    for var in &workspace.variables {
        let env_key = format!("TF_VAR_{}", var.name);
        if let Ok(env_val) = std::env::var(&env_key) {
            values.insert(var.name.clone(), raw_value(var, &env_val, &env_key)?);
        }
    }
    Ok(values)
}

/// Merge a partial workspace config into the main one.
fn merge_workspace(main: &mut WorkspaceConfig, partial: WorkspaceConfig) -> Result<()> {
    main.providers.extend(partial.providers);
    main.resources.extend(partial.resources);
    main.data_sources.extend(partial.data_sources);
    main.modules.extend(partial.modules);
    main.variables.extend(partial.variables);
    main.outputs.extend(partial.outputs);
    main.locals.extend(partial.locals);
    main.moved.extend(partial.moved);
    main.removed.extend(partial.removed);
    main.checks.extend(partial.checks);
    main.imports.extend(partial.imports);
    main.ephemerals.extend(partial.ephemerals);

    merge_terraform_settings(&mut main.terraform_settings, partial.terraform_settings)
}

/// `partial`, a `terraform` block, merged into `main`, the blocks of the module so far: one
/// `encryption` block per module, as OpenTofu requires; the first backend otherwise.
pub(crate) fn merge_terraform_settings(
    main: &mut Option<crate::config::types::TerraformSettings>,
    partial: Option<crate::config::types::TerraformSettings>,
) -> Result<()> {
    let Some(partial_tf) = partial else {
        return Ok(());
    };
    let Some(main_tf) = main.as_mut() else {
        *main = Some(partial_tf);
        return Ok(());
    };
    main_tf
        .required_providers
        .extend(partial_tf.required_providers);
    if main_tf.required_version.is_none() {
        main_tf.required_version = partial_tf.required_version;
    }
    if main_tf.backend.is_none() {
        main_tf.backend = partial_tf.backend;
    }
    main_tf.provider_meta |= partial_tf.provider_meta;
    match (&main_tf.encryption, partial_tf.encryption) {
        (Some(_), Some(_)) => anyhow::bail!(
            "Duplicate encryption configuration: An encryption block was already declared in \
             this module; only one is allowed."
        ),
        (None, e) => main_tf.encryption = e,
        _ => {}
    }
    Ok(())
}
