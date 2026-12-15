use std::collections::{HashMap, HashSet};
use std::path::Path;

use anyhow::{bail, Context, Result};

use crate::config::types::*;

/// Parse a single HCL file into a partial WorkspaceConfig.
pub fn parse_hcl(content: &str, file_path: &Path) -> Result<WorkspaceConfig> {
    let (body, _) = hcl_body(content, file_path)?;
    parse_hcl_body(body, file_path)
}

/// Parse HCL source into a body, with the 1-based line of each top-level structure.
pub(crate) fn hcl_body(content: &str, file_path: &Path) -> Result<(hcl::Body, Vec<usize>)> {
    use hcl::edit::Span;
    let body: hcl::edit::structure::Body = content
        .parse()
        .with_context(|| format!("Failed to parse HCL in: {}", file_path.display()))?;
    let lines = body
        .iter()
        .map(|s| {
            s.span()
                .map_or(0, |r| content[..r.start].matches('\n').count() + 1)
        })
        .collect();
    Ok((body.into(), lines))
}

/// Parse an hcl::Body into a partial WorkspaceConfig.
///
/// This is the core block-iteration logic shared by both HCL and JSON parsers.
/// The JSON parser builds an `hcl::Body` programmatically and feeds it here.
pub(crate) fn parse_hcl_body(body: hcl::Body, file_path: &Path) -> Result<WorkspaceConfig> {
    let mut workspace = WorkspaceConfig::default();
    let file_str = file_path.to_string_lossy().to_string();

    for structure in body.into_inner() {
        match structure {
            hcl::Structure::Block(block) => {
                let ident = block.identifier().to_string();
                let ctx = || format!("{}: in {} block", file_str, block_label(&block));
                match ident.as_str() {
                    "terraform" => {
                        workspace.terraform_settings =
                            Some(parse_terraform_block(&block).with_context(ctx)?);
                    }
                    "provider" => {
                        if let Some(provider) = parse_provider_block(&block).with_context(ctx)? {
                            workspace.providers.push(provider);
                        }
                    }
                    "resource" => {
                        if let Some(resource) =
                            parse_resource_block(&block, &file_str).with_context(ctx)?
                        {
                            workspace.resources.push(resource);
                        }
                    }
                    "data" => {
                        if let Some(data) = parse_data_block(&block, &file_str).with_context(ctx)? {
                            workspace.data_sources.push(data);
                        }
                    }
                    "variable" => {
                        if let Some(var) = parse_variable_block(&block).with_context(ctx)? {
                            workspace.variables.push(var);
                        }
                    }
                    "output" => {
                        if let Some(out) = parse_output_block(&block).with_context(ctx)? {
                            workspace.outputs.push(out);
                        }
                    }
                    "module" => {
                        if let Some(module) = parse_module_block(&block).with_context(ctx)? {
                            workspace.modules.push(module);
                        }
                    }
                    "locals" => {
                        let locals = parse_locals_block(&block).with_context(ctx)?;
                        workspace.locals.extend(locals);
                    }
                    "moved" | "removed" | "import" | "check" => {
                        bail!("{}: `{}` blocks are not supported yet", file_str, ident);
                    }
                    other => bail!("{}: unknown top-level block type `{}`", file_str, other),
                }
            }
            hcl::Structure::Attribute(attr) => {
                bail!(
                    "{}: unexpected top-level attribute `{}` (attributes must be inside a block)",
                    file_str,
                    attr.key
                );
            }
        }
    }

    Ok(workspace)
}

fn block_label(block: &hcl::Block) -> String {
    let mut s = block.identifier().to_string();
    for l in block.labels() {
        s.push_str(&format!(" \"{}\"", l.as_str()));
    }
    s
}

// ─── Block Parsers ───────────────────────────────────────────────────────────

fn parse_terraform_block(block: &hcl::Block) -> Result<TerraformSettings> {
    let mut settings = TerraformSettings::default();

    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Block(inner_block) => {
                let ident = inner_block.identifier().to_string();
                match ident.as_str() {
                    "required_providers" => {
                        for attr_structure in inner_block.body().iter() {
                            if let hcl::Structure::Attribute(attr) = attr_structure {
                                let name = attr.key.to_string();
                                let req = parse_required_provider(&name, &attr.expr)?;
                                settings.required_providers.insert(name, req);
                            }
                        }
                    }
                    "backend" => {
                        settings.backend = Some(parse_backend_block(inner_block));
                    }
                    // `encryption` and `cloud` change where and how state is kept: ignoring them
                    // would plan against the wrong (empty) state.
                    other => bail!("terraform.{other} blocks are not supported by oxid"),
                }
            }
            hcl::Structure::Attribute(attr) => match attr.key.as_str() {
                "required_version" => {
                    settings.required_version = Some(expr_to_string(&attr.expr));
                }
                other => bail!("terraform.{other} is not supported by oxid"),
            },
        }
    }

    Ok(settings)
}

fn parse_backend_block(block: &hcl::Block) -> BackendConfig {
    let backend_type = block
        .labels()
        .first()
        .map(|l| l.as_str().to_string())
        .unwrap_or_default();

    let mut attrs: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    for structure in block.body().iter() {
        if let hcl::Structure::Attribute(attr) = structure {
            attrs.insert(attr.key.to_string(), expr_to_string(&attr.expr));
        }
    }

    match backend_type.as_str() {
        "s3" => BackendConfig::S3 {
            bucket: attrs.remove("bucket").unwrap_or_default(),
            key: attrs.remove("key").unwrap_or_default(),
            region: attrs.remove("region"),
            dynamodb_table: attrs.remove("dynamodb_table"),
            role_arn: attrs.remove("role_arn"),
            endpoint: attrs.remove("endpoint"),
            profile: attrs.remove("profile"),
        },
        "local" => BackendConfig::Local {
            path: attrs.remove("path"),
        },
        _ => BackendConfig::Unsupported { backend_type },
    }
}

fn parse_required_provider(name: &str, expr: &hcl::Expression) -> Result<RequiredProvider> {
    let mut source = String::new();
    let mut version = None;

    match expr {
        hcl::Expression::Object(obj) => {
            for (key_expr, value_expr) in obj {
                let key = object_key_to_string(key_expr)?;
                match key.as_str() {
                    "source" => source = expr_to_string(value_expr),
                    "version" => version = Some(expr_to_string(value_expr)),
                    // Only meaningful inside modules, which oxid refuses anyway.
                    "configuration_aliases" => {}
                    other => bail!("required_providers.{name}: unknown argument `{other}`"),
                }
            }
        }
        // Legacy form: `aws = "~> 5.0"` is a version constraint only.
        hcl::Expression::String(v) => version = Some(v.clone()),
        other => bail!(
            "required_providers.{}: expected an object or a version string, got `{}`",
            name,
            other
        ),
    }
    if source.is_empty() {
        source = format!("hashicorp/{}", name);
    }

    Ok(RequiredProvider { source, version })
}

fn parse_provider_block(block: &hcl::Block) -> Result<Option<ProviderConfig>> {
    let labels: Vec<String> = block
        .labels()
        .iter()
        .map(|l| l.as_str().to_string())
        .collect();
    if labels.is_empty() {
        return Ok(None);
    }

    let name = labels[0].clone();
    let mut alias = None;
    let mut config = HashMap::new();

    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) => {
                let key: &str = &attr.key;
                if key == "alias" {
                    alias = Some(expr_to_string(&attr.expr));
                } else {
                    config.insert(key.to_string(), hcl_expr_to_expression(&attr.expr)?);
                }
            }
            // Nested provider blocks (e.g. aws `default_tags {}`, `assume_role {}`)
            hcl::Structure::Block(inner) => {
                add_nested_block(&mut config, inner)?;
            }
        }
    }

    Ok(Some(ProviderConfig {
        name: name.clone(),
        source: format!("hashicorp/{}", name),
        version_constraint: None,
        alias,
        config,
    }))
}

fn parse_resource_block(block: &hcl::Block, file: &str) -> Result<Option<ResourceConfig>> {
    let labels: Vec<String> = block
        .labels()
        .iter()
        .map(|l| l.as_str().to_string())
        .collect();
    if labels.len() < 2 {
        return Ok(None);
    }

    parse_resource_body(block, labels[0].clone(), labels[1].clone(), file)
}

fn parse_data_block(block: &hcl::Block, file: &str) -> Result<Option<ResourceConfig>> {
    let labels: Vec<String> = block
        .labels()
        .iter()
        .map(|l| l.as_str().to_string())
        .collect();
    if labels.len() < 2 {
        return Ok(None);
    }

    parse_resource_body(block, labels[0].clone(), labels[1].clone(), file)
}

fn parse_resource_body(
    block: &hcl::Block,
    resource_type: String,
    name: String,
    file: &str,
) -> Result<Option<ResourceConfig>> {
    let mut provider_ref = None;
    let mut count = None;
    let mut for_each = None;
    let mut depends_on = Vec::new();
    let mut lifecycle = LifecycleConfig::default();
    let mut attributes = HashMap::new();
    let mut block_paths = HashSet::new();

    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) => {
                let key: &str = &attr.key;
                let expr = || {
                    hcl_expr_to_expression(&attr.expr)
                        .with_context(|| format!("in attribute `{}`", key))
                };
                match key {
                    "provider" => provider_ref = Some(expr_to_string(&attr.expr)),
                    "count" => count = Some(expr()?),
                    "for_each" => for_each = Some(expr()?),
                    "depends_on" => depends_on = expr_to_string_list(&attr.expr)?,
                    // tf.json can deliver these as attributes rather than blocks
                    "dynamic" => bail!("dynamic blocks are not supported yet"),
                    "provisioner" => bail!("provisioner blocks are not supported yet"),
                    "connection" => bail!("connection blocks are not supported yet"),
                    _ => {
                        attributes.insert(key.to_string(), expr()?);
                    }
                }
            }
            hcl::Structure::Block(inner_block) => match inner_block.identifier() {
                "lifecycle" => lifecycle = parse_lifecycle_block(inner_block)?,
                "provisioner" => bail!("provisioner blocks are not supported yet"),
                "connection" => bail!("connection blocks are not supported yet"),
                _ => {
                    add_nested_block(&mut attributes, inner_block)?;
                    collect_block_paths(inner_block, "", &mut block_paths);
                }
            },
        }
    }

    Ok(Some(ResourceConfig {
        resource_type,
        name,
        provider_ref,
        count,
        for_each,
        depends_on,
        lifecycle,
        attributes,
        block_paths,
        provisioners: Vec::new(),
        source_location: Some(SourceLocation {
            file: file.to_string(),
            line: 0,
            column: 0,
            config_type: ConfigType::Hcl,
        }),
    }))
}

/// Record the dotted path of `block` and of the blocks nested in it.
fn collect_block_paths(block: &hcl::Block, prefix: &str, out: &mut HashSet<String>) {
    let path = format!("{prefix}{}", block.identifier());
    for inner in block.body().blocks() {
        collect_block_paths(inner, &format!("{path}."), out);
    }
    out.insert(path);
}

/// Add a nested block to an attribute map. Repeated blocks of the same name are
/// collected into a list (e.g. repeated `filter` blocks in data sources).
fn add_nested_block(
    attributes: &mut HashMap<String, Expression>,
    inner_block: &hcl::Block,
) -> Result<()> {
    let ident = inner_block.identifier();
    let nested = parse_nested_block_as_value(inner_block)?;
    let merged = match attributes.remove(ident) {
        None => nested,
        Some(Expression::Literal(Value::List(mut items))) => {
            items.push(nested);
            Value::List(items)
        }
        Some(Expression::Literal(existing)) => Value::List(vec![existing, nested]),
        Some(_) => bail!(
            "`{}` is set both as an attribute expression and as a block",
            ident
        ),
    };
    attributes.insert(ident.to_string(), Expression::Literal(merged));
    Ok(())
}

fn parse_lifecycle_block(block: &hcl::Block) -> Result<LifecycleConfig> {
    let mut lc = LifecycleConfig::default();

    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) => {
                let key: &str = &attr.key;
                match key {
                    "create_before_destroy" => {
                        lc.create_before_destroy = literal_bool(&attr.expr, key)?
                    }
                    "prevent_destroy" => lc.prevent_destroy = literal_bool(&attr.expr, key)?,
                    "ignore_changes" => lc.ignore_changes = parse_ignore_changes(&attr.expr)?,
                    "replace_triggered_by" => {
                        bail!("lifecycle.replace_triggered_by is not supported yet")
                    }
                    other => bail!("unknown lifecycle argument `{}`", other),
                }
            }
            hcl::Structure::Block(inner) => bail!(
                "lifecycle `{}` blocks are not supported yet",
                inner.identifier()
            ),
        }
    }

    Ok(lc)
}

fn literal_bool(expr: &hcl::Expression, key: &str) -> Result<bool> {
    match expr {
        hcl::Expression::Bool(b) => Ok(*b),
        other => bail!(
            "lifecycle.{} must be a literal true or false, got `{}`",
            key,
            other
        ),
    }
}

/// `ignore_changes = all` or `ignore_changes = [attr, ...]` (top-level attributes only).
fn parse_ignore_changes(expr: &hcl::Expression) -> Result<Vec<String>> {
    match expr {
        hcl::Expression::Variable(v) if v.as_str() == "all" => Ok(vec!["all".to_string()]),
        hcl::Expression::String(s) if s == "all" => Ok(vec!["all".to_string()]),
        hcl::Expression::Array(items) => items
            .iter()
            .map(|item| match item {
                hcl::Expression::Variable(v) => Ok(v.as_str().to_string()),
                hcl::Expression::String(s) if !s.contains(['.', '[']) => Ok(s.clone()),
                other => bail!(
                    "lifecycle.ignore_changes: only top-level attribute names are supported yet, got `{}`",
                    other
                ),
            })
            .collect(),
        other => bail!(
            "lifecycle.ignore_changes must be `all` or a list of attribute names, got `{}`",
            other
        ),
    }
}

fn parse_variable_block(block: &hcl::Block) -> Result<Option<VariableConfig>> {
    let labels: Vec<String> = block
        .labels()
        .iter()
        .map(|l| l.as_str().to_string())
        .collect();
    if labels.is_empty() {
        return Ok(None);
    }

    let name = labels[0].clone();
    let mut var_type = None;
    let mut default = None;
    let mut description = None;
    let mut sensitive = false;
    let mut validation = Vec::new();
    let mut nullable = true;

    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) => {
                let key: &str = &attr.key;
                match key {
                    "type" => var_type = Some(expr_to_string(&attr.expr)),
                    "default" => default = Some(hcl_expr_to_expression(&attr.expr)?),
                    "description" => description = Some(expr_to_string(&attr.expr)),
                    "sensitive" => sensitive = expr_to_bool(&attr.expr),
                    "nullable" => match attr.expr {
                        hcl::Expression::Bool(b) => nullable = b,
                        ref other => bail!(
                            "variable \"{}\": `nullable` must be true or false, got `{}`",
                            name,
                            other
                        ),
                    },
                    // Only a warning when the variable is set, in OpenTofu.
                    "deprecated" => {}
                    other => bail!("variable \"{name}\": `{other}` is not supported by oxid"),
                }
            }
            hcl::Structure::Block(inner_block) => {
                if inner_block.identifier() != "validation" {
                    bail!(
                        "variable \"{name}\": `{}` blocks are not supported",
                        inner_block.identifier()
                    );
                }
                let mut condition = Expression::Literal(Value::Bool(true));
                let mut error_message = String::new();

                for s in inner_block.body().iter() {
                    if let hcl::Structure::Attribute(a) = s {
                        let k: &str = &a.key;
                        match k {
                            "condition" => condition = hcl_expr_to_expression(&a.expr)?,
                            "error_message" => error_message = expr_to_string(&a.expr),
                            other => {
                                bail!("variable \"{name}\": unknown validation argument `{other}`")
                            }
                        }
                    }
                }

                validation.push(ValidationRule {
                    condition,
                    error_message,
                });
            }
        }
    }

    Ok(Some(VariableConfig {
        name,
        var_type,
        default,
        description,
        sensitive,
        validation,
        nullable,
    }))
}

fn parse_output_block(block: &hcl::Block) -> Result<Option<OutputConfig>> {
    let labels: Vec<String> = block
        .labels()
        .iter()
        .map(|l| l.as_str().to_string())
        .collect();
    if labels.is_empty() {
        return Ok(None);
    }

    let name = labels[0].clone();
    let mut value = Expression::Literal(Value::Null);
    let mut description = None;
    let mut sensitive = false;
    let mut depends_on = Vec::new();
    let mut preconditions = Vec::new();

    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) => {
                let key: &str = &attr.key;
                match key {
                    "value" => value = hcl_expr_to_expression(&attr.expr)?,
                    "description" => description = Some(expr_to_string(&attr.expr)),
                    "sensitive" => sensitive = expr_to_bool(&attr.expr),
                    "depends_on" => depends_on = expr_to_string_list(&attr.expr)?,
                    // Only a warning for callers of a module, in OpenTofu.
                    "deprecated" => {}
                    other => bail!("output \"{name}\": `{other}` is not supported by oxid"),
                }
            }
            hcl::Structure::Block(inner) if inner.identifier() == "precondition" => {
                let mut condition = None;
                let mut error_message = String::new();
                for attr in inner.body().attributes() {
                    match attr.key() {
                        "condition" => condition = Some(hcl_expr_to_expression(attr.expr())?),
                        "error_message" => error_message = expr_to_string(attr.expr()),
                        other => bail!(
                            "output \"{}\": unknown precondition argument `{}`",
                            name,
                            other
                        ),
                    }
                }
                preconditions.push(ValidationRule {
                    condition: condition.with_context(|| {
                        format!("output \"{}\": precondition needs a `condition`", name)
                    })?,
                    error_message,
                });
            }
            hcl::Structure::Block(inner) => bail!(
                "output \"{}\": `{}` blocks are not supported",
                name,
                inner.identifier()
            ),
        }
    }

    Ok(Some(OutputConfig {
        name,
        value,
        description,
        sensitive,
        depends_on,
        preconditions,
    }))
}

fn parse_module_block(block: &hcl::Block) -> Result<Option<ModuleRef>> {
    let labels: Vec<String> = block
        .labels()
        .iter()
        .map(|l| l.as_str().to_string())
        .collect();
    if labels.is_empty() {
        return Ok(None);
    }

    let name = labels[0].clone();
    let mut source = String::new();
    let mut version = None;
    let mut depends_on = Vec::new();
    let mut variables = HashMap::new();
    let mut providers = HashMap::new();

    for structure in block.body().iter() {
        if let hcl::Structure::Attribute(attr) = structure {
            let key: &str = &attr.key;
            match key {
                "source" => source = expr_to_string(&attr.expr),
                "version" => version = Some(expr_to_string(&attr.expr)),
                "depends_on" => depends_on = expr_to_string_list(&attr.expr)?,
                "providers" => {
                    if let hcl::Expression::Object(obj) = &attr.expr {
                        for (k, v) in obj {
                            providers.insert(object_key_to_string(k)?, expr_to_string(v));
                        }
                    }
                }
                _ => {
                    variables.insert(key.to_string(), hcl_expr_to_expression(&attr.expr)?);
                }
            }
        }
    }

    Ok(Some(ModuleRef {
        name,
        source,
        version,
        depends_on,
        variables,
        providers,
        outputs: Vec::new(),
    }))
}

fn parse_locals_block(block: &hcl::Block) -> Result<HashMap<String, Expression>> {
    let mut locals = HashMap::new();

    for structure in block.body().iter() {
        if let hcl::Structure::Attribute(attr) = structure {
            let expr = hcl_expr_to_expression(&attr.expr)
                .with_context(|| format!("in local `{}`", attr.key))?;
            locals.insert(attr.key.to_string(), expr);
        }
    }

    Ok(locals)
}

// ─── Expression Conversion ──────────────────────────────────────────────────

/// Parse a standalone HCL expression string (e.g. `upper(var.x)`).
pub fn parse_expression_str(expr_str: &str) -> Result<Expression> {
    let dummy = format!("x = {}", expr_str);
    let body: hcl::Body =
        hcl::from_str(&dummy).with_context(|| format!("invalid expression `{}`", expr_str))?;
    let attr = body
        .attributes()
        .next()
        .with_context(|| format!("invalid expression `{}`", expr_str))?;
    hcl_expr_to_expression(attr.expr())
}

/// Parse a raw template string (the content of a quoted string or heredoc).
/// A template that is exactly one interpolation returns the inner expression,
/// so `"${var.list}"` keeps its non-string type.
pub fn parse_template(raw: &str) -> Result<Expression> {
    let template: hcl::Template = raw
        .parse()
        .with_context(|| format!("invalid template string \"{}\"", raw))?;
    let mut parts = Vec::new();
    for element in template.elements() {
        match element {
            hcl::template::Element::Literal(s) => parts.push(TemplatePart::Literal(s.clone())),
            hcl::template::Element::Interpolation(interp) => parts.push(
                TemplatePart::Interpolation(Box::new(hcl_expr_to_expression(&interp.expr)?)),
            ),
            hcl::template::Element::Directive(_) => {
                bail!("template directives (%{{if}} / %{{for}}) are not supported yet")
            }
        }
    }
    if let [TemplatePart::Interpolation(expr)] = parts.as_slice() {
        return Ok((**expr).clone());
    }
    Ok(Expression::Template(parts))
}

/// Convert an hcl::Expression into our unified Expression type.
/// Constructs that cannot be represented are errors, never placeholder values.
pub fn hcl_expr_to_expression(expr: &hcl::Expression) -> Result<Expression> {
    Ok(match expr {
        hcl::Expression::Null => Expression::Literal(Value::Null),
        hcl::Expression::Bool(b) => Expression::Literal(Value::Bool(*b)),
        hcl::Expression::Number(n) => Expression::Literal(number_to_value(n)?),
        // A plain string is literal; templates arrive as TemplateExpr (HCL and tf.json)
        hcl::Expression::String(s) => Expression::Literal(Value::String(s.clone())),
        hcl::Expression::Array(_) | hcl::Expression::Object(_) => {
            Expression::Literal(expr_to_value(expr)?)
        }
        hcl::Expression::TemplateExpr(template) => parse_template(&template.to_string())?,
        hcl::Expression::Variable(var) => Expression::Reference(vec![var.to_string()]),
        hcl::Expression::Traversal(traversal) => traversal_to_expression(traversal)?,
        hcl::Expression::FuncCall(func_call) => {
            if func_call.expand_final {
                bail!(
                    "argument expansion (`...`) in {}() is not supported yet",
                    func_call.name
                );
            }
            let args = func_call
                .args
                .iter()
                .map(hcl_expr_to_expression)
                .collect::<Result<Vec<_>>>()?;
            Expression::FunctionCall {
                name: func_call.name.to_string(),
                args,
            }
        }
        hcl::Expression::Conditional(cond) => Expression::Conditional {
            condition: Box::new(hcl_expr_to_expression(&cond.cond_expr)?),
            true_val: Box::new(hcl_expr_to_expression(&cond.true_expr)?),
            false_val: Box::new(hcl_expr_to_expression(&cond.false_expr)?),
        },
        hcl::Expression::Operation(op) => match op.as_ref() {
            hcl::expr::Operation::Unary(unary) => {
                let oxid_op = match unary.operator {
                    hcl::expr::UnaryOperator::Neg => UnaryOp::Neg,
                    hcl::expr::UnaryOperator::Not => UnaryOp::Not,
                };
                Expression::UnaryOp {
                    op: oxid_op,
                    operand: Box::new(hcl_expr_to_expression(&unary.expr)?),
                }
            }
            hcl::expr::Operation::Binary(binary) => {
                let oxid_op = match binary.operator {
                    hcl::expr::BinaryOperator::Eq => BinOp::Eq,
                    hcl::expr::BinaryOperator::NotEq => BinOp::NotEq,
                    hcl::expr::BinaryOperator::Less => BinOp::Lt,
                    hcl::expr::BinaryOperator::LessEq => BinOp::Lte,
                    hcl::expr::BinaryOperator::Greater => BinOp::Gt,
                    hcl::expr::BinaryOperator::GreaterEq => BinOp::Gte,
                    hcl::expr::BinaryOperator::Plus => BinOp::Add,
                    hcl::expr::BinaryOperator::Minus => BinOp::Sub,
                    hcl::expr::BinaryOperator::Mul => BinOp::Mul,
                    hcl::expr::BinaryOperator::Div => BinOp::Div,
                    hcl::expr::BinaryOperator::Mod => BinOp::Mod,
                    hcl::expr::BinaryOperator::And => BinOp::And,
                    hcl::expr::BinaryOperator::Or => BinOp::Or,
                };
                Expression::BinaryOp {
                    op: oxid_op,
                    left: Box::new(hcl_expr_to_expression(&binary.lhs_expr)?),
                    right: Box::new(hcl_expr_to_expression(&binary.rhs_expr)?),
                }
            }
        },
        hcl::Expression::ForExpr(for_expr) => Expression::ForExpr {
            collection: Box::new(hcl_expr_to_expression(&for_expr.collection_expr)?),
            key_var: for_expr.key_var.as_ref().map(|v| v.to_string()),
            val_var: for_expr.value_var.to_string(),
            key_expr: match &for_expr.key_expr {
                Some(e) => Some(Box::new(hcl_expr_to_expression(e)?)),
                None => None,
            },
            value_expr: Box::new(hcl_expr_to_expression(&for_expr.value_expr)?),
            condition: match &for_expr.cond_expr {
                Some(e) => Some(Box::new(hcl_expr_to_expression(e)?)),
                None => None,
            },
            grouping: for_expr.grouping,
        },
        hcl::Expression::Parenthesis(inner) => hcl_expr_to_expression(inner)?,
        other => bail!("unsupported HCL expression `{}`", other),
    })
}

fn number_to_value(n: &hcl::Number) -> Result<Value> {
    if let Some(i) = n
        .as_i64()
        .map(i128::from)
        .or_else(|| n.as_u64().map(i128::from))
    {
        Ok(Value::Int(i))
    } else if let Some(f) = n.as_f64() {
        Ok(Value::Float(f))
    } else {
        bail!("unsupported number literal {}", n)
    }
}

/// Convert a traversal. Traversals rooted at a variable (`aws_vpc.main.id`,
/// `var.list[count.index]`, `aws_instance.web[*].id`) become `Reference` parts, with
/// index operators rendered as `[<hcl expr>]` and splats as `[*]`. Traversals rooted at
/// any other expression become nested `Index` / `GetAttr` expressions.
fn traversal_to_expression(traversal: &hcl::expr::Traversal) -> Result<Expression> {
    use hcl::expr::TraversalOperator as Op;
    if let hcl::Expression::Variable(var) = &traversal.expr {
        let mut parts = vec![var.to_string()];
        for operator in &traversal.operators {
            match operator {
                Op::GetAttr(ident) => parts.push(ident.to_string()),
                Op::Index(idx) => parts.push(format!("[{}]", idx)),
                Op::LegacyIndex(n) => parts.push(format!("[{}]", n)),
                Op::AttrSplat | Op::FullSplat => parts.push("[*]".to_string()),
            }
        }
        return Ok(Expression::Reference(parts));
    }

    let mut current = hcl_expr_to_expression(&traversal.expr)?;
    for operator in &traversal.operators {
        current = match operator {
            Op::GetAttr(ident) => Expression::GetAttr {
                object: Box::new(current),
                name: ident.to_string(),
            },
            Op::Index(idx) => Expression::Index {
                collection: Box::new(current),
                key: Box::new(hcl_expr_to_expression(idx)?),
            },
            Op::LegacyIndex(n) => Expression::Index {
                collection: Box::new(current),
                key: Box::new(Expression::Literal(Value::Int(*n as i128))),
            },
            Op::AttrSplat | Op::FullSplat => bail!(
                "splat on a non-reference expression is not supported yet: `{}`",
                hcl::Expression::Traversal(Box::new(traversal.clone()))
            ),
        };
    }
    Ok(current)
}

/// Convert a nested block (e.g. `ingress { ... }`) to a map value.
fn parse_nested_block_as_value(block: &hcl::Block) -> Result<Value> {
    if block.identifier() == "dynamic" {
        bail!("dynamic blocks are not supported yet");
    }
    let mut entries = Vec::new();

    for structure in block.body().iter() {
        match structure {
            hcl::Structure::Attribute(attr) => {
                let value = expr_to_value(&attr.expr)
                    .with_context(|| format!("in `{}.{}`", block.identifier(), attr.key))?;
                entries.push((attr.key.to_string(), value));
            }
            hcl::Structure::Block(inner) => {
                let ident = inner.identifier();
                let nested = parse_nested_block_as_value(inner)?;
                // Repeated nested blocks collect into a list
                if let Some(pos) = entries.iter().position(|(k, _)| k == ident) {
                    let (_, existing) = entries.remove(pos);
                    let list = match existing {
                        Value::List(mut items) => {
                            items.push(nested);
                            items
                        }
                        other => vec![other, nested],
                    };
                    entries.push((ident.to_string(), Value::List(list)));
                } else {
                    entries.push((ident.to_string(), nested));
                }
            }
        }
    }

    Ok(Value::Map(entries))
}

// ─── Helper Functions ────────────────────────────────────────────────────────

fn expr_to_string(expr: &hcl::Expression) -> String {
    match expr {
        hcl::Expression::String(s) => s.clone(),
        hcl::Expression::Variable(v) => v.to_string(),
        hcl::Expression::Number(n) => n.to_string(),
        hcl::Expression::Bool(b) => b.to_string(),
        hcl::Expression::Null => "null".to_string(),
        hcl::Expression::Traversal(t) => {
            // The base is usually a name, but a provider called `null` (or `true`) parses as
            // that literal: `provider = null.west`.
            let mut out = expr_to_string(&t.expr);
            for op in &t.operators {
                match op {
                    hcl::expr::TraversalOperator::GetAttr(ident) => {
                        out.push('.');
                        out.push_str(ident);
                    }
                    // Instance keys as in addresses: `a.b[0]`, `a.b["k"]`
                    hcl::expr::TraversalOperator::Index(hcl::Expression::String(k)) => {
                        out.push_str(&format!("[\"{k}\"]"));
                    }
                    hcl::expr::TraversalOperator::Index(idx) => {
                        out.push_str(&format!("[{}]", expr_to_string(idx)));
                    }
                    _ => {}
                }
            }
            out
        }
        hcl::Expression::TemplateExpr(template) => template.to_string(),
        other => other.to_string(),
    }
}

fn object_key_to_string(key: &hcl::expr::ObjectKey) -> Result<String> {
    Ok(match key {
        hcl::expr::ObjectKey::Identifier(id) => id.to_string(),
        hcl::expr::ObjectKey::Expression(hcl::Expression::String(s)) => escape_template(s),
        hcl::expr::ObjectKey::Expression(hcl::Expression::TemplateExpr(t)) => t.to_string(),
        // Bare identifiers are literal keys in HCL (`{ foo = 1 }`)
        hcl::expr::ObjectKey::Expression(hcl::Expression::Variable(v)) => v.to_string(),
        // Any other key expression is evaluated later as an interpolation
        hcl::expr::ObjectKey::Expression(e) => format!("${{{}}}", e),
        _ => bail!("unsupported object key"),
    })
}

fn expr_to_bool(expr: &hcl::Expression) -> bool {
    matches!(expr, hcl::Expression::Bool(true))
}

fn expr_to_string_list(expr: &hcl::Expression) -> Result<Vec<String>> {
    match expr {
        hcl::Expression::Array(arr) => Ok(arr.iter().map(expr_to_string).collect()),
        other => bail!("expected a list, got `{}`", other),
    }
}

/// Map keys are stored as template source, so a literal `${` / `%{`
/// (written `$${` / `%%{` in HCL) must be re-escaped.
fn escape_template(s: &str) -> String {
    s.replace("${", "$${").replace("%{", "%%{")
}

/// Convert an expression nested inside a list/object literal to a `Value`.
/// Non-literal parts are kept as `Value::Expr` for the evaluator.
fn expr_to_value(expr: &hcl::Expression) -> Result<Value> {
    Ok(match expr {
        hcl::Expression::Null => Value::Null,
        hcl::Expression::Bool(b) => Value::Bool(*b),
        hcl::Expression::Number(n) => number_to_value(n)?,
        hcl::Expression::String(s) => Value::String(s.clone()),
        hcl::Expression::Array(arr) => {
            Value::List(arr.iter().map(expr_to_value).collect::<Result<_>>()?)
        }
        hcl::Expression::Object(obj) => Value::Map(
            obj.iter()
                .map(|(k, v)| Ok((object_key_to_string(k)?, expr_to_value(v)?)))
                .collect::<Result<_>>()?,
        ),
        hcl::Expression::Parenthesis(inner) => expr_to_value(inner)?,
        other => Value::Expr(Box::new(hcl_expr_to_expression(other)?)),
    })
}
