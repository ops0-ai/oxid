use std::collections::HashSet;

use colored::Colorize;

use crate::config::types::*;

/// Validation error for count/for_each reference issues.
#[derive(Debug)]
pub struct ValidationError {
    pub source: String,
    pub ref_address: String,
    pub attr_accessed: String,
}

/// Print validation errors with colored, formatted output.
pub fn print_validation_errors(errors: &[ValidationError]) {
    for (i, err) in errors.iter().enumerate() {
        if i > 0 {
            eprintln!();
        }
        eprintln!(
            "{} {}",
            "Error:".red().bold(),
            "Missing resource instance key".bold()
        );
        eprintln!();
        eprintln!("  {} {}", "on".dimmed(), err.source.yellow());
        eprintln!();
        eprintln!(
            "  Because {} has {} set, its attributes must be",
            err.ref_address.cyan().bold(),
            "\"count\" or \"for_each\"".white().bold()
        );
        eprintln!("  accessed on specific instances.");
        eprintln!();
        eprintln!(
            "  {} to correlate with indices of a referring resource:",
            "For example,".dimmed()
        );
        eprintln!(
            "      {}",
            format!("{}[count.index].{}", err.ref_address, err.attr_accessed).green()
        );
        eprintln!();
        eprintln!("  {} to access all instances:", "Or".dimmed());
        eprintln!(
            "      {}",
            format!("{}[*].{}", err.ref_address, err.attr_accessed).green()
        );
    }
    eprintln!();
    eprintln!(
        "{} Configuration contains {} error(s). Fix the errors above to continue.",
        "Error:".red().bold(),
        errors.len().to_string().red().bold()
    );
}

/// OpenTofu's refusal of a reference a destroy-time provisioner may not make.
const DESTROY_REFERENCE: &str = "Invalid reference from destroy provisioner: Destroy-time \
     provisioners and their connection configurations may only reference attributes of the \
     related resource, via 'self', 'count.index', or 'each.key'.\n\nReferences to other \
     resources during the destroy phase can cause dependency cycles and interact poorly with \
     create_before_destroy.";

/// Refuses, in `workspace` and the modules it calls, a destroy-time provisioner (of a
/// resource or a `removed` block), or a connection block it uses, that references anything
/// but `self`, `count.index`, `each.key`, `path.*` and `terraform.*` (OpenTofu's
/// "Invalid reference from destroy provisioner"): its evaluation context has nothing else.
pub fn refuse_destroy_references(workspace: &WorkspaceConfig) -> anyhow::Result<()> {
    let mut stack = vec![(workspace, String::new())];
    while let Some((ws, path)) = stack.pop() {
        check_destroy_references(ws, &path)?;
        for m in &ws.modules {
            let child_path = match path.as_str() {
                "" => format!("module.{}", m.name),
                p => format!("{p}.module.{}", m.name),
            };
            stack.extend(m.child.as_deref().map(|c| (c, child_path)));
        }
    }
    Ok(())
}

/// [`refuse_destroy_references`] for the module `ws` (at the path `module`) only.
pub fn check_destroy_references(ws: &WorkspaceConfig, module: &str) -> anyhow::Result<()> {
    let at = |what: String, l: Option<&SourceLocation>| {
        let m = match module {
            "" => String::new(),
            m => format!("{m}."),
        };
        let line = l.map(|l| format!(" ({}:{})", l.file, l.line));
        format!("{m}{what}{}", line.unwrap_or_default())
    };
    for r in &ws.resources {
        let destroy: Vec<&ProvisionerConfig> = (r.provisioners.iter())
            .filter(|p| p.when == ProvisionerWhen::Destroy)
            .collect();
        if destroy.is_empty() {
            continue;
        }
        let what = format!("{}.{}", r.resource_type, r.name);
        let own = r.connection.iter().flat_map(|c| c.expressions());
        for e in own {
            check_destroy_expression(e)
                .map_err(|m| anyhow::anyhow!("{}: {m}", at(what.clone(), None)))?;
        }
        for p in destroy {
            let exprs =
                (p.config.values()).chain(p.connection.iter().flat_map(|c| c.expressions()));
            for e in exprs {
                check_destroy_expression(e).map_err(|m| {
                    anyhow::anyhow!("{}: {m}", at(what.clone(), p.location.as_ref()))
                })?;
            }
        }
    }
    for rm in &ws.removed {
        for p in &rm.provisioners {
            let exprs =
                (p.config.values()).chain(p.connection.iter().flat_map(|c| c.expressions()));
            for e in exprs {
                check_destroy_expression(e).map_err(|m| {
                    let what = format!("removed {{ from = {} }}", rm.from);
                    anyhow::anyhow!("{}: {m}", at(what, p.location.as_ref()))
                })?;
            }
        }
    }
    Ok(())
}

/// [`DESTROY_REFERENCE`] when `e` references what a destroy-time provisioner may not.
fn check_destroy_expression(e: &Expression) -> Result<(), &'static str> {
    let mut bound = HashSet::new();
    e.walk(&mut |x| match x {
        Expression::ForExpr {
            key_var, val_var, ..
        } => {
            bound.extend(key_var.clone());
            bound.insert(val_var.clone());
        }
        Expression::DynamicBlocks { iterator, .. } => {
            bound.insert(iterator.clone());
        }
        _ => {}
    });
    let allowed = |p: &[String]| {
        let second = p.get(1).map(String::as_str);
        match p[0].as_str() {
            "self" | "path" => true,
            "count" => second == Some("index"),
            "each" => second == Some("key"),
            "terraform" => true,
            head => bound.contains(head) || head == crate::executor::eval::SPLAT_ITEM,
        }
    };
    let mut refused = false;
    let mut nested = Vec::new();
    e.walk(&mut |x| match x {
        Expression::Reference(p) => {
            refused |= !allowed(p);
            nested.extend(
                reference_indexes(p)
                    .filter_map(|i| crate::hcl::parser::parse_expression_str(i).ok()),
            );
        }
        Expression::Literal(v) => {
            let mut keys = Vec::new();
            crate::config::loader::template_keys(v, &mut keys);
            nested.extend(
                keys.iter()
                    .filter_map(|k| crate::hcl::parser::parse_template(k).ok()),
            );
        }
        _ => {}
    });
    if refused {
        return Err(DESTROY_REFERENCE);
    }
    nested.iter().try_for_each(check_destroy_expression)
}

/// Validate that references to resources with count/for_each include an index or splat.
///
/// Terraform requires that when a resource has `count` or `for_each`, any reference to it
/// must use an index (e.g. `aws_instance.main[0].id`) or splat (`aws_instance.main[*].id`).
/// A bare reference like `aws_instance.main.id` is invalid. Every module of the tree is
/// checked, each against its own resources.
pub fn validate_count_references(workspace: &WorkspaceConfig) -> Vec<ValidationError> {
    let mut errors = Vec::new();
    validate_module(workspace, "", &mut errors);
    errors
}

/// [`validate_count_references`] for the module `workspace` at `prefix` (`""`, or
/// `module.a.module.b.`), and the modules it calls.
fn validate_module(workspace: &WorkspaceConfig, prefix: &str, errors: &mut Vec<ValidationError>) {
    check_module(workspace, prefix, errors);
    for m in &workspace.modules {
        if let Some(child) = &m.child {
            validate_module(child, &format!("{prefix}module.{}.", m.name), errors);
        }
    }
}

fn check_module(workspace: &WorkspaceConfig, prefix: &str, errors: &mut Vec<ValidationError>) {
    // Build set of multi-instance resources (those with count or for_each)
    let mut multi_instance: HashSet<String> = HashSet::new();
    for resource in &workspace.resources {
        if resource.count.is_some() || resource.for_each.is_some() {
            multi_instance.insert(format!("{}.{}", resource.resource_type, resource.name));
        }
    }
    for data_source in &workspace.data_sources {
        if data_source.count.is_some() || data_source.for_each.is_some() {
            multi_instance.insert(format!(
                "data.{}.{}",
                data_source.resource_type, data_source.name
            ));
        }
    }

    if multi_instance.is_empty() {
        return;
    }

    // Check resource attributes
    for resource in &workspace.resources {
        let source_addr = format!("{prefix}{}.{}", resource.resource_type, resource.name);
        for (attr_name, expr) in &resource.attributes {
            check_expression(expr, &multi_instance, &source_addr, Some(attr_name), errors);
        }
        if let Some(ref count_expr) = resource.count {
            check_expression(
                count_expr,
                &multi_instance,
                &source_addr,
                Some("count"),
                errors,
            );
        }
        if let Some(ref for_each_expr) = resource.for_each {
            check_expression(
                for_each_expr,
                &multi_instance,
                &source_addr,
                Some("for_each"),
                errors,
            );
        }
    }

    // Check data source attributes
    for data_source in &workspace.data_sources {
        let source_addr = format!(
            "{prefix}data.{}.{}",
            data_source.resource_type, data_source.name
        );
        for (attr_name, expr) in &data_source.attributes {
            check_expression(expr, &multi_instance, &source_addr, Some(attr_name), errors);
        }
    }

    // Check the arguments of module calls
    for m in &workspace.modules {
        let source_addr = format!("{prefix}module.{}", m.name);
        for (name, expr) in &m.variables {
            check_expression(expr, &multi_instance, &source_addr, Some(name), errors);
        }
    }

    // Check output values
    for output in &workspace.outputs {
        let source_addr = format!("{prefix}output.{}", output.name);
        check_expression(&output.value, &multi_instance, &source_addr, None, errors);
    }

    // Check locals
    for (name, expr) in &workspace.locals {
        let source_addr = format!("{prefix}local.{}", name);
        check_expression(expr, &multi_instance, &source_addr, None, errors);
    }
}

fn check_expression(
    expr: &Expression,
    multi_instance: &HashSet<String>,
    source_addr: &str,
    attr_name: Option<&str>,
    errors: &mut Vec<ValidationError>,
) {
    match expr {
        Expression::Reference(parts) => {
            check_reference(parts, multi_instance, source_addr, attr_name, errors);
        }
        Expression::Literal(val) => {
            check_value(val, multi_instance, source_addr, attr_name, errors);
        }
        Expression::FunctionCall { args, .. } => {
            for arg in args {
                check_expression(arg, multi_instance, source_addr, attr_name, errors);
            }
        }
        Expression::Conditional {
            condition,
            true_val,
            false_val,
        } => {
            check_expression(condition, multi_instance, source_addr, attr_name, errors);
            check_expression(true_val, multi_instance, source_addr, attr_name, errors);
            check_expression(false_val, multi_instance, source_addr, attr_name, errors);
        }
        Expression::ForExpr {
            collection,
            key_expr,
            value_expr,
            condition,
            ..
        } => {
            check_expression(collection, multi_instance, source_addr, attr_name, errors);
            if let Some(k) = key_expr {
                check_expression(k, multi_instance, source_addr, attr_name, errors);
            }
            check_expression(value_expr, multi_instance, source_addr, attr_name, errors);
            if let Some(c) = condition {
                check_expression(c, multi_instance, source_addr, attr_name, errors);
            }
        }
        Expression::DynamicBlocks {
            for_each, content, ..
        } => {
            check_expression(for_each, multi_instance, source_addr, attr_name, errors);
            check_expression(content, multi_instance, source_addr, attr_name, errors);
        }
        Expression::Template(parts) => {
            for e in parts.iter().flat_map(TemplatePart::expressions) {
                check_expression(e, multi_instance, source_addr, attr_name, errors);
            }
        }
        Expression::Index { collection, key } => {
            check_expression(collection, multi_instance, source_addr, attr_name, errors);
            check_expression(key, multi_instance, source_addr, attr_name, errors);
        }
        Expression::GetAttr { object, .. } => {
            check_expression(object, multi_instance, source_addr, attr_name, errors);
        }
        Expression::BinaryOp { left, right, .. } => {
            check_expression(left, multi_instance, source_addr, attr_name, errors);
            check_expression(right, multi_instance, source_addr, attr_name, errors);
        }
        Expression::UnaryOp { operand, .. } => {
            check_expression(operand, multi_instance, source_addr, attr_name, errors);
        }
        Expression::Splat { source, each } => {
            check_expression(source, multi_instance, source_addr, attr_name, errors);
            check_expression(each, multi_instance, source_addr, attr_name, errors);
        }
    }
}

/// Check a Reference for bare access to a multi-instance resource.
fn check_reference(
    parts: &[String],
    multi_instance: &HashSet<String>,
    source_addr: &str,
    attr_name: Option<&str>,
    errors: &mut Vec<ValidationError>,
) {
    if parts.len() < 3 {
        return;
    }

    match parts[0].as_str() {
        "var" | "local" | "each" | "count" | "path" | "terraform" | "self" | "module" => (),
        "data" if parts.len() >= 4 => {
            let ref_address = format!("data.{}.{}", parts[1], parts[2]);
            if multi_instance.contains(&ref_address) && !parts[3].starts_with('[') {
                push_missing_key_error(errors, source_addr, attr_name, &ref_address, &parts[3]);
            }
        }
        _ => {
            let ref_address = format!("{}.{}", parts[0], parts[1]);
            if multi_instance.contains(&ref_address) && !parts[2].starts_with('[') {
                push_missing_key_error(errors, source_addr, attr_name, &ref_address, &parts[2]);
            }
        }
    }
}

fn push_missing_key_error(
    errors: &mut Vec<ValidationError>,
    source_addr: &str,
    attr_name: Option<&str>,
    ref_address: &str,
    attr_accessed: &str,
) {
    let source = match attr_name {
        Some(a) => format!("{}, in attribute \"{}\"", source_addr, a),
        None => source_addr.to_string(),
    };
    errors.push(ValidationError {
        source,
        ref_address: ref_address.to_string(),
        attr_accessed: attr_accessed.to_string(),
    });
}

/// Check literal values for ${...} references to multi-instance resources.
fn check_value(
    val: &Value,
    multi_instance: &HashSet<String>,
    source_addr: &str,
    attr_name: Option<&str>,
    errors: &mut Vec<ValidationError>,
) {
    match val {
        Value::String(s) => {
            let mut remaining = s.as_str();
            while let Some(start) = remaining.find("${") {
                if let Some(end) = remaining[start + 2..].find('}') {
                    let ref_str = &remaining[start + 2..start + 2 + end];
                    let parts: Vec<String> =
                        ref_str.split('.').map(|p| p.trim().to_string()).collect();
                    check_reference(&parts, multi_instance, source_addr, attr_name, errors);
                    remaining = &remaining[start + 2 + end + 1..];
                } else {
                    break;
                }
            }
        }
        Value::List(items) => {
            for item in items {
                check_value(item, multi_instance, source_addr, attr_name, errors);
            }
        }
        Value::Map(entries) => {
            for (_, v) in entries {
                check_value(v, multi_instance, source_addr, attr_name, errors);
            }
        }
        Value::Expr(expr) => check_expression(expr, multi_instance, source_addr, attr_name, errors),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn make_workspace_with_count() -> WorkspaceConfig {
        WorkspaceConfig {
            resources: vec![ResourceConfig {
                resource_type: "aws_instance".to_string(),
                name: "main".to_string(),
                provider_ref: None,
                count: Some(Expression::Literal(Value::Int(3))),
                for_each: None,
                depends_on: vec![],
                lifecycle: LifecycleConfig::default(),
                attributes: HashMap::new(),
                block_paths: Default::default(),
                provisioners: vec![],
                connection: None,
                source_location: None,
            }],
            outputs: vec![OutputConfig {
                name: "instance_id".to_string(),
                value: Expression::Reference(vec![
                    "aws_instance".to_string(),
                    "main".to_string(),
                    "id".to_string(),
                ]),
                description: None,
                sensitive: false,
                depends_on: vec![],
                preconditions: vec![],
                ephemeral: false,
                deprecated: None,
            }],
            ..Default::default()
        }
    }

    #[test]
    fn bare_reference_to_counted_resource_errors() {
        let ws = make_workspace_with_count();
        let errors = validate_count_references(&ws);
        assert_eq!(errors.len(), 1);
        assert!(errors[0].source.contains("output.instance_id"));
        assert_eq!(errors[0].ref_address, "aws_instance.main");
        assert_eq!(errors[0].attr_accessed, "id");
    }

    #[test]
    fn indexed_reference_to_counted_resource_ok() {
        let mut ws = make_workspace_with_count();
        ws.outputs[0].value = Expression::Reference(vec![
            "aws_instance".to_string(),
            "main".to_string(),
            "[0]".to_string(),
            "id".to_string(),
        ]);
        let errors = validate_count_references(&ws);
        assert!(errors.is_empty());
    }

    #[test]
    fn splat_reference_to_counted_resource_ok() {
        let mut ws = make_workspace_with_count();
        ws.outputs[0].value = Expression::Reference(vec![
            "aws_instance".to_string(),
            "main".to_string(),
            "[*]".to_string(),
            "id".to_string(),
        ]);
        let errors = validate_count_references(&ws);
        assert!(errors.is_empty());
    }

    #[test]
    fn bare_reference_to_non_counted_resource_ok() {
        let mut ws = make_workspace_with_count();
        ws.resources[0].count = None; // remove count
        let errors = validate_count_references(&ws);
        assert!(errors.is_empty());
    }

    #[test]
    fn interpolated_bare_reference_errors() {
        let mut ws = make_workspace_with_count();
        ws.outputs[0].value =
            Expression::Literal(Value::String("${aws_instance.main.id}".to_string()));
        let errors = validate_count_references(&ws);
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].ref_address, "aws_instance.main");
    }

    #[test]
    fn no_multi_instance_resources_ok() {
        let ws = WorkspaceConfig {
            resources: vec![ResourceConfig {
                resource_type: "aws_vpc".to_string(),
                name: "main".to_string(),
                provider_ref: None,
                count: None,
                for_each: None,
                depends_on: vec![],
                lifecycle: LifecycleConfig::default(),
                attributes: HashMap::new(),
                block_paths: Default::default(),
                provisioners: vec![],
                connection: None,
                source_location: None,
            }],
            outputs: vec![OutputConfig {
                name: "vpc_id".to_string(),
                value: Expression::Reference(vec![
                    "aws_vpc".to_string(),
                    "main".to_string(),
                    "id".to_string(),
                ]),
                description: None,
                sensitive: false,
                depends_on: vec![],
                preconditions: vec![],
                ephemeral: false,
                deprecated: None,
            }],
            ..Default::default()
        };
        let errors = validate_count_references(&ws);
        assert!(errors.is_empty());
    }

    #[test]
    fn var_and_local_references_skipped() {
        let ws = WorkspaceConfig {
            resources: vec![ResourceConfig {
                resource_type: "aws_instance".to_string(),
                name: "main".to_string(),
                provider_ref: None,
                count: Some(Expression::Literal(Value::Int(3))),
                for_each: None,
                depends_on: vec![],
                lifecycle: LifecycleConfig::default(),
                attributes: HashMap::new(),
                block_paths: Default::default(),
                provisioners: vec![],
                connection: None,
                source_location: None,
            }],
            outputs: vec![OutputConfig {
                name: "region".to_string(),
                value: Expression::Reference(vec!["var".to_string(), "aws_region".to_string()]),
                description: None,
                sensitive: false,
                depends_on: vec![],
                preconditions: vec![],
                ephemeral: false,
                deprecated: None,
            }],
            ..Default::default()
        };
        let errors = validate_count_references(&ws);
        assert!(errors.is_empty());
    }
}
