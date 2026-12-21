use std::path::Path;

use anyhow::{Context, Result};
use serde_json::Value as JsonValue;

use super::parser::{parse_hcl_body, Lines};
use crate::config::types::WorkspaceConfig;

/// Known block types and their expected label counts, matching Terraform's configFileSchema.
const BLOCK_SCHEMA: &[(&str, usize)] = &[
    ("resource", 2),
    ("data", 2),
    ("provider", 1),
    ("variable", 1),
    ("output", 1),
    ("module", 1),
    ("terraform", 0),
    ("locals", 0),
    ("moved", 0),
    ("removed", 0),
    ("check", 1),
    ("import", 0),
    ("ephemeral", 2),
];

/// Parse a `.tf.json` file into a WorkspaceConfig.
///
/// Converts JSON → hcl::Body → reuses the existing parse_hcl_body() logic.
pub fn parse_tf_json(content: &str, file_path: &Path) -> Result<WorkspaceConfig> {
    parse_hcl_body(
        tf_json_body(content, file_path)?,
        file_path,
        &Lines::default(),
    )
}

/// A `.tf.json` file as the hcl::Body that `parse_hcl_body` reads.
pub(crate) fn tf_json_body(content: &str, file_path: &Path) -> Result<hcl::Body> {
    let root: JsonValue = serde_json::from_str(content)
        .with_context(|| format!("Failed to parse JSON in: {}", file_path.display()))?;

    let root_obj = root
        .as_object()
        .with_context(|| format!("Expected JSON object at root of {}", file_path.display()))?;

    json_to_body(root_obj, file_path)
}

/// Convert a root-level JSON object into an hcl::Body.
///
/// Each top-level key is matched against BLOCK_SCHEMA to determine how many
/// label levels to peel before reaching the block body.
fn json_to_body(root: &serde_json::Map<String, JsonValue>, file_path: &Path) -> Result<hcl::Body> {
    let mut body_builder = hcl::Body::builder();

    for (key, value) in root {
        // Strip "//" comment keys (FR-010)
        if key == "//" {
            continue;
        }

        if let Some(&(_, label_count)) = BLOCK_SCHEMA.iter().find(|&&(name, _)| name == key) {
            if key == "locals" {
                // locals is special: top-level key-value pairs become attributes
                let blocks = convert_locals_block(value, file_path)?;
                for block in blocks {
                    body_builder = body_builder.add_block(block);
                }
            } else {
                let blocks = convert_block(key, value, label_count, file_path)?;
                for block in blocks {
                    body_builder = body_builder.add_block(block);
                }
            }
        } else {
            anyhow::bail!(
                "{}: unknown top-level block type `{}`",
                file_path.display(),
                key
            );
        }
    }

    Ok(body_builder.build())
}

/// Recursively peel labels from nested JSON objects to produce HCL blocks.
///
/// For a block type with N labels, this peels N levels of JSON nesting.
/// At any level, if the value is a JSON array, each element produces a separate block.
fn convert_block(
    block_type: &str,
    value: &JsonValue,
    labels_remaining: usize,
    file_path: &Path,
) -> Result<Vec<hcl::Block>> {
    if labels_remaining == 0 {
        // No more labels to peel — this value IS the block body
        return convert_block_body_values(block_type, &[], value, file_path);
    }

    // Peel one label level
    match value {
        JsonValue::Object(obj) => {
            let mut blocks = Vec::new();
            for (label, inner_value) in obj {
                if label == "//" {
                    continue;
                }
                if labels_remaining == 1 {
                    // Last label — inner_value is the block body (or array of bodies)
                    let mut produced =
                        convert_block_body_values(block_type, &[label], inner_value, file_path)?;
                    blocks.append(&mut produced);
                } else {
                    // More labels to peel
                    match inner_value {
                        JsonValue::Object(inner_obj) => {
                            for (label2, deeper_value) in inner_obj {
                                if label2 == "//" {
                                    continue;
                                }
                                let mut produced = convert_block_body_values(
                                    block_type,
                                    &[label, label2],
                                    deeper_value,
                                    file_path,
                                )?;
                                blocks.append(&mut produced);
                            }
                        }
                        JsonValue::Null => {} // skip null values
                        other => {
                            anyhow::bail!(
                                "Expected object for block type '{}' label peeling in {}, got {}",
                                block_type,
                                file_path.display(),
                                json_type_name(other)
                            );
                        }
                    }
                }
            }
            Ok(blocks)
        }
        JsonValue::Null => Ok(Vec::new()),
        other => {
            anyhow::bail!(
                "Expected object for block type '{}' in {}, got {}",
                block_type,
                file_path.display(),
                json_type_name(other)
            );
        }
    }
}

/// Convert a JSON value into one or more HCL blocks with the given type and labels.
/// Handles the array-vs-object disambiguation (FR-012).
fn convert_block_body_values(
    block_type: &str,
    labels: &[&str],
    value: &JsonValue,
    file_path: &Path,
) -> Result<Vec<hcl::Block>> {
    match value {
        JsonValue::Array(arr) => {
            // Array → each element is a separate block instance
            let mut blocks = Vec::new();
            for element in arr {
                let block = build_single_block(block_type, labels, element, file_path)?;
                blocks.push(block);
            }
            Ok(blocks)
        }
        JsonValue::Object(_) => {
            let block = build_single_block(block_type, labels, value, file_path)?;
            Ok(vec![block])
        }
        JsonValue::Null => Ok(Vec::new()),
        other => {
            anyhow::bail!(
                "Expected object or array for block '{}' body in {}, got {}",
                block_type,
                file_path.display(),
                json_type_name(other)
            );
        }
    }
}

/// Build a single HCL block from a JSON object body.
fn build_single_block(
    block_type: &str,
    labels: &[&str],
    body_value: &JsonValue,
    file_path: &Path,
) -> Result<hcl::Block> {
    let obj = body_value.as_object().with_context(|| {
        format!(
            "Expected object for block '{}' body in {}",
            block_type,
            file_path.display()
        )
    })?;

    let mut builder = hcl::Block::builder(block_type);
    for label in labels {
        builder = builder.add_label(*label);
    }

    for (key, val) in obj {
        if key == "//" {
            continue;
        }

        // Check if this key represents a nested block (value is object or array of objects)
        // Nested blocks within resources follow the same pattern as top-level blocks.
        // We need to distinguish attributes from nested blocks:
        // - Known nested block types (lifecycle, provisioner, backend, required_providers, etc.)
        //   are always blocks
        // - For resource/data bodies, objects that look like block bodies are treated as
        //   attributes (maps) unless they are known nested block names
        if is_nested_block(block_type, key, val) {
            let nested_blocks = convert_nested_blocks(key, val, file_path)?;
            for nested in nested_blocks {
                builder = builder.add_block(nested);
            }
        } else {
            // A nested block is an object here, so `dynamic` inside one cannot be told from a
            // map key without the schema: refuse it rather than send it as an argument.
            if matches!(
                block_type,
                "resource" | "data" | "ephemeral" | "provider" | "content"
            ) && !matches!(
                key.as_str(),
                "count" | "for_each" | "depends_on" | "provider"
            ) && has_dynamic_block(val)
            {
                anyhow::bail!(
                    "{}: `{key}` holds a `dynamic` block (labels with `for_each`/`content`): \
                     dynamic blocks inside nested blocks are not supported yet in .tf.json",
                    file_path.display()
                );
            }
            // A variable's default is a literal value in JSON, as in OpenTofu: no templates.
            let expr = match (block_type, key.as_str()) {
                ("variable", "default")
                | ("variable" | "output", "sensitive" | "ephemeral" | "deprecated") => {
                    json_value_to_literal(val)
                }
                _ => json_value_to_expression(val),
            };
            builder = builder.add_attribute((key.as_str(), expr));
        }
    }

    Ok(builder.build())
}

/// Whether an object at any depth in `value` has a `dynamic` key shaped like dynamic blocks:
/// labels, each to a body (or a list of bodies) with `for_each` or `content`. Other `dynamic`
/// keys (`"dynamic": "strict"` in a manifest, a tag named `dynamic`) are ordinary map keys.
fn has_dynamic_block(value: &JsonValue) -> bool {
    let is_body = |b: &JsonValue| {
        b.as_object()
            .is_some_and(|o| o.contains_key("for_each") || o.contains_key("content"))
    };
    let is_labels = |v: &JsonValue| {
        v.as_object().is_some_and(|labels| {
            labels.values().any(|b| match b {
                JsonValue::Array(bodies) => bodies.iter().any(is_body),
                b => is_body(b),
            })
        })
    };
    // `{"label": body}`, or a list of such objects (HCL JSON allows both)
    let is_dynamic = |v: &JsonValue| match v {
        JsonValue::Array(items) => items.iter().any(is_labels),
        v => is_labels(v),
    };
    match value {
        JsonValue::Object(obj) => {
            obj.get("dynamic").is_some_and(is_dynamic) || obj.values().any(has_dynamic_block)
        }
        JsonValue::Array(items) => items.iter().any(has_dynamic_block),
        _ => false,
    }
}

/// Determine if a key within a block body represents a nested block.
///
/// In Terraform JSON, nested blocks are represented as objects or arrays of objects
/// with specific known keys. This checks against known nested block names.
fn is_nested_block(parent_block_type: &str, key: &str, _value: &JsonValue) -> bool {
    // Known nested blocks by parent type
    let is_known_nested = match parent_block_type {
        "resource" | "data" | "ephemeral" => {
            matches!(key, "lifecycle" | "provisioner" | "connection" | "dynamic")
        }
        "provider" | "content" => key == "dynamic",
        "dynamic" => key == "content",
        "lifecycle" => matches!(key, "precondition" | "postcondition"),
        "removed" => matches!(key, "lifecycle" | "provisioner"),
        "provisioner" => key == "connection",
        "module" => key == "lifecycle",
        "check" => matches!(key, "data" | "assert"),
        "terraform" => matches!(
            key,
            "backend" | "required_providers" | "cloud" | "encryption"
        ),
        "encryption" => matches!(
            key,
            "key_provider" | "method" | "state" | "plan" | "remote_state_data_sources"
        ),
        "remote_state_data_sources" => matches!(key, "default" | "remote_state_data_source"),
        "state" | "plan" | "default" | "remote_state_data_source" | "fallback" => key == "fallback",
        "output" => key == "precondition",
        "variable" => key == "validation",
        _ => false,
    };

    if is_known_nested {
        return true;
    }

    // For terraform > backend, the value is {"backend_type": {config}} which is a labeled block
    // For provisioner blocks in resources, value is {"provisioner_type": {config}}
    false
}

/// Convert a nested block value (object or array of objects) into HCL blocks.
fn convert_nested_blocks(
    key: &str,
    value: &JsonValue,
    file_path: &Path,
) -> Result<Vec<hcl::Block>> {
    match key {
        "backend" => {
            // backend is a labeled block: {"local": {"path": "..."}}
            if let JsonValue::Object(obj) = value {
                let mut blocks = Vec::new();
                for (backend_type, config) in obj {
                    if backend_type == "//" {
                        continue;
                    }
                    let block = build_single_block("backend", &[backend_type], config, file_path)?;
                    blocks.push(block);
                }
                Ok(blocks)
            } else {
                Ok(Vec::new())
            }
        }
        "required_providers" => {
            // required_providers is an unlabeled block with attributes
            if let JsonValue::Object(obj) = value {
                let mut builder = hcl::Block::builder("required_providers");
                for (provider_name, constraint) in obj {
                    if provider_name == "//" {
                        continue;
                    }
                    let expr = json_value_to_expression(constraint);
                    builder = builder.add_attribute((provider_name.as_str(), expr));
                }
                Ok(vec![builder.build()])
            } else {
                Ok(Vec::new())
            }
        }
        // Blocks with labels: {"<type>": {"<name>": {...}}} and {"<address>": {...}}.
        "key_provider" | "method" | "data" => convert_block(key, value, 2, file_path),
        "remote_state_data_source" => convert_block(key, value, 1, file_path),
        // A labeled block: {"ingress": {"for_each": ..., "content": {...}}} (or a list of bodies)
        "dynamic" => {
            let obj = value
                .as_object()
                .with_context(|| format!("{}: `dynamic` must be an object", file_path.display()))?;
            let mut blocks = Vec::new();
            for (label, body) in obj.iter().filter(|(l, _)| *l != "//") {
                blocks.extend(convert_block_body_values(key, &[label], body, file_path)?);
            }
            Ok(blocks)
        }
        // A labeled block, {"local-exec": {...}}, or a list of them to keep their order:
        // [{"local-exec": {...}}, {"remote-exec": {...}}].
        // shortcut: serde_json sorts object keys, so several types in one object
        // ({"remote-exec": .., "local-exec": ..}) run in name order, not source order; enable
        // serde_json's preserve_order if a configuration relies on that form.
        "provisioner" => match value {
            JsonValue::Array(items) => items
                .iter()
                .map(|i| convert_nested_blocks(key, i, file_path))
                .collect::<Result<Vec<_>>>()
                .map(|blocks| blocks.concat()),
            _ => convert_block(key, value, 1, file_path),
        },
        // Generic nested block (lifecycle, connection, etc.), with its own nested blocks
        _ => match value {
            JsonValue::Array(arr) => {
                let mut blocks = Vec::new();
                for item in arr.iter().filter(|i| i.is_object()) {
                    blocks.push(build_single_block(key, &[], item, file_path)?);
                }
                Ok(blocks)
            }
            JsonValue::Object(_) => Ok(vec![build_single_block(key, &[], value, file_path)?]),
            _ => Ok(Vec::new()),
        },
    }
}

/// Convert a "locals" block. In JSON, locals is an object of key-value pairs
/// that become attributes in a `locals {}` block.
fn convert_locals_block(value: &JsonValue, file_path: &Path) -> Result<Vec<hcl::Block>> {
    let obj = value.as_object().with_context(|| {
        format!(
            "Expected object for 'locals' block in {}",
            file_path.display()
        )
    })?;

    let mut builder = hcl::Block::builder("locals");
    for (key, val) in obj {
        if key == "//" {
            continue;
        }
        let expr = json_value_to_expression(val);
        builder = builder.add_attribute((key.as_str(), expr));
    }

    Ok(vec![builder.build()])
}

/// A JSON value taken literally: strings and object keys are not templates.
fn json_value_to_literal(value: &JsonValue) -> hcl::Expression {
    match value {
        JsonValue::String(s) => hcl::Expression::String(s.clone()),
        JsonValue::Array(arr) => {
            hcl::Expression::Array(arr.iter().map(json_value_to_literal).collect())
        }
        JsonValue::Object(obj) => hcl::Expression::Object(
            obj.iter()
                .map(|(k, v)| {
                    (
                        hcl::expr::ObjectKey::Expression(hcl::Expression::String(k.clone())),
                        json_value_to_literal(v),
                    )
                })
                .collect(),
        ),
        other => json_value_to_expression(other),
    }
}

/// Convert a serde_json::Value into an hcl::Expression.
fn json_value_to_expression(value: &JsonValue) -> hcl::Expression {
    match value {
        JsonValue::Null => hcl::Expression::Null,
        JsonValue::Bool(b) => hcl::Expression::Bool(*b),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_u64() {
                hcl::Expression::Number(hcl::Number::from(i))
            } else if let Some(i) = n.as_i64() {
                hcl::Expression::Number(hcl::Number::from(i))
            } else if let Some(f) = n.as_f64() {
                hcl::Number::from_f64(f)
                    .map(hcl::Expression::Number)
                    .unwrap_or(hcl::Expression::Null)
            } else {
                hcl::Expression::Null
            }
        }
        // Interpolations in tf.json strings are templates, read as hclsyntax's
        // `ParseTemplate` reads them (no backslash escapes; strip markers trim one line), as
        // heredocs are.
        JsonValue::String(s) if s.contains("${") || s.contains("%{") => {
            hcl::Expression::TemplateExpr(Box::new(hcl::expr::TemplateExpr::Heredoc(
                hcl::expr::Heredoc::new(hcl::Identifier::unchecked("EOT"), s.clone()),
            )))
        }
        JsonValue::String(s) => hcl::Expression::String(s.clone()),
        JsonValue::Array(arr) => {
            let items: Vec<hcl::Expression> = arr.iter().map(json_value_to_expression).collect();
            hcl::Expression::Array(items)
        }
        JsonValue::Object(obj) => {
            let entries: Vec<(hcl::expr::ObjectKey, hcl::Expression)> = obj
                .iter()
                .filter(|(k, _)| k.as_str() != "//")
                .map(|(k, v)| {
                    // A key holding an interpolation is a template, as in OpenTofu.
                    let key = match k.contains("${") || k.contains("%{") {
                        true => hcl::expr::ObjectKey::Expression(hcl::Expression::TemplateExpr(
                            Box::new(hcl::expr::TemplateExpr::QuotedString(k.clone())),
                        )),
                        false => hcl::expr::ObjectKey::from(k.as_str()),
                    };
                    (key, json_value_to_expression(v))
                })
                .collect();
            hcl::Expression::Object(entries.into_iter().collect())
        }
    }
}

/// Return a human-readable name for a JSON value type (for error messages).
fn json_type_name(value: &JsonValue) -> &'static str {
    match value {
        JsonValue::Null => "null",
        JsonValue::Bool(_) => "boolean",
        JsonValue::Number(_) => "number",
        JsonValue::String(_) => "string",
        JsonValue::Array(_) => "array",
        JsonValue::Object(_) => "object",
    }
}
