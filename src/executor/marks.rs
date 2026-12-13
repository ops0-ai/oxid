//! Sensitivity marks from references, as OpenTofu propagates them.
//!
//! A top-level attribute of a resource or data source is marked when the provider schema
//! marks it sensitive, or when its configuration expression (through functions, templates,
//! locals, ...) references something sensitive: a `sensitive` variable, or a marked
//! attribute of another resource or data source. Marks come from the configuration and the
//! schemas alone, never from values, so they are the same whether values are known or not.

use std::collections::{HashMap, HashSet};

use crate::config::types::{Expression, ResourceConfig, TemplatePart, Value, WorkspaceConfig};

/// Marks of the configured resources and data sources, by base address.
pub struct Marks<'a> {
    workspace: &'a WorkspaceConfig,
    sensitive_vars: HashSet<&'a str>,
    configs: HashMap<String, &'a ResourceConfig>,
    schema: HashMap<String, Vec<String>>,
    memo: HashMap<String, Vec<String>>,
    locals: HashMap<String, bool>,
    /// Bases and locals being worked out (cycles are reported elsewhere; here they are cut).
    visiting: HashSet<String>,
}

impl<'a> Marks<'a> {
    /// `schema`: the schema-sensitive top-level keys of each base address.
    pub fn new(workspace: &'a WorkspaceConfig, schema: HashMap<String, Vec<String>>) -> Self {
        let resources = workspace
            .resources
            .iter()
            .map(|r| (format!("{}.{}", r.resource_type, r.name), r));
        let data = workspace
            .data_sources
            .iter()
            .map(|d| (format!("data.{}.{}", d.resource_type, d.name), d));
        Self {
            workspace,
            sensitive_vars: workspace
                .variables
                .iter()
                .filter(|v| v.sensitive)
                .map(|v| v.name.as_str())
                .collect(),
            configs: resources.chain(data).collect(),
            schema,
            memo: HashMap::new(),
            locals: HashMap::new(),
            visiting: HashSet::new(),
        }
    }

    /// The marked top-level attributes of a configured resource or data source (sorted):
    /// schema-sensitive ones and those whose expression references something sensitive.
    pub fn of(&mut self, base: &str) -> Vec<String> {
        if let Some(m) = self.memo.get(base) {
            return m.clone();
        }
        let Some(config) = self.configs.get(base).copied() else {
            return Vec::new();
        };
        if !self.visiting.insert(base.to_string()) {
            return Vec::new();
        }
        let mut marks = self.schema.get(base).cloned().unwrap_or_default();
        for (key, expr) in &config.attributes {
            if self.expr(expr) {
                marks.push(key.clone());
            }
        }
        marks.sort();
        marks.dedup();
        self.visiting.remove(base);
        self.memo.insert(base.to_string(), marks.clone());
        marks
    }

    /// Whether `expr` references something sensitive.
    pub fn expr(&mut self, expr: &Expression) -> bool {
        match expr {
            Expression::Reference(parts) => self.reference(parts),
            Expression::Literal(v) => self.value(v),
            Expression::FunctionCall { name, args } => match name.as_str() {
                "nonsensitive" => false,
                "sensitive" => true,
                _ => args.iter().any(|a| self.expr(a)),
            },
            // Either branch marks the result, whatever the condition picks (as in OpenTofu).
            Expression::Conditional {
                condition,
                true_val,
                false_val,
            } => self.expr(condition) || self.expr(true_val) || self.expr(false_val),
            Expression::ForExpr {
                collection,
                key_expr,
                value_expr,
                condition,
                ..
            } => {
                self.expr(collection)
                    || key_expr.as_deref().is_some_and(|e| self.expr(e))
                    || self.expr(value_expr)
                    || condition.as_deref().is_some_and(|e| self.expr(e))
            }
            Expression::Template(parts) => parts.iter().any(|p| match p {
                TemplatePart::Literal(_) => false,
                TemplatePart::Interpolation(e) | TemplatePart::Directive(e) => self.expr(e),
            }),
            Expression::Index { collection, key } => self.expr(collection) || self.expr(key),
            Expression::GetAttr { object, .. } => self.expr(object),
            Expression::BinaryOp { left, right, .. } => self.expr(left) || self.expr(right),
            Expression::UnaryOp { operand, .. } => self.expr(operand),
            Expression::Splat { source, each } => self.expr(source) || self.expr(each),
        }
    }

    fn value(&mut self, v: &Value) -> bool {
        match v {
            Value::Expr(e) => self.expr(e),
            Value::List(items) => items.iter().any(|i| self.value(i)),
            // Map keys may be templates (`"${var.k}" = ...`).
            Value::Map(entries) => entries.iter().any(|(k, v)| {
                ((k.contains("${") || k.contains("%{"))
                    && crate::hcl::parser::parse_template(k).is_ok_and(|e| self.expr(&e)))
                    || self.value(v)
            }),
            _ => false,
        }
    }

    fn reference(&mut self, parts: &[String]) -> bool {
        // Index expressions inside the path: var.m[var.key]
        let index_marked = parts
            .iter()
            .filter(|p| p.starts_with('[') && p.len() > 2 && *p != "[*]")
            .any(|p| {
                crate::hcl::parser::parse_expression_str(&p[1..p.len() - 1])
                    .is_ok_and(|e| self.expr(&e))
            });
        if index_marked {
            return true;
        }
        let name = |i: usize| parts.get(i).filter(|p| !p.starts_with('['));
        let (base, rest) = match parts[0].as_str() {
            "var" => return name(1).is_some_and(|n| self.sensitive_vars.contains(n.as_str())),
            "local" => {
                let Some(n) = name(1) else { return false };
                if let Some(&marked) = self.locals.get(n.as_str()) {
                    return marked;
                }
                let Some(e) = self.workspace.locals.get(n.as_str()) else {
                    return false;
                };
                let key = format!("local.{n}");
                if !self.visiting.insert(key.clone()) {
                    return false;
                }
                let marked = self.expr(e);
                self.visiting.remove(&key);
                self.locals.insert(n.clone(), marked);
                return marked;
            }
            "data" => match (name(1), name(2)) {
                (Some(t), Some(n)) => (format!("data.{t}.{n}"), &parts[3..]),
                _ => return false,
            },
            head => match name(1) {
                Some(n) => (format!("{head}.{n}"), &parts[2..]),
                None => return false,
            },
        };
        if !self.configs.contains_key(&base) {
            return false;
        }
        let marks = self.of(&base);
        // The attribute is the first name after the instance key; the whole object is marked
        // when any of its attributes is.
        match rest.iter().find(|p| !p.starts_with('[')) {
            Some(attr) => marks.contains(attr),
            None => !marks.is_empty(),
        }
    }
}
