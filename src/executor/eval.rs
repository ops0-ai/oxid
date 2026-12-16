//! Fail-closed expression evaluation.
//!
//! Every construct either evaluates to a value or returns an error; nothing silently
//! becomes `null`. Values that cannot be known until apply evaluate to the unknown
//! sentinel (see `unknown.rs`) and propagate through operators, functions and templates.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use dashmap::DashMap;
use serde_json::Value as Json;

/// A feature oxid does not evaluate yet, where OpenTofu would give a value. `try` and `can`
/// re-raise it: falling back would silently give a different value than OpenTofu.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct Unsupported(pub String);

/// A reference OpenTofu rejects before evaluating (`count.index` without `count`,
/// `terraform.x`): an error in the configuration, which `try` and `can` re-raise.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct InvalidReference(pub String);

fn unsupported(msg: String) -> anyhow::Error {
    Unsupported(msg).into()
}

fn invalid_reference(msg: String) -> anyhow::Error {
    InvalidReference(msg).into()
}

/// Whether `try`/`can` must pass `e` on instead of catching it: they catch only genuine
/// evaluation failures.
pub fn is_uncatchable(e: &anyhow::Error) -> bool {
    e.downcast_ref::<Unsupported>().is_some() || e.downcast_ref::<InvalidReference>().is_some()
}

use super::unknown::{contains_unknown, is_unknown, unknown};
use crate::config::types::{
    BinOp, Expression, ResourceIndex, TemplatePart, UnaryOp, Value, WorkspaceConfig,
};

/// Names declared in the configuration. Used to tell "declared but not known yet"
/// (unknown) apart from "does not exist" (error).
#[derive(Debug, Default)]
pub struct EvalScope {
    pub variables: HashSet<String>,
    pub locals: HashMap<String, Expression>,
    /// Resource base addresses, e.g. `aws_vpc.main`.
    pub resources: HashSet<String>,
    /// Data source base addresses, e.g. `data.aws_ami.ubuntu`.
    pub data_sources: HashSet<String>,
    /// True when built from a workspace: only declared names resolve, even if a
    /// stale state row exists for an undeclared one.
    pub strict: bool,
    /// Expected instance keys of `count` / `for_each` resources (from the DAG), so
    /// splats, `length()` and indexing see exactly the configured instances.
    /// Value: (is `count`, keys).
    pub instances: HashMap<String, (bool, Vec<Json>)>,
    /// count / for_each resources (base address → is `count`).
    multi_instance: HashMap<String, bool>,
    /// `path.root` / `path.module` (see `WorkspaceConfig::root_dir`).
    pub root_dir: String,
    /// `terraform.workspace`.
    pub workspace_name: String,
    /// Variables declared `sensitive = true`.
    pub sensitive_vars: HashSet<String>,
    /// See [`EvalScope::with_secrets`].
    pub secrets: Vec<String>,
    /// What the configuration marks sensitive, by the marks engine: `local.NAME`, resource and
    /// data source base addresses with any marked attribute, and `each` / `count` when a
    /// `for_each` / `count` value holds a mark. Errors from expressions reading them are hidden.
    pub marked: HashSet<String>,
    /// Marked attributes of resources and data sources, by base address (schema-sensitive ones
    /// and those made from something sensitive, as `Marks::of` gives them): their values
    /// in the states errors are evaluated against are secrets too (objects created or read
    /// during the run are not in the stored secrets the scope is made with).
    pub schema_marks: HashMap<String, Vec<String>>,
}

impl EvalScope {
    pub fn from_workspace(workspace: &WorkspaceConfig) -> Self {
        Self {
            variables: workspace.variables.iter().map(|v| v.name.clone()).collect(),
            locals: workspace.locals.clone(),
            resources: workspace
                .resources
                .iter()
                .map(|r| format!("{}.{}", r.resource_type, r.name))
                .collect(),
            data_sources: workspace
                .data_sources
                .iter()
                .map(|d| format!("data.{}.{}", d.resource_type, d.name))
                .collect(),
            strict: true,
            instances: HashMap::new(),
            multi_instance: workspace
                .resources
                .iter()
                .filter(|r| r.count.is_some() || r.for_each.is_some())
                .map(|r| (format!("{}.{}", r.resource_type, r.name), r.count.is_some()))
                .collect(),
            root_dir: workspace.root_dir.clone(),
            workspace_name: match workspace.workspace_name.as_str() {
                "" => "default".to_string(),
                name => name.to_string(),
            },
            sensitive_vars: workspace
                .variables
                .iter()
                .filter(|v| v.sensitive)
                .map(|v| v.name.clone())
                .collect(),
            secrets: Vec::new(),
            schema_marks: HashMap::new(),
            marked: configured_marks(workspace, HashMap::new()).0,
        }
    }

    /// Values errors must not show besides sensitive variables': those of stored sensitive
    /// attributes (see `masked_strings`).
    pub fn with_secrets(mut self, secrets: Vec<String>) -> Self {
        note_run_secrets(&secrets);
        self.secrets = secrets;
        self
    }

    /// See [`EvalScope::schema_marks`].
    /// With the schema marks, what the configuration marks is worked out again: they spread to
    /// the resources and locals made from them (`upper(random_password.p.result)`).
    pub fn with_schema_marks(
        mut self,
        workspace: &WorkspaceConfig,
        marks: HashMap<String, Vec<String>>,
    ) -> Self {
        let (marked, paths) = configured_marks(workspace, marks);
        self.marked = marked;
        self.schema_marks = paths;
        self
    }

    /// Record that the `count` / `for_each` resources `bases` have no instances.
    pub fn with_empty(mut self, bases: &HashSet<String>) -> Self {
        for base in bases {
            if let Some(&is_count) = self.multi_instance.get(base) {
                self.instances.insert(base.clone(), (is_count, Vec::new()));
            }
        }
        self
    }

    /// Record the expanded instances of every `count` / `for_each` resource.
    pub fn with_graph(mut self, graph: &crate::dag::resource_graph::ResourceGraph) -> Self {
        // From the config, not the graph: `count = 0` has no nodes but is still known
        let multi: Vec<(String, bool)> = self
            .multi_instance
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        for (base, is_count) in multi {
            self.instances.insert(base, (is_count, Vec::new()));
        }
        for node in graph.node_weights() {
            if let crate::dag::resource_graph::DagNode::Resource {
                base_address,
                index: Some(index),
                ..
            } = node
            {
                let key = match index {
                    ResourceIndex::Count(i) => Json::from(*i),
                    ResourceIndex::ForEach(k, _) => Json::String(k.clone()),
                };
                if let Some((_, keys)) = self.instances.get_mut(base_address) {
                    keys.push(key);
                }
            }
        }
        for (_, keys) in self.instances.values_mut() {
            keys.sort_by(|a, b| match (a, b) {
                (Json::Number(x), Json::Number(y)) => x.as_u64().cmp(&y.as_u64()),
                (x, y) => x.to_string().cmp(&y.to_string()),
            });
        }
        self
    }
}

pub(crate) fn instance_address(base: &str, key: &Json) -> Result<String> {
    Ok(match key {
        Json::Number(n) if n.as_u64().is_some() => format!("{}[{}]", base, n),
        Json::String(s) => format!("{}[\"{}\"]", base, s),
        other => bail!("invalid instance key {} for `{}`", other, base),
    })
}

/// Evaluation context for resolving expressions.
#[derive(Clone)]
pub struct EvalContext {
    pub var_defaults: HashMap<String, Json>,
    /// Resource states keyed by address (e.g. "aws_s3_bucket.public_scripts").
    /// During plan these are prior/planned states (planned ones may contain unknowns);
    /// during apply they are filled as resources complete.
    pub resource_states: Arc<DashMap<String, Json>>,
    /// Current count index for resources with `count` (e.g. count.index = 3).
    pub count_index: Option<usize>,
    /// Current for_each key (e.g. each.key = "us-east-1a").
    pub each_key: Option<String>,
    /// Current for_each value.
    pub each_value: Option<Json>,
    pub scope: Arc<EvalScope>,
    /// Variables bound by `for` expressions.
    bindings: HashMap<String, Json>,
    /// Locals currently being evaluated (cycle detection).
    local_stack: Vec<String>,
}

impl EvalContext {
    /// Context with only variable values; nothing else is declared.
    pub fn plan_only(var_defaults: HashMap<String, Json>) -> Self {
        Self::with_states(var_defaults, Arc::new(DashMap::new()))
    }

    pub fn with_states(
        var_defaults: HashMap<String, Json>,
        resource_states: Arc<DashMap<String, Json>>,
    ) -> Self {
        Self {
            var_defaults,
            resource_states,
            count_index: None,
            each_key: None,
            each_value: None,
            scope: Arc::new(EvalScope::default()),
            bindings: HashMap::new(),
            local_stack: Vec::new(),
        }
    }

    /// Context for a workspace: declarations and locals come from the config.
    pub fn for_workspace(
        workspace: &WorkspaceConfig,
        var_defaults: HashMap<String, Json>,
        resource_states: Arc<DashMap<String, Json>>,
    ) -> Self {
        Self::with_states(var_defaults, resource_states)
            .with_scope(Arc::new(EvalScope::from_workspace(workspace)))
    }

    /// The values errors must not show: sensitive variables' and the scope's secrets.
    pub fn secrets(&self) -> Vec<String> {
        let mut out = self.scope.secrets.clone();
        for name in &self.scope.sensitive_vars {
            if let Some(v) = self.var_defaults.get(name) {
                string_leaves(v, &mut out);
            }
        }
        if !self.scope.schema_marks.is_empty() {
            for entry in self.resource_states.iter() {
                let base = entry.key().split('[').next().unwrap_or_default();
                if let Some(keys) = self.scope.schema_marks.get(base) {
                    super::engine::masked_strings(keys, entry.value(), &mut out);
                }
            }
        }
        out
    }

    pub fn with_scope(mut self, scope: Arc<EvalScope>) -> Self {
        self.scope = scope;
        self
    }

    /// Set count.index / each.key / each.value for an expanded resource instance.
    pub fn with_index(mut self, index: Option<&ResourceIndex>) -> Self {
        match index {
            Some(ResourceIndex::Count(i)) => self.count_index = Some(*i),
            Some(ResourceIndex::ForEach(k, v)) => {
                self.each_key = Some(k.clone());
                self.each_value =
                    Some(serde_json::from_str(v).unwrap_or_else(|_| Json::String(k.clone())));
            }
            None => {}
        }
        self
    }
}

/// See [`EvalScope::marked`], and the marked paths of each resource and data source (`schema`:
/// their schema-sensitive attributes, which spread to what is made from them). Variable values
/// do not change what is marked, but for `flatten`'s shape, where an unknown shape counts as
/// marked.
fn configured_marks(
    workspace: &WorkspaceConfig,
    schema: HashMap<String, Vec<String>>,
) -> (HashSet<String>, HashMap<String, Vec<String>>) {
    let vars = HashMap::new();
    let mut marks = super::marks::Marks::new(workspace, schema, &vars, &HashSet::new());
    let mut marked = HashSet::new();
    let mut paths = HashMap::new();
    for name in workspace.locals.keys() {
        if marks.expr(&Expression::Reference(vec!["local".into(), name.clone()])) {
            marked.insert(format!("local.{name}"));
        }
    }
    let resources = workspace
        .resources
        .iter()
        .map(|r| (format!("{}.{}", r.resource_type, r.name), r));
    let data = workspace
        .data_sources
        .iter()
        .map(|d| (format!("data.{}.{}", d.resource_type, d.name), d));
    for (base, r) in resources.chain(data) {
        let of = marks.of(&base, None);
        if !of.is_empty() {
            marked.insert(base.clone());
        }
        paths.insert(base, of);
        if r.for_each.as_ref().is_some_and(|e| marks.expr(e)) {
            marked.insert("each".into());
        }
        if r.count.as_ref().is_some_and(|e| marks.expr(e)) {
            marked.insert("count".into());
        }
    }
    (marked, paths)
}

/// Secret values known to this run (sensitive variables', stored sensitive attributes'), which
/// provider diagnostics and log lines are masked with.
static RUN_SECRETS: std::sync::RwLock<Vec<String>> = std::sync::RwLock::new(Vec::new());

/// Add `secrets` to [`RUN_SECRETS`].
pub fn note_run_secrets(secrets: &[String]) {
    if secrets.is_empty() {
        return;
    }
    if let Ok(mut all) = RUN_SECRETS.write() {
        for s in secrets {
            if !all.contains(s) {
                all.push(s.clone());
            }
        }
    }
}

/// `text` with each secret of this run it shows replaced by "(sensitive value)".
pub fn mask_run_secrets(text: &str) -> String {
    let secrets = match RUN_SECRETS.read() {
        Ok(s) if !s.is_empty() => s.clone(),
        _ => return text.to_string(),
    };
    mask_text(text, &secrets).unwrap_or_else(|| text.to_string())
}

/// The non-empty string leaves of `v` (numbers too, as errors show them).
fn string_leaves(v: &Json, out: &mut Vec<String>) {
    match v {
        Json::String(s) if !s.is_empty() => out.push(s.clone()),
        Json::Number(n) => out.push(n.to_string()),
        Json::Array(items) => items.iter().for_each(|i| string_leaves(i, out)),
        Json::Object(m) => m.values().for_each(|i| string_leaves(i, out)),
        _ => {}
    }
}

/// Convert attribute expressions to a JSON object. Errors name the attribute.
pub fn attributes_to_json(attrs: &HashMap<String, Expression>, ctx: &EvalContext) -> Result<Json> {
    let mut keys: Vec<&String> = attrs.keys().collect();
    keys.sort();
    let mut map = serde_json::Map::new();
    for key in keys {
        let value =
            eval_expression(&attrs[key], ctx).with_context(|| format!("in attribute `{}`", key))?;
        map.insert(key.clone(), value);
    }
    Ok(Json::Object(map))
}

/// Evaluate an expression to a JSON value. Sensitive values an error shows are masked.
pub fn eval_expression(expr: &Expression, ctx: &EvalContext) -> Result<Json> {
    eval_expr(expr, ctx).map_err(|e| mask_error(e, &ctx.secrets()))
}

/// `e` with each of `secrets` it shows replaced by "(sensitive value)": evaluation errors
/// quote the values they fail on (`cannot convert "..." to a number`). Secrets under 4
/// characters are masked only where quoted, so that they do not mangle the message.
pub fn mask_error(e: anyhow::Error, secrets: &[String]) -> anyhow::Error {
    match mask_text(&format!("{e:#}"), secrets) {
        // Keep the type `try`/`can` look for.
        Some(text) if e.downcast_ref::<Unsupported>().is_some() => Unsupported(text).into(),
        Some(text) if e.downcast_ref::<InvalidReference>().is_some() => {
            InvalidReference(text).into()
        }
        Some(text) => anyhow!(text),
        None => e,
    }
}

/// `text` with each of `secrets` it shows masked (see [`mask_error`]); `None` when none is.
fn mask_text(text: &str, secrets: &[String]) -> Option<String> {
    use super::engine::SENSITIVE_VALUE;
    let mut text = text.to_string();
    let mut masked = false;
    // Each secret as shown and JSON-escaped (errors quote values that way), longest first, so
    // that a secret containing a shorter one is masked whole.
    let mut forms: Vec<String> = secrets
        .iter()
        .filter(|s| !s.is_empty())
        .flat_map(|s| {
            let escaped = serde_json::to_string(s).unwrap_or_default();
            [s.clone(), escaped[1..escaped.len() - 1].to_string()]
        })
        .collect();
    forms.sort_by_key(|f| std::cmp::Reverse(f.len()));
    forms.dedup();
    for secret in &forms {
        let needle = match secret.len() >= 4 {
            true => secret.clone(),
            false => format!("\"{secret}\""),
        };
        if text.contains(&needle) {
            let with = match secret.len() >= 4 {
                true => SENSITIVE_VALUE.to_string(),
                false => format!("\"{SENSITIVE_VALUE}\""),
            };
            text = text.replace(&needle, &with);
            masked = true;
        }
    }
    masked.then_some(text)
}

/// What an error from an expression that involves a sensitive value says instead of its text,
/// which may quote the value (or one derived from it), as OpenTofu shows no such value.
const SENSITIVE_ERROR: &str =
    "evaluation failed on a (sensitive value): the error, which may quote it, is not shown";

/// Evaluate an expression to a JSON value (errors not masked: see [`eval_expression`]).
fn eval_expr(expr: &Expression, ctx: &EvalContext) -> Result<Json> {
    eval_node(expr, ctx).map_err(|e| {
        if format!("{e:#}").contains(SENSITIVE_ERROR)
            || !involves_sensitive(expr, ctx, &mut Vec::new())
        {
            return e;
        }
        // Keep the type `try`/`can` look for.
        if e.downcast_ref::<Unsupported>().is_some() {
            Unsupported(SENSITIVE_ERROR.into()).into()
        } else if e.downcast_ref::<InvalidReference>().is_some() {
            InvalidReference(SENSITIVE_ERROR.into()).into()
        } else {
            anyhow!(SENSITIVE_ERROR)
        }
    })
}

/// Whether `expr` reads something sensitive: a `sensitive` variable, `sensitive(...)`, a
/// local that does, a data source with sensitive attributes, or a resource attribute whose
/// value holds a stored secret.
fn involves_sensitive(expr: &Expression, ctx: &EvalContext, seen: &mut Vec<String>) -> bool {
    let mut found = false;
    expr.walk(&mut |e| {
        if found {
            return;
        }
        match e {
            Expression::FunctionCall { name, .. } if name.ends_with("sensitive") => {
                found |= name.strip_prefix("core::").unwrap_or(name) == "sensitive";
            }
            // Keys written as expressions are kept as templates (`{(f(var.s)) = 1}`).
            Expression::Literal(v) => {
                let mut keys = Vec::new();
                crate::config::loader::template_keys(v, &mut keys);
                for key in keys {
                    if let Ok(k) = crate::hcl::parser::parse_template(&key) {
                        found |= involves_sensitive(&k, ctx, seen);
                    }
                }
            }
            Expression::Reference(parts) => {
                for index in crate::config::types::reference_indexes(parts) {
                    if let Ok(i) = crate::hcl::parser::parse_expression_str(index) {
                        found |= involves_sensitive(&i, ctx, seen);
                    }
                }
                let name = parts.get(1).map(String::as_str).unwrap_or_default();
                let marked = |base: String| ctx.scope.marked.contains(&base);
                found |= match parts[0].as_str() {
                    "var" => ctx.scope.sensitive_vars.contains(name),
                    "each" | "count" => marked(parts[0].clone()),
                    "local" if marked(format!("local.{name}")) => true,
                    // Each local once (a cycle is reported elsewhere).
                    "local" if seen.iter().any(|s| s == name) => false,
                    "local" => {
                        seen.push(name.to_string());
                        ctx.scope
                            .locals
                            .get(name)
                            .is_some_and(|l| involves_sensitive(l, ctx, seen))
                    }
                    "data" => parts.get(1..3).is_some_and(|p| {
                        let base = format!("data.{}", p.join("."));
                        ctx.scope
                            .schema_marks
                            .get(&base)
                            .is_some_and(|m| !m.is_empty())
                            || marked(base)
                    }),
                    head if marked(format!("{head}.{name}"))
                        || ctx
                            .scope
                            .schema_marks
                            .get(&format!("{head}.{name}"))
                            .is_some_and(|m| !m.is_empty()) =>
                    {
                        true
                    }
                    _ if ctx.scope.secrets.is_empty() => false,
                    _ => resolve_reference(parts, ctx).is_ok_and(|v| {
                        let mut leaves = Vec::new();
                        string_leaves(&v, &mut leaves);
                        leaves.iter().any(|l| ctx.scope.secrets.contains(l))
                    }),
                };
            }
            _ => {}
        }
    });
    found
}

fn eval_node(expr: &Expression, ctx: &EvalContext) -> Result<Json> {
    match expr {
        Expression::Literal(val) => resolve_value_json(val, ctx),
        Expression::Reference(parts) => resolve_reference(parts, ctx)
            .with_context(|| format!("in reference `{}`", join_ref(parts))),
        Expression::Template(parts) => eval_template(parts, ctx),
        Expression::FunctionCall {
            name,
            expand_last: true,
            ..
        } => Err(unsupported(format!(
            "argument expansion (`...`) in {name}() is not supported yet"
        ))),
        Expression::FunctionCall { name, args, .. } => {
            call_function(name, args, ctx).with_context(|| format!("in call to {}()", name))
        }
        Expression::DynamicBlocks { .. } => {
            Err(unsupported("dynamic blocks are not supported yet".into()))
        }
        Expression::Conditional {
            condition,
            true_val,
            false_val,
        } => {
            let cond = eval_expr(condition, ctx)?;
            if is_unknown(&cond) {
                return Ok(unknown());
            }
            if to_bool(&cond).context("condition of a conditional expression")? {
                eval_expr(true_val, ctx)
            } else {
                eval_expr(false_val, ctx)
            }
        }
        Expression::Index { collection, key } => {
            let coll = eval_expr(collection, ctx)?;
            let k = eval_expr(key, ctx)?;
            if is_unknown(&coll) || is_unknown(&k) {
                return Ok(unknown());
            }
            index_value(&coll, &k)
        }
        Expression::GetAttr { object, name } => {
            let obj = eval_expr(object, ctx)?;
            if is_unknown(&obj) {
                return Ok(unknown());
            }
            get_attr(&obj, name)
        }
        Expression::BinaryOp { op, left, right } => {
            let l = eval_expr(left, ctx)?;
            // `||` and `&&` short-circuit, as in Terraform 1.12+: the right side is not
            // evaluated when the left one decides (`var.x == null || length(var.x) > 0`).
            if matches!(op, BinOp::Or | BinOp::And) && !contains_unknown(&l) {
                let is_or = *op == BinOp::Or;
                if logic_operand(&l).context("left operand")? == Some(is_or) {
                    // Errors on the right are ignored, but a known value must be a bool, and
                    // an unsupported feature or invalid reference is not an ordinary error.
                    match eval_expr(right, ctx) {
                        Ok(r) if !contains_unknown(&r) => {
                            logic_operand(&r).context("right operand")?;
                        }
                        Err(e) if is_uncatchable(&e) => return Err(e),
                        _ => {}
                    }
                    return Ok(Json::Bool(is_or));
                }
            }
            let r = eval_expr(right, ctx)?;
            if contains_unknown(&l) || contains_unknown(&r) {
                return Ok(unknown());
            }
            binary_op(*op, &l, &r)
        }
        Expression::UnaryOp { op, operand } => {
            let v = eval_expr(operand, ctx)?;
            if is_unknown(&v) {
                return Ok(unknown());
            }
            match op {
                UnaryOp::Not => Ok(Json::Bool(!to_bool(&v).context("operand of `!`")?)),
                UnaryOp::Neg => {
                    let n = super::functions::num_arg(&v, "operand of unary `-`").map_err(|e| {
                        match e.downcast_ref::<Unsupported>() {
                            Some(_) => e,
                            None => {
                                anyhow!("Unsuitable value for unary operand: a number is required")
                            }
                        }
                    })?;
                    match super::number::ambiguous(&n) {
                        true => super::number::float_json(-n.as_f64().unwrap_or_default()),
                        false => {
                            let d = super::number::Dec::from_json(&n);
                            if d.is_zero() {
                                return Err(unsupported("negative zero is not supported".into()));
                            }
                            d.neg().to_json()
                        }
                    }
                }
            }
        }
        Expression::Splat { .. } => Err(unsupported(
            "splat expressions are not supported here yet".into(),
        )),
        Expression::ForExpr {
            collection,
            key_var,
            val_var,
            key_expr,
            value_expr,
            condition,
            grouping,
        } => {
            let coll = eval_expr(collection, ctx)?;
            if is_unknown(&coll) {
                return Ok(unknown());
            }
            let items: Vec<(Json, Json)> = match coll {
                Json::Array(arr) => arr
                    .into_iter()
                    .enumerate()
                    .map(|(i, v)| (Json::from(i), v))
                    .collect(),
                Json::Object(map) => map.into_iter().map(|(k, v)| (Json::String(k), v)).collect(),
                other => bail!(
                    "`for` expression needs a list, set or map, got {}",
                    type_name(&other)
                ),
            };
            let mut list = Vec::new();
            let mut obj = serde_json::Map::new();
            for (k, v) in items {
                let mut child = ctx.clone();
                child.bindings.insert(val_var.clone(), v);
                if let Some(kv) = key_var {
                    child.bindings.insert(kv.clone(), k);
                }
                if let Some(cond) = condition {
                    let c = eval_expr(cond, &child)?;
                    if is_unknown(&c) {
                        return Ok(unknown());
                    }
                    if !to_bool(&c).context("`for` expression `if` clause")? {
                        continue;
                    }
                }
                let value = eval_expr(value_expr, &child)?;
                match key_expr {
                    None => list.push(value),
                    Some(ke) => {
                        let key = eval_expr(ke, &child)?;
                        if is_unknown(&key) {
                            return Ok(unknown());
                        }
                        let key = scalar_to_string(&key).context("`for` expression key")?;
                        if *grouping {
                            match obj.entry(key).or_insert_with(|| Json::Array(vec![])) {
                                Json::Array(group) => group.push(value),
                                _ => unreachable!("grouped values are always arrays"),
                            }
                        } else if obj.insert(key.clone(), value).is_some() {
                            bail!(
                                "duplicate key \"{}\" in `for` expression (use `...` to group)",
                                key
                            );
                        }
                    }
                }
            }
            Ok(if key_expr.is_some() {
                Json::Object(obj)
            } else {
                Json::Array(list)
            })
        }
    }
}

fn join_ref(parts: &[String]) -> String {
    let mut s = String::new();
    for (i, p) in parts.iter().enumerate() {
        if i > 0 && !p.starts_with('[') {
            s.push('.');
        }
        s.push_str(p);
    }
    s
}

fn eval_template(parts: &[TemplatePart], ctx: &EvalContext) -> Result<Json> {
    let mut out = String::new();
    let mut any_unknown = false;
    for part in parts {
        match part {
            TemplatePart::Literal(s) => out.push_str(s),
            TemplatePart::Interpolation(expr) => {
                let v = eval_expr(expr, ctx)?;
                if contains_unknown(&v) {
                    any_unknown = true;
                    continue;
                }
                match v {
                    Json::String(s) => out.push_str(&s),
                    Json::Number(n) => out.push_str(&super::number::to_text(&n)?),
                    Json::Bool(b) => out.push_str(&b.to_string()),
                    Json::Null => bail!("cannot include a null value in a string template"),
                    other => bail!(
                        "cannot include a {} in a string template",
                        type_name(&other)
                    ),
                }
            }
            TemplatePart::If { .. } | TemplatePart::For { .. } => {
                return Err(unsupported(
                    "template directives (%{if} / %{for}) are not supported yet".into(),
                ))
            }
        }
    }
    Ok(if any_unknown {
        unknown()
    } else {
        Json::String(not_marker(nfc(out))?)
    })
}

/// Refuses objects with a key not in NFC, as OpenTofu's decoder does ("unsupported
/// attribute").
fn check_nfc_keys(v: &Json) -> Result<()> {
    match v {
        Json::Object(m) => {
            let mut seen = HashSet::new();
            for (k, x) in m {
                let key = nfc(k.clone());
                if key != *k || !seen.insert(key) {
                    bail!("jsondecode: unsupported attribute {k:?} (keys must be in Unicode NFC)");
                }
                check_nfc_keys(x)?;
            }
            Ok(())
        }
        Json::Array(a) => a.iter().try_for_each(check_nfc_keys),
        _ => Ok(()),
    }
}

/// Refuses text holding oxid's unknown-value marker, which would read as unknown.
fn not_marker(s: String) -> Result<String> {
    if s.contains(super::unknown::UNKNOWN_SENTINEL) {
        return Err(unsupported(
            "text holding oxid's unknown-value marker is not supported".into(),
        ));
    }
    Ok(s)
}

/// `s` in Unicode NFC, as cty holds every string.
fn nfc(s: String) -> String {
    use unicode_normalization::{is_nfc_quick, IsNormalized, UnicodeNormalization};
    match is_nfc_quick(s.chars()) {
        IsNormalized::Yes => s,
        _ => s.nfc().collect(),
    }
}

/// Every string in `v` (keys too) in NFC.
fn nfc_json(v: Json) -> Json {
    match v {
        Json::String(s) => Json::String(nfc(s)),
        Json::Array(items) => Json::Array(items.into_iter().map(nfc_json).collect()),
        Json::Object(m) => {
            Json::Object(m.into_iter().map(|(k, v)| (nfc(k), nfc_json(v))).collect())
        }
        v => v,
    }
}

// ─── References ─────────────────────────────────────────────────────────────

/// Resolve a reference (var.x, local.x, aws_vpc.main.id, data.aws_ami.x.id, ...).
fn resolve_reference(parts: &[String], ctx: &EvalContext) -> Result<Json> {
    let head = parts[0].as_str();
    if let Some(v) = ctx.bindings.get(head) {
        return traverse(v, &parts[1..], ctx);
    }
    let name = || -> Result<&str> {
        match parts.get(1) {
            Some(n) if !n.starts_with('[') => Ok(n.as_str()),
            // OpenTofu rejects it before evaluating: not a `try` fallback.
            _ => Err(invalid_reference(format!(
                "invalid reference `{}`",
                join_ref(parts)
            ))),
        }
    };
    match head {
        "var" => {
            let n = name()?;
            if let Some(v) = ctx.var_defaults.get(n) {
                traverse(v, &parts[2..], ctx)
            } else if ctx.scope.variables.contains(n) {
                // OpenTofu asks for it before evaluating anything: not a `try` fallback.
                Err(invalid_reference(format!(
                    "variable `{n}` has no value: set a default, a .tfvars entry, or TF_VAR_{n}"
                )))
            } else {
                bail!("reference to undeclared variable `var.{}`", n)
            }
        }
        "local" => {
            let n = name()?;
            let Some(expr) = ctx.scope.locals.get(n) else {
                bail!("reference to undeclared local value `local.{}`", n);
            };
            let v = eval_local(n, expr, ctx)?;
            traverse(&v, &parts[2..], ctx)
        }
        "count" => match (name()?, ctx.count_index) {
            ("index", Some(i)) => traverse(&Json::from(i), &parts[2..], ctx),
            ("index", None) => Err(invalid_reference(
                "count.index is only valid in a resource that sets `count`".into(),
            )),
            (other, _) => Err(invalid_reference(format!(
                "unsupported attribute `count.{other}`"
            ))),
        },
        "each" => {
            let v =
                match (name()?, &ctx.each_key, &ctx.each_value) {
                    ("key", Some(k), _) => Json::String(k.clone()),
                    ("value", _, Some(v)) => v.clone(),
                    ("key" | "value", _, _) => return Err(invalid_reference(
                        "each.key / each.value are only valid in a resource that sets `for_each`"
                            .into(),
                    )),
                    (other, _, _) => {
                        return Err(invalid_reference(format!(
                            "unsupported attribute `each.{other}`"
                        )))
                    }
                };
            traverse(&v, &parts[2..], ctx)
        }
        "path" => {
            let v = match name()? {
                "module" | "root" => Json::String(match ctx.scope.root_dir.as_str() {
                    "" => ".".to_string(),
                    dir => dir.to_string(),
                }),
                "cwd" => Json::String(super::functions::go_getwd()?),
                other => {
                    return Err(invalid_reference(format!(
                        "unsupported attribute `path.{other}`"
                    )))
                }
            };
            traverse(&v, &parts[2..], ctx)
        }
        "terraform" if parts.get(1).is_some_and(|p| p == "workspace") => traverse(
            &Json::String(ctx.scope.workspace_name.clone()),
            &parts[2..],
            ctx,
        ),
        "terraform" if parts.get(1).is_some_and(|p| p == "applying") => Err(unsupported(
            "`terraform.applying` (OpenTofu 1.10) is not supported yet".into(),
        )),
        "terraform" => Err(invalid_reference(format!(
            "`{}`: `terraform` has only the attribute `workspace`",
            join_ref(parts)
        ))),
        // `self` is valid only in provisioners and postconditions, and module outputs are not
        // evaluated yet: neither may become a `try` fallback.
        "self" | "module" => Err(unsupported(format!(
            "`{}.*` references are not supported yet",
            head
        ))),
        "data" => {
            if parts.len() < 3 || parts[1].starts_with('[') || parts[2].starts_with('[') {
                bail!("invalid data source reference `{}`", join_ref(parts));
            }
            let base = format!("data.{}.{}", parts[1], parts[2]);
            let declared = ctx.scope.data_sources.contains(&base);
            resolve_resource(&base, &parts[3..], declared, ctx)
        }
        _ => {
            let n = name()
                .map_err(|_| invalid_reference(format!("unknown name `{}`", join_ref(parts))))?;
            let base = format!("{}.{}", head, n);
            let declared = ctx.scope.resources.contains(&base);
            resolve_resource(&base, &parts[2..], declared, ctx)
        }
    }
}

fn eval_local(name: &str, expr: &Expression, ctx: &EvalContext) -> Result<Json> {
    if ctx.local_stack.iter().any(|n| n == name) {
        // A configuration error OpenTofu reports before evaluating: not a `try` fallback.
        return Err(invalid_reference(format!(
            "cycle in local values: {} -> local.{}",
            ctx.local_stack
                .iter()
                .map(|n| format!("local.{}", n))
                .collect::<Vec<_>>()
                .join(" -> "),
            name
        )));
    }
    let mut child = ctx.clone();
    child.count_index = None;
    child.each_key = None;
    child.each_value = None;
    child.bindings.clear();
    child.local_stack.push(name.to_string());
    eval_expr(expr, &child).with_context(|| format!("in local.{}", name))
}

/// Instances of a resource present in state: (index json, address).
fn instances_of(base: &str, ctx: &EvalContext) -> Vec<(Json, Json)> {
    let prefix = format!("{}[", base);
    let mut found: Vec<(Json, Json)> = ctx
        .resource_states
        .iter()
        .filter_map(|e| {
            let inner = e.key().strip_prefix(&prefix)?.strip_suffix(']')?;
            let idx = match inner.parse::<u64>() {
                Ok(n) => Json::from(n),
                Err(_) => Json::String(inner.trim_matches('"').to_string()),
            };
            Some((idx, e.value().clone()))
        })
        .collect();
    found.sort_by(|a, b| match (&a.0, &b.0) {
        (Json::Number(x), Json::Number(y)) => x.as_u64().cmp(&y.as_u64()),
        (x, y) => x.to_string().cmp(&y.to_string()),
    });
    found
}

fn resolve_resource(
    base: &str,
    rest: &[String],
    declared: bool,
    ctx: &EvalContext,
) -> Result<Json> {
    let missing = || -> Result<Json> {
        if declared {
            // Declared but not created/read yet: known only after apply
            Ok(unknown())
        } else {
            bail!("reference to undeclared resource `{}`", base)
        }
    };
    if ctx.scope.strict && !declared {
        return missing();
    }

    // count / for_each resource with known expansion: exactly the configured instances
    if let Some((is_count, keys)) = ctx.scope.instances.get(base) {
        let state_of = |key: &Json| -> Result<Json> {
            let addr = instance_address(base, key)?;
            Ok(ctx
                .resource_states
                .get(&addr)
                .map(|s| s.clone())
                .unwrap_or_else(unknown))
        };
        match rest.first().map(String::as_str) {
            Some("[*]") => {
                let values = keys.iter().map(state_of).collect::<Result<Vec<_>>>()?;
                return traverse(&Json::Array(values), rest, ctx);
            }
            Some(first) if first.starts_with('[') => {
                let idx = eval_index(first, ctx)?;
                if is_unknown(&idx) {
                    return Ok(unknown());
                }
                let want = instance_address(base, &idx)?;
                let found = keys
                    .iter()
                    .find(|k| instance_address(base, k).ok().as_deref() == Some(want.as_str()));
                let Some(key) = found else {
                    bail!(
                        "`{}` has no instance {} (it has {} configured)",
                        base,
                        first,
                        keys.len()
                    );
                };
                return traverse(&state_of(key)?, &rest[1..], ctx);
            }
            _ => {
                let whole = if *is_count {
                    Json::Array(keys.iter().map(state_of).collect::<Result<Vec<_>>>()?)
                } else {
                    Json::Object(
                        keys.iter()
                            .map(|k| Ok((scalar_to_string(k)?, state_of(k)?)))
                            .collect::<Result<_>>()?,
                    )
                };
                return traverse(&whole, rest, ctx);
            }
        }
    }

    // Splat over instances: aws_instance.web[*].id
    if rest.first().map(String::as_str) == Some("[*]") {
        let instances = instances_of(base, ctx);
        if instances.is_empty() {
            return match ctx.resource_states.get(base) {
                Some(state) => traverse(&Json::Array(vec![state.clone()]), rest, ctx),
                None => missing(),
            };
        }
        let values: Vec<Json> = instances.into_iter().map(|(_, v)| v).collect();
        return traverse(&Json::Array(values), rest, ctx);
    }

    // Instance index: aws_instance.web[0].id, aws_instance.web["a"].id
    if let Some(first) = rest.first().filter(|p| p.starts_with('[')) {
        if ctx.resource_states.get(base).is_none() {
            let idx = eval_index(first, ctx)?;
            if is_unknown(&idx) {
                return Ok(unknown());
            }
            let addr = match &idx {
                Json::Number(n) => format!("{}[{}]", base, n),
                Json::String(s) => format!("{}[\"{}\"]", base, s),
                other => bail!("invalid instance key {} for `{}`", other, base),
            };
            return match ctx.resource_states.get(&addr) {
                Some(state) => {
                    let state = state.clone();
                    traverse(&state, &rest[1..], ctx)
                }
                None => missing(),
            };
        }
    }

    if let Some(state) = ctx.resource_states.get(base) {
        let state = state.clone();
        return traverse(&state, rest, ctx);
    }

    // Whole multi-instance resource: list (count) or map (for_each)
    let instances = instances_of(base, ctx);
    if !instances.is_empty() {
        let whole = if instances.iter().all(|(k, _)| k.is_number()) {
            Json::Array(instances.into_iter().map(|(_, v)| v).collect())
        } else {
            Json::Object(
                instances
                    .into_iter()
                    .map(|(k, v)| (scalar_to_string(&k).unwrap_or_default(), v))
                    .collect(),
            )
        };
        return traverse(&whole, rest, ctx);
    }
    missing()
}

/// Evaluate a `[expr]` reference part.
fn eval_index(part: &str, ctx: &EvalContext) -> Result<Json> {
    let inner = &part[1..part.len() - 1];
    if let Ok(n) = inner.parse::<u64>() {
        return Ok(Json::from(n));
    }
    let expr = crate::hcl::parser::parse_expression_str(inner)?;
    eval_expr(&expr, ctx)
}

/// Walk attribute names, `[expr]` indexes and `[*]` splats into a value.
fn traverse(value: &Json, parts: &[String], ctx: &EvalContext) -> Result<Json> {
    let mut cur = value.clone();
    for (i, part) in parts.iter().enumerate() {
        if is_unknown(&cur) {
            return Ok(unknown());
        }
        if part == "[*]" {
            let items = match cur {
                Json::Array(items) => items,
                Json::Null => vec![],
                other => vec![other],
            };
            let rest = &parts[i + 1..];
            return Ok(Json::Array(
                items
                    .iter()
                    .map(|it| traverse(it, rest, ctx))
                    .collect::<Result<_>>()?,
            ));
        }
        cur = if part.starts_with('[') {
            let key = eval_index(part, ctx)?;
            if is_unknown(&key) {
                return Ok(unknown());
            }
            index_value(&cur, &key)?
        } else {
            get_attr(&cur, part)?
        };
    }
    Ok(cur)
}

fn get_attr(obj: &Json, name: &str) -> Result<Json> {
    match obj {
        Json::Object(map) => map
            .get(name)
            .cloned()
            .ok_or_else(|| anyhow!("unsupported attribute `{}`", name)),
        Json::Null => bail!("cannot access attribute `{}` of a null value", name),
        other => bail!(
            "cannot access attribute `{}` of a {}",
            name,
            type_name(other)
        ),
    }
}

fn index_value(coll: &Json, key: &Json) -> Result<Json> {
    match (coll, key) {
        (Json::Array(arr), k) if k.is_number() || k.is_string() => {
            let i = to_number(k)?;
            if i < 0.0 || i.fract() != 0.0 {
                bail!("invalid list index {}", k);
            }
            arr.get(i as usize).cloned().ok_or_else(|| {
                anyhow!(
                    "index {} out of range for list of length {}",
                    i as usize,
                    arr.len()
                )
            })
        }
        (Json::Object(map), Json::String(s)) => map
            .get(s)
            .cloned()
            .ok_or_else(|| anyhow!("key \"{}\" not found in map", s)),
        (Json::Object(map), Json::Number(n)) => {
            let k = super::number::to_text(n)?;
            map.get(&k)
                .cloned()
                .ok_or_else(|| anyhow!("key \"{}\" not found in map", k))
        }
        (Json::Object(map), Json::Bool(b)) => map
            .get(&b.to_string())
            .cloned()
            .ok_or_else(|| anyhow!("key \"{}\" not found in map", b)),
        (Json::Null, _) => bail!("cannot index a null value"),
        (c, k) => bail!("cannot index a {} with {}", type_name(c), k),
    }
}

fn is_template(s: &str) -> bool {
    s.contains("${") || s.contains("%{")
}

/// Resolve a literal Value, evaluating `${...}` templates embedded in strings and keys.
fn resolve_value_json(val: &Value, ctx: &EvalContext) -> Result<Json> {
    Ok(match val {
        Value::Null => Json::Null,
        Value::Bool(b) => Json::Bool(*b),
        Value::Int(i) => serde_json::Number::from_i128(*i).map_or(Json::Null, Json::Number),
        Value::Float(f) => super::number::float_json(*f)?,
        Value::String(s) => Json::String(not_marker(nfc(s.clone()))?),
        Value::Expr(expr) => eval_expr(expr, ctx)?,
        Value::List(items) => Json::Array(
            items
                .iter()
                .map(|v| resolve_value_json(v, ctx))
                .collect::<Result<_>>()?,
        ),
        Value::Map(entries) => {
            let mut map = serde_json::Map::new();
            for (k, v) in entries {
                let key = if is_template(k) {
                    let kv = eval_expr(&crate::hcl::parser::parse_template(k)?, ctx)?;
                    if is_unknown(&kv) {
                        return Ok(unknown());
                    }
                    scalar_to_string(&kv).with_context(|| format!("map key `{}`", k))?
                } else {
                    nfc(k.clone())
                };
                let value = resolve_value_json(v, ctx).with_context(|| format!("in `{}`", k))?;
                map.insert(key, value);
            }
            Json::Object(map)
        }
    })
}

// ─── Operators ──────────────────────────────────────────────────────────────

pub(crate) fn type_name(v: &Json) -> &'static str {
    match v {
        Json::Null => "null",
        Json::Bool(_) => "bool",
        Json::Number(_) => "number",
        Json::String(_) => "string",
        Json::Array(_) => "list",
        Json::Object(_) => "object",
    }
}

fn to_number(v: &Json) -> Result<f64> {
    match v {
        Json::Number(n) => n.as_f64().ok_or_else(|| anyhow!("invalid number {}", n)),
        Json::String(s) => match super::number::Dec::parse(s) {
            Some(d) => d.text().parse::<f64>().map_err(|e| anyhow!("{e}")),
            None => bail!("cannot convert \"{}\" to a number", s),
        },
        other => bail!("expected a number, got {}", type_name(other)),
    }
}

fn to_bool(v: &Json) -> Result<bool> {
    match v {
        Json::Bool(b) => Ok(*b),
        Json::String(s) if s == "true" || s == "1" => Ok(true),
        Json::String(s) if s == "false" || s == "0" => Ok(false),
        other => bail!("a bool is required, got {}", type_name(other)),
    }
}

/// An operand of `||` / `&&`: a bool, or `None` for null.
fn logic_operand(v: &Json) -> Result<Option<bool>> {
    match v {
        Json::Null => Ok(None),
        v => to_bool(v).map(Some),
    }
}

fn number_json(f: f64) -> Result<Json> {
    if !f.is_finite() {
        return super::number::float_json(f);
    }
    // Whole numbers in the i64/u64 range are exact integers.
    if f.fract() == 0.0 && (-9_223_372_036_854_775_808.0..18_446_744_073_709_551_616.0).contains(&f)
    {
        if let Some(n) = serde_json::Number::from_i128(f as i128) {
            return Ok(Json::Number(n));
        }
    }
    Ok(serde_json::Number::from_f64(f)
        .map(Json::Number)
        .expect("finite"))
}

/// Whole-number floats of decoded JSON as integers (`1.0` is `1`, `2e3` is `2000`).
fn normalize_numbers(v: Json) -> Result<Json> {
    Ok(match v {
        Json::Number(n) if n.is_f64() => number_json(n.as_f64().expect("f64"))?,
        Json::Array(a) => Json::Array(
            a.into_iter()
                .map(normalize_numbers)
                .collect::<Result<_>>()?,
        ),
        Json::Object(m) => Json::Object(
            m.into_iter()
                .map(|(k, v)| Ok((k, normalize_numbers(v)?)))
                .collect::<Result<_>>()?,
        ),
        v => v,
    })
}

/// A number as OpenTofu writes it as a string: all digits, never an exponent (`1e20` is
/// `100000000000000000000`).
pub fn number_string(n: &serde_json::Number) -> String {
    match n.as_f64() {
        Some(f) if n.is_f64() => {
            let shortest = f.to_string();
            // Whole numbers print their exact value (2^64 is 18446744073709551616, not
            // ...552000). Up to 15 significant digits a float is that decimal exactly as
            // written (1e23), which OpenTofu keeps, so it prints those digits instead.
            let digits = shortest.trim_start_matches('-').trim_end_matches('0').len();
            if f.fract() == 0.0 && digits > 15 {
                format!("{f:.0}")
            } else {
                shortest
            }
        }
        _ => n.to_string(),
    }
}

fn scalar_to_string(v: &Json) -> Result<String> {
    match v {
        Json::String(s) => Ok(s.clone()),
        Json::Number(n) => super::number::to_text(n),
        Json::Bool(b) => Ok(b.to_string()),
        other => bail!("expected a string, got {}", type_name(other)),
    }
}

pub(crate) fn values_equal(l: &Json, r: &Json) -> bool {
    match (l, r) {
        (Json::Number(a), Json::Number(b)) => {
            super::number::compare(a, b) == std::cmp::Ordering::Equal
        }
        (Json::Array(a), Json::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(x, y)| values_equal(x, y))
        }
        (Json::Object(a), Json::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(k, x)| b.get(k).is_some_and(|y| values_equal(x, y)))
        }
        _ => l == r,
    }
}

/// A number parsed from a string as cty converts one (decimal only, no spaces): `None` when the
/// string is no number; an error when oxid cannot hold it.
fn parse_number(s: &str) -> Result<Option<Json>> {
    super::number::parse_text(s)?
        .map(|d| d.to_json())
        .transpose()
}

fn binary_op(op: BinOp, l: &Json, r: &Json) -> Result<Json> {
    use super::functions::num_arg;
    let nums = || -> Result<(serde_json::Number, serde_json::Number)> {
        let operand = |v: &Json, which: &str| {
            num_arg(v, which).map_err(|e| match e.downcast_ref::<Unsupported>() {
                Some(_) => e,
                None => anyhow!("Unsuitable value for {which} operand: a number is required"),
            })
        };
        Ok((operand(l, "left")?, operand(r, "right")?))
    };
    Ok(match op {
        BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod => {
            let (a, b) = nums()?;
            let c = match op {
                BinOp::Add => '+',
                BinOp::Sub => '-',
                BinOp::Mul => '*',
                BinOp::Div => '/',
                _ => '%',
            };
            super::number::arith(c, &a, &b)?
        }
        BinOp::Eq | BinOp::NotEq => {
            super::number::check_exact(l)?;
            super::number::check_exact(r)?;
            Json::Bool(values_equal(l, r) == (op == BinOp::Eq))
        }
        BinOp::Lt | BinOp::Lte | BinOp::Gt | BinOp::Gte => {
            let (a, b) = nums()?;
            let ord = super::number::exact(&a)?.cmp(&super::number::exact(&b)?);
            Json::Bool(match op {
                BinOp::Lt => ord.is_lt(),
                BinOp::Lte => ord.is_le(),
                BinOp::Gt => ord.is_gt(),
                _ => ord.is_ge(),
            })
        }
        // A null operand: `null || true` is true, `x && null` false, `null || false` an
        // error, as in Terraform.
        BinOp::And => {
            let a = logic_operand(l).context("left operand")?;
            let b = logic_operand(r).context("right operand")?;
            Json::Bool(a == Some(true) && b == Some(true))
        }
        BinOp::Or => match (
            logic_operand(l).context("left operand")?,
            logic_operand(r).context("right operand")?,
        ) {
            (Some(true), _) | (_, Some(true)) => Json::Bool(true),
            (Some(false), Some(false)) => Json::Bool(false),
            _ => bail!("an operand of `||` must not be null"),
        },
    })
}

// ─── Functions ──────────────────────────────────────────────────────────────

fn call_function(name: &str, args: &[Expression], ctx: &EvalContext) -> Result<Json> {
    let name = name.strip_prefix("core::").unwrap_or(name);
    match name {
        // try/can catch evaluation errors, so they take unevaluated arguments. Mistakes in
        // the configuration itself (undeclared names, unknown functions) are not caught.
        "try" | "can" if args.iter().any(|a| check_static(a, ctx).is_err()) => {
            for arg in args {
                check_static(arg, ctx)?;
            }
            unreachable!("one argument failed the static check")
        }
        "try" => {
            let mut last_err = None;
            for arg in args {
                match eval_expr(arg, ctx) {
                    Ok(v) => return Ok(v),
                    Err(e) if is_uncatchable(&e) => return Err(e),
                    Err(e) => last_err = Some(e),
                }
            }
            Err(last_err.unwrap_or_else(|| anyhow!("try() needs at least one argument")))
                .context("no argument of try() evaluated without error")
        }
        "can" => {
            if args.len() != 1 {
                bail!("can() expects 1 argument, got {}", args.len());
            }
            match eval_expr(&args[0], ctx) {
                Ok(v) if contains_unknown(&v) => Ok(unknown()),
                Ok(_) => Ok(Json::Bool(true)),
                Err(e) if is_uncatchable(&e) => Err(e),
                Err(_) => Ok(Json::Bool(false)),
            }
        }
        _ => {
            let values = args
                .iter()
                .map(|a| eval_expr(a, ctx))
                .collect::<Result<Vec<_>>>()?;
            // The length of a list or map with unknown elements is known (count depends on it).
            // Not a list: oxid cannot tell it from a set, whose unknown elements may merge.
            let known_length = name == "length" && matches!(values.as_slice(), [Json::Object(_)]);
            if !known_length && values.iter().any(contains_unknown) {
                // Function results over unknown inputs are unknown (whole-value)
                if !is_builtin(name) {
                    return Err(unsupported(format!(
                        "call to unknown function `{name}()` (not supported by oxid)"
                    )));
                }
                return Ok(unknown());
            }
            // Comparing a number oxid does not hold exactly would decide by digits it lacks.
            if COMPARES.contains(&name) {
                values.iter().try_for_each(super::number::check_exact)?;
            }
            let v = builtin(name, &values).map(nfc_json)?;
            // Only the phase functions return unknown for known arguments; any other unknown
            // marker in a result came from input text (`base64decode` of its bytes).
            if !matches!(name, "timestamp" | "uuid" | "bcrypt" | "plantimestamp")
                && contains_unknown(&v)
            {
                return Err(unsupported(format!(
                    "{name}() produced text that is oxid's unknown-value marker"
                )));
            }
            Ok(v)
        }
    }
}

/// [`check_static`] over every expression in the configuration, for `oxid validate`: the
/// errors `plan` would stop on that need no values (unknown functions, undeclared names).
pub fn check_workspace_static(workspace: &WorkspaceConfig) -> Result<()> {
    let ctx = EvalContext::for_workspace(workspace, HashMap::new(), Arc::new(DashMap::new()));
    for r in workspace.resources.iter().chain(&workspace.data_sources) {
        let addr = format!("{}.{}", r.resource_type, r.name);
        let exprs = r
            .count
            .iter()
            .chain(&r.for_each)
            .chain(r.attributes.values());
        for e in exprs {
            check_static(e, &ctx).with_context(|| addr.clone())?;
        }
    }
    for o in &workspace.outputs {
        check_static(&o.value, &ctx).with_context(|| format!("output.{}", o.name))?;
    }
    for (name, e) in &workspace.locals {
        check_static(e, &ctx).with_context(|| format!("local.{name}"))?;
    }
    Ok(())
}

/// Errors in `expr` that do not depend on values: references to undeclared variables, locals,
/// resources and data sources, and calls to unknown functions.
fn check_static(expr: &Expression, ctx: &EvalContext) -> Result<()> {
    fn walk(e: &Expression, ctx: &EvalContext, bound: &mut Vec<String>) -> Result<()> {
        match e {
            Expression::Reference(parts) => {
                // Index expressions are kept as text and parsed at evaluation (`eval_index`).
                for index in crate::config::types::reference_indexes(parts) {
                    walk(
                        &crate::hcl::parser::parse_expression_str(index)?,
                        ctx,
                        bound,
                    )?;
                }
                let head = parts[0].as_str();
                let name = parts.get(1).filter(|n| !n.starts_with('['));
                if bound.iter().any(|b| b == head) || ctx.bindings.contains_key(head) {
                    return Ok(());
                }
                match (head, name) {
                    ("var", Some(n)) => {
                        if !ctx.var_defaults.contains_key(n) && !ctx.scope.variables.contains(n) {
                            bail!("reference to undeclared variable `var.{}`", n);
                        }
                    }
                    ("local", Some(n)) => {
                        if !ctx.scope.locals.contains_key(n) {
                            bail!("reference to undeclared local value `local.{}`", n);
                        }
                    }
                    ("count" | "each" | "path" | "self" | "terraform" | "module", _) => {}
                    ("data", _) if ctx.scope.strict => {
                        let base = parts.get(1..3).map(|p| format!("data.{}", p.join(".")));
                        if !base.is_some_and(|b| ctx.scope.data_sources.contains(&b)) {
                            bail!("reference to undeclared data source `{}`", join_ref(parts));
                        }
                    }
                    (_, Some(n))
                        if ctx.scope.strict
                            && !ctx.scope.resources.contains(&format!("{}.{}", head, n)) =>
                    {
                        bail!("reference to undeclared resource `{}.{}`", head, n);
                    }
                    _ => {}
                }
                Ok(())
            }
            Expression::DynamicBlocks { .. } => {
                Err(unsupported("dynamic blocks are not supported yet".into()))
            }
            // Refused here too, so `try`/`can` do not take them for an ordinary failure.
            Expression::FunctionCall {
                name,
                expand_last: true,
                ..
            } => Err(unsupported(format!(
                "argument expansion (`...`) in {name}() is not supported yet"
            ))),
            Expression::FunctionCall { name, args, .. } => {
                let name = name.strip_prefix("core::").unwrap_or(name);
                if !is_builtin(name) && name != "try" && name != "can" {
                    // OpenTofu's try/can catch it: not an ordinary error.
                    return Err(unsupported(format!(
                        "call to unknown function `{name}()` (not supported by oxid)"
                    )));
                }
                args.iter().try_for_each(|a| walk(a, ctx, bound))
            }
            Expression::Literal(v) => walk_value(v, ctx, bound),
            Expression::Template(parts) => parts.iter().try_for_each(|p| match p {
                TemplatePart::Interpolation(e) => walk(e, ctx, bound),
                TemplatePart::If { .. } | TemplatePart::For { .. } => Err(unsupported(
                    "template directives (%{if} / %{for}) are not supported yet".into(),
                )),
                TemplatePart::Literal(_) => Ok(()),
            }),
            Expression::Conditional {
                condition,
                true_val,
                false_val,
            } => [condition, true_val, false_val]
                .into_iter()
                .try_for_each(|e| walk(e, ctx, bound)),
            Expression::Index { collection, key } => {
                walk(collection, ctx, bound)?;
                walk(key, ctx, bound)
            }
            Expression::GetAttr { object, .. } => walk(object, ctx, bound),
            Expression::BinaryOp { left, right, .. } => {
                walk(left, ctx, bound)?;
                walk(right, ctx, bound)
            }
            Expression::UnaryOp { operand, .. } => walk(operand, ctx, bound),
            Expression::Splat { source, each } => {
                walk(source, ctx, bound)?;
                walk(each, ctx, bound)
            }
            Expression::ForExpr {
                collection,
                key_var,
                val_var,
                key_expr,
                value_expr,
                condition,
                ..
            } => {
                walk(collection, ctx, bound)?;
                let depth = bound.len();
                bound.extend(key_var.iter().cloned());
                bound.push(val_var.clone());
                let result = [Some(value_expr), key_expr.as_ref(), condition.as_ref()]
                    .into_iter()
                    .flatten()
                    .try_for_each(|e| walk(e, ctx, bound));
                bound.truncate(depth);
                result
            }
        }
    }
    fn walk_value(v: &Value, ctx: &EvalContext, bound: &mut Vec<String>) -> Result<()> {
        match v {
            Value::Expr(e) => walk(e, ctx, bound),
            Value::List(items) => items.iter().try_for_each(|i| walk_value(i, ctx, bound)),
            Value::Map(entries) => entries.iter().try_for_each(|(k, i)| {
                if is_template(k) {
                    walk(&crate::hcl::parser::parse_template(k)?, ctx, bound)?;
                }
                walk_value(i, ctx, bound)
            }),
            _ => Ok(()),
        }
    }
    walk(expr, ctx, &mut Vec::new())
}

const BUILTINS: &[&str] = &[
    "sensitive",
    "nonsensitive",
    "tolist",
    "toset",
    "tomap",
    "tostring",
    "tonumber",
    "tobool",
    "jsonencode",
    "jsondecode",
    "length",
    "concat",
    "merge",
    "keys",
    "values",
    "lookup",
    "element",
    "join",
    "split",
    "coalesce",
    "lower",
    "upper",
    "trim",
    "trimspace",
    "replace",
    "compact",
    "flatten",
    "distinct",
    "regex",
    "regexall",
    "contains",
    "alltrue",
    "anytrue",
    "startswith",
    "endswith",
    "strcontains",
    "min",
    "max",
    "substr",
    "one",
    "sum",
    "reverse",
    "slice",
    "zipmap",
];

/// Functions that compare numbers (or values holding them).
const COMPARES: &[&str] = &[
    "contains",
    "distinct",
    "toset",
    "index",
    "matchkeys",
    "setunion",
    "setintersection",
    "setsubtract",
    "setproduct",
    "min",
    "max",
];

fn is_builtin(name: &str) -> bool {
    BUILTINS.contains(&name) || super::functions::is_function(name)
}

/// A string parameter, converted as cty converts numbers and bools.
fn expect_str(v: &Json, what: &str) -> Result<String> {
    super::functions::str_arg(v, what)
}

fn expect_array<'a>(v: &'a Json, what: &str) -> Result<&'a Vec<Json>> {
    match v {
        Json::Array(a) => Ok(a),
        other => bail!("{} must be a list, got {}", what, type_name(other)),
    }
}

fn expect_object<'a>(v: &'a Json, what: &str) -> Result<&'a serde_json::Map<String, Json>> {
    match v {
        Json::Object(m) => Ok(m),
        other => bail!("{} must be a map or object, got {}", what, type_name(other)),
    }
}

fn dedupe(items: &[Json]) -> Vec<Json> {
    let mut out: Vec<Json> = Vec::new();
    for item in items {
        if !out.contains(item) {
            out.push(item.clone());
        }
    }
    out
}

/// A value's type, as cty unifies types (`null` fits any).
#[derive(Clone, PartialEq)]
pub(crate) enum Ty {
    Null,
    Str,
    Num,
    Bool,
    Tuple(Vec<Ty>),
    Obj(std::collections::BTreeMap<String, Ty>),
    List(Box<Ty>),
    Map(Box<Ty>),
}

pub(crate) fn ty_of(v: &Json) -> Ty {
    match v {
        Json::Null => Ty::Null,
        Json::String(_) => Ty::Str,
        Json::Number(_) => Ty::Num,
        Json::Bool(_) => Ty::Bool,
        Json::Array(a) => Ty::Tuple(a.iter().map(ty_of).collect()),
        Json::Object(m) => Ty::Obj(m.iter().map(|(k, v)| (k.clone(), ty_of(v))).collect()),
    }
}

/// cty's `UnifyUnsafe`: the one type all of `tys` convert to.
pub(crate) fn unify_types(tys: &[Ty]) -> Result<Ty> {
    unify_types_with(tys, false)
}

/// [`unify_types`]; `null_ok`: a bare `null` may stand beside lists and objects here (the
/// values of a map, as `tomap` takes them). Below the top it never may, as in cty.
fn unify_types_with(tys: &[Ty], null_ok: bool) -> Result<Ty> {
    let structured = |t: &Ty| matches!(t, Ty::Tuple(_) | Ty::Obj(_) | Ty::List(_) | Ty::Map(_));
    if !null_ok && tys.contains(&Ty::Null) && tys.iter().any(structured) {
        bail!("cannot convert null and a list or object to one type");
    }
    let tys: Vec<&Ty> = tys.iter().filter(|t| **t != Ty::Null).collect();
    let Some(first) = tys.first() else {
        return Ok(Ty::Null);
    };
    if tys.iter().all(|t| t == first) {
        return Ok((*first).clone());
    }
    let prim = |t: &Ty| matches!(t, Ty::Str | Ty::Num | Ty::Bool);
    if tys.iter().all(|t| prim(t)) {
        if tys.iter().any(|t| **t == Ty::Str) {
            return Ok(Ty::Str);
        }
        bail!("cannot convert numbers and bools to one type");
    }
    let elems = |t: &Ty| -> Option<Vec<Ty>> {
        match t {
            Ty::Tuple(v) => Some(v.clone()),
            Ty::List(e) => Some(vec![(**e).clone()]),
            _ => None,
        }
    };
    // Tuples of one length unify element by element; otherwise into a list.
    let tuples: Option<Vec<&Vec<Ty>>> = tys
        .iter()
        .map(|t| match t {
            Ty::Tuple(v) => Some(v),
            _ => None,
        })
        .collect();
    if let Some(tuples) = tuples {
        if tuples.iter().all(|t| t.len() == tuples[0].len()) {
            return (0..tuples[0].len())
                .map(|k| unify_types(&tuples.iter().map(|t| t[k].clone()).collect::<Vec<_>>()))
                .collect::<Result<Vec<_>>>()
                .map(Ty::Tuple);
        }
    }
    if let Some(all) = tys.iter().map(|t| elems(t)).collect::<Option<Vec<_>>>() {
        let flat: Vec<Ty> = all.into_iter().flatten().collect();
        return Ok(Ty::List(Box::new(unify_types(&flat)?)));
    }
    let objs: Option<Vec<&std::collections::BTreeMap<String, Ty>>> = tys
        .iter()
        .map(|t| match t {
            Ty::Obj(m) => Some(m),
            _ => None,
        })
        .collect();
    if let Some(objs) = objs {
        if objs.iter().all(|m| m.keys().eq(objs[0].keys())) {
            let mut out = std::collections::BTreeMap::new();
            for k in objs[0].keys() {
                let attr: Vec<Ty> = objs.iter().map(|m| m[k].clone()).collect();
                out.insert(k.clone(), unify_types(&attr)?);
            }
            return Ok(Ty::Obj(out));
        }
    }
    let values = |t: &Ty| -> Option<Vec<Ty>> {
        match t {
            Ty::Obj(m) => Some(m.values().cloned().collect()),
            Ty::Map(e) => Some(vec![(**e).clone()]),
            _ => None,
        }
    };
    if let Some(all) = tys.iter().map(|t| values(t)).collect::<Option<Vec<_>>>() {
        let flat: Vec<Ty> = all.into_iter().flatten().collect();
        return Ok(Ty::Map(Box::new(unify_types(&flat)?)));
    }
    bail!("the values have no common type")
}

/// `v` converted to `ty` (one `unify_types` gave).
fn convert_value(v: &Json, ty: &Ty) -> Result<Json> {
    Ok(match (v, ty) {
        (Json::Null, _) | (_, Ty::Null) => v.clone(),
        (Json::Number(n), Ty::Str) => Json::String(super::number::to_text(n)?),
        (Json::Bool(b), Ty::Str) => Json::String(b.to_string()),
        (Json::Array(a), Ty::List(e)) => Json::Array(
            a.iter()
                .map(|x| convert_value(x, e))
                .collect::<Result<_>>()?,
        ),
        (Json::Array(a), Ty::Tuple(ts)) => Json::Array(
            a.iter()
                .zip(ts)
                .map(|(x, t)| convert_value(x, t))
                .collect::<Result<_>>()?,
        ),
        (Json::Object(m), Ty::Map(e)) => Json::Object(
            m.iter()
                .map(|(k, x)| Ok((k.clone(), convert_value(x, e)?)))
                .collect::<Result<_>>()?,
        ),
        (Json::Object(m), Ty::Obj(ts)) => Json::Object(
            m.iter()
                .map(|(k, x)| {
                    Ok((
                        k.clone(),
                        ts.get(k).map_or(Ok(x.clone()), |t| convert_value(x, t))?,
                    ))
                })
                .collect::<Result<_>>()?,
        ),
        _ => v.clone(),
    })
}

/// Elements of a list or set have one type: cty unifies them (`toset(["b", 1])` is
/// `["1", "b"]`, `tolist([[1], ["a"]])` is `[["1"], ["a"]]`).
/// The elements of a list or set (`tolist`, `toset`, `distinct`, the set functions): as
/// [`unify`], and a bare `null` beside a list or object has no common type, as in cty.
pub(crate) fn unify_elements(items: &[Json]) -> Result<Vec<Json>> {
    let ty = unify_types(&items.iter().map(ty_of).collect::<Vec<_>>())
        .context("cannot convert the values to a list or set of any single type")?;
    items.iter().map(|v| convert_value(v, &ty)).collect()
}

/// Values unified as a map's (`tomap`) or arguments' (`coalesce`): a top-level `null` may
/// stand beside lists and objects.
pub(crate) fn unify(items: &[Json]) -> Result<Vec<Json>> {
    let ty = unify_types_with(&items.iter().map(ty_of).collect::<Vec<_>>(), true)
        .context("cannot convert the values to a list or set of any single type")?;
    items.iter().map(|v| convert_value(v, &ty)).collect()
}

/// A set's elements in cty's order (see `functions::set_order`).
fn set_elements(items: &[Json]) -> Result<Vec<Json>> {
    super::functions::set_order(items.to_vec(), None)
}

/// One `regex()` match as Terraform returns it: the matched text when the pattern has no
/// capture groups, else a list of the groups or an object of the named groups (null for a
/// group that did not participate).
fn regex_match(re: &regex::Regex, caps: &regex::Captures) -> Result<Json> {
    let names: Vec<Option<&str>> = re.capture_names().skip(1).collect();
    let group = |i: usize| {
        caps.get(i)
            .map_or(Json::Null, |m| Json::String(m.as_str().to_string()))
    };
    if names.is_empty() {
        return Ok(group(0));
    }
    if names.iter().all(Option::is_some) {
        return Ok(Json::Object(
            names
                .iter()
                .enumerate()
                .map(|(i, n)| (n.unwrap_or_default().to_string(), group(i + 1)))
                .collect(),
        ));
    }
    if names.iter().any(Option::is_some) {
        bail!("invalid regexp pattern: cannot mix both named and unnamed capture groups");
    }
    Ok(Json::Array((1..=names.len()).map(group).collect()))
}

fn flatten_into(items: &[Json], out: &mut Vec<Json>) {
    for item in items {
        match item {
            Json::Array(inner) => flatten_into(inner, out),
            other => out.push(other.clone()),
        }
    }
}

fn builtin(name: &str, a: &[Json]) -> Result<Json> {
    use super::functions::{int_arg, list_arg, num_arg};
    let arity = |n: usize| -> Result<()> {
        if a.len() != n {
            bail!("{}() expects {} argument(s), got {}", name, n, a.len());
        }
        Ok(())
    };
    Ok(match name {
        "tolist" | "toset" => {
            arity(1)?;
            match &a[0] {
                Json::Null => Json::Null,
                Json::Array(items) if name == "toset" => {
                    Json::Array(set_elements(&unify_elements(items)?)?)
                }
                Json::Array(items) => Json::Array(unify_elements(items)?),
                other => bail!("cannot convert {} to a list or set", type_name(other)),
            }
        }
        "tomap" => {
            arity(1)?;
            match &a[0] {
                Json::Null => Json::Null,
                // A map's values have one type, as cty converts an object to a map.
                Json::Object(m) => {
                    let values: Vec<Json> = m.values().cloned().collect();
                    Json::Object(m.keys().cloned().zip(unify(&values)?).collect())
                }
                other => bail!("cannot convert {} to a map", type_name(other)),
            }
        }
        // Marks are worked out from references (`marks.rs`): the value passes through.
        "sensitive" | "nonsensitive" => {
            arity(1)?;
            // Provider diagnostics and log lines are masked with it (see `RUN_SECRETS`).
            if name == "sensitive" {
                let mut secrets = Vec::new();
                string_leaves(&a[0], &mut secrets);
                note_run_secrets(&secrets);
            }
            a[0].clone()
        }
        "tostring" => {
            arity(1)?;
            match &a[0] {
                Json::Null | Json::String(_) => a[0].clone(),
                Json::Number(n) => Json::String(super::number::to_text(n)?),
                Json::Bool(b) => Json::String(b.to_string()),
                other => bail!("cannot convert {} to a string", type_name(other)),
            }
        }
        "tonumber" => {
            arity(1)?;
            match &a[0] {
                Json::Null | Json::Number(_) => a[0].clone(),
                Json::String(s) => parse_number(s)?
                    .ok_or_else(|| anyhow!("cannot convert \"{}\" to a number", s))?,
                other => bail!("cannot convert {} to number", type_name(other)),
            }
        }
        "tobool" => {
            arity(1)?;
            match &a[0] {
                Json::Null => Json::Null,
                other => Json::Bool(to_bool(other)?),
            }
        }
        "jsonencode" => {
            arity(1)?;
            Json::String(super::functions::json_text(&a[0])?)
        }
        "jsondecode" => {
            arity(1)?;
            let s = expect_str(&a[0], "argument")?;
            super::number::check_json_numbers(&s)?;

            let v: Json = serde_json::from_str(&s).map_err(|e| {
                let msg = e.to_string();
                if ["recursion limit", "surrogate", "hex escape", "out of range"]
                    .iter()
                    .any(|m| msg.contains(m))
                {
                    unsupported(format!("jsondecode: {msg}"))
                } else {
                    anyhow!("invalid JSON: {msg}")
                }
            })?;
            check_nfc_keys(&v)?;
            normalize_numbers(v)?
        }
        "length" => {
            arity(1)?;
            Json::from(match &a[0] {
                Json::Array(arr) => arr.len(),
                Json::Object(m) => m.len(),
                Json::String(s) => super::functions::grapheme_count(s)?,
                other => bail!("cannot take the length of {}", type_name(other)),
            })
        }
        "concat" => {
            if a.is_empty() {
                bail!("at least one argument is required");
            }
            let mut out = Vec::new();
            for (i, v) in a.iter().enumerate() {
                out.extend(
                    expect_array(v, &format!("argument {}", i + 1))?
                        .iter()
                        .cloned(),
                );
            }
            Json::Array(out)
        }
        "merge" => {
            let mut out = serde_json::Map::new();
            for (i, v) in a.iter().enumerate() {
                if v.is_null() {
                    continue;
                }
                let m = expect_object(v, &format!("argument {}", i + 1))?;
                out.extend(m.iter().map(|(k, v)| (k.clone(), v.clone())));
            }
            Json::Object(out)
        }
        "keys" => {
            arity(1)?;
            let mut keys: Vec<&String> = expect_object(&a[0], "argument")?.keys().collect();
            keys.sort();
            Json::Array(keys.into_iter().map(|k| Json::String(k.clone())).collect())
        }
        "values" => {
            arity(1)?;
            let m = expect_object(&a[0], "argument")?;
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            Json::Array(keys.into_iter().map(|k| m[k].clone()).collect())
        }
        "lookup" => {
            if a.len() != 2 && a.len() != 3 {
                bail!("lookup() expects 2 or 3 arguments, got {}", a.len());
            }
            let m = expect_object(&a[0], "first argument")?;
            let k = scalar_to_string(&a[1]).context("second argument")?;
            match (m.get(&k), a.get(2)) {
                (Some(v), _) => v.clone(),
                (None, Some(default)) => default.clone(),
                (None, None) => bail!("key \"{}\" not found and no default given", k),
            }
        }
        "element" => {
            arity(2)?;
            let arr = expect_array(&a[0], "first argument")?;
            let i = int_arg(&a[1], "index").context("invalid index")?;
            if arr.is_empty() {
                bail!("cannot use element function with an empty list");
            }
            // Go's %: the sign of the dividend, then wrapped into range.
            let len = arr.len() as i64;
            arr[(i % len + len) as usize % arr.len()].clone()
        }
        "join" => {
            if a.len() < 2 {
                bail!("join() expects a separator and at least one list");
            }
            let sep = expect_str(&a[0], "separator")?;
            let mut parts = Vec::new();
            for list in &a[1..] {
                for (i, v) in list_arg(list, "lists")?.iter().enumerate() {
                    if v.is_null() {
                        bail!("element {i} is null; cannot concatenate null values");
                    }
                    parts.push(expect_str(v, "lists")?);
                }
            }
            Json::String(parts.join(&sep))
        }
        "split" => {
            arity(2)?;
            let sep = expect_str(&a[0], "separator")?;
            let s = expect_str(&a[1], "str")?;
            // Go's strings.Split: an empty separator splits into characters.
            let parts: Vec<String> = if sep.is_empty() {
                s.chars().map(String::from).collect()
            } else {
                s.split(sep.as_str()).map(String::from).collect()
            };
            Json::Array(parts.into_iter().map(Json::String).collect())
        }
        "coalesce" => unify(a)?
            .iter()
            .find(|v| !v.is_null() && v.as_str() != Some(""))
            .cloned()
            .ok_or_else(|| anyhow!("no non-null, non-empty-string arguments"))?,
        "lower" | "upper" | "trimspace" => {
            arity(1)?;
            let s = expect_str(&a[0], "str")?;
            Json::String(match name {
                "lower" => super::functions::simple_case(&s, false)?,
                "upper" => super::functions::simple_case(&s, true)?,
                _ => s.trim().to_string(),
            })
        }
        "trim" => {
            arity(2)?;
            let s = expect_str(&a[0], "str")?;
            let cutset = expect_str(&a[1], "cutset")?;
            Json::String(s.trim_matches(|c| cutset.contains(c)).to_string())
        }
        "replace" => {
            arity(3)?;
            let s = expect_str(&a[0], "str")?;
            let old = expect_str(&a[1], "substr")?;
            let new = expect_str(&a[2], "replace")?;
            if old.len() > 1 && old.starts_with('/') && old.ends_with('/') {
                let re = super::functions::go_regex(&old[1..old.len() - 1])?;
                super::functions::check_unicode15(&s)?;
                let template = super::functions::go_template(&new, &re);
                Json::String(re.replace_all(&s, template.as_str()).to_string())
            } else {
                Json::String(s.replace(old.as_str(), &new))
            }
        }
        "compact" => {
            arity(1)?;
            let mut out = Vec::new();
            for v in expect_array(&a[0], "list")? {
                if !v.is_null() {
                    let s = expect_str(v, "list")?;
                    if !s.is_empty() {
                        out.push(Json::String(s));
                    }
                }
            }
            Json::Array(out)
        }
        "flatten" => {
            arity(1)?;
            let mut out = Vec::new();
            flatten_into(expect_array(&a[0], "argument")?, &mut out);
            Json::Array(out)
        }
        "distinct" => {
            arity(1)?;
            Json::Array(dedupe(&unify_elements(expect_array(&a[0], "list")?)?))
        }
        "regex" | "regexall" => {
            arity(2)?;
            let re = super::functions::go_regex(&expect_str(&a[0], "pattern")?)?;
            let s = expect_str(&a[1], "string")?;
            super::functions::check_unicode15(&s)?;
            if name == "regexall" {
                Json::Array(
                    re.captures_iter(&s)
                        .map(|c| regex_match(&re, &c))
                        .collect::<Result<_>>()?,
                )
            } else {
                let caps = re
                    .captures(&s)
                    .context("pattern did not match any part of the given string")?;
                regex_match(&re, &caps)?
            }
        }
        "contains" => {
            arity(2)?;
            let list = expect_array(&a[0], "first argument")?;
            if a[1].is_null() {
                bail!("invalid value for \"value\": argument must not be null");
            }
            Json::Bool(list.iter().any(|v| values_equal(v, &a[1])))
        }
        "alltrue" | "anytrue" => {
            arity(1)?;
            let bools = expect_array(&a[0], "argument")?
                .iter()
                .map(|v| Ok(logic_operand(v)? == Some(true)))
                .collect::<Result<Vec<_>>>()?;
            Json::Bool(match name {
                "alltrue" => bools.iter().all(|b| *b),
                _ => bools.iter().any(|b| *b),
            })
        }
        "startswith" | "endswith" | "strcontains" => {
            arity(2)?;
            let s = expect_str(&a[0], "str")?;
            let x = expect_str(&a[1], "substr")?;
            Json::Bool(match name {
                "startswith" => s.starts_with(x.as_str()),
                "endswith" => s.ends_with(x.as_str()),
                _ => s.contains(x.as_str()),
            })
        }
        "min" | "max" => {
            if a.is_empty() {
                bail!("must pass at least one number");
            }
            let nums = a
                .iter()
                .map(|v| num_arg(v, "numbers"))
                .collect::<Result<Vec<_>>>()?;
            let want = if name == "min" {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            };
            let mut best = nums[0].clone();
            for n in &nums[1..] {
                if super::number::compare(n, &best) == want {
                    best = n.clone();
                }
            }
            Json::Number(best)
        }
        "substr" => {
            arity(3)?;
            let s = expect_str(&a[0], "str")?;
            let offset = int_arg(&a[1], "offset")?;
            let length = int_arg(&a[2], "length")?;
            Json::String(super::functions::substr(&s, offset, length)?)
        }
        "one" => {
            arity(1)?;
            match expect_array(&a[0], "argument")?.as_slice() {
                [] => Json::Null,
                [x] => x.clone(),
                _ => bail!("must be a list, set or tuple value with at most one element"),
            }
        }
        "sum" => {
            arity(1)?;
            let items = expect_array(&a[0], "argument")?;
            if items.is_empty() {
                bail!("cannot sum an empty list");
            }
            let mut total: Option<super::number::Sum> = None;
            for v in items {
                if v.is_null() {
                    bail!("argument must be list, set, or tuple of number values");
                }
                let n = num_arg(v, "list")
                    .context("argument must be list, set, or tuple of number values")?;
                match total.as_mut() {
                    Some(t) => t.add(&n)?,
                    None => total = Some(super::number::Sum::new(&n)?),
                }
            }
            match total {
                Some(t) => t.value()?,
                None => bail!("cannot sum an empty list"),
            }
        }
        "reverse" => {
            arity(1)?;
            Json::Array(
                expect_array(&a[0], "argument")?
                    .iter()
                    .rev()
                    .cloned()
                    .collect(),
            )
        }
        "slice" => {
            arity(3)?;
            let list = expect_array(&a[0], "first argument")?;
            let start = int_arg(&a[1], "start_index")?;
            let end = int_arg(&a[2], "end_index")?;
            if start < 0 {
                bail!("invalid value for \"start_index\": start index must not be less than zero");
            }
            if end > list.len() as i64 {
                bail!(
                    "invalid value for \"end_index\": end index must not be greater than the \
                     length of the list"
                );
            }
            if start > end {
                bail!(
                    "invalid value for \"start_index\": start index must not be greater than \
                     end index"
                );
            }
            Json::Array(list[start as usize..end as usize].to_vec())
        }
        "zipmap" => {
            arity(2)?;
            let keys = expect_array(&a[0], "keys")?;
            let values = expect_array(&a[1], "values")?;
            if keys.len() != values.len() {
                bail!(
                    "number of keys ({}) does not match number of values ({})",
                    keys.len(),
                    values.len()
                );
            }
            // A repeated key takes its last value.
            let mut out = serde_json::Map::new();
            for (k, v) in keys.iter().zip(values) {
                out.insert(scalar_to_string(k).context("key")?, v.clone());
            }
            Json::Object(out)
        }
        other => super::functions::call(other, a, &super::functions::FnEnv::default())?,
    })
}

/// Build a map of variable name -> value from workspace variables (defaults, after
/// .tfvars and TF_VAR_* overrides), converted to their `type` and checked against
/// `nullable` and their `validation` rules. Variables without a value are absent.
pub fn build_variable_defaults(workspace: &WorkspaceConfig) -> Result<HashMap<String, Json>> {
    let empty_ctx = EvalContext::plan_only(HashMap::new());
    let mut defaults = HashMap::new();
    for var in &workspace.variables {
        if let Some(ref default) = var.default {
            let value = eval_expr(default, &empty_ctx);
            if let (Err(e), true) = (&value, var.sensitive && var.from_input) {
                // The value is the error's subject: a key it fails to find, say.
                bail!(
                    "Invalid value for input variable var.{}, which is sensitive: the value \
                     does not evaluate{}",
                    var.name,
                    match e.downcast_ref::<Unsupported>() {
                        Some(_) => " (unsupported)",
                        None => "",
                    }
                );
            }
            let mut value =
                value.with_context(|| format!("in value of variable `{}`", var.name))?;
            if var.sensitive {
                let mut secrets = Vec::new();
                string_leaves(&value, &mut secrets);
                note_run_secrets(&secrets);
            }
            if let Some(ref ty) = var.var_type {
                let mut secrets = Vec::new();
                if var.sensitive {
                    string_leaves(&value, &mut secrets);
                }
                let converted = convert_to_type(value, &parse_type(ty)?, "");
                // The path names map keys, which may be secret too.
                if let (Err(e), true) = (&converted, var.sensitive && var.from_input) {
                    let text = e.root_cause().to_string();
                    let what = text.rsplit(": ").next().unwrap_or_default();
                    bail!(
                        "Invalid value for input variable: The given value is not suitable for \
                         var.{}, which is sensitive: {}",
                        var.name,
                        match what.ends_with(" is required") {
                            true => what,
                            false => "the value does not convert to its type",
                        }
                    );
                }
                value = converted
                    .with_context(|| {
                        format!("Invalid value for variable `{}` (type {})", var.name, ty)
                    })
                    .map_err(|e| mask_error(e, &secrets))?;
            }
            if value.is_null() && !var.nullable {
                bail!(
                    "Invalid value for variable `{}`: it must not be null (nullable = false)",
                    var.name
                );
            }
            defaults.insert(var.name.clone(), value);
        }
    }
    // Validation rules, once every value is known
    let ctx = EvalContext::for_workspace(workspace, defaults.clone(), Arc::new(DashMap::new()));
    for var in workspace
        .variables
        .iter()
        .filter(|v| defaults.contains_key(&v.name))
    {
        for rule in &var.validation {
            let ok = eval_expression(&rule.condition, &ctx)
                .with_context(|| format!("in validation condition of variable `{}`", var.name))?;
            if contains_unknown(&ok) {
                bail!(
                    "validation condition of variable `{}` depends on values not known until apply",
                    var.name
                );
            }
            if !to_bool(&ok)
                .with_context(|| format!("validation condition of variable `{}`", var.name))?
            {
                bail!(
                    "Invalid value for variable `{}`: {}",
                    var.name,
                    rule.error_message
                );
            }
        }
    }
    Ok(defaults)
}

/// Check an output's `precondition` blocks, as OpenTofu does. A condition not known yet is
/// skipped during plan and checked at apply (`at_apply`), where it must be known.
pub fn check_output_preconditions(
    output: &crate::config::types::OutputConfig,
    ctx: &EvalContext,
    at_apply: bool,
) -> Result<()> {
    for rule in &output.preconditions {
        let what = || format!("in precondition of output \"{}\"", output.name);
        let ok = eval_expression(&rule.condition, ctx).with_context(what)?;
        if contains_unknown(&ok) {
            if at_apply {
                bail!("{}: the condition is still unknown after apply", what());
            }
            continue;
        }
        if !to_bool(&ok).with_context(what)? {
            bail!(
                "output \"{}\": Module output value precondition failed: {}",
                output.name,
                rule.error_message
            );
        }
    }
    Ok(())
}

/// A variable's `type` (as written, e.g. `list(object({ a = string }))`) as an HCL expression.
fn parse_type(ty: &str) -> Result<hcl::Expression> {
    let body: hcl::Body =
        hcl::from_str(&format!("t = {ty}")).with_context(|| format!("invalid type `{ty}`"))?;
    Ok(body
        .attributes()
        .next()
        .with_context(|| format!("invalid type `{ty}`"))?
        .expr()
        .clone())
}

/// Convert a variable value to its type constraint, as Terraform does: strings, numbers and
/// bools convert to each other where the value allows, collections convert their elements,
/// objects take the declared attributes (missing `optional(...)` ones get their default or
/// null). Anything else is an error naming the path (`[0].port`).
fn convert_to_type(v: Json, ty: &hcl::Expression, path: &str) -> Result<Json> {
    use hcl::Expression as E;
    if v.is_null() {
        return Ok(v);
    }
    let at = |what: &str| match path {
        "" => anyhow!("{what} is required"),
        p => anyhow!("{p}: {what} is required"),
    };
    let simple = match ty {
        E::Variable(name) => Some(name.as_str()),
        E::String(name) => Some(name.as_str()),
        _ => None,
    };
    if let Some(name) = simple {
        return match name {
            "any" => Ok(v),
            "string" => match v {
                Json::String(_) => Ok(v),
                Json::Number(n) => Ok(Json::String(number_string(&n))),
                Json::Bool(b) => Ok(Json::String(b.to_string())),
                _ => Err(at("a string")),
            },
            "number" => match &v {
                Json::Number(_) => Ok(v),
                Json::String(s) => parse_number(s)?.ok_or_else(|| at("a number")),
                _ => Err(at("a number")),
            },
            "bool" => match v.as_str() {
                Some("true" | "1") => Ok(Json::Bool(true)),
                Some("false" | "0") => Ok(Json::Bool(false)),
                _ if v.is_boolean() => Ok(v),
                _ => Err(at("a bool")),
            },
            // Legacy bare collection types: of any element type
            "list" | "set" | "map" => {
                convert_to_type(v, &parse_type(&format!("{name}(any)"))?, path)
            }
            other => bail!("unknown type `{other}`"),
        };
    }
    let E::FuncCall(f) = ty else {
        bail!("invalid type constraint `{ty}`");
    };
    let kind = f.name.name.as_str();
    let arg = match f.args.as_slice() {
        [a] => a,
        _ => bail!("invalid type constraint `{ty}`"),
    };
    let item = |i: &dyn std::fmt::Display| match path {
        "" => format!("[{i}]"),
        p => format!("{p}[{i}]"),
    };
    Ok(match (kind, v) {
        ("list" | "set", Json::Array(items)) => {
            let items = items
                .into_iter()
                .enumerate()
                .map(|(i, x)| convert_to_type(x, arg, &item(&i)))
                .collect::<Result<Vec<_>>>()?;
            Json::Array(if kind == "set" {
                set_elements(&items)?
            } else {
                items
            })
        }
        ("list" | "set", _) => return Err(at(&format!("a {kind}"))),
        ("map", Json::Object(m)) => Json::Object(
            m.into_iter()
                .map(|(k, x)| {
                    let p = item(&format!("\"{k}\""));
                    Ok((k, convert_to_type(x, arg, &p)?))
                })
                .collect::<Result<_>>()?,
        ),
        ("map", _) => return Err(at("a map")),
        ("tuple", Json::Array(items)) => {
            let E::Array(types) = arg else {
                bail!("invalid type constraint `{ty}`");
            };
            if items.len() != types.len() {
                return Err(at(&format!("a tuple of {} elements", types.len())));
            }
            Json::Array(
                items
                    .into_iter()
                    .zip(types)
                    .enumerate()
                    .map(|(i, (x, t))| convert_to_type(x, t, &item(&i)))
                    .collect::<Result<_>>()?,
            )
        }
        ("tuple", _) => return Err(at("a tuple")),
        ("object", Json::Object(mut m)) => {
            let E::Object(attrs) = arg else {
                bail!("invalid type constraint `{ty}`");
            };
            let mut out = serde_json::Map::new();
            for (key, attr_ty) in attrs.iter() {
                let name = match key {
                    hcl::ObjectKey::Identifier(id) => id.to_string(),
                    hcl::ObjectKey::Expression(E::String(s)) => s.clone(),
                    hcl::ObjectKey::Expression(E::Variable(v)) => v.to_string(),
                    other => bail!("invalid attribute name `{other:?}` in type `{ty}`"),
                };
                let p = match path {
                    "" => name.clone(),
                    p => format!("{p}.{name}"),
                };
                // optional(type) / optional(type, default)
                let (attr_ty, default, optional) = match attr_ty {
                    E::FuncCall(o) if o.name.name.as_str() == "optional" => match o.args.as_slice()
                    {
                        [t] => (t, None, true),
                        [t, d] => (t, Some(d), true),
                        _ => bail!("invalid `optional` in type `{ty}`"),
                    },
                    t => (t, None, false),
                };
                let value = match m.remove(&name) {
                    Some(x) if !x.is_null() => x,
                    _ if optional => match default {
                        Some(d) => {
                            let d = crate::hcl::parser::hcl_expr_to_expression(d)?;
                            eval_expr(&d, &EvalContext::plan_only(HashMap::new()))?
                        }
                        None => Json::Null,
                    },
                    Some(x) => x,
                    None => bail!("{p}: attribute is required"),
                };
                out.insert(name, convert_to_type(value, attr_ty, &p)?);
            }
            Json::Object(out)
        }
        ("object", _) => return Err(at("an object")),
        _ => bail!("unsupported type constraint `{ty}`"),
    })
}

/// Evaluate every local once (unknowns allowed) so cycles and bad references
/// fail up front, even for locals nothing uses.
pub fn validate_locals(ctx: &EvalContext) -> Result<()> {
    let mut names: Vec<&String> = ctx.scope.locals.keys().collect();
    names.sort();
    for name in names {
        eval_local(name, &ctx.scope.locals[name], ctx)
            .map_err(|e| mask_error(e, &ctx.secrets()))?;
    }
    Ok(())
}
