//! Fail-closed expression evaluation on typed values (`crate::cty::Value`), as hclsyntax
//! evaluates (docs/design/0003-typed-values.md, section 5).
//!
//! Every construct either evaluates to a value or returns an error; nothing silently
//! becomes `null`. Values that cannot be known until apply are unknowns of their type and
//! propagate through operators, functions and templates. Callers that still hold JSON use
//! [`eval_expression`], which writes the value as oxid's JSON (unknowns as the sentinel of
//! `unknown.rs`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use dashmap::DashMap;
use serde_json::Value as Json;

pub use crate::cty::Unsupported;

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

use crate::config::types::{
    BinOp, Expression, ResourceIndex, TemplatePart, UnaryOp, Value as Lit, WorkspaceConfig,
};
pub(crate) use crate::cty::convert::{ty_of, unify_elements, unify_json as unify, unify_types, Ty};
pub use crate::cty::number::number_string;
pub(crate) use crate::cty::set::values_equal;
use crate::cty::{convert, Marks, Number, Path, Step, Type, Value};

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
    /// and those made from something sensitive, as `Marks::of` gives them).
    pub schema_marks: HashMap<String, Vec<String>>,
    /// The type each resource's and data source's state has (its schema's implied type) and
    /// the saved marks its schema gives every state, by base address; see [`StateType`].
    pub types: HashMap<String, StateType>,
}

/// What the provider schema says about every state of a resource or data source.
#[derive(Debug, Clone)]
pub struct StateType {
    /// The schema's implied type.
    pub ty: Type,
    /// The schema's sensitive attributes, as saved marks (`attr`, `block["key"]`).
    pub sensitive: Vec<String>,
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
            types: HashMap::new(),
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

    /// See [`EvalScope::types`].
    pub fn with_types(mut self, types: HashMap<String, StateType>) -> Self {
        self.types = types;
        self
    }

    /// The state of the instance `address` as a typed value, as references read it (design
    /// 0003, 6.3 and 7.1): `state` (oxid's JSON) read with its schema's type, marked where the
    /// schema marks every state and at `marks` (saved marks: those stored with a row, or those
    /// the configuration gives a planned or new state). Without a schema the JSON's own type is
    /// used, as before.
    pub fn state_value(&self, address: &str, state: &Json, marks: &[String]) -> Value {
        let base = base_address(address);
        let ty = self.types.get(base);
        let schema = ty.map(|t| t.sensitive.as_slice()).unwrap_or_default();
        typed_state(
            state,
            ty.map(|t| &t.ty),
            schema.iter().chain(marks).map(String::as_str),
        )
    }

    /// What a reference reads for an instance not planned yet, or a data source read only at
    /// apply: an object of the schema's type with every attribute unknown (as OpenTofu's
    /// planned data objects), marked as the schema marks every state; an unknown of dynamic
    /// type without a schema.
    fn unplanned(&self, base: &str) -> Value {
        let Some(StateType {
            ty: Type::Object(o),
            sensitive,
        }) = self.types.get(base)
        else {
            return Value::unknown(Type::Dynamic);
        };
        let attrs = o
            .attrs
            .iter()
            .map(|(k, t)| (k.clone(), Value::unknown(t.clone())))
            .collect();
        mark_saved(Value::object(attrs), sensitive.iter().map(String::as_str))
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

/// The resource or data source an instance address belongs to (`aws_x.y` of `aws_x.y["k"]`).
fn base_address(address: &str) -> &str {
    address.split('[').next().unwrap_or(address)
}

/// `state` (oxid's JSON) as a value of `ty` (its JSON's own type without one, or when it does
/// not conform: a state written by an older provider), marked at the saved marks `marks`.
pub fn typed_state<'a>(
    state: &Json,
    ty: Option<&Type>,
    marks: impl Iterator<Item = &'a str>,
) -> Value {
    let v = ty
        .and_then(|t| crate::cty::json::from_oxid_json(state, t).ok())
        .or_else(|| crate::cty::json::from_oxid_json(state, &Type::Dynamic).ok())
        .unwrap_or_else(|| Value::unknown(Type::Dynamic));
    mark_saved(v, marks)
}

/// `v` marked sensitive at each saved mark (`attr["key"][0]`): at its path, or its whole
/// top-level attribute where the path does not lead to a part of `v` (as `marked_value` reads
/// a saved mark). A path into a set marks the set.
pub fn mark_saved<'a>(v: Value, marks: impl Iterator<Item = &'a str>) -> Value {
    let mut paths = Vec::new();
    for mark in marks {
        let path = Path::from_mark_text(mark);
        let path = match resolves(&v, &path.0) {
            true => path,
            false => Path(path.0.into_iter().take(1).collect()),
        };
        if resolves(&v, &path.0) {
            paths.push((path, Marks::SENSITIVE));
        }
    }
    match paths.is_empty() {
        true => v,
        false => v.mark_paths(&paths),
    }
}

/// Whether `steps` lead to a part of `v` (into a set: the set).
fn resolves(v: &Value, steps: &[Step]) -> bool {
    let Some((step, rest)) = steps.split_first() else {
        return true;
    };
    match (v.unmarked(), step) {
        (Value::Set(..), _) => true,
        (Value::Object(m) | Value::Map(_, m), Step::Attr(k) | Step::Key(k)) => {
            m.get(k).is_some_and(|x| resolves(x, rest))
        }
        (Value::List(_, items) | Value::Tuple(items), Step::Index(i)) => {
            items.get(*i as usize).is_some_and(|x| resolves(x, rest))
        }
        _ => false,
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
    /// Input variable values, converted to their types and marked when sensitive.
    pub var_values: HashMap<String, Value>,
    /// Resource states keyed by address (e.g. "aws_s3_bucket.public_scripts"), typed and
    /// marked (see [`EvalScope::state_value`]). During plan these are prior/planned states
    /// (planned ones may hold unknowns); during apply they are filled as resources complete.
    pub resource_states: Arc<DashMap<String, Value>>,
    /// Current count index for resources with `count` (e.g. count.index = 3).
    pub count_index: Option<usize>,
    /// Current for_each key (e.g. each.key = "us-east-1a").
    pub each_key: Option<String>,
    /// Current for_each value.
    pub each_value: Option<Value>,
    pub scope: Arc<EvalScope>,
    /// Variables bound by `for` expressions and splats.
    bindings: HashMap<String, Value>,
    /// Locals currently being evaluated (cycle detection).
    local_stack: Vec<String>,
    /// Locals evaluated in this context (shared by its clones): a local's value does not
    /// depend on `count`, `each` or `for` variables, and a context lives for one node, whose
    /// dependencies are complete, so it is evaluated once.
    locals: Arc<std::sync::Mutex<HashMap<String, Value>>>,
}

/// The name a splat on an expression binds each element to (see the parser's
/// `traversal_to_expression`); HCL cannot spell it.
pub const SPLAT_ITEM: &str = "\u{0}splat";

impl EvalContext {
    /// Context with only variable values; nothing else is declared.
    pub fn plan_only(var_values: HashMap<String, Value>) -> Self {
        Self::with_states(var_values, Arc::new(DashMap::new()))
    }

    pub fn with_states(
        var_values: HashMap<String, Value>,
        resource_states: Arc<DashMap<String, Value>>,
    ) -> Self {
        Self {
            var_values,
            resource_states,
            count_index: None,
            each_key: None,
            each_value: None,
            scope: Arc::new(EvalScope::default()),
            bindings: HashMap::new(),
            local_stack: Vec::new(),
            locals: Arc::default(),
        }
    }

    /// Context for a workspace: declarations and locals come from the config.
    pub fn for_workspace(
        workspace: &WorkspaceConfig,
        var_values: HashMap<String, Value>,
        resource_states: Arc<DashMap<String, Value>>,
    ) -> Self {
        Self::with_states(var_values, resource_states)
            .with_scope(Arc::new(EvalScope::from_workspace(workspace)))
    }

    /// The values errors must not show: sensitive variables', the scope's secrets, and those
    /// of the marked parts of every state (but a state's `id`, see `masked_strings`).
    pub fn secrets(&self) -> Vec<String> {
        let mut out = self.scope.secrets.clone();
        for name in &self.scope.sensitive_vars {
            if let Some(v) = self.var_values.get(name) {
                value_string_leaves(v, &mut out);
            }
        }
        for entry in self.resource_states.iter() {
            let whole = !entry.value().marks().is_empty();
            match entry.value().unmarked() {
                Value::Object(attrs) => attrs
                    .iter()
                    .filter(|(k, _)| *k != "id")
                    .for_each(|(_, v)| marked_strings(v, whole, &mut out)),
                v => marked_strings(v, whole, &mut out),
            }
        }
        out
    }

    pub fn with_scope(mut self, scope: Arc<EvalScope>) -> Self {
        self.scope = scope;
        self.locals = Arc::default();
        self
    }

    /// Set count.index / each.key / each.value for an expanded resource instance.
    pub fn with_index(mut self, index: Option<&ResourceIndex>) -> Self {
        match index {
            Some(ResourceIndex::Count(i)) => self.count_index = Some(*i),
            Some(ResourceIndex::ForEach(k, v)) => {
                self.each_key = Some(k.clone());
                self.each_value = Some((**v).clone());
            }
            None => {}
        }
        self
    }
}

/// The string leaves of the marked parts of `v` (`marked`: `v` is inside a marked part).
fn marked_strings(v: &Value, marked: bool, out: &mut Vec<String>) {
    let marked = marked || !v.marks().is_empty();
    match v.unmarked() {
        v if marked => value_string_leaves(v, out),
        Value::List(_, items) | Value::Set(_, items) | Value::Tuple(items) => {
            items.iter().for_each(|i| marked_strings(i, false, out))
        }
        Value::Map(_, m) | Value::Object(m) => {
            m.values().for_each(|i| marked_strings(i, false, out))
        }
        _ => {}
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
pub(crate) fn value_string_leaves(v: &Value, out: &mut Vec<String>) {
    match v.unmarked() {
        Value::String(s) if !s.is_empty() => out.push(s.to_string()),
        Value::Number(n) => out.push(n.text()),
        Value::List(_, items) | Value::Set(_, items) | Value::Tuple(items) => {
            items.iter().for_each(|i| value_string_leaves(i, out))
        }
        Value::Map(_, m) | Value::Object(m) => m.values().for_each(|i| value_string_leaves(i, out)),
        _ => {}
    }
}

/// Evaluate attribute expressions to an object (errors name the attribute).
pub fn attributes_to_value(
    attrs: &HashMap<String, Expression>,
    ctx: &EvalContext,
) -> Result<Value> {
    let mut keys: Vec<&String> = attrs.keys().collect();
    keys.sort();
    let mut map = BTreeMap::new();
    for key in keys {
        let value = eval(&attrs[key], ctx).with_context(|| format!("in attribute `{}`", key))?;
        map.insert(key.clone(), value);
    }
    Ok(Value::object(map))
}

/// [`attributes_to_value`] as oxid's JSON (see [`to_json`]).
pub fn attributes_to_json(attrs: &HashMap<String, Expression>, ctx: &EvalContext) -> Result<Json> {
    to_json(&attributes_to_value(attrs, ctx)?)
}

/// `v` as oxid's JSON (design 0003, 7.2): unknowns as the sentinel, marks dropped, a number a
/// JSON number does not hold as the string of its digits.
pub fn to_json(v: &Value) -> Result<Json> {
    Ok(crate::cty::json::to_oxid_json(v, &v.ty())?.0)
}

/// Evaluate an expression to a typed value. Sensitive values an error shows are masked.
pub fn eval(expr: &Expression, ctx: &EvalContext) -> Result<Value> {
    eval_expr(expr, ctx).map_err(|e| mask_error(e, &ctx.secrets()))
}

/// [`eval`], as oxid's JSON (see [`to_json`]), for the callers that still hold JSON.
pub fn eval_expression(expr: &Expression, ctx: &EvalContext) -> Result<Json> {
    to_json(&eval(expr, ctx)?)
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
pub(crate) const SENSITIVE_ERROR: &str =
    "evaluation failed on a (sensitive value): the error, which may quote it, is not shown";

/// Evaluate an expression (errors not masked: see [`eval`]).
fn eval_expr(expr: &Expression, ctx: &EvalContext) -> Result<Value> {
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
                        value_string_leaves(&v, &mut leaves);
                        leaves.iter().any(|l| ctx.scope.secrets.contains(l))
                    }),
                };
            }
            _ => {}
        }
    });
    found
}

fn eval_node(expr: &Expression, ctx: &EvalContext) -> Result<Value> {
    match expr {
        Expression::Literal(val) => literal(val, ctx),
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
        } => conditional(condition, true_val, false_val, ctx),
        Expression::Index { collection, key } => {
            let coll = eval_expr(collection, ctx)?;
            let k = eval_expr(key, ctx)?;
            index_value(&coll, &k)
        }
        Expression::GetAttr { object, name } => get_attr(&eval_expr(object, ctx)?, name),
        Expression::BinaryOp { op, left, right } => binary(*op, left, right, ctx),
        Expression::UnaryOp { op, operand } => {
            let v = eval_expr(operand, ctx)?;
            let (want, what) = match op {
                UnaryOp::Not => (Type::Bool, "a bool"),
                UnaryOp::Neg => (Type::Number, "a number"),
            };
            let (v, marks) = operand_value(&v, &want, "Unsuitable value for unary operand")?;
            let r = match v {
                _ if !v.is_known() => Value::unknown(want),
                Value::Bool(b) => Value::Bool(!b),
                Value::Number(n) => Value::Number(n.neg()),
                _ => bail!("Unsuitable value for unary operand: {what} is required"),
            };
            Ok(r.mark(marks))
        }
        Expression::Splat { source, each } => {
            let source = eval_expr(source, ctx)?;
            splat(source, &|item| {
                let mut child = ctx.clone();
                child.bindings.insert(SPLAT_ITEM.into(), item);
                eval_expr(each, &child)
            })
        }
        Expression::ForExpr {
            collection,
            key_var,
            val_var,
            key_expr,
            value_expr,
            condition,
            grouping,
        } => for_expr(
            ForParts {
                collection,
                key_var: key_var.as_deref(),
                val_var,
                key_expr: key_expr.as_deref(),
                value_expr,
                condition: condition.as_deref(),
                grouping: *grouping,
            },
            ctx,
        ),
    }
}

/// An operand converted to `want` (a number or a bool), unmarked deeply: the value and its
/// marks. A null is an error, as the operators' functions take none.
fn operand_value(v: &Value, want: &Type, which: &str) -> Result<(Value, Marks)> {
    let (v, marks) = v.clone().unmark_deep();
    if v.is_null() {
        bail!("{which}: argument must not be null");
    }
    let v = convert(&v, want).map_err(|e| anyhow!("{which}: {e}"))?;
    Ok((v, marks))
}

/// hclsyntax's conditional: both results are evaluated and unified (a literal `null` or a
/// dynamic result takes the other's type); the chosen one is converted to that type. An
/// ordinary error in the result not chosen is ignored, as hcl reports only the chosen one's;
/// the result carries the marks of the condition and of both results.
fn conditional(
    condition: &Expression,
    true_val: &Expression,
    false_val: &Expression,
    ctx: &EvalContext,
) -> Result<Value> {
    let t = eval_expr(true_val, ctx);
    let f = eval_expr(false_val, ctx);
    // An invalid reference fails even in the result not chosen (OpenTofu rejects it before
    // evaluating). One oxid cannot evaluate yet counts as dynamic there, as before typed
    // evaluation: the chosen result is then not unified with it.
    let invalid = |r: &Result<Value>| {
        r.as_ref()
            .is_err_and(|e| e.downcast_ref::<InvalidReference>().is_some())
    };
    if invalid(&t) {
        return t;
    }
    if invalid(&f) {
        return f;
    }
    let ty_of = |r: &Result<Value>| r.as_ref().map_or(Type::Dynamic, Value::ty);
    let is_dynamic_null = |r: &Result<Value>| {
        r.as_ref()
            .is_ok_and(|v| *v.unmarked() == Value::null(Type::Dynamic))
    };
    let (tt, ft) = (ty_of(&t), ty_of(&f));
    let result_ty = if is_dynamic_null(&t) {
        Some(ft.clone())
    } else if is_dynamic_null(&f) {
        Some(tt.clone())
    } else if tt == Type::Dynamic || ft == Type::Dynamic {
        Some(Type::Dynamic)
    } else {
        // Neither is dynamic, so no collection meets a dynamic type here (go-cty's
        // `unifyAllAsDynamic`, which `unify_values` follows, cannot apply).
        crate::cty::unify(&[tt.clone(), ft.clone()])
    };
    let Some(result_ty) = result_ty else {
        bail!(
            "Inconsistent conditional result types: The true and false result expressions must \
             have consistent types. {}.",
            describe_mismatch(&tt, &ft)
        );
    };
    let cond = eval_expr(condition, ctx)?;
    if cond.is_null() {
        bail!(
            "Null condition: The condition value is null. Conditions must either be true or false."
        );
    }
    let marks = [&t, &f]
        .iter()
        .filter_map(|r| r.as_ref().ok())
        .fold(cond.marks(), |m, v| m.union(v.marks()));
    let (cond, _) = cond.unmark();
    if !cond.is_known() {
        let both_null = [&t, &f]
            .iter()
            .all(|r| r.as_ref().is_ok_and(Value::is_null));
        return Ok(match both_null {
            true => Value::null(result_ty),
            false => Value::unknown(result_ty),
        }
        .mark(marks));
    }
    let chosen = match convert(&cond, &Type::Bool) {
        Ok(Value::Bool(true)) => t,
        Ok(Value::Bool(false)) => f,
        _ => bail!("Incorrect condition type: The condition expression must be of type bool."),
    }?;
    let (chosen, _) = chosen.unmark();
    let chosen = convert(&chosen, &result_ty).map_err(|e| {
        let which = if cond == Value::Bool(true) {
            "true"
        } else {
            "false"
        };
        anyhow!(
            "Inconsistent conditional result types: The {which} result value has the wrong type: \
             {e}."
        )
    })?;
    Ok(chosen.mark(marks))
}

/// hclsyntax's `describeConditionalTypeMismatch`.
fn describe_mismatch(t: &Type, f: &Type) -> String {
    match (t, f) {
        (Type::Object(a), Type::Object(b)) => {
            for (name, aty) in &a.attrs {
                match b.attrs.get(name) {
                    None => {
                        return format!(
                            "The 'true' value includes object attribute {}, which is absent in \
                             the 'false' value",
                            crate::cty::set::go_quote(name)
                        )
                    }
                    Some(bty) if aty != bty => {
                        return format!(
                            "Type mismatch for object attribute {}: {}",
                            crate::cty::set::go_quote(name),
                            describe_mismatch(aty, bty)
                        )
                    }
                    _ => {}
                }
            }
            if let Some(name) = b.attrs.keys().find(|k| !a.attrs.contains_key(*k)) {
                return format!(
                    "The 'false' value includes object attribute {}, which is absent in the \
                     'true' value",
                    crate::cty::set::go_quote(name)
                );
            }
        }
        (Type::Tuple(a), Type::Tuple(b)) => {
            if a.len() != b.len() {
                return format!(
                    "The 'true' tuple has length {}, but the 'false' tuple has length {}",
                    a.len(),
                    b.len()
                );
            }
            if let Some((i, (x, y))) = a
                .iter()
                .zip(b.iter())
                .enumerate()
                .find(|(_, (x, y))| x != y)
            {
                return format!(
                    "Type mismatch for tuple element {i}: {}",
                    describe_mismatch(x, y)
                );
            }
        }
        (Type::List(a), Type::List(b))
        | (Type::Set(a), Type::Set(b))
        | (Type::Map(a), Type::Map(b))
            if matches!(
                (&**a, &**b),
                (Type::Object(_), Type::Object(_)) | (Type::Tuple(_), Type::Tuple(_))
            ) =>
        {
            let noun = match t {
                Type::List(_) => "list",
                Type::Set(_) => "set",
                _ => "map",
            };
            return format!(
                "Mismatched {noun} element types: {}",
                describe_mismatch(a, b)
            );
        }
        _ => {}
    }
    let (tn, fname) = (t.friendly_name(), f.friendly_name());
    if tn == fname {
        return "At least one deeply-nested attribute or element is not compatible across both \
                the 'true' and the 'false' value"
            .into();
    }
    format!("The 'true' value is {tn}, but the 'false' value is {fname}")
}

/// A binary operator, as hclsyntax evaluates it with go-cty's operator functions: operands
/// converted to the operator's type, unmarked deeply, and the result marked with both; an
/// unknown operand gives an unknown result. `||` and `&&` short-circuit (see [`logic`]).
fn binary(op: BinOp, left: &Expression, right: &Expression, ctx: &EvalContext) -> Result<Value> {
    if matches!(op, BinOp::Or | BinOp::And) {
        return logic(op == BinOp::Or, left, right, ctx);
    }
    let l = eval_expr(left, ctx)?;
    let r = eval_expr(right, ctx)?;
    if matches!(op, BinOp::Eq | BinOp::NotEq) {
        let eq = l.equals(&r);
        let marks = eq.marks();
        return Ok(match eq.unmark().0 {
            Value::Bool(b) => Value::Bool(b == (op == BinOp::Eq)),
            v => v,
        }
        .mark(marks));
    }
    let (a, ma) = operand_value(&l, &Type::Number, "Unsuitable value for left operand")?;
    let (b, mb) = operand_value(&r, &Type::Number, "Unsuitable value for right operand")?;
    let marks = ma.union(mb);
    let (Value::Number(x), Value::Number(y)) = (&a, &b) else {
        let ty = match op {
            BinOp::Lt | BinOp::Lte | BinOp::Gt | BinOp::Gte => Type::Bool,
            _ => Type::Number,
        };
        return Ok(Value::unknown(ty).mark(marks));
    };
    let v = match op {
        BinOp::Add => Value::Number(x.add(y)?),
        BinOp::Sub => Value::Number(x.sub(y)?),
        BinOp::Mul => Value::Number(x.mul(y)?),
        BinOp::Div => Value::Number(x.div(y)?),
        BinOp::Mod => Value::Number(x.rem(y)?),
        BinOp::Lt => Value::Bool(x.cmp_value(y).is_lt()),
        BinOp::Lte => Value::Bool(x.cmp_value(y).is_le()),
        BinOp::Gt => Value::Bool(x.cmp_value(y).is_gt()),
        BinOp::Gte => Value::Bool(x.cmp_value(y).is_ge()),
        _ => unreachable!("handled above"),
    };
    Ok(v.mark(marks))
}

/// `||` (`or`) or `&&`, as hclsyntax's short-circuit evaluates them: both operands are
/// evaluated, and one that decides (`true` for `||`, `false` for `&&`) gives the result alone,
/// with the marks of the operands that evaluated, even when the other failed or is unknown (`u || true` is true); an unknown beside
/// the other value is unknown. A known operand that is not a bool, an unsupported feature or
/// an invalid reference fails even so. A null operand: `null || true` is true, `x && null`
/// false, `null || false` an error, as in Terraform.
fn logic(or: bool, left: &Expression, right: &Expression, ctx: &EvalContext) -> Result<Value> {
    // An operand: known (a bool or null), unknown, or failed (hcl takes it as unknown).
    let side = |e: &Expression, which: &str| -> Result<(Option<Option<bool>>, Result<Value>)> {
        let r = match eval_expr(e, ctx) {
            Err(e) if is_uncatchable(&e) => return Err(e),
            r => r,
        };
        let known = match &r {
            Ok(v) if v.is_wholly_known() => {
                Some(logic_value(v).with_context(|| format!("{which} operand"))?)
            }
            _ => None,
        };
        Ok((known, r))
    };
    let (lk, l) = side(left, "left")?;
    let (rk, r) = side(right, "right")?;
    // Every result carries the marks of the operands that evaluated (hcl's `WithMarks`).
    let marks = [&l, &r]
        .iter()
        .filter_map(|x| x.as_ref().ok())
        .fold(Marks::NONE, |m, v| m.union(v.clone().unmark_deep().1));
    if lk == Some(Some(or)) || rk == Some(Some(or)) {
        return Ok(Value::Bool(or).mark(marks));
    }
    match (lk, rk) {
        // An unknown decides beside a value that does not; a failed one fails.
        (None, Some(Some(_))) | (None, None) if l.is_ok() => {
            return Ok(Value::unknown(Type::Bool).mark(marks))
        }
        (Some(Some(_)), None) if r.is_ok() => return Ok(Value::unknown(Type::Bool).mark(marks)),
        _ => {}
    }
    let (_, _) = (l?, r?);
    let (Some(a), Some(b)) = (lk, rk) else {
        return Ok(Value::unknown(Type::Bool).mark(marks));
    };
    let v = match (or, a, b) {
        (false, a, b) => a == Some(true) && b == Some(true),
        (true, Some(false), Some(false)) => false,
        (true, _, _) => bail!("an operand of `||` must not be null"),
    };
    Ok(Value::Bool(v).mark(marks))
}

/// An operand of `||` / `&&`: a bool, or `None` for null.
fn logic_value(v: &Value) -> Result<Option<bool>> {
    match v.unmarked() {
        Value::Null(_) => Ok(None),
        v => match convert(v, &Type::Bool) {
            Ok(Value::Bool(b)) => Ok(Some(b)),
            _ => bail!("a bool is required, got {}", v.ty().friendly_name()),
        },
    }
}

/// The parts of a `for` expression.
struct ForParts<'a> {
    collection: &'a Expression,
    key_var: Option<&'a str>,
    val_var: &'a str,
    key_expr: Option<&'a Expression>,
    value_expr: &'a Expression,
    condition: Option<&'a Expression>,
    grouping: bool,
}

/// hclsyntax's `for`: a tuple (`[...]`) or an object (`{...}`, of tuples when grouping); over a
/// list or tuple the key is the position, over a map or object the key, over a set the element
/// itself. An unknown collection, condition or key gives an unknown result of dynamic type;
/// the collection's marks and those of each condition and key go to the result.
fn for_expr(p: ForParts, ctx: &EvalContext) -> Result<Value> {
    let coll = eval_expr(p.collection, ctx)?;
    if coll.is_null() {
        bail!("Iteration over null value: A null value cannot be used as the collection in a 'for' expression.");
    }
    if is_dynamic(&coll) {
        return Ok(Value::unknown(Type::Dynamic));
    }
    let (coll, mut marks) = coll.unmark();
    let bind = |k: Value, v: Value| {
        let mut child = ctx.clone();
        if let Some(kv) = p.key_var {
            child.bindings.insert(kv.to_string(), k);
        }
        child.bindings.insert(p.val_var.to_string(), v);
        child
    };
    let items: Option<Vec<(Value, Value)>> = match &coll {
        Value::List(_, items) | Value::Tuple(items) => Some(
            items
                .iter()
                .enumerate()
                .map(|(i, v)| (Value::Number(Number::int(i as i64)), v.clone()))
                .collect(),
        ),
        Value::Set(_, items) => Some(items.iter().map(|v| (v.clone(), v.clone())).collect()),
        Value::Map(_, m) | Value::Object(m) => Some(
            m.iter()
                .map(|(k, v)| (Value::string(k), v.clone()))
                .collect(),
        ),
        Value::Unknown(t, _) if is_iterable(t) => None,
        v => bail!(
            "Iteration over non-iterable value: A value of type {} cannot be used as the \
             collection in a 'for' expression.",
            v.ty().friendly_name()
        ),
    };
    // The condition is checked once with unknown variables first, as hcl does.
    if let Some(cond) = p.condition {
        let r = eval_expr(
            cond,
            &bind(Value::unknown(Type::Dynamic), Value::unknown(Type::Dynamic)),
        )?;
        if r.is_null() {
            bail!("Condition is null: The value of the 'if' clause must not be null.");
        }
        marks = marks.union(r.marks());
        convert(r.unmarked(), &Type::Bool).map_err(|e| {
            anyhow!("Invalid 'for' condition: The 'if' clause value is invalid: {e}.")
        })?;
    }
    let Some(items) = items else {
        return Ok(Value::unknown(Type::Dynamic).mark(marks));
    };
    let mut known = true;
    let mut list = Vec::new();
    let mut obj: BTreeMap<String, Value> = BTreeMap::new();
    let mut groups: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for (k, v) in items {
        let child = bind(k, v);
        if let Some(cond) = p.condition {
            let c = eval_expr(cond, &child)?;
            if c.is_null() {
                bail!("Invalid 'for' condition: The value of the 'if' clause must not be null.");
            }
            marks = marks.union(c.marks());
            match convert(c.unmarked(), &Type::Bool) {
                Ok(Value::Bool(false)) => continue,
                Ok(Value::Bool(true)) => {}
                Ok(_) => {
                    known = false;
                    continue;
                }
                Err(e) => bail!("Invalid 'for' condition: The 'if' clause value is invalid: {e}."),
            }
        }
        let Some(ke) = p.key_expr else {
            list.push(eval_expr(p.value_expr, &child)?);
            continue;
        };
        let key = eval_expr(ke, &child)?;
        if key.is_null() {
            bail!("Invalid object key: Key expression in 'for' expression must not produce a null value.");
        }
        marks = marks.union(key.marks());
        if !key.is_known() {
            known = false;
            continue;
        }
        let key = match convert(key.unmarked(), &Type::String) {
            Ok(Value::String(s)) => s.to_string(),
            Ok(_) => unreachable!("a known string"),
            Err(e) => {
                bail!("Invalid object key: The key expression produced an invalid result: {e}.")
            }
        };
        let value = eval_expr(p.value_expr, &child)?;
        if p.grouping {
            groups.entry(key).or_default().push(value);
        } else {
            match obj.entry(key) {
                std::collections::btree_map::Entry::Occupied(e) => bail!(
                    "Duplicate object key: Two different items produced the key {} in this \
                     'for' expression. If duplicates are expected, use the ellipsis (...) after \
                     the value expression to enable grouping by key.",
                    crate::cty::set::go_quote(e.key())
                ),
                std::collections::btree_map::Entry::Vacant(e) => {
                    e.insert(value);
                }
            }
        }
    }
    if !known {
        return Ok(Value::unknown(Type::Dynamic).mark(marks));
    }
    let v = match p.key_expr {
        None => Value::tuple(list),
        Some(_) if p.grouping => Value::object(
            groups
                .into_iter()
                .map(|(k, vs)| (k, Value::tuple(vs)))
                .collect(),
        ),
        Some(_) => Value::object(obj),
    };
    Ok(v.mark(marks))
}

fn is_iterable(t: &Type) -> bool {
    matches!(
        t,
        Type::List(_) | Type::Set(_) | Type::Map(_) | Type::Object(_) | Type::Tuple(_)
    )
}

/// hclsyntax's splat: `each` over the elements of a list, set or tuple (a list from a list or
/// set, a tuple from a tuple); any other value is taken as a tuple of one, and null as an empty
/// tuple, but a null list, set or tuple is an error. The source's marks go to the result.
fn splat(source: Value, each: &dyn Fn(Value) -> Result<Value>) -> Result<Value> {
    let marks = source.marks();
    let (source, _) = source.unmark();
    let sequence = |t: &Type| matches!(t, Type::List(_) | Type::Set(_) | Type::Tuple(_));
    let v = match source {
        Value::Null(t) if sequence(&t) => bail!(
            "Splat of null value: Splat expressions (with the * symbol) cannot be applied to null \
             sequences."
        ),
        Value::Null(_) => Value::tuple(Vec::new()),
        Value::Unknown(Type::Dynamic, _) => Value::unknown(Type::Dynamic),
        Value::Unknown(t, _) => match &t {
            Type::List(e) | Type::Set(e) => {
                Value::unknown(Type::list(each(Value::unknown((**e).clone()))?.ty()))
            }
            Type::Tuple(ts) => Value::unknown(Type::tuple(
                ts.iter()
                    .map(|t| Ok(each(Value::unknown(t.clone()))?.ty()))
                    .collect::<Result<_>>()?,
            )),
            // Upgraded to a tuple of one, it could still be null (an empty tuple); `each` is
            // still evaluated, for its errors.
            t => {
                each(Value::unknown(t.clone()))?;
                Value::unknown(Type::Dynamic)
            }
        },
        Value::Tuple(items) => Value::tuple(
            items
                .iter()
                .map(|v| each(v.clone()))
                .collect::<Result<_>>()?,
        ),
        Value::List(ety, items) | Value::Set(ety, items) => {
            let vals = items
                .iter()
                .map(|v| each(v.clone()))
                .collect::<Result<Vec<_>>>()?;
            let ety = match vals.is_empty() {
                true => each(Value::unknown(ety))?.ty(),
                false => crate::cty::value::element_type_of(&Type::Dynamic, vals.iter()),
            };
            Value::list(ety, vals).map_err(|_| {
                anyhow!(
                    "Invalid nested splat expressions: The second level of splat expression \
                     produced elements of different types, so it isn't possible to construct a \
                     valid list to represent the top-level result."
                )
            })?
        }
        v => Value::tuple(vec![each(v)?]),
    };
    Ok(v.mark(marks))
}

/// Whether `v` is a null or unknown of dynamic type: the only values whose type is dynamic.
fn is_dynamic(v: &Value) -> bool {
    matches!(
        v.unmarked(),
        Value::Null(Type::Dynamic) | Value::Unknown(Type::Dynamic, _)
    )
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

/// hclsyntax's template: each part converted to a string; an unknown part makes the result an
/// unknown string; the result carries the parts' marks.
fn eval_template(parts: &[TemplatePart], ctx: &EvalContext) -> Result<Value> {
    let mut out = String::new();
    let mut any_unknown = false;
    let mut marks = Marks::NONE;
    for part in parts {
        match part {
            TemplatePart::Literal(s) => out.push_str(s),
            TemplatePart::Interpolation(expr) => {
                let (v, m) = eval_expr(expr, ctx)?.unmark();
                marks = marks.union(m);
                if v.is_null() {
                    bail!("cannot include a null value in a string template");
                }
                match convert(&v, &Type::String) {
                    Ok(_) if !v.is_known() => any_unknown = true,
                    Ok(Value::String(s)) => out.push_str(&s),
                    _ => bail!(
                        "cannot include a {} in a string template",
                        v.ty().friendly_name()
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
    Ok(match any_unknown {
        true => Value::unknown(Type::String),
        false => Value::string(&out),
    }
    .mark(marks))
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

/// `s` in Unicode NFC, as cty holds every string.
fn nfc(s: String) -> String {
    use unicode_normalization::{is_nfc_quick, IsNormalized, UnicodeNormalization};
    match is_nfc_quick(s.chars()) {
        IsNormalized::Yes => s,
        _ => s.nfc().collect(),
    }
}

// ─── References ─────────────────────────────────────────────────────────────

/// Resolve a reference (var.x, local.x, aws_vpc.main.id, data.aws_ami.x.id, ...).
fn resolve_reference(parts: &[String], ctx: &EvalContext) -> Result<Value> {
    let head = parts[0].as_str();
    if let Some(v) = ctx.bindings.get(head) {
        return traverse(v.clone(), &parts[1..], ctx);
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
            if let Some(v) = ctx.var_values.get(n) {
                traverse(v.clone(), &parts[2..], ctx)
            } else if ctx.scope.variables.contains(n) {
                // OpenTofu asks for it before evaluating anything: not a `try` fallback.
                Err(invalid_reference(format!(
                    "variable `{n}` has no value: set a default, a .tfvars entry, or TF_VAR_{n}"
                )))
            } else {
                Err(invalid_reference(format!(
                    "reference to undeclared variable `var.{}`",
                    n
                )))
            }
        }
        "local" => {
            let n = name()?;
            let Some(expr) = ctx.scope.locals.get(n) else {
                return Err(invalid_reference(format!(
                    "reference to undeclared local value `local.{}`",
                    n
                )));
            };
            let v = eval_local(n, expr, ctx)?;
            traverse(v, &parts[2..], ctx)
        }
        "count" => match (name()?, ctx.count_index) {
            // `count.index` is an integer from the engine: 64 bits, as cty's `NumberIntVal`.
            ("index", Some(i)) => traverse(Value::Number(Number::int(i as i64)), &parts[2..], ctx),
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
                    ("key", Some(k), _) => Value::string(k),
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
            traverse(v, &parts[2..], ctx)
        }
        "path" => {
            let v = match name()? {
                "module" | "root" => Value::string(match ctx.scope.root_dir.as_str() {
                    "" => ".",
                    dir => dir,
                }),
                "cwd" => Value::string(&super::functions::go_getwd()?),
                other => {
                    return Err(invalid_reference(format!(
                        "unsupported attribute `path.{other}`"
                    )))
                }
            };
            traverse(v, &parts[2..], ctx)
        }
        "terraform" if parts.get(1).is_some_and(|p| p == "workspace") => {
            traverse(Value::string(&ctx.scope.workspace_name), &parts[2..], ctx)
        }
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
                return Err(invalid_reference(format!(
                    "invalid data source reference `{}`",
                    join_ref(parts)
                )));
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

fn eval_local(name: &str, expr: &Expression, ctx: &EvalContext) -> Result<Value> {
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
    let cached = |l: &std::sync::Mutex<HashMap<String, Value>>| {
        l.lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(name)
            .cloned()
    };
    if let Some(v) = cached(&ctx.locals) {
        return Ok(v);
    }
    let mut child = ctx.clone();
    child.count_index = None;
    child.each_key = None;
    child.each_value = None;
    child.bindings.clear();
    child.local_stack.push(name.to_string());
    let v = eval_expr(expr, &child).with_context(|| format!("in local.{}", name))?;
    ctx.locals
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .insert(name.to_string(), v.clone());
    Ok(v)
}

/// Instances of a resource present in state: (index json, state).
fn instances_of(base: &str, ctx: &EvalContext) -> Vec<(Json, Value)> {
    let prefix = format!("{}[", base);
    let mut found: Vec<(Json, Value)> = ctx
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

/// The value of a resource or data source and the steps after it: an object, or for one with
/// `count` a tuple of its instances' objects, for one with `for_each` an object of them, as
/// OpenTofu's evaluator gives them.
fn resolve_resource(
    base: &str,
    rest: &[String],
    declared: bool,
    ctx: &EvalContext,
) -> Result<Value> {
    let missing = |rest: &[String]| -> Result<Value> {
        if declared {
            // Declared but not created/read yet: known only after apply
            traverse(ctx.scope.unplanned(base), rest, ctx)
        } else {
            Err(invalid_reference(format!(
                "reference to undeclared resource `{}`",
                base
            )))
        }
    };
    if ctx.scope.strict && !declared {
        return missing(rest);
    }
    let state_at = |address: &str| ctx.resource_states.get(address).map(|s| s.clone());

    // count / for_each resource with known expansion: exactly the configured instances
    if let Some((is_count, keys)) = ctx.scope.instances.get(base) {
        let state_of = |key: &Json| -> Result<Value> {
            let addr = instance_address(base, key)?;
            Ok(state_at(&addr).unwrap_or_else(|| ctx.scope.unplanned(base)))
        };
        if let Some(first) = rest.first().filter(|p| p.starts_with('[') && *p != "[*]") {
            let idx = eval_index(first, ctx)?;
            if !idx.is_wholly_known() {
                return Ok(Value::unknown(Type::Dynamic).mark(idx.marks()));
            }
            let want = instance_address(base, &to_json(&idx)?).ok();
            let found = keys.iter().find(|k| instance_address(base, k).ok() == want);
            let Some(key) = found else {
                bail!(
                    "`{}` has no instance {} (it has {} configured)",
                    base,
                    first,
                    keys.len()
                );
            };
            return traverse(state_of(key)?.mark(idx.marks()), &rest[1..], ctx);
        }
        let whole = if *is_count {
            Value::tuple(keys.iter().map(state_of).collect::<Result<Vec<_>>>()?)
        } else {
            Value::object(
                keys.iter()
                    .map(|k| Ok((json_scalar_text(k)?, state_of(k)?)))
                    .collect::<Result<_>>()?,
            )
        };
        return traverse(whole, rest, ctx);
    }

    // Splat over instances: aws_instance.web[*].id
    if rest.first().map(String::as_str) == Some("[*]") {
        let instances = instances_of(base, ctx);
        if instances.is_empty() {
            return match state_at(base) {
                Some(state) => traverse(state, rest, ctx),
                None if declared => Ok(Value::unknown(Type::Dynamic)),
                None => missing(rest),
            };
        }
        let values: Vec<Value> = instances.into_iter().map(|(_, v)| v).collect();
        return traverse(Value::tuple(values), rest, ctx);
    }

    // Instance index: aws_instance.web[0].id, aws_instance.web["a"].id
    if let Some(first) = rest.first().filter(|p| p.starts_with('[')) {
        if state_at(base).is_none() {
            let idx = eval_index(first, ctx)?;
            if !idx.is_wholly_known() {
                return Ok(Value::unknown(Type::Dynamic).mark(idx.marks()));
            }
            let addr = match idx.unmarked() {
                Value::Number(n) => format!("{}[{}]", base, n.text()),
                Value::String(s) => format!("{}[\"{}\"]", base, s),
                other => bail!(
                    "invalid instance key of type {} for `{}`",
                    other.ty().friendly_name(),
                    base
                ),
            };
            return match state_at(&addr) {
                Some(state) => traverse(state, &rest[1..], ctx),
                None => missing(&rest[1..]),
            };
        }
    }

    if let Some(state) = state_at(base) {
        return traverse(state, rest, ctx);
    }

    // Whole multi-instance resource: tuple (count) or object (for_each)
    let instances = instances_of(base, ctx);
    if !instances.is_empty() {
        let whole = if instances.iter().all(|(k, _)| k.is_number()) {
            Value::tuple(instances.into_iter().map(|(_, v)| v).collect())
        } else {
            Value::object(
                instances
                    .into_iter()
                    .map(|(k, v)| (json_scalar_text(&k).unwrap_or_default(), v))
                    .collect(),
            )
        };
        return traverse(whole, rest, ctx);
    }
    missing(rest)
}

/// An instance key's text.
fn json_scalar_text(k: &Json) -> Result<String> {
    match k {
        Json::String(s) => Ok(s.clone()),
        Json::Number(n) => Ok(n.to_string()),
        other => bail!("invalid instance key {other}"),
    }
}

/// Evaluate a `[expr]` reference part.
fn eval_index(part: &str, ctx: &EvalContext) -> Result<Value> {
    let inner = &part[1..part.len() - 1];
    if let Ok(n) = inner.parse::<u64>() {
        return Ok(Value::Number(Number::uint(n)));
    }
    let expr = crate::hcl::parser::parse_expression_str(inner)?;
    eval_expr(&expr, ctx)
}

/// Walk attribute names, `[expr]` indexes and `[*]` splats into a value.
fn traverse(value: Value, parts: &[String], ctx: &EvalContext) -> Result<Value> {
    let mut cur = value;
    for (i, part) in parts.iter().enumerate() {
        if part == "[*]" {
            let rest = &parts[i + 1..];
            return splat(cur, &|item| traverse(item, rest, ctx));
        }
        cur = if part.starts_with('[') {
            let key = eval_index(part, ctx)?;
            index_value(&cur, &key)?
        } else {
            get_attr(&cur, part)?
        };
    }
    Ok(cur)
}

/// hcl's `GetAttr`: an object's attribute, a map's element; unknown where the object or map is
/// (of the attribute's or element's type); the object's marks added to the attribute's.
fn get_attr(obj: &Value, name: &str) -> Result<Value> {
    let marks = obj.marks();
    let key = nfc(name.to_string());
    let unsupported_attr = || anyhow!("unsupported attribute `{name}`");
    let v = match obj.unmarked() {
        Value::Null(_) => bail!("cannot access attribute `{name}` of a null value"),
        Value::Object(m) => m.get(&key).cloned().ok_or_else(unsupported_attr)?,
        Value::Unknown(Type::Object(o), _) => {
            Value::unknown(o.attrs.get(&key).cloned().ok_or_else(unsupported_attr)?)
        }
        Value::Unknown(Type::Map(e), _) => Value::unknown((**e).clone()),
        Value::Unknown(Type::Dynamic, _) => Value::unknown(Type::Dynamic),
        Value::Map(_, m) => match m.get(&key) {
            Some(v) => v.clone(),
            None => bail!(
                "Missing map element: This map does not have an element with the key {}.",
                crate::cty::set::go_quote(name)
            ),
        },
        Value::List(Type::Object(_), _) | Value::Unknown(Type::List(_), _)
            if matches!(obj.unmarked(), Value::List(..))
                || matches!(obj.unmarked(), Value::Unknown(Type::List(e), _) if matches!(**e, Type::Object(_))) =>
        {
            bail!(
                "unsupported attribute `{name}`: Can't access attributes on a list of objects. \
                 Did you mean to access an attribute for a specific element of the list, or \
                 across all elements of the list?"
            )
        }
        Value::Set(Type::Object(_), _) => bail!(
            "unsupported attribute `{name}`: Can't access attributes on a set of objects. Did \
             you mean to access an attribute across all elements of the set?"
        ),
        v => bail!(
            "cannot access attribute `{}` of a {}",
            name,
            v.ty().friendly_name()
        ),
    };
    Ok(v.mark(marks))
}

/// hcl's `Index`: an element of a list, tuple or map, or an object's attribute; a set has no
/// index. Unknown where the collection or the key is; the collection's and the key's marks
/// added to the element's.
fn index_value(coll: &Value, key: &Value) -> Result<Value> {
    if coll.is_null() {
        bail!("cannot index a null value");
    }
    if key.is_null() {
        bail!("Invalid index: Can't use a null value as an indexing key.");
    }
    let marks = coll.marks().union(key.marks());
    if is_dynamic(coll) || is_dynamic(key) {
        return Ok(Value::unknown(Type::Dynamic).mark(marks));
    }
    let invalid = |why: &str| {
        anyhow!(
            "Invalid index: The given key does not identify an element in this collection \
             value{why}."
        )
    };
    let (c, k) = (coll.unmarked(), key.unmarked());
    // The kind of collection, and the type of an unknown element.
    enum Kind {
        Seq(Type),
        Map(Type),
        Object,
        Set,
        Other,
    }
    let kind = match c {
        Value::List(e, _) => Kind::Seq(e.clone()),
        Value::Unknown(Type::List(e), _) => Kind::Seq((**e).clone()),
        Value::Tuple(_) => Kind::Seq(Type::Dynamic),
        // Its length and element types are known: an index out of range fails.
        Value::Unknown(Type::Tuple(ts), _) => {
            let k = convert(k, &Type::Number).map_err(|e| invalid(&format!(": {e}")))?;
            let Value::Number(n) = &k else {
                return Ok(Value::unknown(Type::Dynamic).mark(marks));
            };
            return match n
                .as_i64()
                .filter(|_| n.is_int())
                .and_then(|i| usize::try_from(i).ok())
            {
                Some(i) if i < ts.len() => Ok(Value::unknown(ts[i].clone()).mark(marks)),
                _ => Err(invalid(
                    ": the given index is greater than or equal to the length of the collection",
                )),
            };
        }
        Value::Map(e, _) => Kind::Map(e.clone()),
        Value::Unknown(Type::Map(e), _) => Kind::Map((**e).clone()),
        Value::Object(_) | Value::Unknown(Type::Object(_), _) => Kind::Object,
        Value::Set(..) | Value::Unknown(Type::Set(_), _) => Kind::Set,
        _ => Kind::Other,
    };
    let v = match kind {
        Kind::Seq(ety) | Kind::Map(ety) => {
            let want = match c {
                Value::Map(..) | Value::Unknown(Type::Map(_), _) => Type::String,
                _ => Type::Number,
            };
            let k = convert(k, &want).map_err(|e| invalid(&format!(": {e}")))?;
            if !c.is_known() || !k.is_known() {
                return Ok(Value::unknown(ety).mark(marks));
            }
            match (c, &k) {
                (Value::List(_, items) | Value::Tuple(items), Value::Number(n)) => {
                    if !n.is_int() {
                        return Err(invalid(
                            ": indexing a sequence requires a whole number, but the given index \
                             has a fractional part",
                        ));
                    }
                    if n.cmp_value(&Number::int(0)).is_lt() {
                        return Err(invalid(
                            ": a negative number is not a valid index for a sequence",
                        ));
                    }
                    match n.as_i64().and_then(|i| usize::try_from(i).ok()) {
                        Some(i) if i < items.len() => items[i].clone(),
                        _ => bail!(
                            "index {} out of range for list of length {}",
                            n.text(),
                            items.len()
                        ),
                    }
                }
                (Value::Map(_, m), Value::String(s)) => match m.get(&**s) {
                    Some(v) => v.clone(),
                    None => bail!("key \"{}\" not found in map", s),
                },
                _ => return Err(invalid("")),
            }
        }
        Kind::Object => {
            let was_number = matches!(k, Value::Number(_) | Value::Unknown(Type::Number, _));
            let k = convert(k, &Type::String).map_err(|e| invalid(&format!(": {e}")))?;
            if !c.is_known() || !k.is_known() {
                return Ok(Value::unknown(Type::Dynamic).mark(coll.marks()));
            }
            let Value::String(name) = &k else {
                return Err(invalid(""));
            };
            match c {
                // The key's marks are dropped, as hcl's `Index` drops them for an object.
                Value::Object(m) => match m.get(&**name) {
                    Some(v) => return Ok(v.clone().mark(coll.marks())),
                    None => {
                        let hint = match was_number {
                            true => {
                                " An object only supports looking up attributes by name, \
                                     not by numeric index."
                            }
                            false => "",
                        };
                        bail!("key \"{name}\" not found in object (unsupported attribute).{hint}");
                    }
                },
                _ => return Err(invalid("")),
            }
        }
        Kind::Set => bail!(
            "Invalid index: Elements of a set are identified only by their value and don't have \
             any separate index or key to select with, so it's only possible to perform \
             operations across all elements of the set."
        ),
        Kind::Other => bail!("cannot index a {}", c.ty().friendly_name()),
    };
    Ok(v.mark(marks))
}

/// A literal: numbers as cty reads their text (512 bits), lists as tuples, maps as objects
/// whose keys may be templates (a marked key marks the object, an unknown one makes it
/// unknown).
fn literal(val: &Lit, ctx: &EvalContext) -> Result<Value> {
    Ok(match val {
        Lit::Null => Value::null(Type::Dynamic),
        Lit::Bool(b) => Value::Bool(*b),
        Lit::Int(i) => Value::Number(
            Number::parse(&i.to_string()).ok_or_else(|| anyhow!("invalid number {i}"))?,
        ),
        // The shortest text that reads back as the f64 hcl-rs gave (design 0003, step 6 reads
        // the source text instead).
        Lit::Float(f) => Value::Number(
            Number::parse(&format!("{f}"))
                .filter(|_| f.is_finite())
                .ok_or_else(|| unsupported(format!("the number {f} is not supported")))?,
        ),
        Lit::String(s) => Value::string(s),
        Lit::Expr(expr) => eval_expr(expr, ctx)?,
        Lit::List(items) => Value::tuple(
            items
                .iter()
                .map(|v| literal(v, ctx))
                .collect::<Result<_>>()?,
        ),
        Lit::Map(entries) => {
            let mut map = BTreeMap::new();
            let mut marks = Marks::NONE;
            let mut unknown_key = false;
            for (k, v) in entries {
                let key = if is_template(k) {
                    let (kv, m) = eval_expr(&crate::hcl::parser::parse_template(k)?, ctx)?.unmark();
                    marks = marks.union(m);
                    if kv.is_null() {
                        bail!("map key `{k}`: Null value as key: Can't use a null value as a key.");
                    }
                    if !kv.is_known() {
                        unknown_key = true;
                        continue;
                    }
                    match convert(&kv, &Type::String) {
                        Ok(Value::String(s)) => s.to_string(),
                        _ => bail!(
                            "map key `{}`: expected a string, got {}",
                            k,
                            kv.ty().friendly_name()
                        ),
                    }
                } else {
                    k.clone()
                };
                let value = literal(v, ctx).with_context(|| format!("in `{}`", k))?;
                map.insert(key, value);
            }
            match unknown_key {
                true => Value::unknown(Type::Dynamic),
                false => Value::object(map),
            }
            .mark(marks)
        }
    })
}

fn is_template(s: &str) -> bool {
    s.contains("${") || s.contains("%{")
}

// ─── Operators (JSON, for today's function implementations) ─────────────────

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

fn scalar_to_string(v: &Json) -> Result<String> {
    match v {
        Json::String(s) => Ok(s.clone()),
        Json::Number(n) => super::number::to_text(n),
        Json::Bool(b) => Ok(b.to_string()),
        other => bail!("expected a string, got {}", type_name(other)),
    }
}

// ─── Functions ──────────────────────────────────────────────────────────────

fn call_function(name: &str, args: &[Expression], ctx: &EvalContext) -> Result<Value> {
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
                    // Not wholly known: which argument succeeds may still change.
                    Ok(v) if !v.is_wholly_known() => return Ok(Value::unknown(Type::Dynamic)),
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
                Ok(v) if !v.is_wholly_known() => Ok(Value::unknown(Type::Bool)),
                Ok(_) => Ok(Value::Bool(true)),
                Err(e) if is_uncatchable(&e) => Err(e),
                Err(_) => Ok(Value::Bool(false)),
            }
        }
        _ => {
            let values = args
                .iter()
                .map(|a| eval_expr(a, ctx))
                .collect::<Result<Vec<_>>>()?;
            if !is_builtin(name) {
                return Err(unsupported(format!(
                    "call to unknown function `{name}()` (not supported by oxid)"
                )));
            }
            super::funcspec::call(name, &values, |json| {
                // Comparing a number oxid does not hold exactly would decide by digits it lacks.
                if COMPARES.contains(&name) {
                    json.iter().try_for_each(super::number::check_exact)?;
                }
                builtin(name, json)
            })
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
                if bound.iter().any(|b| b == head)
                    || ctx.bindings.contains_key(head)
                    || head == SPLAT_ITEM
                {
                    return Ok(());
                }
                match (head, name) {
                    ("var", Some(n)) => {
                        if !ctx.var_values.contains_key(n) && !ctx.scope.variables.contains(n) {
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
    fn walk_value(v: &Lit, ctx: &EvalContext, bound: &mut Vec<String>) -> Result<()> {
        match v {
            Lit::Expr(e) => walk(e, ctx, bound),
            Lit::List(items) => items.iter().try_for_each(|i| walk_value(i, ctx, bound)),
            Lit::Map(entries) => entries.iter().try_for_each(|(k, i)| {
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
        "jsonencode" => {
            arity(1)?;
            Json::String(crate::cty::json::json_text(&a[0])?)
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
/// .tfvars and TF_VAR_* overrides), as OpenTofu prepares them: `optional` defaults applied,
/// converted to their `type` (`any` keeps the value's own type), checked against `nullable`
/// and their `validation` rules, and marked sensitive when declared so. Variables without a
/// value are absent.
pub fn build_variable_defaults(workspace: &WorkspaceConfig) -> Result<HashMap<String, Value>> {
    let empty_ctx = EvalContext::plan_only(HashMap::new());
    let mut values = HashMap::new();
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
            let mut secrets = Vec::new();
            if var.sensitive {
                value_string_leaves(&value, &mut secrets);
                note_run_secrets(&secrets);
            }
            if let Some(ref ty) = var.var_type {
                let constraint = crate::cty::typeexpr::parse(ty, &optional_default)
                    .with_context(|| format!("in the type of variable `{}`", var.name))?;
                let converted = constraint.convert(&value);
                // The path names map keys, which may be secret too.
                if let (Err(e), true) = (&converted, var.sensitive && var.from_input) {
                    let msg = match e.downcast_ref::<crate::cty::ConvertError>() {
                        Some(c) => c.msg.clone(),
                        None => e.to_string(),
                    };
                    bail!(
                        "Invalid value for input variable: The given value is not suitable for \
                         var.{}, which is sensitive: {}",
                        var.name,
                        match msg.ends_with(" is required") {
                            true => msg.as_str(),
                            false => "the value does not convert to its type",
                        }
                    );
                }
                value = converted
                    .map_err(|e| match e.downcast_ref::<crate::cty::ConvertError>() {
                        Some(c) if !c.path.0.is_empty() => anyhow!("{}: {}", c.path, c.msg),
                        _ => e,
                    })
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
            if var.sensitive {
                value = value.mark(Marks::SENSITIVE);
            }
            values.insert(var.name.clone(), value);
        }
    }
    // Validation rules, once every value is known
    let ctx = EvalContext::for_workspace(workspace, values.clone(), Arc::new(DashMap::new()));
    for var in workspace
        .variables
        .iter()
        .filter(|v| values.contains_key(&v.name))
    {
        for rule in &var.validation {
            let ok = eval(&rule.condition, &ctx)
                .with_context(|| format!("in validation condition of variable `{}`", var.name))?;
            if !ok.is_wholly_known() {
                bail!(
                    "validation condition of variable `{}` depends on values not known until apply",
                    var.name
                );
            }
            if !condition_true(&ok)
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
    Ok(values)
}

/// An `optional(type, default)` default, which OpenTofu evaluates without references or
/// function calls.
fn optional_default(d: &hcl::Expression) -> Result<Value> {
    let d = crate::hcl::parser::hcl_expr_to_expression(d)?;
    crate::hcl::parser::check_constant(&d)
        .context("Invalid default value for optional attribute")?;
    eval_expr(&d, &EvalContext::plan_only(HashMap::new()))
}

/// A known condition's value as a bool (cty's conversion: `"true"` is true).
fn condition_true(v: &Value) -> Result<bool> {
    if v.is_null() {
        bail!("a bool is required, got null");
    }
    match convert(v.unmarked(), &Type::Bool) {
        Ok(Value::Bool(b)) => Ok(b),
        _ => bail!("a bool is required, got {}", v.ty().friendly_name()),
    }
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
        let ok = eval(&rule.condition, ctx).with_context(what)?;
        if !ok.is_wholly_known() {
            if at_apply {
                bail!("{}: the condition is still unknown after apply", what());
            }
            continue;
        }
        if !condition_true(&ok).with_context(what)? {
            bail!(
                "output \"{}\": Module output value precondition failed: {}",
                output.name,
                rule.error_message
            );
        }
    }
    Ok(())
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
