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

/// An ephemeral value given where none is allowed (a module variable or output not declared
/// ephemeral): OpenTofu's error, which names no value, so it is shown even though what was
/// evaluated is marked; `try` and `can` re-raise it.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct EphemeralNotAllowed(pub String);

/// Whether `try`/`can` must pass `e` on instead of catching it: they catch only genuine
/// evaluation failures.
pub fn is_uncatchable(e: &anyhow::Error) -> bool {
    e.downcast_ref::<Unsupported>().is_some()
        || e.downcast_ref::<InvalidReference>().is_some()
        || e.downcast_ref::<EphemeralNotAllowed>().is_some()
}

use crate::config::types::{
    BinOp, Expression, OutputConfig, ResourceConfig, ResourceIndex, TemplatePart, UnaryOp,
    Value as Lit, VariableConfig, WorkspaceConfig,
};
pub use crate::cty::number::number_string;
use crate::cty::{convert, Marks, Number, Path, Step, Type, Value};

// ─── Scopes ─────────────────────────────────────────────────────────────────

/// What evaluation needs of one module's configuration, shared by every instance of the module
/// (design 0002, 4.2): the names it declares, used to tell "declared but not known yet"
/// (unknown) apart from "does not exist" (error), and its variables, outputs and calls.
#[derive(Debug, Default)]
pub struct ConfigScope {
    /// The module path without instance keys: `""` at the root, `module.a.module.b`.
    pub path: String,
    /// The name of the call that makes this module (empty at the root).
    pub name: String,
    /// `path.module`: the root's `root_dir`, a child's `ModuleRef::dir`.
    pub dir: String,
    pub variables: HashMap<String, VariableConfig>,
    pub locals: HashMap<String, Expression>,
    /// Resource base addresses, e.g. `aws_vpc.main`.
    pub resources: HashSet<String>,
    /// Data source base addresses, e.g. `data.aws_ami.ubuntu`.
    pub data_sources: HashSet<String>,
    /// count / for_each resources and data sources (base address → is `count`).
    multi_instance: HashMap<String, bool>,
    pub outputs: HashMap<String, OutputConfig>,
    /// The module calls, by name.
    pub calls: BTreeMap<String, ModuleCall>,
    /// `required_providers`: local name to source (`provider::<name>::<function>` names one).
    pub required_providers: HashMap<String, String>,
    /// The `lifecycle { enabled }` of resources and data sources, by base address: a disabled
    /// one reads as a null.
    pub enabled: HashMap<String, Expression>,
    /// Ephemeral resources (`ephemeral.<type>.<name>`): their `count`, `for_each` and `enabled`.
    pub ephemerals: HashMap<String, [Option<Expression>; 3]>,
    /// The data sources scoped to a `check` block (also in `data_sources`), by base address:
    /// the check's name.
    pub scoped: HashMap<String, String>,
    /// The call that makes this module has a relative-path source (`./`, `../`).
    pub local_source: bool,
}

/// A `module` block as its caller evaluates it.
#[derive(Debug)]
pub struct ModuleCall {
    pub count: Option<Expression>,
    pub for_each: Option<Expression>,
    /// `lifecycle { enabled }`: one instance without a key when true, none when false.
    pub enabled: Option<Expression>,
    /// The arguments: the child's input variables, evaluated in the caller's scope.
    pub args: HashMap<String, Expression>,
    /// The child's configuration; `None` when the tree was not loaded (`parse_directory`).
    pub child: Option<Arc<ConfigScope>>,
}

impl ConfigScope {
    fn new(ws: &WorkspaceConfig, path: String, name: String, dir: String) -> Self {
        let calls = ws
            .modules
            .iter()
            .map(|m| {
                let child = m.child.as_ref().map(|c| {
                    let path = match path.as_str() {
                        "" => format!("module.{}", m.name),
                        p => format!("{p}.module.{}", m.name),
                    };
                    let dir = m.dir.to_string_lossy().into_owned();
                    let mut scope = ConfigScope::new(c, path, m.name.clone(), dir);
                    scope.local_source = m.source.starts_with("./") || m.source.starts_with("../");
                    Arc::new(scope)
                });
                let call = ModuleCall {
                    count: m.count.clone(),
                    for_each: m.for_each.clone(),
                    enabled: m.enabled.clone(),
                    args: m.variables.clone(),
                    child,
                };
                (m.name.clone(), call)
            })
            .collect();
        Self {
            path,
            name,
            dir,
            variables: ws
                .variables
                .iter()
                .map(|v| (v.name.clone(), v.clone()))
                .collect(),
            locals: ws.locals.clone(),
            resources: ws
                .resources
                .iter()
                .map(|r| format!("{}.{}", r.resource_type, r.name))
                .collect(),
            data_sources: (ws.data_sources.iter())
                .chain(ws.checks.iter().filter_map(|c| c.data.as_ref()))
                .map(|d| format!("data.{}.{}", d.resource_type, d.name))
                .collect(),
            multi_instance: (ws.resources.iter().map(|r| (r, "")))
                .chain(ws.data_sources.iter().map(|d| (d, "data.")))
                .filter(|(r, _)| r.count.is_some() || r.for_each.is_some())
                .map(|(r, mode)| {
                    let base = format!("{mode}{}.{}", r.resource_type, r.name);
                    (base, r.count.is_some())
                })
                .collect(),
            outputs: ws
                .outputs
                .iter()
                .map(|o| (o.name.clone(), o.clone()))
                .collect(),
            calls,
            required_providers: (ws.terraform_settings.iter())
                .flat_map(|tf| &tf.required_providers)
                .map(|(name, req)| (name.clone(), req.source.clone()))
                .collect(),
            enabled: (ws.resources.iter().map(|r| (r, "")))
                .chain(ws.data_sources.iter().map(|d| (d, "data.")))
                .filter_map(|(r, mode)| {
                    let e = r.lifecycle.enabled.clone()?;
                    Some((format!("{mode}{}.{}", r.resource_type, r.name), e))
                })
                .collect(),
            ephemerals: (ws.ephemerals.iter())
                .map(|e| {
                    let base = format!("ephemeral.{}.{}", e.resource_type, e.name);
                    let exprs = [
                        e.count.clone(),
                        e.for_each.clone(),
                        e.lifecycle.enabled.clone(),
                    ];
                    (base, exprs)
                })
                .collect(),
            scoped: (ws.checks.iter())
                .filter_map(|c| {
                    let d = c.data.as_ref()?;
                    let base = format!("data.{}.{}", d.resource_type, d.name);
                    Some((base, c.name.clone()))
                })
                .collect(),
            local_source: false,
        }
    }
}

/// One [`ConfigScope`] per module path of a configuration tree.
pub struct ConfigScopes {
    pub root: Arc<ConfigScope>,
    by_path: HashMap<String, Arc<ConfigScope>>,
}

impl ConfigScopes {
    pub fn new(root: &WorkspaceConfig) -> Self {
        let dir = match root.root_dir.as_str() {
            "" => ".".to_string(),
            d => d.to_string(),
        };
        let root = Arc::new(ConfigScope::new(root, String::new(), String::new(), dir));
        let mut by_path = HashMap::new();
        let mut stack = vec![root.clone()];
        while let Some(c) = stack.pop() {
            stack.extend(c.calls.values().filter_map(|m| m.child.clone()));
            by_path.insert(c.path.clone(), c);
        }
        Self { root, by_path }
    }

    /// The scope of the module path `path` (`module.a.module.b`, no instance keys).
    pub fn get(&self, path: &str) -> Option<&Arc<ConfigScope>> {
        self.by_path.get(path)
    }
}

/// The scope of one module instance: its configuration, its address, and how it was called.
#[derive(Debug, Default)]
pub struct EvalScope {
    pub config: Arc<ConfigScope>,
    /// The module instance's address: `""` at the root, `module.a[0].module.b`.
    pub module: String,
    /// The calling module's scope and this instance's key (`None` at the root): the call's
    /// arguments are evaluated there, with `count.index` / `each` of this instance.
    caller: Option<(Arc<EvalScope>, Option<ResourceIndex>)>,
    /// True when built from a workspace: only declared names resolve, even if a
    /// stale state row exists for an undeclared one.
    pub strict: bool,
    /// Expected instance keys of `count` / `for_each` resources (from the DAG), so
    /// splats, `length()` and indexing see exactly the configured instances.
    /// Value: (is `count`, keys).
    pub instances: HashMap<String, (bool, Vec<Json>)>,
    /// `path.root` (see `WorkspaceConfig::root_dir`).
    pub root_dir: String,
    /// `terraform.workspace`, the root's in every module.
    pub workspace_name: String,
    /// See [`EvalScope::with_secrets`]; a module instance's scope has its caller's.
    pub secrets: Arc<Vec<String>>,
    /// The type each resource's and data source's state has (its schema's implied type) and
    /// the saved marks its schema gives every state, by base address with the module path
    /// without instance keys (`aws_vpc.main`, `module.net.aws_vpc.main`); see [`StateType`].
    /// Shared with the module instances' scopes made from this one.
    pub types: Arc<HashMap<String, StateType>>,
    /// The graph builder's instance keys of the `count` / `for_each` resources and data
    /// sources it has expanded, by absolute base address, shared by every module instance's
    /// scope it makes (and the scopes made from them), as [`EvalScope::instances`] is not.
    pub expanded: Option<Arc<Expanded>>,
    /// The functions' phase and plan timestamp for every context made with this scope (and
    /// the module instances' scopes made from it); `None`: the context's own.
    pub fn_env: Option<Arc<super::functions::FnEnv>>,
    /// A destroy: a sensitive module `for_each` is taken, as the graph builder takes one.
    pub destroying: bool,
    /// The `for_each` values [`EvalContext::with_instance`] evaluated again, by the resource's
    /// base address: every instance of a resource waits for the same dependencies, so one
    /// evaluation serves all of them while this scope lives (one plan or apply).
    for_each_values: std::sync::Mutex<HashMap<String, Arc<ForEachValues>>>,
}

/// A `for_each` value's keys and `each.value`s (see [`EvalScope::for_each_values`]).
type ForEachValues = Vec<(String, Value)>;

/// See [`EvalScope::expanded`]: absolute base address to (is `count`, keys).
pub type Expanded = std::sync::Mutex<HashMap<String, (bool, Vec<Json>)>>;

/// What the provider schema says about every state of a resource or data source.
#[derive(Debug, Clone)]
pub struct StateType {
    /// The schema's implied type.
    pub ty: Type,
    /// The schema's sensitive attributes, as saved marks (`attr`, `block["key"]`).
    pub sensitive: Vec<String>,
}

impl EvalScope {
    /// The root module's scope (its calls' children included, when the tree is loaded).
    pub fn from_workspace(workspace: &WorkspaceConfig) -> Self {
        Self {
            config: ConfigScopes::new(workspace).root,
            strict: true,
            root_dir: workspace.root_dir.clone(),
            workspace_name: match workspace.workspace_name.as_str() {
                "" => "default".to_string(),
                name => name.to_string(),
            },
            ..Self::default()
        }
    }

    /// The scope of an instance of the module `config`, called by `caller` with the instance
    /// key `key` (`None` for a call without `count` or `for_each`).
    pub fn instance(
        config: Arc<ConfigScope>,
        caller: Arc<EvalScope>,
        key: Option<ResourceIndex>,
    ) -> Self {
        let mut module = match caller.module.as_str() {
            "" => format!("module.{}", config.name),
            m => format!("{m}.module.{}", config.name),
        };
        match &key {
            Some(ResourceIndex::Count(i)) => module.push_str(&format!("[{i}]")),
            Some(ResourceIndex::ForEach(k, _)) => module.push_str(&format!("[\"{k}\"]")),
            None => {}
        }
        Self {
            config,
            module,
            strict: true,
            root_dir: caller.root_dir.clone(),
            workspace_name: caller.workspace_name.clone(),
            expanded: caller.expanded.clone(),
            secrets: caller.secrets.clone(),
            types: caller.types.clone(),
            fn_env: caller.fn_env.clone(),
            destroying: caller.destroying,
            caller: Some((caller, key)),
            ..Self::default()
        }
    }

    /// The instance key this module instance was called with (`None` at the root and for a
    /// call without `count` or `for_each`).
    pub fn key(&self) -> Option<&ResourceIndex> {
        self.caller.as_ref().and_then(|(_, k)| k.as_ref())
    }

    /// The scope of the module instance that calls this one (`None` at the root).
    pub fn caller(&self) -> Option<&Arc<EvalScope>> {
        self.caller.as_ref().map(|(c, _)| c)
    }

    /// This module instance's scope as `caller` (the caller's scope made again) calls it,
    /// with the same key.
    pub fn called_by(&self, caller: Arc<EvalScope>) -> EvalScope {
        let mut s = EvalScope::instance(self.config.clone(), caller, self.key().cloned());
        s.instances = self.instances.clone();
        s
    }

    /// This scope with the `each.value` of every module instance on its path that was not
    /// wholly known when the graph was built evaluated again in `ctx` (its states), as
    /// OpenTofu expands a module call once what its `for_each` reads is complete (every node
    /// of the instance waits for it). The same scope when nothing was unknown.
    pub fn refreshed(self: &Arc<Self>, ctx: &EvalContext) -> Arc<Self> {
        let Some((caller, key)) = &self.caller else {
            return self.clone();
        };
        let fresh = caller.refreshed(ctx);
        let stale = match key {
            Some(ResourceIndex::ForEach(k, v)) if !v.is_wholly_known() => Some(k),
            _ => None,
        };
        if stale.is_none() && Arc::ptr_eq(&fresh, caller) {
            return self.clone();
        }
        let mut s = self.called_by(fresh.clone());
        if let Some(k) = stale {
            let call = fresh.config.calls.get(&self.config.name);
            let at_caller = ctx.module_level().with_scope(fresh.clone());
            let value = call
                .and_then(|c| c.for_each.as_ref())
                .and_then(|e| eval_expr(e, &at_caller).ok())
                .and_then(|all| crate::dag::resource_graph::for_each_value("", all).ok())
                .and_then(|all| all.into_iter().find(|(key, _)| key == k));
            if let Some((k, v)) = value {
                s = EvalScope::instance(
                    self.config.clone(),
                    fresh,
                    Some(ResourceIndex::ForEach(k, Arc::new(v))),
                );
                s.instances = self.instances.clone();
            }
        }
        Arc::new(s)
    }

    /// `address` (relative to this module) as the state map keys it: with the module's path.
    fn absolute(&self, address: &str) -> String {
        match self.module.as_str() {
            "" => address.to_string(),
            m => format!("{m}.{address}"),
        }
    }

    /// The module as errors name it.
    fn describe(&self) -> String {
        match self.module.as_str() {
            "" => "the root module".to_string(),
            m => m.to_string(),
        }
    }

    /// Values errors must not show besides sensitive variables': those of stored sensitive
    /// attributes (see `masked_strings`).
    pub fn with_secrets(mut self, secrets: Vec<String>) -> Self {
        note_run_secrets(&secrets);
        self.secrets = Arc::new(secrets);
        self
    }

    /// See [`EvalScope::types`].
    pub fn with_types(mut self, types: HashMap<String, StateType>) -> Self {
        self.types = Arc::new(types);
        self
    }

    /// See [`EvalScope::fn_env`].
    pub fn with_fn_env(mut self, env: super::functions::FnEnv) -> Self {
        self.fn_env = Some(Arc::new(env));
        self
    }

    /// The state of the instance `address` (absolute) as a typed value, as references read it
    /// (design 0003, 6.3 and 7.1): `state` (oxid's JSON) read with its schema's type, marked
    /// where the schema marks every state and at `marks` (saved marks: those stored with a row,
    /// or those the configuration gives a planned or new state). Without a schema the JSON's
    /// own type is used, as before.
    pub fn state_value(&self, address: &str, state: &Json, marks: &[String]) -> Value {
        let ty = self.types.get(type_key(address).as_ref());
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
    pub fn unplanned(&self, base: &str) -> Value {
        let key = match self.config.path.as_str() {
            "" => std::borrow::Cow::Borrowed(base),
            p => std::borrow::Cow::Owned(format!("{p}.{base}")),
        };
        let Some(StateType {
            ty: Type::Object(o),
            sensitive,
        }) = self.types.get(key.as_ref())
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
            if let Some(&is_count) = self.config.multi_instance.get(base) {
                self.instances.insert(base.clone(), (is_count, Vec::new()));
            }
        }
        self
    }

    /// Record the expanded instances of every `count` / `for_each` resource and data source
    /// of this module instance.
    pub fn with_graph(mut self, graph: &crate::dag::resource_graph::ResourceGraph) -> Self {
        // From the config, not the graph: `count = 0` has no nodes but is still known
        let multi: Vec<(String, bool)> = self
            .config
            .multi_instance
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        for (base, is_count) in multi {
            self.instances.insert(base, (is_count, Vec::new()));
        }
        let prefix = match self.module.as_str() {
            "" => String::new(),
            m => format!("{m}."),
        };
        for node in graph.node_weights() {
            let (Some(index), Some(base)) = (
                node.index(),
                node.base_address().strip_prefix(prefix.as_str()),
            ) else {
                continue;
            };
            if node.module() != self.module {
                continue;
            }
            let key = match index {
                ResourceIndex::Count(i) => Json::from(*i),
                ResourceIndex::ForEach(k, _) => Json::String(k.clone()),
            };
            if let Some((_, keys)) = self.instances.get_mut(base) {
                keys.push(key);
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

/// The key of [`EvalScope::types`] for the absolute instance address `address`: its base
/// address with the module path's instance keys left out (`module.a.aws_x.y` of
/// `module.a[0].aws_x.y["k"]`).
pub fn type_key(address: &str) -> std::borrow::Cow<'_, str> {
    if !address.starts_with("module.") {
        return std::borrow::Cow::Borrowed(base_address(address));
    }
    match crate::config::address::Address::parse(address) {
        Ok(a) => {
            let mut key = config_path(&a.module_instance());
            key.push('.');
            if a.mode == crate::config::address::Mode::Data {
                key.push_str("data.");
            }
            key.push_str(&format!("{}.{}", a.type_, a.name));
            std::borrow::Cow::Owned(key)
        }
        Err(_) => std::borrow::Cow::Borrowed(base_address(address)),
    }
}

/// A module instance's path without its instance keys (`module.a.module.b`).
pub fn config_path(module: &crate::config::address::ModuleInstance) -> String {
    let names: Vec<String> = module
        .0
        .iter()
        .map(|(n, _)| format!("module.{n}"))
        .collect();
    names.join(".")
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

pub fn instance_address(base: &str, key: &Json) -> Result<String> {
    Ok(match key {
        Json::Number(n) if n.as_u64().is_some() => format!("{}[{}]", base, n),
        Json::String(s) => format!("{}[\"{}\"]", base, s),
        other => bail!("invalid instance key {} for `{}`", other, base),
    })
}

/// Evaluation context for resolving expressions.
#[derive(Clone)]
pub struct EvalContext {
    /// The root module's input variable values, converted to their types and marked when
    /// sensitive (a child module's come from its call's arguments).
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
    /// Locals, module variables and module outputs being evaluated, by address (cycle
    /// detection).
    local_stack: Vec<String>,
    /// Locals, and the child module variables and outputs this scope reads, evaluated in this
    /// context (shared by its clones): none depends on `count`, `each` or `for` variables of
    /// the context, and a context lives for one node, whose dependencies are complete, so
    /// each is evaluated once.
    locals: Arc<std::sync::Mutex<HashMap<String, Value>>>,
    /// The contexts of the module instances this scope calls, by address (shared by clones).
    children: Arc<std::sync::Mutex<HashMap<String, EvalContext>>>,
    /// What functions need from the run (phase, plan timestamp).
    pub fn_env: Arc<super::functions::FnEnv>,
    /// For a module instance's context made by its caller's: that context's caches, so that a
    /// call's arguments are evaluated where the caller's locals and module outputs already are
    /// (weak: the caller's cache holds this context).
    caller_caches: Option<Arc<CallerCaches>>,
}

/// See [`EvalContext::caller_caches`].
type Cache<T> = std::sync::Mutex<HashMap<String, T>>;

struct CallerCaches {
    locals: std::sync::Weak<Cache<Value>>,
    children: std::sync::Weak<Cache<EvalContext>>,
    /// The caller's own caller's.
    up: Option<Arc<CallerCaches>>,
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
            children: Arc::default(),
            fn_env: Arc::default(),
            caller_caches: None,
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
        let mut out = (*self.scope.secrets).clone();
        // `var_values` are the root module's; a child's variables carry their marks.
        let root_vars = self.scope.config.variables.values();
        let secret = |v: &&VariableConfig| v.sensitive || v.ephemeral;
        for var in root_vars.filter(|v| secret(v) && self.scope.module.is_empty()) {
            if let Some(v) = self.var_values.get(&var.name) {
                value_string_leaves(v, &mut out);
            }
        }
        for entry in self.resource_states.iter() {
            out.extend(marked_strings_of(entry.value()));
        }
        out
    }

    pub fn with_scope(mut self, scope: Arc<EvalScope>) -> Self {
        if let Some(env) = &scope.fn_env {
            self.fn_env = env.clone();
        }
        self.scope = scope;
        self.locals = Arc::default();
        self.children = Arc::default();
        self.caller_caches = None;
        self
    }

    /// Functions see `env` (the engine's phase and plan timestamp).
    pub fn with_fn_env(mut self, env: super::functions::FnEnv) -> Self {
        self.fn_env = Arc::new(env);
        // Values cached under another phase may differ (`timestamp()`).
        self.locals = Arc::default();
        self.children = Arc::default();
        self
    }

    /// This context at the level of its module: no `count`, `each` or `for` variables.
    fn module_level(&self) -> Self {
        let mut c = self.clone();
        c.count_index = None;
        c.each_key = None;
        c.each_value = None;
        c.bindings.clear();
        c
    }

    /// Whether functions run at apply (a condition not known then is an error).
    fn at_apply(&self) -> bool {
        self.fn_env.phase == Some(super::functions::Phase::Apply)
    }

    /// The context of the instance `key` of the module call `name` this context's module
    /// makes (sharing this context's caches, as a reference to its outputs does), or `None`
    /// when no such call's configuration is loaded. The graph builder expands calls with it.
    pub fn module_instance(&self, name: &str, key: Option<&ResourceIndex>) -> Option<Self> {
        let child = self.scope.config.calls.get(name)?.child.as_ref()?;
        Some(child_context(child, key, &self.module_level()))
    }

    /// [`Self::with_index`] for the instance `index` of `resource`, whose `each.value` the
    /// graph had before its dependencies were planned or applied: when not wholly known then,
    /// it is the element of the `for_each` evaluated now (as OpenTofu expands a resource once
    /// its dependencies are complete).
    ///
    /// An evaluation that fails leaves the graph's value, which is still unknown: apply then
    /// refuses the configuration as unknown during apply.
    /// The whole `for_each` is evaluated once per resource and scope (see
    /// [`EvalScope::for_each_values`]).
    pub fn with_instance(self, resource: &ResourceConfig, index: Option<&ResourceIndex>) -> Self {
        self.with_node_instance(resource, "", index)
    }

    /// [`Self::with_instance`] for a resource of the address mode `mode` (`""`, `"data."` or
    /// `"ephemeral."`).
    pub fn with_node_instance(
        self,
        resource: &ResourceConfig,
        mode: &str,
        index: Option<&ResourceIndex>,
    ) -> Self {
        let fresh = match (index, &resource.for_each) {
            (Some(ResourceIndex::ForEach(k, v)), Some(e)) if !v.is_wholly_known() => {
                let base = format!("{mode}{}.{}", resource.resource_type, resource.name);
                let cached = lock_map(&self.scope.for_each_values).get(&base).cloned();
                let all = cached.or_else(|| {
                    let all = eval_expr(e, &self.module_level())
                        .ok()
                        // Its marks go to each value, as when the graph expanded it.
                        .and_then(|all| crate::dag::resource_graph::for_each_value("", all).ok())
                        .map(Arc::new)?;
                    lock_map(&self.scope.for_each_values).insert(base, all.clone());
                    Some(all)
                });
                all.and_then(|all| all.iter().find(|(key, _)| key == k).cloned())
                    .map(|(key, v)| ResourceIndex::ForEach(key, Arc::new(v)))
            }
            _ => None,
        };
        let index = fresh.as_ref().or(index);
        self.with_index(index)
    }

    /// `self` bound to `object`, as in a postcondition.
    pub fn with_self(mut self, object: Value) -> Self {
        self.bindings.insert("self".to_string(), object);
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

fn lock_map<T>(m: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|p| p.into_inner())
}

/// Adds the marked string leaves of `v` (see [`marked_strings_of`]) to [`RUN_SECRETS`]: a
/// configuration sent to a provider, or a state received from one, whose marked values (a
/// derived secret such as `upper(var.pw)` included) provider text must not show.
pub fn note_marked(v: &Value) {
    if v.has_marks() {
        note_run_secrets(&marked_strings_of(v));
        let mut ephemeral = Vec::new();
        ephemeral_strings(v, false, &mut ephemeral);
        note_run_ephemerals(&ephemeral);
    }
}

/// The string leaves of the ephemeral parts of `v` (`inside`: `v` is inside one).
pub fn ephemeral_strings(v: &Value, inside: bool, out: &mut Vec<String>) {
    let inside = inside || v.marks().contains(Marks::EPHEMERAL);
    match v.unmarked() {
        v if inside => value_string_leaves(v, out),
        Value::List(_, items) | Value::Set(_, items) | Value::Tuple(items) => {
            items.iter().for_each(|i| ephemeral_strings(i, false, out))
        }
        Value::Map(_, m) | Value::Object(m) => {
            m.values().for_each(|i| ephemeral_strings(i, false, out))
        }
        _ => {}
    }
}

/// The ephemeral values this run met (design 0007, 4.1): what no state, plan file or log may
/// hold (`assert_no_ephemeral_bytes` scans for them). Every one is a secret of the run too.
static RUN_EPHEMERALS: std::sync::RwLock<Vec<String>> = std::sync::RwLock::new(Vec::new());

/// Add `values` to [`RUN_EPHEMERALS`] and to the run's secrets (so that output masks them).
pub fn note_run_ephemerals(values: &[String]) {
    if values.is_empty() {
        return;
    }
    note_run_secrets(values);
    if let Ok(mut all) = RUN_EPHEMERALS.write() {
        for s in values {
            if !all.contains(s) {
                all.push(s.clone());
            }
        }
    }
}

/// The ephemeral values noted so far (see [`RUN_EPHEMERALS`]).
pub fn run_ephemerals() -> Vec<String> {
    RUN_EPHEMERALS.read().map(|v| v.clone()).unwrap_or_default()
}

/// The string leaves of the marked parts of a state, but its `id` (see `masked_strings`).
pub fn marked_strings_of(state: &Value) -> Vec<String> {
    let mut out = Vec::new();
    let whole = !state.marks().is_empty();
    match state.unmarked() {
        Value::Object(attrs) => attrs
            .iter()
            .filter(|(k, _)| *k != "id")
            .for_each(|(_, v)| marked_strings(v, whole, &mut out)),
        v => marked_strings(v, whole, &mut out),
    }
    out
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

/// The secrets noted so far (see [`RUN_SECRETS`]): what state encryption seals wherever a
/// value holds one.
pub fn run_secrets() -> Vec<String> {
    RUN_SECRETS.read().map(|v| v.clone()).unwrap_or_default()
}

/// The run's secrets read from a remote state's sensitive outputs: unmarked, so what copies
/// them into the state is not marked either. A run on a workspace not encrypted records their
/// [`secret_digest`]s, which agent mode looks for in what it would print.
static REMOTE_STATE_SECRETS: std::sync::RwLock<Vec<String>> = std::sync::RwLock::new(Vec::new());

/// Add `secrets` (a remote state's sensitive outputs) to the run's secrets and to
/// [`REMOTE_STATE_SECRETS`].
pub fn note_remote_state_secrets(secrets: &[String]) {
    note_run_secrets(secrets);
    if let Ok(mut all) = REMOTE_STATE_SECRETS.write() {
        for s in secrets {
            if !all.contains(s) {
                all.push(s.clone());
            }
        }
    }
}

/// The secrets noted by [`note_remote_state_secrets`].
pub fn remote_state_secrets() -> Vec<String> {
    REMOTE_STATE_SECRETS
        .read()
        .map(|v| v.clone())
        .unwrap_or_default()
}

/// What a run records of the secret `s` (SHA-256, hex): a value found again by its digest.
pub fn secret_digest(s: &str) -> String {
    use sha2::Digest;
    hex::encode(sha2::Sha256::digest(format!("oxid-secret\0{s}").as_bytes()))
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

thread_local! {
    /// How many values holding a mark this thread's evaluation has read (see [`eval_expr`]).
    static MARKED_SEEN: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Notes that evaluation read `v` (see [`eval_expr`]), when it holds a marked part an error
/// could show: a marked null or unknown (a schema-sensitive attribute not set or not known
/// yet) holds nothing to show.
fn seen(v: &Value) {
    fn shows(v: &Value) -> bool {
        match v {
            Value::Marked(inner, _) => {
                !matches!(**inner, Value::Null(_) | Value::Unknown(..)) || shows(inner)
            }
            Value::List(_, items) | Value::Tuple(items) => items.iter().any(shows),
            Value::Map(_, m) | Value::Object(m) => m.values().any(shows),
            _ => false,
        }
    }
    if shows(v) {
        MARKED_SEEN.with(|c| c.set(c.get() + 1));
    }
}

/// Evaluate an expression (errors not masked: see [`eval`]). An error of an expression that
/// read a value holding a mark (an operand, a collection or key, an argument, a reference's
/// value or a step into it, anywhere below it) shows [`SENSITIVE_ERROR`] instead of its text
/// (design 0003, 5.4).
fn eval_expr(expr: &Expression, ctx: &EvalContext) -> Result<Value> {
    let before = MARKED_SEEN.with(std::cell::Cell::get);
    let r = eval_node(expr, ctx);
    if let Ok(v) = &r {
        seen(v);
    }
    r.map_err(|e| {
        let free = e.downcast_ref::<EphemeralNotAllowed>().is_some();
        if free || format!("{e:#}").contains(SENSITIVE_ERROR) {
            return e;
        }
        // A failing argument of `sensitive(...)` is hidden too: its value was to be marked.
        let to_mark = matches!(expr, Expression::FunctionCall { name, .. }
            if name.strip_prefix("core::").unwrap_or(name) == "sensitive");
        if MARKED_SEEN.with(std::cell::Cell::get) == before && !to_mark {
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

/// The references and locals an error passed through on its way out, innermost first: one
/// context for a whole chain of them, shortened when long (a chain of thousands of locals
/// would otherwise print two lines for each).
#[derive(Debug)]
struct Frames(Vec<String>);

impl std::fmt::Display for Frames {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        const SHOWN: usize = 4;
        let outward: Vec<&String> = self.0.iter().rev().collect();
        let n = outward.len();
        for (i, frame) in outward.iter().enumerate() {
            if n > 2 * SHOWN && i == SHOWN {
                write!(f, "\n... {} more references and locals ...", n - 2 * SHOWN)?;
            }
            if n <= 2 * SHOWN || i < SHOWN || i >= n - SHOWN {
                write!(f, "{}{frame}", if i == 0 { "" } else { "\n" })?;
            }
        }
        Ok(())
    }
}

/// `e` with `frame` (`in reference ...`, `in local...`) added to its [`Frames`].
fn with_frame(mut e: anyhow::Error, frame: impl FnOnce() -> String) -> anyhow::Error {
    if let Some(frames) = e.downcast_mut::<Frames>() {
        frames.0.push(frame());
        return e;
    }
    e.context(Frames(vec![frame()]))
}

fn eval_node(expr: &Expression, ctx: &EvalContext) -> Result<Value> {
    match expr {
        Expression::Literal(val) => literal(val, ctx),
        Expression::Reference(parts) => resolve_reference(parts, ctx)
            .map_err(|e| with_frame(e, || format!("in reference `{}`", join_ref(parts)))),
        Expression::Template(parts) => eval_template(parts, ctx),
        Expression::FunctionCall {
            name,
            args,
            expand_last,
        } => call_function(name, args, *expand_last, ctx)
            .with_context(|| format!("in call to {}()", name)),
        Expression::DynamicBlocks {
            for_each,
            iterator,
            content,
        } => dynamic_blocks(for_each, iterator, content, ctx),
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
/// unknown string; the result carries the parts' marks. `%{ if }` is a conditional of two
/// templates and `%{ for }` a `for` expression whose strings are joined, as hclsyntax parses
/// them (strip markers were applied when the template was parsed).
fn eval_template(parts: &[TemplatePart], ctx: &EvalContext) -> Result<Value> {
    #[derive(Default)]
    struct Acc {
        out: String,
        unknown: bool,
        marks: Marks,
    }
    impl Acc {
        fn push(&mut self, v: Value, what: &str) -> Result<()> {
            let (v, m) = v.unmark();
            self.marks = self.marks.union(m);
            if v.is_null() {
                bail!("Invalid template interpolation value: {what} null. Cannot include a null value in a string template.");
            }
            match convert(&v, &Type::String) {
                Ok(_) if !v.is_known() => self.unknown = true,
                Ok(Value::String(s)) => self.out.push_str(&s),
                Ok(_) => unreachable!("a known string"),
                Err(e) => bail!(
                    "Invalid template interpolation value: Cannot include the given value in a \
                     string template: {e}."
                ),
            }
            Ok(())
        }
    }
    let mut acc = Acc::default();
    for part in parts {
        match part {
            TemplatePart::Literal(s) => acc.out.push_str(s),
            TemplatePart::Interpolation(expr) => {
                acc.push(eval_expr(expr, ctx)?, "The expression result is")?
            }
            TemplatePart::If {
                condition,
                then_parts,
                else_parts,
            } => {
                let then = Expression::Template(then_parts.clone());
                let other = Expression::Template(else_parts.clone());
                acc.push(
                    conditional(condition, &then, &other, ctx)?,
                    "The expression result is",
                )?
            }
            TemplatePart::For {
                key_var,
                value_var,
                collection,
                body,
            } => {
                let each = Expression::Template(body.clone());
                let joined = for_expr(
                    ForParts {
                        collection,
                        key_var: key_var.as_deref(),
                        val_var: value_var,
                        key_expr: None,
                        value_expr: &each,
                        condition: None,
                        grouping: false,
                    },
                    ctx,
                )?;
                // hclsyntax's `TemplateJoinExpr`
                let (joined, m) = joined.unmark();
                acc.marks = acc.marks.union(m);
                match joined {
                    Value::Tuple(items) => {
                        for item in items.iter() {
                            acc.push(item.clone(), "An iteration result is")?;
                        }
                    }
                    _ => acc.unknown = true,
                }
            }
        }
    }
    Ok(match acc.unknown {
        // hclsyntax refines it: a template is never null.
        true => Value::Unknown(Type::String, crate::cty::Refinement::NotNull),
        false => Value::string(&acc.out),
    }
    .mark(acc.marks))
}

/// hcl's `dynblock`: one block (the `content` body) per element of `for_each`, each evaluated
/// with `iterator` bound to `{key, value}`; a tuple of the blocks' objects, whose attributes
/// carry the marks of `for_each` itself. An unknown `for_each` gives an unknown (hcldec makes
/// the whole block collection unknown).
fn dynamic_blocks(
    for_each: &Expression,
    iterator: &str,
    content: &Expression,
    ctx: &EvalContext,
) -> Result<Value> {
    let (each, marks) = eval_expr(for_each, ctx)?.unmark();
    let ty = each.ty();
    if !is_iterable(&ty) && ty != Type::Dynamic {
        bail!(
            "Invalid dynamic for_each value: Cannot use a {} value in for_each. An iterable \
             collection is required.",
            ty.friendly_name()
        );
    }
    if each.is_null() {
        bail!("Invalid dynamic for_each value: Cannot use a null value in for_each.");
    }
    let items: Vec<(Value, Value)> = match each {
        Value::List(_, items) | Value::Tuple(items) => items
            .iter()
            .enumerate()
            .map(|(i, v)| (Value::Number(Number::int(i as i64)), v.clone()))
            .collect(),
        Value::Set(_, items) => items.iter().map(|v| (v.clone(), v.clone())).collect(),
        Value::Map(_, m) | Value::Object(m) => m
            .iter()
            .map(|(k, v)| (Value::string(k), v.clone()))
            .collect(),
        _ => return Ok(Value::unknown(Type::Dynamic).mark(marks)),
    };
    let mut blocks = Vec::with_capacity(items.len());
    for (key, value) in items {
        let mut child = ctx.clone();
        let it = BTreeMap::from([("key".to_string(), key), ("value".to_string(), value)]);
        child
            .bindings
            .insert(iterator.to_string(), Value::object(it));
        let block = eval_expr(content, &child)?;
        // dynblock's `exprWrap`: each attribute takes the marks of `for_each`
        blocks.push(match block.unmark() {
            (Value::Object(attrs), m) if !marks.is_empty() => Value::object(
                attrs
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone().mark(marks)))
                    .collect(),
            )
            .mark(m),
            (v, m) => v.mark(m),
        });
    }
    Ok(Value::tuple(blocks))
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
        "var" if ctx.scope.caller.is_some() => {
            let v = module_variable(name()?, ctx)?;
            traverse(v, &parts[2..], ctx)
        }
        "var" => {
            let n = name()?;
            if let Some(v) = ctx.var_values.get(n) {
                let v = match ctx.scope.config.variables.get(n) {
                    Some(decl) if decl.ephemeral => v.clone().mark(Marks::EPHEMERAL),
                    _ => v.clone(),
                };
                traverse(v, &parts[2..], ctx)
            } else if ctx.scope.config.variables.contains_key(n) {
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
            let Some(expr) = ctx.scope.config.locals.get(n) else {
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
                // `/`-separated on Windows too, as OpenTofu's (filepath.ToSlash).
                "module" if !ctx.scope.config.dir.is_empty() => {
                    Value::string(&super::functions::to_slash(&ctx.scope.config.dir))
                }
                "module" | "root" => Value::string(&match ctx.scope.root_dir.as_str() {
                    "" => ".".to_string(),
                    dir => super::functions::to_slash(dir),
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
        // True during apply (and destroy), and ephemeral (OpenTofu 1.10).
        "terraform" if parts.get(1).is_some_and(|p| p == "applying") => {
            let applying = Value::Bool(ctx.at_apply()).mark(Marks::EPHEMERAL);
            traverse(applying, &parts[2..], ctx)
        }
        "terraform" => Err(invalid_reference(format!(
            "`{}`: `terraform` has the attributes `workspace` and `applying` only",
            join_ref(parts)
        ))),
        // Bound only in provisioners, connections and postconditions (`with_self`): elsewhere
        // an error OpenTofu reports before evaluating, not a `try` fallback.
        "self" => Err(invalid_reference(
            "Invalid \"self\" reference: The \"self\" object is not available in this context. \
             This object can be used only in resource provisioner, connection, and \
             postcondition blocks."
                .to_string(),
        )),
        "ephemeral" => resolve_ephemeral(parts, ctx),
        "module" => {
            let n = name()?;
            let Some(call) = ctx.scope.config.calls.get(n) else {
                return Err(invalid_reference(format!(
                    "Reference to undeclared module: No module call named \"{n}\" is declared \
                     in {}.",
                    ctx.scope.describe()
                )));
            };
            resolve_module(n, call, &parts[2..], ctx)
        }
        "data" => {
            if parts.len() < 3 || parts[1].starts_with('[') || parts[2].starts_with('[') {
                return Err(invalid_reference(format!(
                    "invalid data source reference `{}`",
                    join_ref(parts)
                )));
            }
            let base = format!("data.{}.{}", parts[1], parts[2]);
            let declared = ctx.scope.config.data_sources.contains(&base);
            resolve_resource(&base, &parts[3..], declared, ctx)
        }
        _ => {
            let n = name()
                .map_err(|_| invalid_reference(format!("unknown name `{}`", join_ref(parts))))?;
            let base = format!("{}.{}", head, n);
            let declared = ctx.scope.config.resources.contains(&base);
            resolve_resource(&base, &parts[2..], declared, ctx)
        }
    }
}

/// `ephemeral.<type>.<name>` and the steps after it: the results of its open instances (an
/// empty tuple for `count = 0`, an empty object for an empty `for_each`, a null when disabled),
/// unknown where not open (a configuration unknown at plan, `validate`, a destroy).
/// Ephemeral, as every value derived from an ephemeral resource is in OpenTofu.
fn resolve_ephemeral(parts: &[String], ctx: &EvalContext) -> Result<Value> {
    if parts.len() < 3 || parts[1].starts_with('[') || parts[2].starts_with('[') {
        return Err(invalid_reference(format!(
            "invalid ephemeral resource reference `{}`",
            join_ref(parts)
        )));
    }
    let base = format!("ephemeral.{}.{}", parts[1], parts[2]);
    let Some([count, for_each, enabled]) = ctx.scope.config.ephemerals.get(&base) else {
        return Err(invalid_reference(format!(
            "reference to undeclared ephemeral resource `{base}`"
        )));
    };
    let mctx = enter(ctx.module_level(), ctx.scope.absolute(&base))?;
    let known = |e: &Expression| -> Result<Option<Value>> {
        let v = eval_expr(e, &mctx)?.unmark_deep().0;
        Ok(v.is_wholly_known().then_some(v))
    };
    let none = match (count, for_each, enabled) {
        (Some(c), _, _) => known(c)?.and_then(|v| {
            let n = crate::dag::resource_graph::count_value(&base, &v).ok()?;
            (n == 0).then(|| Value::tuple(Vec::new()))
        }),
        (_, Some(f), _) => known(f)?.and_then(|v| match v {
            Value::Map(_, m) | Value::Object(m) if m.is_empty() => {
                Some(Value::object(BTreeMap::new()))
            }
            Value::Set(_, items) if items.is_empty() => Some(Value::object(BTreeMap::new())),
            _ => None,
        }),
        (_, _, Some(e)) => known(e)?
            .filter(|v| matches!(v, Value::Bool(false)))
            .map(|_| Value::null(Type::Dynamic)),
        _ => None,
    };
    let v = match none {
        Some(v) => traverse(v, &parts[3..], ctx)?,
        // The open result (`ephemeral::EphemeralHandles`), unknown until it is open.
        None => resolve_resource(&base, &parts[3..], true, ctx)?,
    };
    Ok(v.mark(Marks::EPHEMERAL))
}

fn eval_local(name: &str, expr: &Expression, ctx: &EvalContext) -> Result<Value> {
    if let Some(v) = cached(ctx, name) {
        return Ok(v);
    }
    let child = enter(
        ctx.module_level(),
        ctx.scope.absolute(&format!("local.{name}")),
    )?;
    // Each local of a chain is a level of recursion: deep chains continue on a fresh stack.
    let v = match child.local_stack.len() % LOCALS_PER_STACK == 16 {
        true => on_fresh_stack(|| eval_expr(expr, &child)),
        false => eval_expr(expr, &child),
    };
    let v = v.map_err(|e| with_frame(e, || format!("in local.{name}")))?;
    cache(ctx, name, &v);
    Ok(v)
}

/// The most locals, module variables and outputs evaluated inside one another (OpenTofu has
/// no limit; this bounds the threads and memory a chain takes).
const MAX_LOCAL_CHAIN: usize = 4096;

/// The levels of a chain of locals evaluated on one thread's stack (see [`on_fresh_stack`]):
/// one level takes some 10 KiB in a debug build.
const LOCALS_PER_STACK: usize = 256;

/// `f` on a new thread with a 32 MiB stack, carrying this thread's evaluation state
/// ([`MARKED_SEEN`], [`TEMPLATE_DEPTH`]) there and back.
fn on_fresh_stack(f: impl FnOnce() -> Result<Value> + Send) -> Result<Value> {
    use std::cell::Cell;
    let (seen, depth) = (MARKED_SEEN.with(Cell::get), TEMPLATE_DEPTH.with(Cell::get));
    let joined = std::thread::scope(|s| {
        let thread = std::thread::Builder::new()
            .stack_size(32 << 20)
            .spawn_scoped(s, move || {
                MARKED_SEEN.with(|c| c.set(seen));
                TEMPLATE_DEPTH.with(|d| d.set(depth));
                (f(), MARKED_SEEN.with(Cell::get))
            });
        thread.map(|t| t.join())
    });
    match joined {
        Ok(Ok((v, seen))) => {
            MARKED_SEEN.with(|c| c.set(seen));
            v
        }
        Ok(Err(panic)) => std::panic::resume_unwind(panic),
        Err(e) => Err(anyhow::anyhow!(
            "cannot start a thread to evaluate a long chain of local values: {e}"
        )),
    }
}

/// The value `key` names in `ctx`'s cache (see [`EvalContext::locals`]).
fn cached(ctx: &EvalContext, key: &str) -> Option<Value> {
    let cache = ctx.locals.lock().unwrap_or_else(|p| p.into_inner());
    cache.get(key).cloned()
}

fn cache(ctx: &EvalContext, key: &str, v: &Value) {
    let mut cache = ctx.locals.lock().unwrap_or_else(|p| p.into_inner());
    cache.insert(key.to_string(), v.clone());
}

/// shortcut: evaluation recurses on the thread's stack (a debug build overflows a 2 MiB thread
/// near 80 chained modules, 160 entries), so a longer chain of module values is refused as
/// unsupported (OpenTofu has no limit); lift it with a heap-allocated evaluator if needed.
const MAX_MODULE_STACK: usize = 64;

/// `ctx` evaluating `address` (`local.x`, `module.c.var.x`, `module.c.output.o`; all are local
/// values in OpenTofu's sense: not graph nodes in oxid), or a cycle:
/// a configuration error OpenTofu reports before evaluating, so not a `try` fallback.
fn enter(mut ctx: EvalContext, address: String) -> Result<EvalContext> {
    if ctx.local_stack.contains(&address) {
        return Err(invalid_reference(format!(
            "cycle in local values: {} -> {address}",
            ctx.local_stack.join(" -> ")
        )));
    }
    if ctx.local_stack.len() >= MAX_LOCAL_CHAIN {
        return Err(unsupported(format!(
            "{address}: a chain of more than {MAX_LOCAL_CHAIN} local values, module variables \
             and outputs, each reading the next, is not supported"
        )));
    }
    let in_modules = ctx.local_stack.iter().filter(|a| a.starts_with("module."));
    if in_modules.count() >= MAX_MODULE_STACK {
        return Err(unsupported(format!(
            "{address}: module values read through more than {MAX_MODULE_STACK} module \
             variables, outputs and locals in a chain are not supported"
        )));
    }
    ctx.local_stack.push(address);
    Ok(ctx)
}

// ─── Modules ────────────────────────────────────────────────────────────────

/// An error of a child module's variable or output: the module fails, which `try` and `can`
/// do not catch (OpenTofu reports it at the variable or output, not at the reference).
fn uncatchable(e: anyhow::Error) -> anyhow::Error {
    match is_uncatchable(&e) {
        true => e,
        false => invalid_reference(format!("{e:#}")),
    }
}

/// The instances of a module call, from its `count` or `for_each` in the caller's scope.
enum CallInstances {
    One,
    /// `enabled = false`: no instance, and the call reads as a null.
    Disabled,
    /// `count`, `for_each` or `enabled` not known yet: the graph builder refuses it, or waits
    /// for the data sources it reads.
    Unknown,
    /// (is `count`, the instance keys)
    Keys(bool, Vec<ResourceIndex>),
}

fn call_instances(name: &str, call: &ModuleCall, ctx: &EvalContext) -> Result<CallInstances> {
    use crate::dag::resource_graph::{count_value, for_each_value, refuse_sensitive_for_each};
    let addr = ctx.scope.absolute(&format!("module.{name}"));
    let mctx = ctx.module_level();
    if let Some(e) = &call.count {
        let v = eval_expr(e, &mctx).with_context(|| format!("{addr}: in `count`"))?;
        let (v, _) = v.unmark_deep();
        if !v.is_wholly_known() {
            return Ok(CallInstances::Unknown);
        }
        let n = count_value(&addr, &v)?;
        return Ok(CallInstances::Keys(
            true,
            (0..n).map(ResourceIndex::Count).collect(),
        ));
    }
    if let Some(e) = &call.for_each {
        let v = eval_expr(e, &mctx).with_context(|| format!("{addr}: in `for_each`"))?;
        // A destroy takes it, as the graph builder does.
        if !ctx.scope.destroying {
            refuse_sensitive_for_each(&addr, &v)?;
        }
        // Known keys with unknown values expand, as in OpenTofu.
        if !crate::dag::resource_graph::for_each_keys_known(&v) {
            return Ok(CallInstances::Unknown);
        }
        let keys = for_each_value(&addr, v)?
            .into_iter()
            .map(|(k, v)| ResourceIndex::ForEach(k, Arc::new(v)));
        return Ok(CallInstances::Keys(false, keys.collect()));
    }
    if let Some(e) = &call.enabled {
        let at = enter(mctx, format!("{addr}.lifecycle.enabled"))?;
        let mut v = eval_expr(e, &at).with_context(|| format!("{addr}: in `enabled`"))?;
        // A destroy takes a sensitive one, as the graph builder does.
        if ctx.scope.destroying {
            v = v.unmark_deep().0;
        }
        return Ok(
            match crate::dag::resource_graph::enabled_value(&addr, &v)? {
                None => CallInstances::Unknown,
                Some(true) => CallInstances::One,
                Some(false) => CallInstances::Disabled,
            },
        );
    }
    Ok(CallInstances::One)
}

/// `module.<name>` and the steps after it: an object of the instance's outputs; a tuple of
/// them with `count`, an object of them by key with `for_each` (as OpenTofu's evaluator gives
/// them). Where the steps name one output of one instance, only that output is evaluated, so
/// that modules reading each other's other outputs do not form a cycle.
fn resolve_module(
    name: &str,
    call: &ModuleCall,
    rest: &[String],
    ctx: &EvalContext,
) -> Result<Value> {
    let Some(child) = &call.child else {
        return Err(unsupported(format!(
            "module.{name}: the module's configuration is not loaded"
        )));
    };
    let one = |key: Option<&ResourceIndex>, rest: &[String]| -> Result<Value> {
        match rest.first() {
            Some(o) if !o.starts_with('[') => {
                let v = module_output(child, key, o, ctx)?;
                traverse(v, &rest[1..], ctx)
            }
            _ => traverse(module_object(child, key, ctx)?, rest, ctx),
        }
    };
    let (is_count, keys) = match call_instances(name, call, ctx).map_err(uncatchable)? {
        CallInstances::One => return one(None, rest),
        CallInstances::Disabled => return traverse(Value::null(Type::Dynamic), rest, ctx),
        CallInstances::Unknown => return Ok(Value::unknown(Type::Dynamic)),
        CallInstances::Keys(is_count, keys) => (is_count, keys),
    };
    if let Some(first) = rest.first().filter(|p| p.starts_with('[') && *p != "[*]") {
        let idx = eval_index(first, ctx)?;
        if !idx.is_wholly_known() {
            return Ok(Value::unknown(Type::Dynamic).mark(idx.marks()));
        }
        let want = match is_count {
            true => convert(idx.unmarked(), &Type::Number).ok(),
            false => convert(idx.unmarked(), &Type::String).ok(),
        };
        let found = keys.iter().find(|k| match (k, &want) {
            (ResourceIndex::Count(i), Some(Value::Number(n))) => {
                n.is_int() && n.as_i64() == Some(*i as i64)
            }
            (ResourceIndex::ForEach(k, _), Some(Value::String(s))) => **s == **k,
            _ => false,
        });
        // As indexing the whole value does: a tuple takes the key's marks, an object not.
        if let Some(key) = found {
            let marks = match is_count {
                true => idx.marks(),
                false => Marks::NONE,
            };
            return Ok(one(Some(key), &rest[1..])?.mark(marks));
        }
        // Not an instance: indexing the whole value below gives the error.
    }
    let objects = keys
        .iter()
        .map(|k| module_object(child, Some(k), ctx))
        .collect::<Result<Vec<_>>>()?;
    let whole = match is_count {
        true => Value::tuple(objects),
        false => Value::object(
            keys.iter()
                .zip(objects)
                .map(|(k, v)| match k {
                    ResourceIndex::ForEach(k, _) => (k.clone(), v),
                    ResourceIndex::Count(i) => (i.to_string(), v),
                })
                .collect(),
        ),
    };
    traverse(whole, rest, ctx)
}

/// The context of the instance `key` of the module `child` that `ctx`'s module calls, shared
/// by the clones of `ctx` (so that its locals, variables and outputs are evaluated once), with
/// `ctx`'s evaluation stack.
fn child_context(
    child: &Arc<ConfigScope>,
    key: Option<&ResourceIndex>,
    ctx: &EvalContext,
) -> EvalContext {
    let scope = EvalScope::instance(child.clone(), ctx.scope.clone(), key.cloned());
    let mut children = ctx.children.lock().unwrap_or_else(|p| p.into_inner());
    let mut c = children
        .entry(scope.module.clone())
        .or_insert_with(|| {
            let mut c = ctx.module_level().with_scope(Arc::new(scope));
            c.caller_caches = Some(Arc::new(CallerCaches {
                locals: Arc::downgrade(&ctx.locals),
                children: Arc::downgrade(&ctx.children),
                up: ctx.caller_caches.clone(),
            }));
            c
        })
        .clone();
    c.local_stack = ctx.local_stack.clone();
    c
}

/// The object of every output of an instance of the module `child`.
fn module_object(
    child: &Arc<ConfigScope>,
    key: Option<&ResourceIndex>,
    ctx: &EvalContext,
) -> Result<Value> {
    let mut names: Vec<&String> = child.outputs.keys().collect();
    names.sort();
    let outputs = names
        .into_iter()
        .map(|n| Ok((n.clone(), module_output(child, key, n, ctx)?)))
        .collect::<Result<_>>()?;
    Ok(Value::object(outputs))
}

/// The output `name` of an instance of the module `child`, evaluated in the instance's scope:
/// marked when declared sensitive, its preconditions checked (one not known yet is checked at
/// apply, where it must be known).
fn module_output(
    child: &Arc<ConfigScope>,
    key: Option<&ResourceIndex>,
    name: &str,
    ctx: &EvalContext,
) -> Result<Value> {
    let Some(output) = child.outputs.get(name) else {
        bail!("Unsupported attribute: This object does not have an attribute named \"{name}\".");
    };
    let cctx = child_context(child, key, ctx);
    let slot = format!("\0output.{name}");
    if let Some(v) = cached(&cctx, &slot) {
        return Ok(v);
    }
    let addr = format!("{}.output.{name}", cctx.scope.module);
    let inner = enter(cctx.clone(), addr.clone())?;
    // Preconditions first, as OpenTofu checks them (`node_output.go`).
    check_output_preconditions(output, &inner, ctx.at_apply())
        .with_context(|| cctx.scope.module.clone())
        .map_err(uncatchable)?;
    let v = eval_expr(&output.value, &inner)
        .with_context(|| format!("in {addr}"))
        .map_err(uncatchable)?;
    let v = match (output.ephemeral, v.has_mark(Marks::EPHEMERAL)) {
        (true, _) => v.mark(Marks::EPHEMERAL),
        (false, false) => v,
        (false, true) => {
            return Err(EphemeralNotAllowed(format!(
                "{addr}: Output does not allow ephemeral value: The value that was generated \
                 for the output is ephemeral, but it is not configured to allow one."
            ))
            .into())
        }
    };
    let v = match output.sensitive {
        true => v.mark(Marks::SENSITIVE),
        false => v,
    };
    if let Some(msg) = &output.deprecated {
        ctx.fn_env.note_deprecation(super::functions::Deprecation {
            summary: "Value derived from a deprecated source".into(),
            detail: format!(
                "This value is derived from {}.{name}, which is deprecated with the following \
                 message:\n\n{msg}",
                cctx.scope.module
            ),
            local: child.local_source,
        });
    }
    cache(&cctx, &slot, &v);
    Ok(v)
}

/// `var.<name>` in a child module: the call's argument evaluated in the caller's scope, with the
/// instance's `count.index` / `each`, then prepared as OpenTofu prepares a module's input
/// variable ([`module_input`]) and checked against its `validation` rules.
fn module_variable(name: &str, ctx: &EvalContext) -> Result<Value> {
    let Some((caller, key)) = &ctx.scope.caller else {
        unreachable!("a child module's scope");
    };
    let Some(decl) = ctx.scope.config.variables.get(name) else {
        return Err(invalid_reference(format!(
            "reference to undeclared variable `var.{name}`"
        )));
    };
    let slot = format!("\0var.{name}");
    if let Some(v) = cached(ctx, &slot) {
        return Ok(v);
    }
    let addr = format!("{}.var.{name}", ctx.scope.module);
    let inner = enter(ctx.module_level(), addr.clone())?;
    let call = caller.config.calls.get(&ctx.scope.config.name);
    let given = match call.and_then(|c| c.args.get(name)) {
        Some(arg) => {
            let mut at_caller = inner.clone().with_scope(caller.clone());
            at_caller = at_caller.with_index(key.as_ref());
            // Where the caller's own context made this one: its caches.
            if let Some(cc) = &ctx.caller_caches {
                if let (Some(l), Some(c)) = (cc.locals.upgrade(), cc.children.upgrade()) {
                    at_caller.locals = l;
                    at_caller.children = c;
                    at_caller.caller_caches = cc.up.clone();
                }
            }
            let v = eval_expr(arg, &at_caller)
                .with_context(|| format!("in the argument `{name}` of {}", ctx.scope.module))
                .map_err(uncatchable)?;
            Some(v)
        }
        None => None,
    };
    let v = module_input(decl, &addr, given).map_err(uncatchable)?;
    cache(ctx, &slot, &v);
    check_validations(decl, &addr, &inner).map_err(uncatchable)?;
    Ok(v)
}

/// OpenTofu's `prepareFinalInputVariableValue` for a child module's variable `addr`: the given
/// value (or the default when none is given; without one, an error), its type's `optional`
/// defaults applied and converted to the type, where an unknown passes; a null given to a
/// variable with `nullable = false` takes the default (without one, an error); marked when
/// declared sensitive.
fn module_input(decl: &VariableConfig, addr: &str, given: Option<Value>) -> Result<Value> {
    let constraint = decl
        .var_type
        .as_ref()
        .map(|t| crate::cty::typeexpr::parse(t, &optional_default))
        .transpose()
        .with_context(|| format!("in the type of {addr}"))?;
    let to_type = |v: &Value| -> Result<Value> {
        match &constraint {
            Some(c) => c.convert(v),
            None => Ok(v.clone()),
        }
    };
    // A conversion's message, with the path to the part that failed (not shown for a marked
    // value: a map key in the path may be secret).
    let why = |e: anyhow::Error, marked: bool| match e.downcast_ref::<crate::cty::ConvertError>() {
        Some(c) if !c.path.0.is_empty() && !marked => format!("{}: {}", c.path, c.msg),
        Some(c) => c.msg.clone(),
        None => format!("{e:#}"),
    };
    let default = match &decl.default {
        Some(d) => {
            let v = eval_expr(d, &EvalContext::plan_only(HashMap::new()))
                .with_context(|| format!("in the default of {addr}"))?;
            Some(to_type(&v).map_err(|e| {
                anyhow!(
                    "Invalid default value for module argument: The default value for variable \
                     \"{}\" is incompatible with its type constraint: {}.",
                    decl.name,
                    why(e, false)
                )
            })?)
        }
        None => None,
    };
    let given = match given {
        Some(v) => v,
        None => default.clone().ok_or_else(|| {
            anyhow!(
                "Required variable not set: The variable \"{}\" is required, but is not set.",
                decl.name
            )
        })?,
    };
    if !decl.ephemeral && given.has_mark(Marks::EPHEMERAL) {
        let call = addr.rsplit_once(".var.").map_or(addr, |(call, _)| call);
        return Err(EphemeralNotAllowed(format!(
            "{call}: Variable does not allow ephemeral value: The value used for the variable \
             \"{}\" is ephemeral, but it is not configured to allow one.",
            decl.name
        ))
        .into());
    }
    let marked = given.has_marks();
    let mut v = to_type(&given).map_err(|e| {
        let which = match decl.sensitive {
            true => ", which is sensitive",
            false => "",
        };
        anyhow!(
            "Invalid value for input variable: The given value is not suitable for {addr}{which}: \
             {}.",
            why(e, marked || decl.sensitive)
        )
    })?;
    if v.is_null() && !decl.nullable {
        v = default.ok_or_else(|| {
            anyhow!(
                "Required variable not set: The given value is not suitable for {addr}: required \
                 variable may not be set to null."
            )
        })?;
    }
    if decl.ephemeral {
        v = v.mark(Marks::EPHEMERAL);
    }
    Ok(match decl.sensitive {
        true => v.mark(Marks::SENSITIVE),
        false => v,
    })
}

/// A child module variable's `validation` rules, evaluated in its module (where `var.<name>`
/// is the prepared value): a condition not known yet is skipped, as OpenTofu's
/// `evalVariableValidations` does, and checked by a later evaluation that knows it (apply
/// expands the graph before upstream resources exist, so "unknown at apply" is not an error).
fn check_validations(decl: &VariableConfig, addr: &str, ctx: &EvalContext) -> Result<()> {
    for rule in &decl.validation {
        check_static(&rule.error_message, ctx)
            .with_context(|| format!("in a validation error message of {addr}"))?;
        let ok = eval_expr(&rule.condition, ctx)
            .with_context(|| format!("in a validation condition of {addr}"))?;
        if !ok.is_wholly_known() {
            continue;
        }
        if !condition_true(&ok).with_context(|| {
            format!("Invalid variable validation result: a validation condition of {addr}")
        })? {
            bail!(
                "Invalid value for variable: {}\n\nThis was checked by the validation rule of \
                 {addr}.",
                error_message(&rule.error_message, ctx)?
            );
        }
    }
    Ok(())
}

/// A failed condition's `error_message`, evaluated in `ctx` as OpenTofu does: one that refers
/// to a sensitive value is not shown, one not known yet is an error.
fn error_message(expr: &Expression, ctx: &EvalContext) -> Result<String> {
    let v = eval(expr, ctx).context("Invalid error message")?;
    if !v.is_wholly_known() {
        bail!(
            "Invalid error message: Value used in error message is not known and can not be used \
             in error_message until after apply."
        );
    }
    if v.has_marks() {
        return Ok(
            "The error message included a sensitive value, so it will not be displayed.".into(),
        );
    }
    let msg = match convert(&v, &Type::String) {
        Ok(Value::String(s)) => s.trim().to_string(),
        Ok(_) => String::new(),
        Err(e) => bail!("Invalid error message: Unsuitable value for error message: {e}."),
    };
    Ok(match msg.is_empty() {
        true => "Failed to evaluate condition error message.".into(),
        false => msg,
    })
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
    // `base` is relative to the module; the state map holds absolute addresses.
    let (rel, abs) = (base, ctx.scope.absolute(base));
    let base = abs.as_str();
    let missing = |rest: &[String]| -> Result<Value> {
        if declared {
            // Declared but not created/read yet: known only after apply
            traverse(ctx.scope.unplanned(rel), rest, ctx)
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
    // A disabled object is a null of its type (OpenTofu 1.11), whatever state holds.
    if let Some(e) = ctx.scope.config.enabled.get(rel) {
        // An `enabled` reading its own object is a cycle, not a recursion.
        let at = enter(ctx.module_level(), format!("{base}.lifecycle.enabled"))?;
        let on = eval_expr(e, &at)?.unmark_deep().0;
        if !on.is_wholly_known() {
            return traverse(ctx.scope.unplanned(rel), rest, ctx);
        }
        if on.is_null() || !condition_true(&on)? {
            let ty = (ctx.scope.types.get(type_key(base).as_ref()))
                .map_or(Type::Dynamic, |t| t.ty.clone());
            return traverse(Value::null(ty), rest, ctx);
        }
    }
    let state_at = |address: &str| ctx.resource_states.get(address).map(|s| s.clone());

    // count / for_each resource with known expansion: exactly the configured instances
    let expanded = || {
        let known = ctx.scope.expanded.as_ref()?;
        let known = known.lock().unwrap_or_else(|p| p.into_inner());
        known.get(base).cloned()
    };
    let instances = match ctx.scope.instances.get(rel) {
        Some(i) => Some(std::borrow::Cow::Borrowed(i)),
        None => expanded().map(std::borrow::Cow::Owned),
    };
    if let Some((is_count, keys)) = instances.as_deref() {
        let state_of = |key: &Json| -> Result<Value> {
            let addr = instance_address(base, key)?;
            Ok(state_at(&addr).unwrap_or_else(|| ctx.scope.unplanned(rel)))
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
pub(crate) fn eval_index(part: &str, ctx: &EvalContext) -> Result<Value> {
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
        seen(&cur);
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
        // Blocks of one name, in source order: a `dynamic` block's are spliced in, and one not
        // known yet makes the whole collection unknown (hcldec's block list).
        Lit::List(items) => {
            let mut out = Vec::with_capacity(items.len());
            let mut unknown: Option<Marks> = None;
            for item in items {
                match item {
                    Lit::Expr(e) if matches!(**e, Expression::DynamicBlocks { .. }) => {
                        match eval_expr(e, ctx)?.unmark() {
                            (Value::Tuple(blocks), m) => {
                                out.extend(blocks.iter().map(|b| b.clone().mark(m)))
                            }
                            (_, m) => unknown = Some(unknown.unwrap_or(Marks::NONE).union(m)),
                        }
                    }
                    item => out.push(literal(item, ctx)?),
                }
            }
            match unknown {
                Some(m) => Value::unknown(Type::Dynamic).mark(m),
                None => Value::tuple(out),
            }
        }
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

// ─── JSON type names (for `format`) ─────────────────────────────────────────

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

// ─── Functions ──────────────────────────────────────────────────────────────

fn call_function(
    name: &str,
    args: &[Expression],
    expand_last: bool,
    ctx: &EvalContext,
) -> Result<Value> {
    let name = name.strip_prefix("core::").unwrap_or(name);
    match name {
        "try" | "can" if expand_last => Err(unsupported(format!(
            "argument expansion (`...`) in {name}() is not supported"
        ))),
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
            let (expanded, args) = match (expand_last, args.split_last()) {
                (true, Some((last, rest))) => {
                    let provider = name.starts_with("provider::");
                    if !provider && !super::functions::is_function(name) {
                        return Err(unsupported(format!(
                            "call to unknown function `{name}()` (not supported by oxid)"
                        )));
                    }
                    match expand_argument(last, ctx)? {
                        Some(values) => (values, rest),
                        // Not known yet: the function is not called, as in hclsyntax.
                        None => return Ok(Value::unknown(Type::Dynamic)),
                    }
                }
                _ => (Vec::new(), args),
            };
            let mut values = args
                .iter()
                .map(|a| eval_expr(a, ctx))
                .collect::<Result<Vec<_>>>()?;
            values.extend(expanded);
            match name.starts_with("provider::") {
                true => super::provider_functions::call(name, &values, ctx),
                false => super::funcspec::call(name, &values, &ctx.fn_env),
            }
        }
    }
}

/// The values a final argument expanded with `...` passes, as hclsyntax expands it: the
/// elements of a list, set or tuple, each with the collection's own marks; `None` when it is
/// not known yet (the call's result is then unknown).
fn expand_argument(last: &Expression, ctx: &EvalContext) -> Result<Option<Vec<Value>>> {
    let v = eval_expr(last, ctx)?;
    let not_null = || {
        anyhow!(
            "Invalid expanding argument value: The expanding argument (indicated by ...) must \
             not be null."
        )
    };
    match v.ty() {
        Type::Dynamic if v.is_null() => Err(not_null()),
        Type::Dynamic => Ok(None),
        Type::Tuple(_) | Type::List(_) | Type::Set(_) => {
            if v.is_null() {
                return Err(not_null());
            }
            if !v.is_known() {
                return Ok(None);
            }
            let (v, marks) = v.unmark();
            let items = match v {
                Value::List(_, items) | Value::Set(_, items) | Value::Tuple(items) => items,
                _ => unreachable!("a known sequence"),
            };
            Ok(Some(items.iter().map(|i| i.clone().mark(marks)).collect()))
        }
        _ => bail!(
            "Invalid expanding argument value: The expanding argument (indicated by ...) must be \
             of a tuple, list, or set type."
        ),
    }
}

// ─── Template functions ─────────────────────────────────────────────────────

/// How deep `templatefile` calls may nest: OpenTofu's `TF_TEMPLATE_RECURSION_DEPTH` (1024 by
/// default), but not past [`MAX_TEMPLATE_NESTING`].
fn template_recursion_depth() -> Result<usize> {
    match std::env::var("TF_TEMPLATE_RECURSION_DEPTH") {
        Ok(v) if !v.is_empty() => v
            .parse()
            .map_err(|e| anyhow!("invalid value for TF_TEMPLATE_RECURSION_DEPTH: {e}")),
        _ => Ok(1024),
    }
}

/// shortcut: evaluation recurses on the thread's stack (a debug build overflows a 2 MiB thread
/// near 64 levels), so `templatefile` nesting deeper than
/// this is refused as unsupported (OpenTofu allows 1024); raise it with a heap-allocated
/// evaluator if a configuration needs more.
const MAX_TEMPLATE_NESTING: usize = 16;

thread_local! {
    /// The `templatefile` calls being rendered on this thread (see [`render_template`]).
    static TEMPLATE_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// OpenTofu's `templatefile(path, vars)` and `templatestring(template, vars)`, after the
/// function wrapper has checked their arguments: the template (the file's text, or the string)
/// parsed and evaluated with only `vars` bound, which must be a map or object whose keys are
/// names and hold every name the template refers to. The result carries the marks of the path
/// or template string; `vars` keeps its marks inside where its parameter allows them.
pub(crate) fn render_template(
    name: &str,
    args: &[Value],
    env: &super::functions::FnEnv,
) -> Result<Value> {
    let (source, marks) = args[0].clone().unmark();
    let Value::String(source) = source else {
        unreachable!("a known string: the wrapper converted it");
    };
    let file = name == "templatefile";
    let depth = TEMPLATE_DEPTH.with(std::cell::Cell::get);
    if file {
        let max = template_recursion_depth()?;
        if depth > max {
            bail!("maximum recursion depth {max} reached in {source} ... ");
        }
        if depth >= MAX_TEMPLATE_NESTING {
            return Err(unsupported(format!(
                "templatefile() calls nested deeper than {MAX_TEMPLATE_NESTING} are not \
                 supported (at {source})"
            )));
        }
    }
    let text = match file {
        true => super::functions::read_text_file(&source, env)?,
        false => source.to_string(),
    };
    let expr = crate::hcl::parser::parse_template_text(&text).map_err(|e| match file {
        true => anyhow!("{source}: {e:#}"),
        false => e,
    })?;
    let invalid = |why: String| anyhow!("Invalid value for \"vars\" parameter: {why}.");
    let (vars, vars_marks) = args[1].clone().unmark();
    let vars = match vars {
        Value::Map(_, m) | Value::Object(m) => m,
        _ => return Err(invalid("invalid vars value: must be a map".into())),
    };
    if let Some(n) = vars.keys().find(|n| !is_name(n)) {
        return Err(invalid(format!(
            "invalid template variable name {n:?}: must start with a letter, followed by zero or \
             more letters, digits, and underscores"
        )));
    }
    let mut roots = Vec::new();
    template_roots(&expr, &mut Vec::new(), &mut roots)?;
    if let Some(root) = roots.iter().find(|r| !vars.contains_key(*r)) {
        let at = match file {
            true => format!(", referenced at {source}"),
            false => String::new(),
        };
        return Err(invalid(format!(
            "vars map does not contain key {root:?}{at}"
        )));
    }
    let mut ctx = EvalContext::plan_only(HashMap::new()).with_fn_env(env.clone());
    ctx.bindings = vars.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    TEMPLATE_DEPTH.with(|d| d.set(depth + usize::from(file)));
    let v = eval(&expr, &ctx);
    TEMPLATE_DEPTH.with(|d| d.set(depth));
    Ok(v?.mark(marks).mark(vars_marks))
}

/// An HCL name: a letter or `_`, then letters, digits, `_` and `-`.
fn is_name(s: &str) -> bool {
    let mut chars = s.chars();
    chars.next().is_some_and(|c| c.is_alphabetic() || c == '_')
        && chars.all(|c| c.is_alphanumeric() || c == '_' || c == '-')
}

/// The names `e` refers to (hcl's `Variables()`): the first step of every reference, but the
/// variables `for` expressions and directives bind within them.
fn template_roots(e: &Expression, bound: &mut Vec<String>, out: &mut Vec<String>) -> Result<()> {
    fn parts(ps: &[TemplatePart], bound: &mut Vec<String>, out: &mut Vec<String>) -> Result<()> {
        for p in ps {
            match p {
                TemplatePart::Literal(_) => {}
                TemplatePart::Interpolation(e) => template_roots(e, bound, out)?,
                TemplatePart::If {
                    condition,
                    then_parts,
                    else_parts,
                } => {
                    template_roots(condition, bound, out)?;
                    parts(then_parts, bound, out)?;
                    parts(else_parts, bound, out)?;
                }
                TemplatePart::For {
                    key_var,
                    value_var,
                    collection,
                    body,
                } => {
                    template_roots(collection, bound, out)?;
                    let depth = bound.len();
                    bound.extend(key_var.iter().cloned());
                    bound.push(value_var.clone());
                    parts(body, bound, out)?;
                    bound.truncate(depth);
                }
            }
        }
        Ok(())
    }
    fn value(v: &Lit, bound: &mut Vec<String>, out: &mut Vec<String>) -> Result<()> {
        match v {
            Lit::Expr(e) => template_roots(e, bound, out),
            Lit::List(items) => items.iter().try_for_each(|i| value(i, bound, out)),
            Lit::Map(entries) => entries.iter().try_for_each(|(k, i)| {
                if is_template(k) {
                    template_roots(&crate::hcl::parser::parse_template(k)?, bound, out)?;
                }
                value(i, bound, out)
            }),
            _ => Ok(()),
        }
    }
    match e {
        Expression::Reference(p) => {
            for index in crate::config::types::reference_indexes(p) {
                template_roots(
                    &crate::hcl::parser::parse_expression_str(index)?,
                    bound,
                    out,
                )?;
            }
            if p[0] != SPLAT_ITEM && !bound.contains(&p[0]) && !out.contains(&p[0]) {
                out.push(p[0].clone());
            }
            Ok(())
        }
        Expression::Template(ps) => parts(ps, bound, out),
        Expression::Literal(v) => value(v, bound, out),
        Expression::ForExpr {
            collection,
            key_var,
            val_var,
            key_expr,
            value_expr,
            condition,
            ..
        } => {
            template_roots(collection, bound, out)?;
            let depth = bound.len();
            bound.extend(key_var.iter().cloned());
            bound.push(val_var.clone());
            let r = [Some(value_expr), key_expr.as_ref(), condition.as_ref()]
                .into_iter()
                .flatten()
                .try_for_each(|e| template_roots(e, bound, out));
            bound.truncate(depth);
            r
        }
        Expression::DynamicBlocks {
            for_each,
            iterator,
            content,
        } => {
            template_roots(for_each, bound, out)?;
            bound.push(iterator.clone());
            let r = template_roots(content, bound, out);
            bound.pop();
            r
        }
        Expression::FunctionCall { args, .. } => {
            args.iter().try_for_each(|a| template_roots(a, bound, out))
        }
        Expression::Conditional {
            condition,
            true_val,
            false_val,
        } => [condition, true_val, false_val]
            .into_iter()
            .try_for_each(|e| template_roots(e, bound, out)),
        Expression::Index { collection, key } => {
            template_roots(collection, bound, out)?;
            template_roots(key, bound, out)
        }
        Expression::GetAttr { object, .. } => template_roots(object, bound, out),
        Expression::BinaryOp { left, right, .. } => {
            template_roots(left, bound, out)?;
            template_roots(right, bound, out)
        }
        Expression::UnaryOp { operand, .. } => template_roots(operand, bound, out),
        Expression::Splat { source, each } => {
            template_roots(source, bound, out)?;
            template_roots(each, bound, out)
        }
    }
}

/// [`check_static`] over every expression in the configuration, for `oxid validate`: the
/// errors `plan` would stop on that need no values (unknown functions, undeclared names).
pub fn check_workspace_static(workspace: &WorkspaceConfig) -> Result<()> {
    let ctx = EvalContext::for_workspace(workspace, HashMap::new(), Arc::new(DashMap::new()));
    check_module_static(workspace, &ctx)?;
    crate::dag::validation::refuse_destroy_references(workspace)?;
    // Provider configurations passed to and inherited by modules (design 0002, 4.3).
    let providers = super::engine::build_provider_map(workspace);
    crate::dag::resource_graph::ModuleProviders::new(workspace, &providers)?;
    Ok(())
}

/// [`check_workspace_static`] for the module `ws` whose scope `ctx` has, and the modules it
/// calls.
fn check_module_static(ws: &WorkspaceConfig, ctx: &EvalContext) -> Result<()> {
    let at = |addr: String| ctx.scope.absolute(&addr);
    for (r, mode) in (ws.resources.iter().map(|r| (r, "")))
        .chain(ws.data_sources.iter().map(|d| (d, "data.")))
        .chain(ws.ephemerals.iter().map(|e| (e, "ephemeral.")))
    {
        let addr = at(format!("{mode}{}.{}", r.resource_type, r.name));
        let exprs = r
            .count
            .iter()
            .chain(&r.for_each)
            .chain(&r.lifecycle.enabled)
            .chain(r.attributes.values());
        for e in exprs {
            check_static(e, ctx).with_context(|| addr.clone())?;
        }
    }
    for o in &ws.outputs {
        check_static(&o.value, ctx).with_context(|| at(format!("output.{}", o.name)))?;
    }
    for (name, e) in &ws.locals {
        check_static(e, ctx).with_context(|| at(format!("local.{name}")))?;
    }
    for m in &ws.modules {
        let addr = at(format!("module.{}", m.name));
        let exprs = m
            .count
            .iter()
            .chain(&m.for_each)
            .chain(&m.enabled)
            .chain(m.variables.values());
        for e in exprs {
            check_static(e, ctx).with_context(|| addr.clone())?;
        }
        let call = ctx.scope.config.calls.get(&m.name);
        if let (Some(child), Some(config)) = (&m.child, call.and_then(|c| c.child.clone())) {
            let scope = EvalScope::instance(config, ctx.scope.clone(), None);
            check_module_static(child, &ctx.clone().with_scope(Arc::new(scope)))?;
        }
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
                        // `var_values` are the root module's
                        let given = ctx.scope.caller.is_none() && ctx.var_values.contains_key(n);
                        if !given && !ctx.scope.config.variables.contains_key(n) {
                            bail!("reference to undeclared variable `var.{}`", n);
                        }
                    }
                    ("module", Some(n)) if ctx.scope.strict => {
                        if !ctx.scope.config.calls.contains_key(n) {
                            return Err(invalid_reference(format!(
                                "Reference to undeclared module: No module call named \"{n}\" \
                                 is declared in {}.",
                                ctx.scope.describe()
                            )));
                        }
                    }
                    ("local", Some(n)) => {
                        if !ctx.scope.config.locals.contains_key(n) {
                            bail!("reference to undeclared local value `local.{}`", n);
                        }
                    }
                    // Not bound (see above): not in a provisioner, connection or postcondition.
                    ("self", _) => return resolve_reference(parts, ctx).map(|_| ()),
                    ("count" | "each" | "path" | "terraform" | "module", _) => {}
                    ("data", _) if ctx.scope.strict => {
                        let base = parts.get(1..3).map(|p| format!("data.{}", p.join(".")));
                        if !base
                            .as_ref()
                            .is_some_and(|b| ctx.scope.config.data_sources.contains(b))
                        {
                            bail!("reference to undeclared data source `{}`", join_ref(parts));
                        }
                        if base.is_some_and(|b| ctx.scope.config.scoped.contains_key(&b)) {
                            bail!("{}", scoped_reference(&parts[1], &parts[2]));
                        }
                    }
                    ("ephemeral", _) if ctx.scope.strict => {
                        let base = parts
                            .get(1..3)
                            .map(|p| format!("ephemeral.{}", p.join(".")));
                        if !base.is_some_and(|b| ctx.scope.config.ephemerals.contains_key(&b)) {
                            bail!(
                                "reference to undeclared ephemeral resource `{}`",
                                join_ref(parts)
                            );
                        }
                    }
                    (_, Some(n))
                        if ctx.scope.strict
                            && !ctx
                                .scope
                                .config
                                .resources
                                .contains(&format!("{}.{}", head, n)) =>
                    {
                        bail!("reference to undeclared resource `{}.{}`", head, n);
                    }
                    _ => {}
                }
                Ok(())
            }
            Expression::DynamicBlocks {
                for_each,
                iterator,
                content,
            } => {
                walk(for_each, ctx, bound)?;
                bound.push(iterator.clone());
                let r = walk(content, ctx, bound);
                bound.pop();
                r
            }
            Expression::FunctionCall { name, args, .. } => {
                let name = name.strip_prefix("core::").unwrap_or(name);
                if let Some(parsed) = super::provider_functions::parse_name(name) {
                    // As OpenTofu's graph builder: the provider must be required here.
                    super::provider_functions::source_of(parsed?.0, ctx)?;
                } else if !is_builtin(name) && name != "try" && name != "can" {
                    // OpenTofu's try/can catch it: not an ordinary error.
                    return Err(unsupported(format!(
                        "call to unknown function `{name}()` (not supported by oxid)"
                    )));
                }
                args.iter().try_for_each(|a| walk(a, ctx, bound))
            }
            Expression::Literal(v) => walk_value(v, ctx, bound),
            Expression::Template(parts) => walk_parts(parts, ctx, bound),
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
    fn walk_parts(
        parts: &[TemplatePart],
        ctx: &EvalContext,
        bound: &mut Vec<String>,
    ) -> Result<()> {
        parts.iter().try_for_each(|p| match p {
            TemplatePart::Literal(_) => Ok(()),
            TemplatePart::Interpolation(e) => walk(e, ctx, bound),
            TemplatePart::If {
                condition,
                then_parts,
                else_parts,
            } => {
                walk(condition, ctx, bound)?;
                walk_parts(then_parts, ctx, bound)?;
                walk_parts(else_parts, ctx, bound)
            }
            TemplatePart::For {
                key_var,
                value_var,
                collection,
                body,
            } => {
                walk(collection, ctx, bound)?;
                let depth = bound.len();
                bound.extend(key_var.iter().cloned());
                bound.push(value_var.clone());
                let r = walk_parts(body, ctx, bound);
                bound.truncate(depth);
                r
            }
        })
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

fn is_builtin(name: &str) -> bool {
    super::functions::is_function(name)
}

/// OpenTofu's refusal of a reference, from outside its `check` block, to the data source
/// `data.<ty>.<name>` the check scopes.
pub fn scoped_reference(ty: &str, name: &str) -> String {
    format!(
        "Reference to scoped resource: The referenced data resource \"{ty}\" \"{name}\" is not \
         available from this context."
    )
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
            if var.sensitive || var.ephemeral {
                value_string_leaves(&value, &mut secrets);
                note_run_secrets(&secrets);
            }
            if var.ephemeral {
                note_run_ephemerals(&secrets);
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
            // OpenTofu evaluates the message whatever the condition: its references must exist.
            check_static(&rule.error_message, &ctx).with_context(|| {
                format!("in a validation error message of variable `{}`", var.name)
            })?;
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
                    error_message(&rule.error_message, &ctx)?
                );
            }
        }
    }
    Ok(values)
}

/// An `optional(type, default)` default, which OpenTofu evaluates without references or
/// function calls.
pub(crate) fn optional_default(d: &hcl::Expression) -> Result<Value> {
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
        check_static(&rule.error_message, ctx).with_context(what)?;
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
                error_message(&rule.error_message, ctx)?
            );
        }
    }
    Ok(())
}

/// Check a resource's or data source's `precondition` or `postcondition` blocks (`kind`:
/// OpenTofu's summary, `Resource precondition failed`), as OpenTofu does. Returns whether
/// every condition was known: one that is not is left for apply (`at_apply`: then it must be
/// known). In a postcondition `self` is the object (see [`EvalContext::with_self`]).
pub fn check_conditions(
    rules: &[crate::config::types::ValidationRule],
    ctx: &EvalContext,
    kind: &str,
    at_apply: bool,
) -> Result<bool> {
    let mut known = true;
    for rule in rules {
        let what = || format!("in a condition: {kind}");
        let ok = eval(&rule.condition, ctx).with_context(what)?;
        if !ok.is_wholly_known() {
            if at_apply {
                bail!("{kind}: the condition is still unknown after apply");
            }
            known = false;
            continue;
        }
        if !condition_true(&ok).with_context(what)? {
            bail!("{kind}: {}", error_message(&rule.error_message, ctx)?);
        }
    }
    Ok(known)
}

/// Evaluate every local once (unknowns allowed) so cycles and bad references fail up front,
/// even for locals nothing uses; and so for every instance of the modules called, also their
/// variables and outputs (OpenTofu plans each as a node, so one that fails fails the plan).
pub fn validate_locals(ctx: &EvalContext) -> Result<()> {
    validate_scope(ctx).map_err(|e| mask_error(e, &ctx.secrets()))
}

fn validate_scope(ctx: &EvalContext) -> Result<()> {
    let mut names: Vec<&String> = ctx.scope.config.locals.keys().collect();
    names.sort();
    for name in names {
        eval_local(name, &ctx.scope.config.locals[name], ctx)?;
    }
    for (name, call) in &ctx.scope.config.calls {
        let Some(child) = &call.child else {
            continue;
        };
        let keys = match call_instances(name, call, ctx).map_err(uncatchable)? {
            CallInstances::One => vec![None],
            CallInstances::Disabled | CallInstances::Unknown => continue,
            CallInstances::Keys(_, keys) => keys.into_iter().map(Some).collect(),
        };
        for key in &keys {
            let cctx = child_context(child, key.as_ref(), ctx);
            let mut vars: Vec<&String> = child.variables.keys().collect();
            vars.sort();
            for v in vars {
                module_variable(v, &cctx)?;
            }
            let mut outputs: Vec<&String> = child.outputs.keys().collect();
            outputs.sort();
            for o in outputs {
                module_output(child, key.as_ref(), o, ctx)?;
            }
            validate_scope(&cctx)?;
        }
    }
    Ok(())
}
