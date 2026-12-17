//! Sensitivity marks from references, as OpenTofu propagates them.
//!
//! A value is marked when the provider schema marks it sensitive, or when its configuration
//! expression (through functions, templates, locals, ...) references something sensitive: a
//! `sensitive` variable, `sensitive()`, or a marked part of another resource or data source.
//! Marks are path-precise where the configuration shows the structure: an element of an
//! object or tuple literal, `each.value` of one instance, or one attribute of the loop
//! variable over a resource collection. Where a path cannot be followed exactly the whole
//! value counts as marked. Marks come from the configuration, the schemas and the variable
//! values (only to tell a list from a single value), never from other values, so they are
//! the same whether values are known or not.
//!
//! Saved marks are paths: a top-level attribute name (the whole attribute, as saved by
//! earlier versions) followed by `["key"]` / `[0]` steps into it (see [`path_steps`]).

use std::collections::{BTreeMap, HashMap, HashSet};

pub use crate::cty::path::{marked_value, mask, mask_leaves, path_steps};

use crate::config::types::{
    BinOp, Expression, ResourceConfig, TemplatePart, UnaryOp, Value, WorkspaceConfig,
};

/// Where a value is marked.
#[derive(Clone, Debug, PartialEq)]
enum M {
    Clean,
    /// The value itself (so all of it).
    Whole,
    /// Elements by key (object or map); a missing name is unmarked.
    Obj(BTreeMap<String, M>),
    /// Elements by position (tuple or list).
    List(Vec<M>),
    /// Every element (of a list or tuple whose length is not known).
    Elems(Box<M>),
    /// Every value (of a map or object whose keys are not known): one value, not a list, to a
    /// splat, which makes it its only element.
    Map(Box<M>),
}

impl M {
    fn deep(&self) -> bool {
        *self != M::Clean
    }

    fn obj(m: BTreeMap<String, M>) -> M {
        match m.values().any(M::deep) {
            true => M::Obj(m),
            false => M::Clean,
        }
    }

    fn list(v: Vec<M>) -> M {
        match v.iter().any(M::deep) {
            true => M::List(v),
            false => M::Clean,
        }
    }

    fn elems(m: M) -> M {
        match m {
            M::Clean => M::Clean,
            m => M::Elems(Box::new(m)),
        }
    }

    fn map(m: M) -> M {
        match m {
            M::Clean => M::Clean,
            m => M::Map(Box::new(m)),
        }
    }

    /// Any element.
    fn any(&self) -> M {
        match self {
            M::Obj(m) => m.values().fold(M::Clean, |a, b| a.join(b)),
            M::List(v) => v.iter().fold(M::Clean, |a, b| a.join(b)),
            M::Elems(m) | M::Map(m) => (**m).clone(),
            m => m.clone(),
        }
    }

    /// The element `key` (a name, a map key or a position).
    fn get(&self, key: &str) -> M {
        match self {
            M::Obj(m) => match m.get(key) {
                Some(v) => v.clone(),
                // `[0]` of a block written once (a map in the configuration).
                None if key.parse::<usize>().is_ok() => self.any(),
                None => M::Clean,
            },
            M::List(v) => match key.parse::<usize>().ok().and_then(|i| v.get(i)) {
                Some(v) => v.clone(),
                None => self.any(),
            },
            m => m.any(),
        }
    }

    /// Marks of a value that is either `self` or `other`.
    fn join(&self, other: &M) -> M {
        match (self, other) {
            (M::Clean, m) | (m, M::Clean) => m.clone(),
            (M::Whole, _) | (_, M::Whole) => M::Whole,
            // A list beside an object or map: no one shape tells where the marks are inside
            // (a splat or index would read the wrong level), so all of it is marked.
            (a, b) if a.is_list() != b.is_list() => M::Whole,
            (M::Obj(a), M::Obj(b)) => {
                let mut m = a.clone();
                for (k, v) in b {
                    let j = m.get(k).map_or(v.clone(), |a| a.join(v));
                    m.insert(k.clone(), j);
                }
                M::Obj(m)
            }
            (M::List(a), M::List(b)) if a.len() == b.len() => {
                M::List(a.iter().zip(b).map(|(a, b)| a.join(b)).collect())
            }
            // Maps (keys known or not) stay a map; lists of other lengths, a list.
            (M::Map(_), _) | (_, M::Map(_)) => M::map(self.any().join(&other.any())),
            (a, b) => M::elems(a.any().join(&b.any())),
        }
    }

    /// A list or tuple shape (not an object or map; neither for `Clean` or `Whole`).
    fn is_list(&self) -> bool {
        matches!(self, M::List(_) | M::Elems(_))
    }

    /// Saved marks: the paths below `path` that are marked.
    fn paths(&self, path: &str, out: &mut Vec<String>) {
        match self {
            M::Clean => {}
            M::Obj(m) => {
                for (k, v) in m {
                    v.paths(
                        &format!("{path}[{}]", serde_json::Value::from(k.as_str())),
                        out,
                    );
                }
            }
            M::List(v) => {
                for (i, v) in v.iter().enumerate() {
                    v.paths(&format!("{path}[{i}]"), out);
                }
            }
            _ => out.push(path.to_string()),
        }
    }
}

/// A constant (for folding `for` conditions on the key).
#[derive(Clone, PartialEq)]
enum Const {
    Str(String),
    Num(String),
    Bool(bool),
}

// ─── Shadow comparison (design 0003, section 9, step 5) ─────────────────────

/// Differences between a decision made from `Marks` and the same decision made from the marks
/// values carry that are known and checked against OpenTofu 1.11.5: `(decision, fragment of
/// the difference's line, evidence)`. Any other difference fails a debug build.
const SHADOW_KNOWN: &[(&str, &str, &str)] = &[
    (
        "secrets",
        "null_resource.fe[\"b\"]\tmarks: PLAIN\tvalues: ",
        "Over-mark removed: `Marks` joins the instances of a `for_each` resource, so the plain \
         `each.value` of one instance was a secret. OpenTofu marks per instance (`each.value` \
         of `{a = var.secret, b = \"plain\"}`: `o = \"PLAIN\"` is shown by `tofu apply`).",
    ),
    (
        "new_sensitive",
        "\tmarks: triggers[\"n\"]\tvalues: ",
        "`tonumber` of a marked unknown (`random_password.p.result` at plan) is unknown and \
         unmarked in OpenTofu too (`MakeToFunc` allows marks and not unknowns, so go-cty's \
         `Call` returns an unknown without the argument's marks): `tofu plan` of `output \"o\" \
         { value = tonumber(sensitive(terraform_data.u.output)) }` is not refused. Apply \
         saves the marks of the configuration it evaluates, known by then.",
    ),
    (
        "config_marks",
        "\tmarks: triggers[\"n\"]\tvalues: ",
        "As the `new_sensitive` entry for `tonumber` of a marked unknown.",
    ),
    (
        "new_sensitive",
        "null_resource.w\tmarks: triggers[\"a\"]\tvalues: ",
        "As the `new_sensitive` entry for `tonumber` of a marked unknown \
         (`tonumber(null_resource.y.triggers.a)` with `y` planned).",
    ),
    (
        "config_marks",
        "null_resource.w\tmarks: triggers[\"a\"]\tvalues: ",
        "As the `new_sensitive` entry for `tonumber` of a marked unknown.",
    ),
    (
        "new_sensitive",
        "\tmarks: triggers\tvalues: triggers, triggers[\"a\"]",
        "Values save a mark `Marks` folded into a whole one: `sensitive([\"p\", var.pw])` (or \
         a sensitive variable in a schema-sensitive map) is saved with its inner mark too, as \
         OpenTofu saves `[[input], [input, 1]]` in `sensitive_attributes` (checked with `tofu \
         apply` of `terraform_data`), so `nonsensitive` of it keeps the inner one.",
    ),
    (
        "config_marks",
        "\tmarks: triggers\tvalues: triggers, triggers[\"a\"]",
        "As the `new_sensitive` entry for marks folded into a whole one.",
    ),
    (
        "new_sensitive",
        "\tmarks: input\tvalues: input, input[1]",
        "As the `new_sensitive` entry for marks folded into a whole one.",
    ),
    (
        "config_marks",
        "\tmarks: input\tvalues: input, input[1]",
        "As the `new_sensitive` entry for marks folded into a whole one.",
    ),
    (
        "output",
        "ForExpr { collection: FunctionCall { name: \"try\", args: [Literal(Map([(\"a\", \
         Expr(Reference([\"var\", \"pw\"])))]))",
        "Over-mark removed: `[for k, v in try({a = var.pw}, var.extra) : var.pw if k == \"z\"]` \
         is an empty tuple, not sensitive (`tofu console`: `issensitive(...)` is false); \
         `Marks` cannot fold the condition when the collection's keys are not shown.",
    ),
    (
        "error",
        "Reference([\"x_thing\", \"fe\", \"[*]\", \"id\"])\tmarks: false\tvalues: true",
        "Values hide more: the splat reads the instances' objects, which hold a \
         schema-sensitive attribute, so the \"Unsupported attribute\" error is hidden. Kept: \
         an error text is hidden whenever a value it read holds a mark.",
    ),
];

/// In debug builds, compares a decision made from `Marks` (`from_marks`) with the same decision
/// made from values (`from_values`): a difference not in [`SHADOW_KNOWN`] panics, so it fails
/// the test suite. `OXID_MARKS_SHADOW_LOG=<file>` appends every difference to the file instead
/// (for listing them).
pub fn shadow(decision: &str, subject: &str, from_marks: &str, from_values: &str) {
    if !cfg!(debug_assertions) || from_marks == from_values {
        return;
    }
    let line = format!(
        "{decision}\t{subject}\tmarks: {from_marks}\tvalues: {from_values}",
        subject = subject.replace(['\n', '\t'], " ")
    );
    if let Ok(file) = std::env::var("OXID_MARKS_SHADOW_LOG") {
        use std::io::Write;
        if let Ok(mut f) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(file)
        {
            let _ = writeln!(f, "{line}");
        }
        return;
    }
    if SHADOW_KNOWN
        .iter()
        .any(|(d, s, _)| *d == decision && line.contains(s))
    {
        return;
    }
    panic!("marks shadow: a decision differs between Marks and values: {line}");
}

/// Prefixes a stored mark given with the schema marks (see `Marks::new`) for a value
/// `ignore_changes` keeps from state: a mark of the value itself, not of the schema.
pub const KEPT_MARK: &str = "\u{0}kept:";

/// Marks of the configured resources and data sources.
pub struct Marks<'a> {
    workspace: &'a WorkspaceConfig,
    sensitive_vars: HashSet<&'a str>,
    configs: HashMap<String, &'a ResourceConfig>,
    schema: HashMap<String, Vec<String>>,
    vars: &'a HashMap<String, crate::cty::Value>,
    /// Instance marks by base address and instance key (`None`: any instance).
    memo: HashMap<(String, Option<String>), M>,
    locals: HashMap<String, M>,
    /// Bases and locals being worked out (cycles are reported elsewhere; here they are cut).
    visiting: HashSet<String>,
    /// `for` variables in scope, innermost last, and `each.value` of the instance.
    bound: Vec<(String, M)>,
    each: M,
}

impl<'a> Marks<'a> {
    /// `schema`: the schema-sensitive top-level keys of each base address; `vars`: the
    /// variable values; `empty`: resources with no instances (no values, so nothing marked,
    /// as OpenTofu marks values).
    pub fn new(
        workspace: &'a WorkspaceConfig,
        schema: HashMap<String, Vec<String>>,
        vars: &'a HashMap<String, crate::cty::Value>,
        empty: &HashSet<String>,
    ) -> Self {
        let resources = workspace
            .resources
            .iter()
            .map(|r| (format!("{}.{}", r.resource_type, r.name), r))
            .filter(|(base, _)| !empty.contains(base));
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
            vars,
            memo: HashMap::new(),
            locals: HashMap::new(),
            visiting: HashSet::new(),
            bound: Vec::new(),
            each: M::Clean,
        }
    }

    /// The saved marks of an instance (`key`: its `for_each` key), sorted: schema-sensitive
    /// attributes and the parts of others whose expression references something sensitive.
    pub fn of(&mut self, base: &str, key: Option<&str>) -> Vec<String> {
        let mut out = Vec::new();
        if let M::Obj(attrs) = self.instance(base, key, true) {
            for (k, m) in attrs {
                m.paths(&k, &mut out);
            }
        }
        out.sort();
        out
    }

    /// Whether `expr` references something sensitive (anywhere in its value).
    pub fn expr(&mut self, expr: &Expression) -> bool {
        self.mark(expr).deep()
    }

    /// The marked paths of `expr`'s value, as saved marks write them: `[""]` when the whole
    /// value is marked, none when nothing is.
    pub fn expr_paths(&mut self, expr: &Expression) -> Vec<String> {
        let mut out = Vec::new();
        self.mark(expr).paths("", &mut out);
        out
    }

    /// Fails with OpenTofu's "Invalid for_each argument" when the `for_each` value of a
    /// resource is itself sensitive (sensitive parts inside it are allowed, as in OpenTofu).
    /// Run before `for_each` is expanded, so a refused key shows nowhere.
    pub fn refuse_sensitive_for_each(&mut self) -> anyhow::Result<()> {
        for r in &self.workspace.resources {
            let base = format!("{}.{}", r.resource_type, r.name);
            let Some(e) = self.configs.get(&base).and_then(|c| c.for_each.as_ref()) else {
                continue;
            };
            if self.scoped(M::Clean, |s| s.mark(e)) == M::Whole {
                anyhow::bail!(
                    "{base}: Invalid for_each argument\n\n\
                     Sensitive values, or values derived from sensitive values, cannot be \
                     used as for_each arguments. If used, the sensitive value could be \
                     exposed as a resource instance key."
                );
            }
        }
        Ok(())
    }

    /// Step 5's shadow: whether `refuse_sensitive_for_each` refuses each resource's
    /// `for_each`, compared with the value's own mark (`vars`' values, no resource states, as
    /// the DAG builder evaluates it); a value that fails to evaluate is not compared.
    pub fn shadow_for_each(&mut self, vars: &HashMap<String, crate::cty::Value>) {
        if !cfg!(debug_assertions) {
            return;
        }
        let ctx = super::eval::EvalContext::for_workspace(
            self.workspace,
            vars.clone(),
            std::sync::Arc::default(),
        );
        for r in &self.workspace.resources {
            let base = format!("{}.{}", r.resource_type, r.name);
            let Some(e) = self.configs.get(&base).and_then(|c| c.for_each.as_ref()) else {
                continue;
            };
            let from_marks = self.scoped(M::Clean, |s| s.mark(e)) == M::Whole;
            if let Ok(v) = super::eval::eval(e, &ctx) {
                let from_values = v.marks().contains(crate::cty::Marks::SENSITIVE);
                shadow(
                    "for_each",
                    &base,
                    &from_marks.to_string(),
                    &from_values.to_string(),
                );
            }
        }
    }

    /// Runs `f` outside any `for` and with `each.value` marked `each`.
    fn scoped<T>(&mut self, each: M, f: impl FnOnce(&mut Self) -> T) -> T {
        let bound = std::mem::take(&mut self.bound);
        let each = std::mem::replace(&mut self.each, each);
        let m = f(self);
        self.bound = bound;
        self.each = each;
        m
    }

    fn instance(&mut self, base: &str, key: Option<&str>, with_schema: bool) -> M {
        let memo_key = (base.to_string(), key.map(String::from));
        if let Some(m) = self.memo.get(&memo_key).filter(|_| with_schema) {
            return m.clone();
        }
        // Not configured, or a cycle cut: not remembered.
        if !self.configs.contains_key(base) || self.visiting.contains(base) {
            return M::Clean;
        }
        if !with_schema {
            return self.own(base, key, false);
        }
        let m = self.own(base, key, true);
        self.memo.insert(memo_key, m.clone());
        m
    }

    /// The marks of an instance its configuration gives (references to sensitive values,
    /// other resources' schema-sensitive attributes included) without those its own schema
    /// gives: what Terraform 1.5 saves in state. `None` when it is not configured.
    pub fn config_of(&mut self, base: &str, key: Option<&str>) -> Option<Vec<String>> {
        self.configs.get(base)?;
        let mut out = Vec::new();
        if let M::Obj(attrs) = self.own(base, key, false) {
            for (k, m) in attrs {
                m.paths(&k, &mut out);
            }
        }
        out.sort();
        Some(out)
    }

    /// An instance's marks, with its schema-sensitive attributes or without.
    fn own(&mut self, base: &str, key: Option<&str>, with_schema: bool) -> M {
        let Some(config) = self.configs.get(base).copied() else {
            return M::Clean;
        };
        if !self.visiting.insert(base.to_string()) {
            return M::Clean;
        }
        let each = match &config.for_each {
            Some(e) => {
                let all = self.scoped(M::Clean, |s| s.mark(e));
                match key {
                    Some(k) => all.get(k),
                    None => all.any(),
                }
            }
            None => M::Clean,
        };
        let m = self.scoped(each, |s| {
            let mut attrs = BTreeMap::new();
            for (k, e) in &config.attributes {
                attrs.insert(k.clone(), s.mark(e));
            }
            // Top-level keys, or paths (stored marks of values `ignore_changes` keeps, which
            // count without the schema's too: they are the value's own).
            for k in s.schema.get(base).into_iter().flatten() {
                let k = match k.strip_prefix(KEPT_MARK) {
                    Some(kept) => kept,
                    None if with_schema => k.as_str(),
                    None => continue,
                };
                let (top, steps) = path_steps(k);
                let m = at_path(steps.as_deref().unwrap_or_default());
                let j = attrs.get(top).map_or(m.clone(), |a: &M| a.join(&m));
                attrs.insert(top.to_string(), j);
            }
            M::obj(attrs)
        });
        self.visiting.remove(base);
        m
    }

    fn mark(&mut self, expr: &Expression) -> M {
        match expr {
            Expression::Reference(parts) => self.reference(parts),
            Expression::Literal(v) => self.value(v),
            // `f(list...)`: the arguments are not the call's, so any mark marks it all.
            Expression::FunctionCall {
                args: exprs,
                expand_last: true,
                ..
            } => whole(exprs.iter().any(|a| self.mark(a).deep())),
            Expression::FunctionCall {
                name, args: exprs, ..
            } => {
                let args: Vec<M> = exprs.iter().map(|a| self.mark(a)).collect();
                let arg = |i: usize| args.get(i).cloned().unwrap_or(M::Clean);
                match name.strip_prefix("core::").unwrap_or(name) {
                    // Whether the argument evaluates is not secret (`issensitive` is not
                    // supported yet, so it fails as unsupported rather than as marked).
                    "can" | "issensitive" => M::Clean,
                    // The mark on the value itself goes; marks inside it stay.
                    "nonsensitive" => match (exprs.first(), arg(0)) {
                        (Some(e), M::Whole) => self.inner(e),
                        (_, m) => m,
                    },
                    "sensitive" => M::Whole,
                    // A marked argument marks the result, as OpenTofu unmarks it for the call.
                    _ if args.contains(&M::Whole) => M::Whole,
                    _ if !args.iter().any(M::deep) => M::Clean,
                    // The result is one of the arguments, or made of their elements.
                    "try" | "merge" | "tomap" | "tolist" => {
                        args.iter().fold(M::Clean, |a, b| a.join(b))
                    }
                    // Counted or listed without the element values.
                    "length" | "keys" => M::Clean,
                    // In key order, where the configuration shows the keys.
                    "values" => match exprs.first().and_then(|e| self.entries(e)) {
                        Some(entries) => M::list(entries.into_values().collect()),
                        None => M::elems(arg(0).any()),
                    },
                    "lookup" | "element" => {
                        // Positions count only in a list the configuration shows: a list
                        // shape from saved marks (`input[1]`) is no longer than its last mark.
                        let listed = match name == "element" {
                            true => exprs.first().and_then(|e| self.items(e)),
                            false => None,
                        };
                        let picked = match (exprs.get(1).and_then(constant), arg(0)) {
                            // `element` wraps the index around the list's length.
                            (Some(Const::Num(k)), _) if name == "element" => {
                                match (k.parse::<usize>(), listed) {
                                    (Ok(i), Some(v)) if !v.is_empty() => v[i % v.len()].clone(),
                                    _ => arg(0).any(),
                                }
                            }
                            (Some(Const::Str(k) | Const::Num(k)), m) => m.get(&k),
                            (_, m) => m.any(),
                        };
                        picked.join(&arg(2))
                    }
                    // OpenTofu marks the whole result of `one` when anything in it is marked.
                    "one" => whole(arg(0).deep()),
                    "reverse" => match exprs.first().and_then(|e| self.items(e)) {
                        Some(mut v) => {
                            v.reverse();
                            M::list(v)
                        }
                        None => M::elems(arg(0).any()),
                    },
                    "slice" => {
                        let at = |i: usize| match exprs.get(i).and_then(constant) {
                            Some(Const::Num(n)) => n.parse::<usize>().ok(),
                            _ => None,
                        };
                        match (exprs.first().and_then(|e| self.items(e)), at(1), at(2)) {
                            (Some(v), Some(s), Some(e)) if s <= e && e <= v.len() => {
                                M::list(v[s..e].to_vec())
                            }
                            _ => M::elems(arg(0).any()),
                        }
                    }
                    // Values by key where the configuration shows the keys (a marked key marks
                    // the whole result, below).
                    "zipmap" if !arg(0).deep() => {
                        match (exprs.first().and_then(|e| self.keys(e)), arg(1)) {
                            // A repeated key takes its last value, as in OpenTofu.
                            (Some(keys), M::List(v)) if keys.len() == v.len() => {
                                M::obj(keys.into_iter().zip(v).collect())
                            }
                            (_, m) => M::map(m.any()),
                        }
                    }
                    "concat" => match exprs
                        .iter()
                        .map(|e| self.items(e))
                        .collect::<Option<Vec<_>>>()
                    {
                        Some(items) => M::list(items.concat()),
                        None => M::elems(args.iter().fold(M::Clean, |a, b| a.join(&b.any()))),
                    },
                    "flatten" => match exprs.first().and_then(|e| self.flat(e)) {
                        Some(items) => M::list(items),
                        // A marked nested list marks the result.
                        None => match flat_any(&arg(0)) {
                            M::Whole => M::Whole,
                            m => M::elems(m),
                        },
                    },
                    // Elements keep their marks where the configuration shows them.
                    "chunklist" => {
                        let size = match exprs.get(1).and_then(constant) {
                            Some(Const::Num(n)) => n.parse::<usize>().ok(),
                            _ => None,
                        };
                        match (exprs.first().and_then(|e| self.items(e)), size) {
                            (Some(items), Some(0)) => M::list(vec![M::list(items)]),
                            (Some(items), Some(k)) => {
                                M::list(items.chunks(k).map(|c| M::list(c.to_vec())).collect())
                            }
                            _ => M::Whole,
                        }
                    }
                    "setproduct" => {
                        match exprs
                            .iter()
                            .map(|e| self.items(e))
                            .collect::<Option<Vec<_>>>()
                        {
                            Some(sets) => {
                                let mut product: Vec<Vec<M>> = vec![Vec::new()];
                                for set in &sets {
                                    product = product
                                        .into_iter()
                                        .flat_map(|p| {
                                            set.iter().map(move |m| {
                                                let mut p = p.clone();
                                                p.push(m.clone());
                                                p
                                            })
                                        })
                                        .collect();
                                }
                                M::list(product.into_iter().map(M::list).collect())
                            }
                            None => M::Whole,
                        }
                    }
                    // Any other function (`toset` included: set elements cannot hold marks)
                    // marks its result, as OpenTofu does for marks it does not keep apart.
                    _ => M::Whole,
                }
            }
            // Either branch marks the result, whatever the condition picks (as in OpenTofu).
            Expression::Conditional {
                condition,
                true_val,
                false_val,
            } => match self.mark(condition).deep() {
                true => M::Whole,
                false => self.mark(true_val).join(&self.mark(false_val)),
            },
            Expression::ForExpr {
                collection,
                key_var,
                val_var,
                key_expr,
                value_expr,
                condition,
                grouping,
            } => {
                let entries: Vec<(Option<Const>, M)> = match self.mark(collection) {
                    M::Whole => return M::Whole,
                    M::Obj(m) => m
                        .into_iter()
                        .map(|(k, v)| (Some(Const::Str(k)), v))
                        .collect(),
                    M::List(v) => v
                        .into_iter()
                        .enumerate()
                        .map(|(i, v)| (Some(Const::Num(i.to_string())), v))
                        .collect(),
                    m => vec![(None, m.any())],
                };
                // An entry is left out by a condition on its key only where the configuration
                // shows every key: a literal object (no computed keys) or tuple. Elsewhere the
                // value may have keys it does not show (a merge, a variable, a resource's
                // computed attributes), for which the condition may hold.
                let keys_known = self.keys_known(collection);
                let (mut result, mut keyed) = (M::Clean, false);
                for (key, val) in entries {
                    // Keys of a collection that is not itself marked are not marked.
                    if let Some(k) = key_var {
                        self.bound.push((k.clone(), M::Clean));
                    }
                    self.bound.push((val_var.clone(), val));
                    let skip = match (key_var, &key, condition) {
                        (Some(k), Some(v), Some(c)) if keys_known => {
                            fold(c, k, v) == Some(Const::Bool(false))
                        }
                        _ => false,
                    };
                    if !skip {
                        // A marked condition or key marks the whole result.
                        keyed |= condition
                            .iter()
                            .chain(key_expr)
                            .any(|e| self.mark(e).deep());
                        result = result.join(&self.mark(value_expr));
                    }
                    self.bound
                        .truncate(self.bound.len() - 1 - key_var.is_some() as usize);
                }
                match (keyed, key_expr.is_some()) {
                    (true, _) => M::Whole,
                    // `k => v...` groups values into a list per key.
                    (false, true) if *grouping => M::map(M::elems(result)),
                    (false, true) => M::map(result),
                    (false, false) => M::elems(result),
                }
            }
            Expression::Template(parts) => whole(
                parts
                    .iter()
                    .flat_map(TemplatePart::expressions)
                    .any(|e| self.mark(e).deep()),
            ),
            Expression::DynamicBlocks {
                for_each, content, ..
            } => whole(self.mark(for_each).deep() || self.mark(content).deep()),
            Expression::Index { collection, key } => {
                if self.mark(key).deep() {
                    return M::Whole;
                }
                let c = self.mark(collection);
                match constant(key) {
                    Some(Const::Str(k) | Const::Num(k)) => c.get(&k),
                    _ => c.any(),
                }
            }
            Expression::GetAttr { object, name } => self.mark(object).get(name),
            Expression::BinaryOp { left, right, .. } => {
                whole(self.mark(left).deep() || self.mark(right).deep())
            }
            Expression::UnaryOp { operand, .. } => whole(self.mark(operand).deep()),
            Expression::Splat { source, each } => {
                M::elems(splat_element(self.mark(source)).join(&self.mark(each)))
            }
        }
    }

    /// The marks inside `e`'s value, under a mark on the whole value (what `nonsensitive` leaves).
    /// Where the configuration does not show them, the whole value stays marked.
    fn inner(&mut self, e: &Expression) -> M {
        match e {
            Expression::FunctionCall {
                name,
                args,
                expand_last: false,
            } => match (name.strip_prefix("core::").unwrap_or(name), args.as_slice()) {
                // Both marks are on the value itself.
                ("sensitive" | "nonsensitive", [x]) => match self.mark(x) {
                    M::Whole => self.inner(x),
                    m => m,
                },
                // Functions that keep their arguments' structure: what is inside is not shown.
                (
                    "try" | "merge" | "tomap" | "tolist" | "toset" | "concat" | "flatten"
                    | "lookup" | "element" | "values" | "reverse" | "slice" | "one" | "zipmap"
                    | "coalesce" | "coalescelist" | "distinct" | "compact" | "chunklist"
                    | "setproduct" | "setunion" | "setintersection" | "setsubtract" | "transpose"
                    | "jsondecode" | "yamldecode" | "csvdecode",
                    _,
                ) => M::Whole,
                // Any other function marks only its result.
                _ => M::Clean,
            },
            // A `for` variable (which shadows `var`, `local`, ...) or `each.value`: what is
            // inside is not shown.
            Expression::Reference(p)
                if p[0] == "each" || self.bound.iter().any(|(n, _)| *n == p[0]) =>
            {
                M::Whole
            }
            // A sensitive variable or a schema-sensitive attribute is marked as a whole.
            Expression::Reference(p) if p[0] == "var" => M::Clean,
            Expression::Reference(p) if p[0] == "local" => {
                self.local(e, |s, x| s.inner(x)).unwrap_or(M::Whole)
            }
            // A resource or data source attribute: the schema's mark on it goes, the marks its
            // configuration gives stay (OpenTofu keeps them in state).
            Expression::Reference(p) => {
                let named = |i: usize| p.get(i).filter(|s| !s.starts_with('['));
                let (base, rest) = match (p[0].as_str(), named(1), named(2)) {
                    ("data", Some(t), Some(n)) => (format!("data.{t}.{n}"), &p[3..]),
                    ("data", ..) => return M::Clean,
                    (h, Some(n), _) => (format!("{h}.{n}"), &p[2..]),
                    _ => return M::Clean,
                };
                // A value `ignore_changes` keeps has its marks from state, not the configuration:
                // which of its parts are marked inside a whole mark is not known.
                let kept = rest.first().is_some_and(|attr| {
                    self.schema.get(&base).into_iter().flatten().any(|k| {
                        k.strip_prefix(KEPT_MARK)
                            .is_some_and(|k| path_steps(k).0 == attr.as_str())
                    })
                });
                match self.resource(&base, rest, false) {
                    M::Whole if kept => M::Whole,
                    // Marked as a whole by its configuration: what is inside that value.
                    M::Whole => match (self.configs.get(&base).copied(), rest) {
                        (Some(c), [attr]) if c.count.is_none() && c.for_each.is_none() => {
                            match c.attributes.get(attr) {
                                // The caller's `for` variables do not reach that configuration.
                                Some(x) => self.scoped(M::Clean, |s| s.inner(x)),
                                None => M::Whole,
                            }
                        }
                        _ => M::Whole,
                    },
                    m => m,
                }
            }
            Expression::Template(_) | Expression::BinaryOp { .. } | Expression::UnaryOp { .. } => {
                M::Clean
            }
            Expression::Conditional {
                true_val,
                false_val,
                ..
            } => {
                let t = match self.mark(true_val) {
                    M::Whole => self.inner(true_val),
                    m => m,
                };
                let f = match self.mark(false_val) {
                    M::Whole => self.inner(false_val),
                    m => m,
                };
                t.join(&f)
            }
            _ => M::Whole,
        }
    }

    /// The element marks of list-valued `e`, when the configuration shows its length.
    fn items(&mut self, e: &Expression) -> Option<Vec<M>> {
        match e {
            Expression::Literal(Value::List(items)) => {
                Some(items.iter().map(|i| self.value(i)).collect())
            }
            Expression::FunctionCall {
                name,
                args,
                expand_last: false,
            } if name == "concat" => {
                let mut out = Vec::new();
                for a in args {
                    out.extend(self.items(a)?);
                }
                Some(out)
            }
            Expression::FunctionCall {
                name,
                args,
                expand_last: false,
            } if name == "flatten" && args.len() == 1 => self.flat(&args[0]),
            e => self.local(e, |s, e| s.items(e))?,
        }
    }

    /// Whether the configuration shows every key or position of `e`'s value: a literal object
    /// without computed keys, a tuple, or a local that is one.
    fn keys_known(&mut self, e: &Expression) -> bool {
        match e {
            Expression::Literal(Value::Map(entries)) => entries
                .iter()
                .all(|(k, _)| !k.contains("${") && !k.contains("%{")),
            Expression::Literal(Value::List(_)) => true,
            e => self.local(e, |s, x| s.keys_known(x)).unwrap_or(false),
        }
    }

    /// The marks of map-valued `e` by key, when the configuration shows its keys.
    fn entries(&mut self, e: &Expression) -> Option<BTreeMap<String, M>> {
        match e {
            Expression::Literal(Value::Map(entries)) => {
                let mut out: BTreeMap<String, M> = BTreeMap::new();
                for (k, v) in entries {
                    if k.contains("${") || k.contains("%{") {
                        return None;
                    }
                    let m = self.value(v);
                    insert_joined(&mut out, nfc(k), m);
                }
                Some(out)
            }
            e => self.local(e, |s, e| s.entries(e))?,
        }
    }

    /// The keys list-valued `e` holds, when the configuration shows them as strings.
    fn keys(&mut self, e: &Expression) -> Option<Vec<String>> {
        match e {
            Expression::Literal(Value::List(items)) => {
                items.iter().map(|i| i.as_str().map(nfc)).collect()
            }
            e => self.local(e, |s, e| s.keys(e))?,
        }
    }

    /// The element marks of `flatten(e)`, when the configuration shows which elements are
    /// lists and how long they are.
    fn flat(&mut self, e: &Expression) -> Option<Vec<M>> {
        match e {
            Expression::Literal(Value::List(items)) => {
                let mut out = Vec::new();
                for i in items {
                    match i {
                        Value::List(_) => out.extend(self.flat(&Expression::Literal(i.clone()))?),
                        Value::Expr(e) if self.single(e) => out.push(self.mark(e)),
                        Value::Expr(e) => out.extend(self.flat(e)?),
                        v => out.push(self.value(v)),
                    }
                }
                Some(out)
            }
            e => self.local(e, |s, e| s.flat(e))?,
        }
    }

    /// Whether `e` is known not to be a list (so `flatten` keeps it as one element).
    fn single(&mut self, e: &Expression) -> bool {
        match e {
            Expression::Literal(Value::Expr(e)) => self.single(e),
            Expression::Literal(v) => !matches!(v, Value::List(_)),
            Expression::Template(_) | Expression::BinaryOp { .. } | Expression::UnaryOp { .. } => {
                true
            }
            Expression::Reference(p)
                if p.len() == 2 && p[0] == "var" && !self.bound.iter().any(|(n, _)| n == "var") =>
            {
                self.vars.get(&p[1]).is_some_and(|v| {
                    !matches!(
                        v.unmarked(),
                        crate::cty::Value::List(..)
                            | crate::cty::Value::Set(..)
                            | crate::cty::Value::Tuple(_)
                    )
                })
            }
            e => self.local(e, |s, e| s.single(e)).unwrap_or(false),
        }
    }

    /// `f` on the expression of the local `e` names (`local.NAME` exactly), if any.
    fn local<T>(
        &mut self,
        e: &Expression,
        f: impl FnOnce(&mut Self, &Expression) -> T,
    ) -> Option<T> {
        let Expression::Reference(p) = e else {
            return None;
        };
        let [head, n] = p.as_slice() else {
            return None;
        };
        let expr = self
            .workspace
            .locals
            .get(n.as_str())
            .filter(|_| head == "local")?;
        let key = format!("local.{n}");
        if self.bound.iter().any(|(b, _)| b == head) || !self.visiting.insert(key.clone()) {
            return None;
        }
        let out = self.scoped(M::Clean, |s| f(s, expr));
        self.visiting.remove(&key);
        Some(out)
    }

    fn value(&mut self, v: &Value) -> M {
        match v {
            Value::Expr(e) => self.mark(e),
            Value::List(items) => M::list(items.iter().map(|i| self.value(i)).collect()),
            Value::Map(entries) => {
                let mut m = BTreeMap::new();
                let mut dynamic = false;
                for (k, v) in entries {
                    // Map keys may be templates (`"${var.k}" = ...`).
                    if k.contains("${") || k.contains("%{") {
                        dynamic = true;
                        if crate::hcl::parser::parse_template(k).is_ok_and(|e| self.mark(&e).deep())
                        {
                            return M::Whole;
                        }
                    }
                    let mv = self.value(v);
                    insert_joined(&mut m, nfc(k), mv);
                }
                match dynamic {
                    true => M::map(M::obj(m).any()),
                    false => M::obj(m),
                }
            }
            _ => M::Clean,
        }
    }

    fn reference(&mut self, parts: &[String]) -> M {
        // Index expressions inside the path: var.m[var.key]
        let index_marked = parts
            .iter()
            .filter(|p| p.starts_with('[') && p.len() > 2 && *p != "[*]")
            .any(|p| {
                crate::hcl::parser::parse_expression_str(&p[1..p.len() - 1])
                    .is_ok_and(|e| self.mark(&e).deep())
            });
        if index_marked {
            return M::Whole;
        }
        let name = |i: usize| parts.get(i).filter(|p| !p.starts_with('['));
        if let Some((_, m)) = self.bound.iter().rev().find(|(n, _)| *n == parts[0]) {
            return steps(m.clone(), &parts[1..]);
        }
        match parts[0].as_str() {
            "var" => {
                let marked = name(1).is_some_and(|n| self.sensitive_vars.contains(n.as_str()));
                whole(marked)
            }
            "each" => match name(1).map(String::as_str) {
                Some("value") => steps(self.each.clone(), &parts[2..]),
                _ => M::Clean,
            },
            "local" => {
                let Some(n) = name(1) else { return M::Clean };
                let m = match self.locals.get(n.as_str()) {
                    Some(m) => m.clone(),
                    None => {
                        let Some(e) = self.workspace.locals.get(n.as_str()) else {
                            return M::Clean;
                        };
                        let key = format!("local.{n}");
                        if !self.visiting.insert(key.clone()) {
                            return M::Clean;
                        }
                        let m = self.scoped(M::Clean, |s| s.mark(e));
                        self.visiting.remove(&key);
                        self.locals.insert(n.clone(), m.clone());
                        m
                    }
                };
                steps(m, &parts[2..])
            }
            "data" => match (name(1), name(2)) {
                (Some(t), Some(n)) => self.resource(&format!("data.{t}.{n}"), &parts[3..], true),
                _ => M::Clean,
            },
            head => match name(1) {
                Some(n) => self.resource(&format!("{head}.{n}"), &parts[2..], true),
                None => M::Clean,
            },
        }
    }

    /// The marks of `base` followed by `rest`, with its own schema's marks or without.
    fn resource(&mut self, base: &str, rest: &[String], with_schema: bool) -> M {
        let Some(config) = self.configs.get(base).copied() else {
            return M::Clean;
        };
        if config.count.is_none() && config.for_each.is_none() {
            return steps(self.instance(base, None, with_schema), rest);
        }
        // The instance key first; without one, the collection of instances (a map for
        // `for_each`, a list for `count`).
        let all = |m: M| match config.for_each.is_some() {
            true => M::map(m),
            false => M::elems(m),
        };
        match rest.first().map(String::as_str) {
            Some("[*]") | None => steps(all(self.instance(base, None, with_schema)), rest),
            Some(p) if p.starts_with('[') => {
                let key = crate::hcl::parser::parse_expression_str(&p[1..p.len() - 1])
                    .ok()
                    .and_then(|e| constant(&e));
                let m = match key {
                    Some(Const::Str(k) | Const::Num(k)) if config.for_each.is_some() => {
                        self.instance(base, Some(&k), with_schema)
                    }
                    _ => self.instance(base, None, with_schema),
                };
                steps(m, &rest[1..])
            }
            Some(_) => steps(all(self.instance(base, None, with_schema)), rest),
        }
    }
}

/// The marks of any element of `flatten(m)`.
fn flat_any(m: &M) -> M {
    match m {
        M::List(v) => v.iter().fold(M::Clean, |a, b| a.join(&flat_any(b))),
        M::Elems(m) => flat_any(m),
        m => m.clone(),
    }
}

fn whole(marked: bool) -> M {
    match marked {
        true => M::Whole,
        false => M::Clean,
    }
}

/// The marks of a value marked only at `steps` (map keys and list positions) below it.
fn at_path(steps: &[serde_json::Value]) -> M {
    let Some((first, rest)) = steps.split_first() else {
        return M::Whole;
    };
    let m = at_path(rest);
    match first {
        serde_json::Value::String(k) => M::Obj(BTreeMap::from([(k.clone(), m)])),
        n => match n.as_u64() {
            Some(i) => M::List((0..i).map(|_| M::Clean).chain([m]).collect()),
            None => M::Whole,
        },
    }
}

/// The marks of an element of a splat over a value marked `m`: any element of a list, or the
/// value itself when it is not a list (a resource without `count`/`for_each`, an object or map),
/// which the splat makes the only element.
fn splat_element(m: M) -> M {
    match m {
        M::Obj(_) | M::Map(_) => m,
        m => m.any(),
    }
}

/// Follows reference parts (names and `[...]` indexes) into `m`.
fn steps(mut m: M, parts: &[String]) -> M {
    for (i, p) in parts.iter().enumerate() {
        if m == M::Clean || m == M::Whole {
            break;
        }
        if p == "[*]" {
            return M::elems(steps(splat_element(m), &parts[i + 1..]));
        }
        m = match p.strip_prefix('[').and_then(|p| p.strip_suffix(']')) {
            Some(index) => match crate::hcl::parser::parse_expression_str(index)
                .ok()
                .and_then(|e| constant(&e))
            {
                Some(Const::Str(k) | Const::Num(k)) => m.get(&k),
                _ => m.any(),
            },
            None => m.get(p),
        };
    }
    m
}

/// `s` in Unicode NFC: values hold their strings and keys so (`eval.rs`), and marks must name
/// the same keys.
fn nfc(s: &str) -> String {
    use unicode_normalization::UnicodeNormalization;
    s.nfc().collect()
}

/// Two keys that are one after normalization: the later one wins, as its value does.
fn insert_joined(m: &mut BTreeMap<String, M>, k: String, v: M) {
    m.insert(k, v);
}

fn constant(e: &Expression) -> Option<Const> {
    match e {
        Expression::Literal(Value::String(s)) => Some(Const::Str(nfc(s))),
        Expression::Literal(Value::Int(n)) => Some(Const::Num(n.to_string())),
        Expression::Literal(Value::Bool(b)) => Some(Const::Bool(*b)),
        _ => None,
    }
}

/// The constant value of a `for` condition when the key variable `k` is `key`, if it only
/// compares the key with constants.
fn fold(e: &Expression, k: &str, key: &Const) -> Option<Const> {
    let value = |e: &Expression| match e {
        Expression::Reference(p) if p.len() == 1 && p[0] == k => Some(key.clone()),
        e => fold(e, k, key),
    };
    match e {
        Expression::BinaryOp { op, left, right } => {
            let (l, r) = (value(left)?, value(right)?);
            match (op, l, r) {
                // Values of different types are never equal; leave those unfolded.
                (BinOp::Eq, Const::Str(a), Const::Str(b)) => Some(Const::Bool(a == b)),
                (BinOp::Eq, Const::Num(a), Const::Num(b)) => Some(Const::Bool(a == b)),
                (BinOp::NotEq, Const::Str(a), Const::Str(b)) => Some(Const::Bool(a != b)),
                (BinOp::NotEq, Const::Num(a), Const::Num(b)) => Some(Const::Bool(a != b)),
                (BinOp::And, Const::Bool(a), Const::Bool(b)) => Some(Const::Bool(a && b)),
                (BinOp::Or, Const::Bool(a), Const::Bool(b)) => Some(Const::Bool(a || b)),
                _ => None,
            }
        }
        Expression::UnaryOp {
            op: UnaryOp::Not,
            operand,
        } => match value(operand)? {
            Const::Bool(b) => Some(Const::Bool(!b)),
            _ => None,
        },
        e => constant(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_round_trip() {
        let mut out = Vec::new();
        let mut inner = BTreeMap::new();
        inner.insert("a\"]b".to_string(), M::Whole);
        M::List(vec![M::Clean, M::Obj(inner)]).paths("t", &mut out);
        assert_eq!(out, [r#"t[1]["a\"]b"]"#]);
        let (top, steps) = path_steps(&out[0]);
        assert_eq!(top, "t");
        assert_eq!(
            steps.unwrap(),
            [serde_json::json!(1), serde_json::json!("a\"]b")]
        );
        let mut state = serde_json::json!({"t": [0, {"a\"]b": "s", "c": "p"}], "u": "x"});
        mask(&mut state, &out, &serde_json::Value::Null);
        assert_eq!(
            state,
            serde_json::json!({"t": [0, {"a\"]b": null, "c": "p"}], "u": "x"})
        );
        // Old top-level marks and paths not found count as the whole attribute.
        mask(
            &mut state,
            &["u".into(), "t[\"zz\"]".into()],
            &serde_json::Value::Null,
        );
        assert_eq!(state, serde_json::json!({"t": null, "u": null}));
    }

    /// A block's leaf mark masks only that leaf in each state: a state with fewer blocks
    /// (one added or removed) or a block not yet known is left as it is, not masked whole.
    #[test]
    fn missing_elements_are_not_masked_whole() {
        let marks = [r#"d[0]["k"]"#.to_string(), r#"d[1]["k"]"#.to_string()];
        let m = serde_json::Value::from("*");
        let mut one = serde_json::json!({"d": [{"k": "s", "src": "a"}]});
        let mut strict = one.clone();
        mask_leaves(&mut one, &marks, &m);
        assert_eq!(one, serde_json::json!({"d": [{"k": "*", "src": "a"}]}));
        // `mask` (history, `state show`) still masks the whole attribute.
        mask(&mut strict, &marks, &m);
        assert_eq!(strict, serde_json::json!({"d": "*"}));
        let unknown = crate::executor::unknown::UNKNOWN_SENTINEL;
        let mut later = serde_json::json!({ "d": unknown });
        mask_leaves(&mut later, &marks, &m);
        assert_eq!(later, serde_json::json!({ "d": unknown }));
        let mut no_key = serde_json::json!({"d": [{"src": "a"}]});
        mask_leaves(&mut no_key, &marks, &m);
        assert_eq!(no_key, serde_json::json!({"d": [{"src": "a"}]}));
    }
}
