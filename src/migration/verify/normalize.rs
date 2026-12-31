//! The normalizer of plan JSON, one profile per reference minor (design 0010, 8.2).
//!
//! Removed or made canonical: `timestamp`, `terraform_version` and `format_version` (kept in
//! [`Recorded`]), the order of set elements (from the provider schemas), of child modules and of
//! resource changes (keyed by address and deposed key), the registry host of `provider_name`, and
//! the encoding of `after_unknown`, `before_sensitive` and `after_sensitive` (paths, not trees).
//! Never touched: actions, `action_reason`, `replace_paths` (a set), `before`, `after`, output
//! changes and schema versions.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// A step of a path: an attribute name or map key, or an element index.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Seg {
    Index(u64),
    Name(String),
}

/// A path into a value; `"*"` stands for any element of a set.
pub type Path = Vec<Seg>;

/// One profile per reference minor. 1.12's plan JSON has 1.11's shape, so both apply the same
/// rules; a rule one minor needs goes behind its profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Profile {
    V1_11,
    V1_12,
}

impl Profile {
    /// The profile named `1.11` or `1.12` (see `reference::profile`).
    pub fn parse(name: &str) -> Option<Profile> {
        match name {
            "1.11" => Some(Profile::V1_11),
            "1.12" => Some(Profile::V1_12),
            _ => None,
        }
    }
}

/// The attribute paths whose values are sets, per resource kind (`managed.aws_s3_bucket`,
/// `data.aws_iam_policy_document`): names, and `"*"` for an element of a list, set or map.
pub type SetPaths = BTreeMap<String, Vec<Vec<String>>>;

/// The fields removed from the plan, recorded in the report.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Recorded {
    pub format_version: Option<String>,
    pub terraform_version: Option<String>,
    pub timestamp: Option<String>,
}

/// A change, as compared.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Change {
    pub actions: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub action_reason: Option<String>,
    /// Sorted, without repeats.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub replace_paths: Vec<Value>,
    pub before: Value,
    pub after: Value,
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub after_unknown: BTreeSet<Path>,
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub before_sensitive: BTreeSet<Path>,
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub after_sensitive: BTreeSet<Path>,
}

/// A resource change or drift entry.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct ResourceChange {
    pub address: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deposed: Option<String>,
    /// `managed` or `data`.
    pub mode: String,
    #[serde(rename = "type")]
    pub kind: String,
    /// Without its registry host.
    pub provider_name: String,
    pub change: Change,
}

/// A resource's schema version where the plan names it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct SchemaVersions {
    pub planned: Option<u64>,
    pub prior: Option<u64>,
}

/// A plan, normalized.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct Normalized {
    /// By [`key`] (address, deposed key).
    pub resource_changes: BTreeMap<String, ResourceChange>,
    pub resource_drift: BTreeMap<String, ResourceChange>,
    pub output_changes: BTreeMap<String, Change>,
    pub schema_versions: BTreeMap<String, SchemaVersions>,
    pub errored: bool,
    /// Not compared: what refresh read for each address (`prior_state`), to tell a refreshed
    /// value that moved from a real difference.
    #[serde(skip)]
    pub prior_values: BTreeMap<String, Value>,
    /// Not compared: the values of sensitive root variables, never printed.
    #[serde(skip)]
    pub sensitive_values: BTreeSet<String>,
    #[serde(skip)]
    pub recorded: Recorded,
}

/// The key of a resource change: its address, and ` (deposed <key>)` for a deposed object.
pub fn key(address: &str, deposed: Option<&str>) -> String {
    match deposed {
        Some(d) => format!("{address} (deposed {d})"),
        None => address.to_string(),
    }
}

/// `plan` (`show -json` of a saved plan) normalized with `profile`'s rules; `sets` names the
/// set-typed attributes (none known: elements keep their order).
pub fn normalize(plan: &Value, profile: Profile, sets: &SetPaths) -> Normalized {
    let _ = profile;
    let text = |k: &str| plan.get(k).and_then(Value::as_str).map(String::from);
    let mut out = Normalized {
        errored: plan
            .get("errored")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        recorded: Recorded {
            format_version: text("format_version"),
            terraform_version: text("terraform_version"),
            timestamp: text("timestamp"),
        },
        ..Normalized::default()
    };
    for (field, into) in [
        ("resource_changes", &mut out.resource_changes),
        ("resource_drift", &mut out.resource_drift),
    ] {
        for rc in plan
            .get(field)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let r = resource_change(rc, sets);
            into.insert(key(&r.address, r.deposed.as_deref()), r);
        }
    }
    if let Some(outputs) = plan.get("output_changes").and_then(Value::as_object) {
        for (name, oc) in outputs {
            let change = change(oc.get("change").unwrap_or(oc), &[]);
            out.output_changes.insert(name.clone(), change);
        }
    }
    let planned = plan.pointer("/planned_values/root_module");
    walk_module(planned, &mut |r| {
        let v = r.get("schema_version").and_then(Value::as_u64);
        if let Some(addr) = r.get("address").and_then(Value::as_str) {
            out.schema_versions.entry(addr.into()).or_default().planned = v;
        }
    });
    let prior = plan.pointer("/prior_state/values/root_module");
    walk_module(prior, &mut |r| {
        let Some(addr) = r.get("address").and_then(Value::as_str) else {
            return;
        };
        let k = key(addr, r.get("deposed_key").and_then(Value::as_str));
        if r.get("deposed_key").is_none() {
            let v = r.get("schema_version").and_then(Value::as_u64);
            out.schema_versions.entry(addr.into()).or_default().prior = v;
        }
        let pattern = set_pattern(r, sets);
        let mut values = r.get("values").cloned().unwrap_or(Value::Null);
        sort_sets(&mut values, pattern, &mut Vec::new());
        out.prior_values.insert(k, values);
    });
    let vars = plan.pointer("/configuration/root_module/variables");
    for (name, v) in vars.and_then(Value::as_object).into_iter().flatten() {
        if v.get("sensitive").and_then(Value::as_bool) != Some(true) {
            continue;
        }
        match plan.pointer(&format!("/variables/{}/value", pointer_escape(name))) {
            Some(Value::String(s)) if !s.is_empty() => {
                out.sensitive_values.insert(s.clone());
            }
            Some(Value::Null) | None => {}
            Some(other) => {
                out.sensitive_values.insert(other.to_string());
            }
        }
    }
    out
}

fn pointer_escape(s: &str) -> String {
    s.replace('~', "~0").replace('/', "~1")
}

/// Each resource of a module tree (`planned_values.root_module`, `prior_state.values.root_module`).
fn walk_module(module: Option<&Value>, f: &mut impl FnMut(&Value)) {
    let Some(m) = module else { return };
    for r in m
        .get("resources")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        f(r);
    }
    for c in m
        .get("child_modules")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        walk_module(Some(c), f);
    }
}

/// The set paths of `r`'s kind (`mode` and `type`).
fn set_pattern<'a>(r: &Value, sets: &'a SetPaths) -> &'a [Vec<String>] {
    let mode = r.get("mode").and_then(Value::as_str).unwrap_or("managed");
    let kind = r.get("type").and_then(Value::as_str).unwrap_or_default();
    sets.get(&format!("{mode}.{kind}"))
        .map(Vec::as_slice)
        .unwrap_or(&[])
}

fn resource_change(rc: &Value, sets: &SetPaths) -> ResourceChange {
    let s = |k: &str| {
        rc.get(k)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    };
    let provider = s("provider_name");
    let provider = ["registry.opentofu.org/", "registry.terraform.io/"]
        .iter()
        .find_map(|h| provider.strip_prefix(h))
        .map_or(provider.clone(), String::from);
    let pattern = set_pattern(rc, sets);
    let mut change = change(rc.get("change").unwrap_or(&Value::Null), pattern);
    // A resource change names its reason beside `change`, not in it.
    change.action_reason = rc
        .get("action_reason")
        .and_then(Value::as_str)
        .map(String::from);
    ResourceChange {
        address: s("address"),
        deposed: rc.get("deposed").and_then(Value::as_str).map(String::from),
        mode: s("mode"),
        kind: s("type"),
        provider_name: provider,
        change,
    }
}

fn change(c: &Value, sets: &[Vec<String>]) -> Change {
    let mut before = c.get("before").cloned().unwrap_or(Value::Null);
    let mut after = c.get("after").cloned().unwrap_or(Value::Null);
    sort_sets(&mut before, sets, &mut Vec::new());
    sort_sets(&mut after, sets, &mut Vec::new());
    let mut replace_paths: Vec<Value> = (c.get("replace_paths").and_then(Value::as_array))
        .cloned()
        .unwrap_or_default();
    replace_paths.sort_by_key(|v| v.to_string());
    replace_paths.dedup();
    let marks = |k: &str| {
        let mut out = BTreeSet::new();
        if let Some(v) = c.get(k) {
            mark_paths(v, sets, &mut Vec::new(), &mut out);
        }
        out
    };
    Change {
        actions: (c
            .get("actions")
            .and_then(Value::as_array)
            .into_iter()
            .flatten())
        .filter_map(|a| a.as_str().map(String::from))
        .collect(),
        action_reason: None,
        replace_paths,
        before,
        after,
        after_unknown: marks("after_unknown"),
        before_sensitive: marks("before_sensitive"),
        after_sensitive: marks("after_sensitive"),
    }
}

/// Whether the value at `at` (names and indices) is a set by `sets`.
fn is_set(at: &[Seg], sets: &[Vec<String>]) -> bool {
    sets.iter().any(|p| {
        p.len() == at.len()
            && p.iter().zip(at).all(|(want, got)| match got {
                Seg::Name(s) => want == s,
                Seg::Index(_) => want == "*",
            })
    })
}

/// Sort the elements of each set in `v` by their canonical JSON, innermost first (so an outer
/// set compares its elements already sorted).
fn sort_sets(v: &mut Value, sets: &[Vec<String>], at: &mut Path) {
    if sets.is_empty() {
        return;
    }
    match v {
        Value::Object(m) => {
            for (k, child) in m.iter_mut() {
                at.push(Seg::Name(k.clone()));
                sort_sets(child, sets, at);
                at.pop();
            }
        }
        Value::Array(items) => {
            for (i, child) in items.iter_mut().enumerate() {
                at.push(Seg::Index(i as u64));
                sort_sets(child, sets, at);
                at.pop();
            }
            if is_set(at, sets) {
                items.sort_by_cached_key(|e| e.to_string());
            }
        }
        _ => {}
    }
}

/// The paths a mark tree (`after_unknown`, `*_sensitive`) marks `true`: `false`, `{}`, `[]` and
/// absent mark nothing. An index into a set is `"*"` (its elements were reordered).
fn mark_paths(v: &Value, sets: &[Vec<String>], at: &mut Path, out: &mut BTreeSet<Path>) {
    match v {
        Value::Bool(true) => {
            out.insert(at.clone());
        }
        Value::Object(m) => {
            for (k, child) in m {
                at.push(Seg::Name(k.clone()));
                mark_paths(child, sets, at, out);
                at.pop();
            }
        }
        Value::Array(items) => {
            let set = is_set(at, sets);
            for (i, child) in items.iter().enumerate() {
                at.push(match set {
                    true => Seg::Name("*".into()),
                    false => Seg::Index(i as u64),
                });
                mark_paths(child, sets, at, out);
                at.pop();
            }
        }
        _ => {}
    }
}

/// The set-typed attribute paths of every resource and data source in `tofu providers schema
/// -json`'s output.
pub fn set_paths(schemas: &Value) -> SetPaths {
    let mut out = SetPaths::new();
    let providers = schemas.get("provider_schemas").and_then(Value::as_object);
    for p in providers.into_iter().flat_map(|m| m.values()) {
        for (field, mode) in [
            ("resource_schemas", "managed"),
            ("data_source_schemas", "data"),
        ] {
            for (kind, s) in p
                .get(field)
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
            {
                let mut paths = Vec::new();
                if let Some(block) = s.get("block") {
                    block_sets(block, &mut Vec::new(), &mut paths);
                }
                if !paths.is_empty() {
                    out.insert(format!("{mode}.{kind}"), paths);
                }
            }
        }
    }
    out
}

fn block_sets(block: &Value, at: &mut Vec<String>, out: &mut Vec<Vec<String>>) {
    for (name, a) in block
        .get("attributes")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
    {
        at.push(name.clone());
        if let Some(t) = a.get("type") {
            type_sets(t, at, out);
        }
        if let Some(n) = a.get("nested_type") {
            let mode = n.get("nesting_mode").and_then(Value::as_str);
            nested(mode, n, at, out, |n, at, out| {
                for (name, a) in n
                    .get("attributes")
                    .and_then(Value::as_object)
                    .into_iter()
                    .flatten()
                {
                    at.push(name.clone());
                    if let Some(t) = a.get("type") {
                        type_sets(t, at, out);
                    }
                    at.pop();
                }
            });
        }
        at.pop();
    }
    for (name, b) in block
        .get("block_types")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
    {
        at.push(name.clone());
        let mode = b.get("nesting_mode").and_then(Value::as_str);
        if let Some(inner) = b.get("block") {
            nested(mode, inner, at, out, |inner, at, out| {
                block_sets(inner, at, out)
            });
        }
        at.pop();
    }
}

/// A nested block or attribute type of `mode` (`single`, `list`, `set`, `map`): its elements'
/// paths under `"*"` for a collection, the set itself recorded.
fn nested(
    mode: Option<&str>,
    inner: &Value,
    at: &mut Vec<String>,
    out: &mut Vec<Vec<String>>,
    each: impl Fn(&Value, &mut Vec<String>, &mut Vec<Vec<String>>),
) {
    match mode {
        Some("single") | Some("group") | None => each(inner, at, out),
        Some(m) => {
            if m == "set" {
                out.push(at.clone());
            }
            at.push("*".into());
            each(inner, at, out);
            at.pop();
        }
    }
}

/// The set paths in a cty type (`["set", "string"]`, `["object", {...}]`).
fn type_sets(t: &Value, at: &mut Vec<String>, out: &mut Vec<Vec<String>>) {
    let Some(parts) = t.as_array() else { return };
    match (parts.first().and_then(Value::as_str), parts.get(1)) {
        (Some(kind @ ("set" | "list" | "map")), Some(elem)) => {
            if kind == "set" {
                out.push(at.clone());
            }
            at.push("*".into());
            type_sets(elem, at, out);
            at.pop();
        }
        (Some("object"), Some(Value::Object(attrs))) => {
            for (name, t) in attrs {
                at.push(name.clone());
                type_sets(t, at, out);
                at.pop();
            }
        }
        (Some("tuple"), Some(Value::Array(elems))) => {
            for t in elems {
                at.push("*".into());
                type_sets(t, at, out);
                at.pop();
            }
        }
        _ => {}
    }
}
