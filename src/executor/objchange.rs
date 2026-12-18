//! Terraform's "proposed new state" (`objchange.ProposedNew`): what the configuration
//! asks for, with computed attributes the configuration leaves null carried over from
//! the prior state. Providers (especially plugin-framework ones) plan against this; sending
//! the bare config makes every computed attribute look changed, so they plan an update or
//! a replacement on every run.
//!
//! Protocol 6 nested attributes (an attribute with `nested_type`, `{"nesting", "attributes"}`)
//! are handled like blocks of the same nesting: the attributes inside them get the same
//! treatment, so computed values inside them are carried over too.

use crate::cty::json::is_null_json;
use serde_json::{Map, Value};

/// `block` is a schema block as JSON (`{"attributes": [...], "block_types": [...]}`),
/// `prior` and `config` are full objects (every schema key present).
pub fn proposed_new(block: &Value, prior: &Value, config: &Value) -> Value {
    let (Some(cfg), Some(prior)) = (config.as_object(), prior.as_object()) else {
        return config.clone();
    };
    let mut out = cfg.clone();

    for attr in list(block, "attributes") {
        let Some(name) = attr.get("name").and_then(Value::as_str) else {
            continue;
        };
        let computed = attr.get("computed").and_then(Value::as_bool) == Some(true);
        let c = cfg.get(name).unwrap_or(&Value::Null);
        let p = prior.get(name);
        if computed && is_null_json(c) {
            // An optional nested attribute removed from config stays removed when the prior
            // holds configured values (Terraform's optionalValueNotComputable).
            let optional = attr.get("optional").and_then(Value::as_bool) == Some(true);
            let removed = optional
                && nested_type(attr).is_some_and(|nt| {
                    has_configured_value(nesting(nt), nt, p.unwrap_or(&Value::Null))
                });
            if let Some(p) = p.filter(|_| !removed) {
                out.insert(name.to_string(), p.clone());
            }
        } else if let Some(nt) = nested_type(attr) {
            let v = proposed_nested(nesting(nt), nt, p.unwrap_or(&Value::Null), c);
            out.insert(name.to_string(), v);
        }
    }

    for bt in list(block, "block_types") {
        let Some(name) = bt.get("type_name").and_then(Value::as_str) else {
            continue;
        };
        let Some(c) = cfg.get(name) else { continue };
        let nested = bt.get("block").unwrap_or(&Value::Null);
        let p = prior.get(name).unwrap_or(&Value::Null);
        out.insert(name.to_string(), proposed_nested(nesting(bt), nested, p, c));
    }

    Value::Object(out)
}

/// ProposedNew for a nested block or nested attribute value with the given nesting mode.
fn proposed_nested(nesting: Option<i64>, nested: &Value, p: &Value, c: &Value) -> Value {
    match (nesting, c) {
        // LIST: pair elements by position
        (Some(2), Value::Array(items)) => Value::Array(
            items
                .iter()
                .enumerate()
                .map(|(i, ce)| proposed_new(nested, p.get(i).unwrap_or(&Value::Null), ce))
                .collect(),
        ),
        // SET: pair each config element with a prior one that has the same configurable values
        (Some(3), Value::Array(items)) => {
            let mut prior_items: Vec<&Value> =
                p.as_array().map(|a| a.iter().collect()).unwrap_or_default();
            Value::Array(
                items
                    .iter()
                    .map(|ce| {
                        match prior_items
                            .iter()
                            .position(|pe| same_config(nested, pe, ce))
                        {
                            Some(i) => proposed_new(nested, prior_items.remove(i), ce),
                            None => ce.clone(),
                        }
                    })
                    .collect(),
            )
        }
        // MAP: pair by key
        (Some(4), Value::Object(items)) => Value::Object(
            items
                .iter()
                .map(|(k, ce)| {
                    let pe = p.get(k).unwrap_or(&Value::Null);
                    (k.clone(), proposed_new(nested, pe, ce))
                })
                .collect::<Map<_, _>>(),
        ),
        // SINGLE / GROUP
        (_, Value::Object(_)) => proposed_new(nested, p, c),
        _ => c.clone(),
    }
}

/// A set element in config matches a prior element when every configured value is equal,
/// at every nesting level (computed values left null in config only exist in the prior).
fn same_config(block: &Value, prior: &Value, config: &Value) -> bool {
    let get = |v: &'_ Value, k: &str| v.get(k).cloned().unwrap_or(Value::Null);
    list(block, "attributes").iter().all(|a| {
        let name = a.get("name").and_then(Value::as_str).unwrap_or_default();
        let computed = a.get("computed").and_then(Value::as_bool) == Some(true);
        let c = get(config, name);
        (computed && is_null_json(&c))
            || match nested_type(a) {
                Some(nt) => same_nested(nesting(nt), nt, &get(prior, name), &c),
                None => c == get(prior, name),
            }
    }) && list(block, "block_types").iter().all(|bt| {
        let name = bt
            .get("type_name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let nested = bt.get("block").unwrap_or(&Value::Null);
        same_nested(nesting(bt), nested, &get(prior, name), &get(config, name))
    })
}

/// `same_config` for a nested block or nested attribute value.
fn same_nested(nesting: Option<i64>, nested: &Value, prior: &Value, config: &Value) -> bool {
    match (config, prior) {
        // shortcut: nested lists/sets are compared in order; a nested set the provider
        // reordered counts as different (falls back to the configured element).
        (Value::Array(c), Value::Array(p)) => {
            c.len() == p.len() && c.iter().zip(p).all(|(c, p)| same_config(nested, p, c))
        }
        (Value::Object(c), Value::Object(p)) if nesting == Some(4) => {
            c.len() == p.len()
                && c.iter()
                    .all(|(k, cv)| p.get(k).is_some_and(|pv| same_config(nested, pv, cv)))
        }
        (c @ Value::Object(_), p @ Value::Object(_)) => same_config(nested, p, c),
        (c, p) => c == p,
    }
}

/// Whether a nested attribute value holds a non-null value for any non-computed attribute
/// inside it, at any depth.
fn has_configured_value(mode: Option<i64>, nested: &Value, value: &Value) -> bool {
    let object = |obj: &Value| {
        list(nested, "attributes").iter().any(|a| {
            let name = a.get("name").and_then(Value::as_str).unwrap_or_default();
            let v = obj.get(name).unwrap_or(&Value::Null);
            match nested_type(a) {
                Some(nt) => has_configured_value(nesting(nt), nt, v),
                None => {
                    a.get("computed").and_then(Value::as_bool) != Some(true) && !is_null_json(v)
                }
            }
        })
    };
    match (mode, value) {
        (_, Value::Array(items)) => items.iter().any(object),
        (Some(4), Value::Object(items)) => items.values().any(object),
        (_, v @ Value::Object(_)) => object(v),
        _ => false,
    }
}

/// The `nested_type` (`{"nesting", "attributes"}`) of a protocol 6 nested attribute.
fn nested_type(attr: &Value) -> Option<&Value> {
    attr.get("nested_type").filter(|n| n.is_object())
}

fn nesting(v: &Value) -> Option<i64> {
    v.get("nesting").and_then(Value::as_i64)
}

/// Null LIST/SET/MAP blocks become empty collections, recursively. Terraform normalizes
/// legacy-SDK provider responses this way (`NormalizeObjectFromLegacySDK`); a null block
/// in prior state against an empty one in config is otherwise a diff on every plan.
pub fn normalize_blocks(block: &Value, value: Value) -> Value {
    let Value::Object(mut obj) = value else {
        return value;
    };
    for bt in list(block, "block_types") {
        let Some(name) = bt.get("type_name").and_then(Value::as_str) else {
            continue;
        };
        let nested = bt.get("block").unwrap_or(&Value::Null);
        let nesting = bt.get("nesting").and_then(Value::as_i64);
        let Some(v) = obj.get_mut(name) else { continue };
        *v = match (nesting, v.take()) {
            (Some(2 | 3), Value::Null) => Value::Array(vec![]),
            (Some(4), Value::Null) => Value::Object(Map::new()),
            (_, Value::Array(items)) => Value::Array(
                items
                    .into_iter()
                    .map(|e| normalize_blocks(nested, e))
                    .collect(),
            ),
            (Some(4), Value::Object(items)) => Value::Object(
                items
                    .into_iter()
                    .map(|(k, e)| (k, normalize_blocks(nested, e)))
                    .collect(),
            ),
            (_, other) => normalize_blocks(nested, other),
        };
    }
    Value::Object(obj)
}

/// Nulls every write-only attribute (`write_only` in the schema) in `value`, an object of the
/// schema `block`, also in nested blocks and nested attributes, and returns the paths (as
/// OpenTofu writes them, `.a.b[0].c`) of those that held a value. A provider must return them
/// null, and they are never stored (OpenTofu's `WriteOnlyPaths`).
pub fn take_write_only(block: &Value, value: &mut Value) -> Vec<String> {
    let mut held = Vec::new();
    take_write_only_at(block, value, "", &mut held);
    held
}

fn take_write_only_at(block: &Value, value: &mut Value, path: &str, held: &mut Vec<String>) {
    let Value::Object(obj) = value else { return };
    // Each element of a nested collection of `nesting` (2 list, 3 set, 4 map), with its path.
    // A list or set block written once is a bare object in a configuration: one element.
    fn each<'a>(v: &'a mut Value, path: &str, nesting: i64) -> Vec<(String, &'a mut Value)> {
        let wrapped = crate::cty::json::is_wrapped(v);
        match v {
            Value::Array(items) => (items.iter_mut().enumerate())
                .map(|(i, e)| (format!("{path}[{i}]"), e))
                .collect(),
            Value::Object(_) if nesting != 4 && !wrapped => vec![(format!("{path}[0]"), v)],
            Value::Object(items) if !wrapped => (items.iter_mut())
                .map(|(k, e)| (format!("{path}[{}]", Value::from(k.as_str())), e))
                .collect(),
            _ => vec![],
        }
    }
    for a in list(block, "attributes") {
        let Some(name) = a.get("name").and_then(Value::as_str) else {
            continue;
        };
        let Some(v) = obj.get_mut(name) else { continue };
        let at = format!("{path}.{name}");
        if a.get("write_only").and_then(Value::as_bool) == Some(true) {
            if !crate::cty::json::is_null_json(v) {
                held.push(at);
            }
            *v = Value::Null;
        } else if let Some(nested) = a.get("nested_type").filter(|n| !n.is_null()) {
            match nested.get("nesting").and_then(Value::as_i64) {
                Some(n @ 2..=4) => {
                    for (p, e) in each(v, &at, n) {
                        take_write_only_at(nested, e, &p, held);
                    }
                }
                _ => take_write_only_at(nested, v, &at, held),
            }
        }
    }
    for bt in list(block, "block_types") {
        let Some(name) = bt.get("type_name").and_then(Value::as_str) else {
            continue;
        };
        let nested = bt.get("block").unwrap_or(&Value::Null);
        let Some(v) = obj.get_mut(name) else { continue };
        let at = format!("{path}.{name}");
        match bt.get("nesting").and_then(Value::as_i64) {
            Some(n @ 2..=4) => {
                for (p, e) in each(v, &at, n) {
                    take_write_only_at(nested, e, &p, held);
                }
            }
            _ => take_write_only_at(nested, v, &at, held),
        }
    }
}

/// The top-level write-only attributes of the schema `block`.
pub fn write_only_names(block: &Value) -> Vec<String> {
    (list(block, "attributes").iter())
        .filter(|a| a.get("write_only").and_then(Value::as_bool) == Some(true))
        .filter_map(|a| a.get("name").and_then(Value::as_str).map(String::from))
        .collect()
}

fn list<'a>(block: &'a Value, key: &str) -> &'a [Value] {
    block
        .get(key)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default()
}
