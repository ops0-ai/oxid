//! Representation of values that are not known until apply ("(known after apply)").
//!
//! An unknown is a reserved JSON string. It survives serialization (saved plans,
//! JSON output) and cannot collide with a real provider value because it embeds
//! NUL bytes, which cty strings coming from providers never contain.
//! The provider codec maps it to/from the cty unknown msgpack extension.

use serde_json::Value;

/// The reserved string used to mark an unknown value.
pub const UNKNOWN_SENTINEL: &str = "\u{0}oxid:unknown\u{0}";

/// A fresh unknown value.
pub fn unknown() -> Value {
    Value::String(UNKNOWN_SENTINEL.to_string())
}

/// True if this value itself is unknown.
pub fn is_unknown(v: &Value) -> bool {
    matches!(v, Value::String(s) if s == UNKNOWN_SENTINEL)
}

/// True if this value or anything nested inside it is unknown.
pub fn contains_unknown(v: &Value) -> bool {
    match v {
        Value::Array(items) => items.iter().any(contains_unknown),
        Value::Object(map) => map.values().any(contains_unknown),
        other => is_unknown(other),
    }
}

/// Whether `now` agrees with `approved` wherever `approved` was known: an unknown in
/// `approved` matches anything, and so does a list or set holding one (a set's unknown
/// elements can merge, changing its length).
pub fn known_values_match(approved: &Value, now: &Value) -> bool {
    match (approved, now) {
        _ if is_unknown(approved) => true,
        (Value::Array(_), _) if contains_unknown(approved) => true,
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(k, v)| b.get(k).is_some_and(|w| known_values_match(v, w)))
        }
        _ => approved == now,
    }
}

/// Replace every unknown with null (Terraform JSON plan format puts unknowns in `after_unknown`).
pub fn strip_unknowns(v: &Value) -> Value {
    match v {
        Value::Array(items) => Value::Array(items.iter().map(strip_unknowns).collect()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), strip_unknowns(v)))
                .collect(),
        ),
        other if is_unknown(other) => Value::Null,
        other => other.clone(),
    }
}

/// Paths (dotted, `[i]` for list elements) of every unknown inside a value.
pub fn unknown_paths(v: &Value) -> Vec<String> {
    fn walk(v: &Value, path: String, out: &mut Vec<String>) {
        match v {
            Value::Array(items) => {
                for (i, item) in items.iter().enumerate() {
                    walk(item, format!("{}[{}]", path, i), out);
                }
            }
            Value::Object(map) => {
                for (k, item) in map {
                    let p = if path.is_empty() {
                        k.clone()
                    } else {
                        format!("{}.{}", path, k)
                    };
                    walk(item, p, out);
                }
            }
            other if is_unknown(other) => out.push(path),
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk(v, String::new(), &mut out);
    out
}
