//! Representation of values that are not known until apply ("(known after apply)").
//!
//! An unknown is a reserved JSON string. It survives serialization (saved plans,
//! JSON output) and cannot collide with a real provider value because it embeds
//! NUL bytes, which cty strings coming from providers never contain.
//! The provider codec maps it to/from the cty unknown msgpack extension.

use serde_json::Value;

use crate::cty::json::wrapped_json;
pub use crate::cty::json::UNKNOWN_SENTINEL;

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
    // Dynamic values (written with their type) by their values; the types must agree where
    // the approved one is wholly known (an unknown part may be of no type yet).
    let (wa, wn) = (wrapped_json(approved), wrapped_json(now));
    if wa.is_some() || wn.is_some() {
        let (approved, now) = (
            wa.as_ref().map_or(approved, |w| w.1),
            wn.as_ref().map_or(now, |w| w.1),
        );
        if let (Some((ta, _)), Some((tn, _))) = (&wa, &wn) {
            if !ta.has_dynamic() && ta != tn {
                return false;
            }
        }
        return known_values_match(approved, now);
    }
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

/// [`known_values_match`] for the attribute or nested block `name` of a schema block
/// (`{"attributes", "block_types"}`), guided by its type, as Terraform's `AssertObjectCompatible`:
/// lists and tuples element by element, so an unknown in one element does not let the others
/// change; sets both ways (each approved element matches one now and each element now matches
/// an approved one, as unknown elements can merge once known). A null or unknown list, set or
/// map nested block is not compared, as in Terraform.
pub fn known_attr_matches(block: &Value, name: &str, approved: &Value, now: &Value) -> bool {
    let find = |key: &str, field: &str| {
        block
            .get(key)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .find(|x| x.get(field).and_then(Value::as_str) == Some(name))
    };
    if let Some(attr) = find("attributes", "name") {
        return match attr.get("nested_type").filter(|n| n.is_object()) {
            Some(nt) => nested_match(nt, nt, approved, now),
            None => typed_match(attr.get("type").unwrap_or(&Value::Null), approved, now),
        };
    }
    if let Some(bt) = find("block_types", "type_name") {
        let collection = matches!(bt.get("nesting").and_then(Value::as_i64), Some(2..=4));
        if collection && (approved.is_null() || now.is_null() || is_unknown(now)) {
            return true;
        }
        let nested = bt.get("block").unwrap_or(&Value::Null);
        return nested_match(bt, nested, approved, now);
    }
    known_values_match(approved, now)
}

/// An object of schema block `block`, attribute by attribute.
fn block_match(block: &Value, approved: &Value, now: &Value) -> bool {
    match (approved, now) {
        _ if is_unknown(approved) => true,
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(k, v)| b.get(k).is_some_and(|w| known_attr_matches(block, k, v, w)))
        }
        _ => known_values_match(approved, now),
    }
}

/// A nested block or nested attribute (`nesting` in `mode`: 1 single, 2 list, 3 set, 4 map,
/// 5 group) whose objects follow `block`.
fn nested_match(mode: &Value, block: &Value, approved: &Value, now: &Value) -> bool {
    match (mode.get("nesting").and_then(Value::as_i64), approved, now) {
        _ if is_unknown(approved) => true,
        (Some(2), Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(x, y)| block_match(block, x, y))
        }
        (Some(4), Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(k, v)| b.get(k).is_some_and(|w| block_match(block, v, w)))
        }
        (Some(3), Value::Array(a), Value::Array(b)) => {
            set_match(a, b, |x, y| block_match(block, x, y))
        }
        (Some(1 | 5), Value::Object(_), Value::Object(_)) => block_match(block, approved, now),
        // A list or set holding an unknown is no wildcard for another shape.
        (Some(2 | 3), Value::Array(_), _) => false,
        _ => known_values_match(approved, now),
    }
}

/// A value of cty type `ty` (`"string"`, `["list", t]`, `["set", t]`, `["map", t]`,
/// `["object", {..}]`, `["tuple", [..]]`, `"dynamic"`).
fn typed_match(ty: &Value, approved: &Value, now: &Value) -> bool {
    let kind = ty.get(0).and_then(Value::as_str);
    match (kind, ty.get(1), approved, now) {
        _ if is_unknown(approved) => true,
        (Some("list"), Some(t), Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(x, y)| typed_match(t, x, y))
        }
        (Some("tuple"), Some(Value::Array(ts)), Value::Array(a), Value::Array(b)) => {
            a.len() == b.len()
                && a.len() == ts.len()
                && ts
                    .iter()
                    .zip(a.iter().zip(b))
                    .all(|(t, (x, y))| typed_match(t, x, y))
        }
        (Some("map"), Some(t), Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(k, v)| b.get(k).is_some_and(|w| typed_match(t, v, w)))
        }
        (Some("object"), Some(Value::Object(ts)), Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter().all(|(k, v)| {
                    b.get(k).is_some_and(|w| match ts.get(k) {
                        Some(t) => typed_match(t, v, w),
                        None => known_values_match(v, w),
                    })
                })
        }
        (Some("set"), Some(t), Value::Array(a), Value::Array(b)) => {
            set_match(a, b, |x, y| typed_match(t, x, y))
        }
        (Some("list" | "tuple" | "set"), _, Value::Array(_), _) => false,
        // Primitives, `dynamic`
        _ => known_values_match(approved, now),
    }
}

/// Terraform's set rule: every approved element matches an element now and every element now
/// matches an approved one (not one to one: unknown elements may merge once known).
fn set_match(approved: &[Value], now: &[Value], m: impl Fn(&Value, &Value) -> bool) -> bool {
    approved.iter().all(|x| now.iter().any(|y| m(x, y)))
        && now.iter().all(|y| approved.iter().any(|x| m(x, y)))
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
            // A dynamic value (written with its type) by its value's paths.
            v if wrapped_json(v).is_some() => walk(wrapped_json(v).map_or(v, |w| w.1), path, out),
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
