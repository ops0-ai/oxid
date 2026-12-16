//! cty's set order: elements without duplicates, sorted as go-cty's set rules sort them.

use std::cmp::Ordering;
use std::collections::HashMap;

use anyhow::Result;
use serde_json::Value as Json;

use super::convert::{ty_of, unify_types, Ty};
use super::number::{self, float_text};
use super::{Unsupported, Value};

fn unsupported(msg: impl Into<String>) -> anyhow::Error {
    Unsupported(msg.into()).into()
}

/// Whether two JSON values are equal as cty compares them (numbers by exact value).
pub(crate) fn values_equal(l: &Json, r: &Json) -> bool {
    match (l, r) {
        (Json::Number(a), Json::Number(b)) => number::compare(a, b) == std::cmp::Ordering::Equal,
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

/// Refuses text holding a code point Unicode 15.0 does not assign: Go 1.24 (OpenTofu's) knows
/// Unicode 15.0, oxid's libraries a newer one, so case mapping, classes and clusters of such
/// text may differ.
pub(crate) fn check_unicode15(s: &str) -> Result<()> {
    match s
        .chars()
        .find(|&c| !c.is_ascii() && !super::unicode15::contains(super::unicode15::ASSIGNED, c))
    {
        Some(c) => Err(unsupported(format!(
            "text with U+{:04X}, which Unicode 15.0 (OpenTofu's) does not assign, is not supported",
            c as u32
        ))),
        None => Ok(()),
    }
}

/// Go's `strconv.Quote`.
pub(crate) fn go_quote(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{7}' => out.push_str("\\a"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{b}' => out.push_str("\\v"),
            c if (c as u32) < 0x20 || c as u32 == 0x7f => {
                out.push_str(&format!("\\x{:02x}", c as u32))
            }
            c if !c.is_ascii() && !super::unicode15::contains(super::unicode15::PRINTABLE, c) => {
                if (c as u32) < 0x10000 {
                    out.push_str(&format!("\\u{:04x}", c as u32))
                } else {
                    out.push_str(&format!("\\U{:08x}", c as u32))
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// cty's set hash text of a value of type `ty` (lists `[..]`, tuples and objects `<..>` of
/// values, maps `{key:value;}`). Sets of other than strings, numbers and bools iterate in its
/// byte order.
fn set_hash(v: &Json, ty: &Ty, out: &mut String) -> Result<()> {
    let ty = match ty {
        Ty::Null => ty_of(v),
        t => t.clone(),
    };
    match (v, &ty) {
        (Json::Null, _) => out.push('~'),
        (Json::Bool(b), _) => out.push(if *b { 'T' } else { 'F' }),
        (Json::Number(n), _) => {
            let d = number::exact(n)?;
            let t = float_text(&d.abs(), 'g', Some(10))?;
            if d.is_negative() {
                out.push('-');
            }
            out.push_str(&t);
        }
        (Json::String(s), _) => {
            check_unicode15(s)?;
            out.push_str(&go_quote(s))
        }
        (Json::Array(items), Ty::List(e)) => {
            out.push('[');
            for i in items {
                set_hash(i, e, out)?;
                out.push(';');
            }
            out.push(']');
        }
        (Json::Array(items), _) => {
            let tys = match &ty {
                Ty::Tuple(ts) => ts.clone(),
                _ => Vec::new(),
            };
            out.push('<');
            for (k, i) in items.iter().enumerate() {
                set_hash(i, tys.get(k).unwrap_or(&Ty::Null), out)?;
                out.push(';');
            }
            out.push('>');
        }
        (Json::Object(m), Ty::Map(e)) => {
            out.push('{');
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            for k in keys {
                out.push_str(&go_quote(k));
                out.push(':');
                set_hash(&m[k], e, out)?;
                out.push(';');
            }
            out.push('}');
        }
        (Json::Object(m), _) => {
            let tys = match &ty {
                Ty::Obj(ts) => ts.clone(),
                _ => Default::default(),
            };
            out.push('<');
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            for k in keys {
                set_hash(&m[k], tys.get(k).unwrap_or(&Ty::Null), out)?;
                out.push(';');
            }
            out.push('>');
        }
    }
    Ok(())
}

/// The elements of a set in cty's order: duplicates dropped; strings, numbers and bools sorted;
/// others by their hash text; nulls last.
pub(crate) fn set_order(items: Vec<Json>, ty: Option<&Ty>) -> Result<Vec<Json>> {
    let mut out: Vec<Json> = Vec::new();
    for i in items {
        if !out.iter().any(|o| values_equal(o, &i)) {
            out.push(i);
        }
    }
    let (mut vals, nulls): (Vec<Json>, Vec<Json>) = out.into_iter().partition(|v| !v.is_null());
    if vals.iter().all(Json::is_string) {
        vals.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
    } else if vals.iter().all(Json::is_boolean) {
        vals.sort_by_key(Json::as_bool);
    } else if vals.iter().all(Json::is_number) {
        vals.sort_by(|a, b| match (a, b) {
            (Json::Number(x), Json::Number(y)) => number::compare(x, y),
            _ => Ordering::Equal,
        });
    } else {
        // The set's element type: each tuple its own (setproduct), else the unified one.
        let unified = match ty {
            Some(t) => t.clone(),
            None => unify_types(&vals.iter().map(ty_of).collect::<Vec<_>>())?,
        };
        let mut keyed = vals
            .into_iter()
            .map(|v| {
                let mut h = String::new();
                set_hash(&v, &unified, &mut h)?;
                Ok((h, v))
            })
            .collect::<Result<Vec<_>>>()?;
        keyed.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
        vals = keyed.into_iter().map(|(_, v)| v).collect();
    }
    vals.extend(nulls);
    Ok(vals)
}

// ─── Typed sets ─────────────────────────────────────────────────────────────

/// The elements of a set (unmarked): without duplicates, in cty's set order (go-cty's
/// `setRules.Less` over a stable sort): known values, then unknowns, then nulls; strings by
/// their bytes, numbers and bools by value, other types by their hash text. Elements that
/// compare equal keep their order, as cty's do within a hash bucket.
pub(crate) fn build(items: Vec<Value>) -> Result<Vec<Value>> {
    // Elements are compared only within a bucket of one key, as cty compares within its hash
    // buckets.
    let mut buckets: HashMap<String, Vec<usize>> = HashMap::new();
    let mut kept: Vec<(String, Value)> = Vec::with_capacity(items.len());
    for v in items {
        let key = bucket_key(&v)?;
        let bucket = buckets.entry(key.clone()).or_default();
        // Equal only when known to be: unknowns never merge (cty's `setRules.Equivalent`).
        if bucket
            .iter()
            .any(|&i| kept[i].1.equals(&v) == Value::Bool(true))
        {
            continue;
        }
        bucket.push(kept.len());
        kept.push((key, v));
    }
    let rank = |v: &Value| match (v.is_null(), v.is_known()) {
        (true, _) => 2,
        (false, false) => 1,
        _ => 0,
    };
    kept.sort_by(|(ka, a), (kb, b)| {
        rank(a).cmp(&rank(b)).then_with(|| match (a, b) {
            (Value::String(x), Value::String(y)) => x.as_bytes().cmp(y.as_bytes()),
            // Only 0 and -0 tie: cty keeps both (their hash texts differ), and its bucket
            // order puts -0 first, as `toset([0, -0])` shows.
            (Value::Number(x), Value::Number(y)) => x
                .cmp_value(y)
                .then_with(|| y.is_negative().cmp(&x.is_negative())),
            (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
            _ if rank(a) == 0 => ka.as_bytes().cmp(kb.as_bytes()),
            _ => Ordering::Equal,
        })
    });
    Ok(kept.into_iter().map(|(_, v)| v).collect())
}

/// The key of the hash bucket cty puts a set element in: its hash text, or for a string the
/// string itself (equal either way; the hash text refuses what Unicode 15 lacks).
pub(crate) fn bucket_key(v: &Value) -> Result<String> {
    match v.unmarked() {
        Value::String(s) => Ok(s.to_string()),
        v => hash_text(v),
    }
}

/// cty's set hash text of a value (`appendSetHashBytes`): `?` unknown, `~` null, numbers as
/// `Text('g', 10)`, strings quoted as Go quotes them, `[..]` lists and sets, `<..>` tuples and
/// objects, `{key:value;}` maps. Marks do not count.
pub(crate) fn hash_text(v: &Value) -> Result<String> {
    let mut out = String::new();
    write_hash(v, &mut out)?;
    Ok(out)
}

fn write_hash(v: &Value, out: &mut String) -> Result<()> {
    let seq =
        |open: char, items: &mut dyn Iterator<Item = &Value>, close: char, out: &mut String| {
            out.push(open);
            for i in items {
                write_hash(i, out)?;
                out.push(';');
            }
            out.push(close);
            Ok::<_, anyhow::Error>(())
        };
    match v.unmarked() {
        Value::Unknown(..) => out.push('?'),
        Value::Null(_) => out.push('~'),
        Value::Bool(b) => out.push(if *b { 'T' } else { 'F' }),
        Value::Number(n) => out.push_str(&n.hash_text()?),
        Value::String(s) => {
            check_unicode15(s)?;
            out.push_str(&go_quote(s))
        }
        Value::List(_, items) | Value::Set(_, items) => seq('[', &mut items.iter(), ']', out)?,
        Value::Tuple(items) => seq('<', &mut items.iter(), '>', out)?,
        Value::Object(m) => seq('<', &mut m.values(), '>', out)?,
        Value::Map(_, m) => {
            out.push('{');
            for (k, v) in m.iter() {
                out.push_str(&go_quote(k));
                out.push(':');
                write_hash(v, out)?;
                out.push(';');
            }
            out.push('}');
        }
        Value::Marked(v, _) => write_hash(v, out)?,
    }
    Ok(())
}
