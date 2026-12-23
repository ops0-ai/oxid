//! cty's JSON: values encoded and decoded with their type, the implied type of JSON text, and
//! the boundary with the untyped JSON oxid keeps in plans and journals.

use std::collections::BTreeMap;

use anyhow::{anyhow, bail, Result};
use num_traits::ToPrimitive;
use serde_json::Value as Json;

use super::number::{to_text, Dec};
use super::value::element_type_of;
use super::{convert, Number, Path, Step, Type, Unsupported, Value, MAX_DEPTH};

/// The reserved string an unknown value is written as in oxid's own JSON (plans, journals).
/// cty strings from providers never hold NUL, so it cannot collide with a real value.
pub const UNKNOWN_SENTINEL: &str = "\u{0}oxid:unknown\u{0}";

/// `jsonencode`, as cty writes JSON: keys sorted, `<`, `>`, `&`, U+2028 and U+2029 escaped (as
/// Go's encoder does), numbers in plain decimal.
pub(crate) fn json_text(v: &Json) -> Result<String> {
    let mut out = String::new();
    write_json(v, &mut out)?;
    Ok(out)
}

fn write_json(v: &Json, out: &mut String) -> Result<()> {
    match v {
        Json::Null => out.push_str("null"),
        Json::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Json::Number(n) => out.push_str(&to_text(n)?),
        Json::String(s) => write_json_string(s, out),
        Json::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_json(item, out)?;
            }
            out.push(']');
        }
        Json::Object(m) => {
            out.push('{');
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            for (i, k) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_json_string(k, out);
                out.push(':');
                write_json(&m[k], out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

pub(crate) fn write_json_string(s: &str, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '<' | '>' | '&' | '\u{2028}' | '\u{2029}' => {
                out.push_str(&format!("\\u{:04x}", c as u32))
            }
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

// ─── JSON text ──────────────────────────────────────────────────────────────

/// Parsed JSON with each number kept as its text, as Go's decoder gives `json.Number`.
enum Tok {
    Null,
    Bool(bool),
    Num(String),
    Str(String),
    Arr(Vec<Tok>),
    /// In text order; a repeated key is a later entry, which wins as in Go's maps.
    Obj(Vec<(String, Tok)>),
}

struct Reader<'a> {
    s: &'a str,
    i: usize,
    max_depth: usize,
}

/// The first JSON value in `text`, and the rest of the text after it.
fn parse_first(text: &str, max_depth: usize) -> Result<(Tok, &str)> {
    let mut r = Reader {
        s: text,
        i: 0,
        max_depth,
    };
    let t = r.value(0)?;
    r.ws();
    Ok((t, &text[r.i..]))
}

/// A type from its JSON form (as a dynamic value carries it), nested as deep as the values a
/// decoder accepts (two JSON levels per type level).
pub(crate) fn type_from_text(text: &str) -> Result<Type> {
    let (t, _) = parse_first(text, 2 * MAX_DEPTH + 2)?;
    Type::from_json(&to_serde(&t))
}

impl Reader<'_> {
    fn peek(&self) -> Option<u8> {
        self.s.as_bytes().get(self.i).copied()
    }

    fn ws(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.i += 1;
        }
    }

    fn eat(&mut self, lit: &str) -> Result<()> {
        match self.s[self.i..].starts_with(lit) {
            true => {
                self.i += lit.len();
                Ok(())
            }
            false => bail!("invalid JSON at offset {}", self.i),
        }
    }

    fn value(&mut self, depth: usize) -> Result<Tok> {
        if depth > self.max_depth {
            // Go has no such limit: a feature oxid lacks, which `try` must not hide.
            return Err(Unsupported(format!(
                "JSON nested deeper than {} levels is not supported",
                self.max_depth
            ))
            .into());
        }
        self.ws();
        Ok(match self.peek() {
            Some(b'n') => self.eat("null").map(|_| Tok::Null)?,
            Some(b't') => self.eat("true").map(|_| Tok::Bool(true))?,
            Some(b'f') => self.eat("false").map(|_| Tok::Bool(false))?,
            Some(b'"') => Tok::Str(self.string()?),
            Some(b'[') => {
                self.i += 1;
                let mut items = Vec::new();
                self.ws();
                if self.peek() == Some(b']') {
                    self.i += 1;
                    return Ok(Tok::Arr(items));
                }
                loop {
                    items.push(self.value(depth + 1)?);
                    self.ws();
                    match self.peek() {
                        Some(b',') => self.i += 1,
                        Some(b']') => {
                            self.i += 1;
                            break Tok::Arr(items);
                        }
                        _ => bail!("invalid JSON at offset {}", self.i),
                    }
                }
            }
            Some(b'{') => {
                self.i += 1;
                let mut entries = Vec::new();
                self.ws();
                if self.peek() == Some(b'}') {
                    self.i += 1;
                    return Ok(Tok::Obj(entries));
                }
                loop {
                    self.ws();
                    if self.peek() != Some(b'"') {
                        bail!("invalid JSON at offset {}", self.i);
                    }
                    let k = self.string()?;
                    self.ws();
                    self.eat(":")?;
                    entries.push((k, self.value(depth + 1)?));
                    self.ws();
                    match self.peek() {
                        Some(b',') => self.i += 1,
                        Some(b'}') => {
                            self.i += 1;
                            break Tok::Obj(entries);
                        }
                        _ => bail!("invalid JSON at offset {}", self.i),
                    }
                }
            }
            Some(b'-' | b'0'..=b'9') => Tok::Num(self.number()?),
            _ => bail!("invalid JSON at offset {}", self.i),
        })
    }

    /// JSON's number grammar: `-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?`.
    fn number(&mut self) -> Result<String> {
        let start = self.i;
        let digits = |r: &mut Reader| {
            let s = r.i;
            while matches!(r.peek(), Some(b'0'..=b'9')) {
                r.i += 1;
            }
            r.i > s
        };
        if self.peek() == Some(b'-') {
            self.i += 1;
        }
        match self.peek() {
            Some(b'0') => self.i += 1,
            Some(b'1'..=b'9') => {
                digits(self);
            }
            _ => bail!("invalid number at offset {start}"),
        }
        if self.peek() == Some(b'.') {
            self.i += 1;
            if !digits(self) {
                bail!("invalid number at offset {start}");
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.i += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.i += 1;
            }
            if !digits(self) {
                bail!("invalid number at offset {start}");
            }
        }
        Ok(self.s[start..self.i].to_string())
    }

    /// A string; a lone surrogate escape reads as U+FFFD, as Go's decoder reads it.
    fn string(&mut self) -> Result<String> {
        self.i += 1;
        let mut out = String::new();
        loop {
            let c = self.s[self.i..]
                .chars()
                .next()
                .ok_or_else(|| anyhow!("unterminated JSON string"))?;
            self.i += c.len_utf8();
            match c {
                '"' => return Ok(out),
                '\\' => {
                    let e = self
                        .peek()
                        .ok_or_else(|| anyhow!("unterminated JSON string"))?;
                    self.i += 1;
                    match e {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\u{8}'),
                        b'f' => out.push('\u{c}'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let hi = self.hex4()?;
                            let c = if (0xd800..0xdc00).contains(&hi)
                                && self.s[self.i..].starts_with("\\u")
                            {
                                let save = self.i;
                                self.i += 2;
                                let lo = self.hex4()?;
                                if (0xdc00..0xe000).contains(&lo) {
                                    char::from_u32(0x10000 + ((hi - 0xd800) << 10) + (lo - 0xdc00))
                                } else {
                                    self.i = save;
                                    None
                                }
                            } else {
                                char::from_u32(hi)
                            };
                            out.push(c.unwrap_or('\u{fffd}'));
                        }
                        _ => bail!("invalid escape in JSON string"),
                    }
                }
                c if (c as u32) < 0x20 => bail!("invalid character in JSON string"),
                c => out.push(c),
            }
        }
    }

    fn hex4(&mut self) -> Result<u32> {
        let h = self
            .s
            .get(self.i..self.i + 4)
            .filter(|h| h.bytes().all(|b| b.is_ascii_hexdigit()))
            .ok_or_else(|| anyhow!("invalid escape in JSON string"))?;
        self.i += 4;
        u32::from_str_radix(h, 16).map_err(|_| anyhow!("invalid escape in JSON string"))
    }
}

// ─── Typed JSON ─────────────────────────────────────────────────────────────

fn at(path: &Path, msg: impl std::fmt::Display) -> anyhow::Error {
    match path.0.is_empty() {
        true => anyhow!("{msg}"),
        false => anyhow!("{path}: {msg}"),
    }
}

/// `text` decoded as a value of type `ty`, as go-cty's `json.Unmarshal` does: numbers keep
/// every digit (512 bits), a string where a number or bool goes is converted, a number or bool
/// where a string goes is its text, missing object attributes are null, and a `Dynamic` value
/// is cty's `{"value": .., "type": ..}`.
///
/// Text after the first value is ignored, as Go's streaming decoder leaves it (`"1 2"` is 1).
pub fn decode(text: &str, ty: &Type) -> Result<Value> {
    let (t, _) = parse_first(text, MAX_DEPTH)?;
    from_tok(&t, ty, &mut Path::default(), Mode::Cty)
}

/// The type cty gives JSON text (go-cty's `json.ImpliedType`): arrays are tuples, objects
/// objects, `null` dynamic.
///
/// After the value only a closing bracket or brace may follow, as Go's `Decoder.More` lets it
/// (`jsondecode("[1] ]")` is `[1]`, `jsondecode("1 2")` an error).
pub fn implied_type(text: &str) -> Result<Type> {
    let (t, rest) = parse_first(text, MAX_DEPTH)?;
    if !(rest.is_empty() || rest.starts_with([']', '}'])) {
        bail!("extraneous data after JSON object");
    }
    implied(&t, Mode::Cty)
}

/// Which JSON a reader reads.
#[derive(Clone, Copy, PartialEq)]
enum Mode {
    /// cty's JSON: a dynamic value is always `{"value", "type"}`.
    Cty,
    /// oxid's JSON ([`to_oxid_json`]): the unknown sentinel is an unknown, a dynamic value is
    /// plain JSON or `{"value", "type"}` where it was written so.
    Oxid,
    /// Plain JSON with the unknown sentinel (a configuration or a function's result): nothing
    /// is unwrapped.
    Plain,
}

/// Outside cty's JSON the unknown sentinel is of no known type, and in oxid's a wrapped value
/// has its type. A key repeated with another type is an error, as in go-cty; repeated with the
/// same type, the last wins.
fn implied(t: &Tok, mode: Mode) -> Result<Type> {
    if mode == Mode::Oxid {
        if let Some((ty, _)) = wrapped(t) {
            return Ok(ty);
        }
    }
    Ok(match t {
        Tok::Null => Type::Dynamic,
        Tok::Str(s) if mode != Mode::Cty && s == UNKNOWN_SENTINEL => Type::Dynamic,
        Tok::Bool(_) => Type::Bool,
        Tok::Num(_) => Type::Number,
        Tok::Str(_) => Type::String,
        Tok::Arr(items) => Type::tuple(
            items
                .iter()
                .map(|i| implied(i, mode))
                .collect::<Result<_>>()?,
        ),
        Tok::Obj(entries) => {
            let mut attrs = BTreeMap::new();
            for (k, v) in entries {
                let t = implied(v, mode)?;
                if attrs.get(k).is_some_and(|old| *old != t) {
                    bail!(
                        "duplicate {} property in JSON object",
                        super::set::go_quote(k)
                    );
                }
                attrs.insert(k.clone(), t);
            }
            Type::object(attrs)
        }
    })
}

/// A list, set or map of `elems` whose element type is `ety`; with dynamic parts in `ety`, the
/// element type is what the elements turned out to be, as cty's `ListVal` infers it.
fn collection(
    kind: fn(Type, Vec<Value>) -> Result<Value>,
    ety: &Type,
    elems: Vec<Value>,
) -> Result<Value> {
    kind(element_type_of(ety, elems.iter()), elems)
}

/// See [`Mode`]. In oxid's JSON a wrapped value is read with its type wherever a value of
/// that type (or any type) goes: the reader without a schema finds wrappers at any depth.
fn from_tok(t: &Tok, ty: &Type, path: &mut Path, mode: Mode) -> Result<Value> {
    if mode == Mode::Oxid {
        if let Some((wty, v)) = wrapped(t) {
            if *ty == Type::Dynamic || *ty == wty {
                return from_tok(v, &wty, path, mode);
            }
            // An object (or map) of `type` and `value` that an import took for a dynamic value
            // (see `cty_wrappers_as_oxid`): the object it was.
            let shaped = match ty {
                Type::Object(o) => {
                    o.attrs.len() == 2
                        && o.attrs.contains_key("type")
                        && o.attrs.contains_key("value")
                }
                Type::Map(_) => true,
                _ => false,
            };
            if shaped {
                let obj = serde_json::json!({ "type": wty.to_json(), "value": to_serde(v) });
                return from_tok(&from_serde(&obj), ty, path, mode);
            }
        }
    }
    if mode != Mode::Cty {
        if let Tok::Str(s) = t {
            if s == UNKNOWN_SENTINEL {
                return Ok(Value::unknown(ty.clone()));
            }
        }
    }
    if let Tok::Null = t {
        return Ok(Value::null(ty.clone()));
    }
    let mut child = |step: Step, t: &Tok, ty: &Type| {
        path.0.push(step);
        let v = from_tok(t, ty, path, mode);
        path.0.pop();
        v
    };
    Ok(match (ty, t) {
        (Type::Dynamic, t) if mode == Mode::Oxid && cty_wrapped(t).is_some() => {
            let (ty, v) = cty_wrapped(t).expect("checked by the guard");
            from_tok(v, &ty, path, mode)?
        }
        (Type::Dynamic, t) if mode != Mode::Cty => {
            let ty = implied(t, mode).map_err(|e| at(path, e))?;
            from_tok(t, &ty, path, mode)?
        }
        (Type::Dynamic, Tok::Obj(entries)) => {
            let get = |k: &str| entries.iter().rev().find(|(n, _)| n == k).map(|(_, v)| v);
            if let Some((k, _)) = entries.iter().find(|(k, _)| k != "type" && k != "value") {
                return Err(at(
                    path,
                    format!("invalid key \"{k}\" in dynamically-typed value"),
                ));
            }
            let ty = get("type")
                .ok_or_else(|| at(path, "missing type in dynamically-typed value"))
                .and_then(|t| Type::from_json(&to_serde(t)).map_err(|e| at(path, e)))?;
            let v =
                get("value").ok_or_else(|| at(path, "missing value in dynamically-typed value"))?;
            from_tok(v, &ty, path, mode)?
        }
        (Type::Bool, Tok::Bool(b)) => Value::Bool(*b),
        (Type::Bool, Tok::Str(s)) => {
            convert(&Value::string(s), &Type::Bool).map_err(|e| at(path, e))?
        }
        (Type::Number, Tok::Num(s) | Tok::Str(s)) => match Number::parse(s) {
            Some(n) => Value::Number(n),
            None => return Err(at(path, "a number is required")),
        },
        (Type::String, Tok::Str(s) | Tok::Num(s)) => Value::string(s),
        (Type::String, Tok::Bool(b)) => Value::string(if *b { "true" } else { "false" }),
        (Type::List(e) | Type::Set(e), Tok::Arr(items)) => {
            let elems = items
                .iter()
                .enumerate()
                .map(|(i, t)| child(Step::Index(i as u64), t, e))
                .collect::<Result<Vec<_>>>()?;
            let kind = if matches!(ty, Type::Set(_)) {
                Value::set
            } else {
                Value::list
            };
            collection(kind, e, elems).map_err(|e| at(path, e))?
        }
        (Type::Map(e), Tok::Obj(entries)) => {
            let mut m = BTreeMap::new();
            for (k, t) in entries {
                m.insert(k.clone(), child(Step::Key(k.clone()), t, e)?);
            }
            Value::map(element_type_of(e, m.values()), m).map_err(|e| at(path, e))?
        }
        (Type::Tuple(ts), Tok::Arr(items)) => {
            // Elements decode in order, so a bad one is reported before a wrong count.
            let elems = items
                .iter()
                .zip(ts.iter())
                .enumerate()
                .map(|(i, (t, ty))| child(Step::Index(i as u64), t, ty))
                .collect::<Result<Vec<_>>>()?;
            if items.len() != ts.len() {
                let what = match items.len() > ts.len() {
                    true => "too many",
                    false => "not enough",
                };
                return Err(at(
                    path,
                    format!("{what} tuple elements (need {})", ts.len()),
                ));
            }
            Value::tuple(elems)
        }
        (Type::Object(o), Tok::Obj(entries)) => {
            let mut m = BTreeMap::new();
            for (k, t) in entries {
                let Some(aty) = o.attrs.get(k) else {
                    return Err(at(
                        path,
                        format!("unsupported attribute {}", super::set::go_quote(k)),
                    ));
                };
                m.insert(k.clone(), child(Step::Attr(k.clone()), t, aty)?);
            }
            for (k, aty) in &o.attrs {
                m.entry(k.clone())
                    .or_insert_with(|| Value::null(aty.clone()));
            }
            Value::object(m)
        }
        (ty, _) => return Err(at(path, format!("{} is required", ty.friendly_name()))),
    })
}

/// The key of a value [`to_oxid_json`] writes with its type: `{KEY: [type, value]}`. It holds
/// NUL bytes, as [`UNKNOWN_SENTINEL`] does, so no configuration or provider value is read so.
pub const TYPED_KEY: &str = "\u{0}oxid:typed";

/// [`TYPED_KEY`] as the PostgreSQL backend stores it: JSONB refuses `\u0000` anywhere, so
/// there it starts with U+0001 instead, and is turned back into [`TYPED_KEY`] on read. Never
/// written by [`to_oxid_json`] (SQLite rows and plan files stay as 0.7.1 reads them); read
/// as [`TYPED_KEY`] is, and refused as a map key the same.
pub const JSONB_TYPED_KEY: &str = "\u{1}oxid:typed";

/// Whether `k` is [`TYPED_KEY`] or [`JSONB_TYPED_KEY`].
fn is_typed_key(k: &str) -> bool {
    k == TYPED_KEY || k == JSONB_TYPED_KEY
}

/// A value written with its type (see [`TYPED_KEY`]): the type and the value.
fn wrapped(t: &Tok) -> Option<(Type, &Tok)> {
    let Tok::Obj(entries) = t else {
        return None;
    };
    let [(k, Tok::Arr(pair))] = entries.as_slice() else {
        return None;
    };
    let [ty, v] = pair.as_slice() else {
        return None;
    };
    is_typed_key(k).then_some(())?;
    Some((Type::from_json(&to_serde(ty)).ok()?, v))
}

/// A dynamic value in cty's form, `{"value": .., "type": ..}` (a valid type): how Terraform state
/// writes one, and so how `import tfstate`, `init` and `sync` store it. Read so where the schema
/// says the value is dynamic, so that a row imported by any version reads as the value it holds,
/// not as an object of `type` and `value`.
fn cty_wrapped(t: &Tok) -> Option<(Type, &Tok)> {
    let Tok::Obj(entries) = t else {
        return None;
    };
    let [(a, x), (b, y)] = entries.as_slice() else {
        return None;
    };
    let (ty, v) = match (a.as_str(), b.as_str()) {
        ("type", "value") => (x, y),
        ("value", "type") => (y, x),
        _ => return None,
    };
    Some((Type::from_json(&to_serde(ty)).ok()?, v))
}

/// [`wrapped`] of JSON: the type and the value of a value written with its type.
pub fn wrapped_json(j: &Json) -> Option<(Type, &Json)> {
    let m = j.as_object().filter(|m| m.len() == 1)?;
    let (k, pair) = m.iter().next()?;
    is_typed_key(k).then_some(())?;
    let [ty, v] = pair.as_array()?.as_slice() else {
        return None;
    };
    Some((Type::from_json(ty).ok()?, v))
}

fn to_serde(t: &Tok) -> Json {
    match t {
        Tok::Null => Json::Null,
        Tok::Bool(b) => Json::Bool(*b),
        Tok::Num(s) => serde_json::from_str(s).unwrap_or(Json::Null),
        Tok::Str(s) => Json::String(s.clone()),
        Tok::Arr(items) => Json::Array(items.iter().map(to_serde).collect()),
        Tok::Obj(entries) => Json::Object(
            entries
                .iter()
                .map(|(k, v)| (k.clone(), to_serde(v)))
                .collect(),
        ),
    }
}

fn from_serde(j: &Json) -> Tok {
    match j {
        Json::Null => Tok::Null,
        Json::Bool(b) => Tok::Bool(*b),
        Json::Number(n) => Tok::Num(n.to_string()),
        Json::String(s) => Tok::Str(s.clone()),
        Json::Array(items) => Tok::Arr(items.iter().map(from_serde).collect()),
        Json::Object(m) => Tok::Obj(m.iter().map(|(k, v)| (k.clone(), from_serde(v))).collect()),
    }
}

/// `v` as JSON text of type `ty`, as go-cty's `json.Marshal` writes it: converted to `ty`
/// first, numbers in full (`Text('f', -1)`), keys sorted, a value in a `Dynamic` position as
/// `{"value": .., "type": ..}`. Marks, unknowns and infinities are refused.
pub fn encode(v: &Value, ty: &Type) -> Result<String> {
    let v = match v.ty().conforms_to(ty) {
        true => v.clone(),
        false => convert(v, ty)?,
    };
    let mut out = String::new();
    write_typed(&v, ty, &mut Path::default(), &mut out)?;
    Ok(out)
}

fn write_typed(v: &Value, ty: &Type, path: &mut Path, out: &mut String) -> Result<()> {
    let vty = v.ty();
    if *ty == Type::Dynamic && vty != Type::Dynamic && !matches!(v, Value::Marked(..)) {
        out.push_str("{\"value\":");
        write_typed(v, &vty, path, out)?;
        out.push_str(",\"type\":");
        out.push_str(&vty.to_json().to_string());
        out.push('}');
        return Ok(());
    }
    let mut seq = |open: char,
                   items: &mut dyn Iterator<Item = (Step, Option<&str>, &Value, &Type)>,
                   close: char,
                   out: &mut String| {
        out.push(open);
        for (i, (step, key, v, t)) in items.enumerate() {
            if i > 0 {
                out.push(',');
            }
            if let Some(k) = key {
                write_json_string(k, out);
                out.push(':');
            }
            path.0.push(step);
            let r = write_typed(v, t, path, out);
            path.0.pop();
            r?;
        }
        out.push(close);
        Ok::<_, anyhow::Error>(())
    };
    match (v, ty) {
        (Value::Null(_), _) => out.push_str("null"),
        (Value::Unknown(..), _) => return Err(at(path, "value is not known")),
        (Value::Bool(b), _) => out.push_str(if *b { "true" } else { "false" }),
        (Value::Number(n), _) if n.is_infinite() => {
            return Err(at(path, "cannot serialize infinity as JSON"))
        }
        (Value::Number(n), _) => out.push_str(&n.text()),
        (Value::String(s), _) => write_json_string(s, out),
        (Value::List(e, items) | Value::Set(e, items), t) => {
            let e = t.element_type().unwrap_or(e);
            seq(
                '[',
                &mut items
                    .iter()
                    .enumerate()
                    .map(|(i, v)| (Step::Index(i as u64), None, v, e)),
                ']',
                out,
            )?
        }
        (Value::Tuple(items), t) => {
            let ts: Vec<Type> = match t {
                Type::Tuple(ts) => ts.to_vec(),
                _ => items.iter().map(Value::ty).collect(),
            };
            seq(
                '[',
                &mut items
                    .iter()
                    .zip(ts.iter())
                    .enumerate()
                    .map(|(i, (v, t))| (Step::Index(i as u64), None, v, t)),
                ']',
                out,
            )?
        }
        (Value::Map(e, m), t) => {
            let e = t.element_type().unwrap_or(e);
            seq(
                '{',
                &mut m
                    .iter()
                    .map(|(k, v)| (Step::Key(k.clone()), Some(k.as_str()), v, e)),
                '}',
                out,
            )?
        }
        (Value::Object(m), t) => {
            let tys: BTreeMap<String, Type> = match t {
                Type::Object(o) => o.attrs.clone(),
                _ => m.iter().map(|(k, v)| (k.clone(), v.ty())).collect(),
            };
            seq(
                '{',
                &mut m.iter().map(|(k, v)| {
                    (
                        Step::Attr(k.clone()),
                        Some(k.as_str()),
                        v,
                        tys.get(k).unwrap_or(&Type::Dynamic),
                    )
                }),
                '}',
                out,
            )?
        }
        (Value::Marked(..), _) => {
            return Err(at(
                path,
                "value has marks, so it cannot be serialized as JSON",
            ))
        }
    }
    Ok(())
}

// ─── oxid's JSON ────────────────────────────────────────────────────────────

/// `v` as the untyped JSON oxid keeps in plans, journals and `PlannedChange` (design 0003,
/// 7.2), with the paths of its marked parts: an unknown is [`UNKNOWN_SENTINEL`]; a number is a
/// JSON number when `serde_json` writes the same value as cty's text, else a string of that
/// text, which [`from_oxid_json`] reads back where `ty` has a number. A value in a `Dynamic`
/// position of `ty` is written with its type (`{TYPED_KEY: [type, value]}`, see [`TYPED_KEY`]),
/// so it reads back as it was, unknown or null too (design 0002, 4.8); one whose type is
/// dynamic (a null or unknown of no known type) is plain. A known string equal to the sentinel
/// is refused.
pub fn to_oxid_json(v: &Value, ty: &Type) -> Result<(Json, Vec<Path>)> {
    let paths = v.marked_paths().into_iter().map(|(p, _)| p).collect();
    let (v, _) = v.clone().unmark_deep();
    Ok((oxid_json(&v, ty)?, paths))
}

fn oxid_json(v: &Value, ty: &Type) -> Result<Json> {
    if *ty == Type::Dynamic {
        return dynamic_json(v);
    }
    let child = |v: &Value, t: Option<&Type>| oxid_json(v, t.unwrap_or(&Type::Dynamic));
    Ok(match v.unmarked() {
        Value::Unknown(..) => Json::String(UNKNOWN_SENTINEL.into()),
        Value::Null(_) => Json::Null,
        Value::Bool(b) => Json::Bool(*b),
        Value::String(s) if &**s == UNKNOWN_SENTINEL => {
            return Err(Unsupported(
                "a string equal to oxid's unknown marker is not supported".into(),
            )
            .into())
        }
        Value::String(s) => Json::String(s.to_string()),
        Value::Number(n) => match json_number(n) {
            Some(j) => Json::Number(j),
            None => Json::String(n.text()),
        },
        Value::List(_, items) | Value::Set(_, items) => Json::Array(
            items
                .iter()
                .map(|x| child(x, ty.element_type()))
                .collect::<Result<_>>()?,
        ),
        Value::Tuple(items) => Json::Array(
            items
                .iter()
                .enumerate()
                .map(|(i, x)| match ty {
                    Type::Tuple(ts) => child(x, ts.get(i)),
                    _ => child(x, None),
                })
                .collect::<Result<_>>()?,
        ),
        Value::Map(_, m) | Value::Object(m) => Json::Object(
            m.iter()
                .map(|(k, x)| {
                    if is_typed_key(k) {
                        return Err(Unsupported(
                            "a key equal to oxid's typed-value marker is not supported".into(),
                        )
                        .into());
                    }
                    let t = match ty {
                        Type::Map(e) => Some(&**e),
                        Type::Object(o) => o.attrs.get(k),
                        _ => None,
                    };
                    Ok((k.clone(), child(x, t)?))
                })
                .collect::<Result<_>>()?,
        ),
        Value::Marked(v, _) => oxid_json(v, ty)?,
    })
}

/// A value in a `Dynamic` position (see [`to_oxid_json`]): with its type, unless that is
/// dynamic (a null or unknown of no known type).
fn dynamic_json(v: &Value) -> Result<Json> {
    let own = v.ty();
    let plain = oxid_json_known_type(v, &own)?;
    // By the type, so that a value is written alike whether or not it is known yet (an
    // approved plan is compared with the plan at apply).
    if own == Type::Dynamic {
        return Ok(plain);
    }
    let mut m = serde_json::Map::new();
    m.insert(TYPED_KEY.into(), Json::Array(vec![own.to_json(), plain]));
    Ok(Json::Object(m))
}

/// [`oxid_json`] of `v` at its own type, whose only dynamic parts are nulls and unknowns.
fn oxid_json_known_type(v: &Value, own: &Type) -> Result<Json> {
    match v.unmarked() {
        Value::Null(_) => Ok(Json::Null),
        Value::Unknown(..) => Ok(Json::String(UNKNOWN_SENTINEL.into())),
        _ if *own == Type::Dynamic => unreachable!("only a null or unknown has dynamic type"),
        _ => oxid_json(v, own),
    }
}

/// `n` as a JSON number, when `serde_json` writes one with the same value (and sign).
pub(crate) fn json_number(n: &Number) -> Option<serde_json::Number> {
    let exact = n.to_dec()?;
    // -0 is written as a float, the only JSON number that keeps its sign.
    if !(n.is_negative() && exact.is_zero()) {
        if let Some(i) = n.as_i64() {
            return Some(i.into());
        }
        if let Some(u) = exact.is_int().then(|| exact.trunc().to_u64()).flatten() {
            return Some(u.into());
        }
    }
    let text = n.text();
    let j = serde_json::Number::from_f64(text.parse::<f64>().ok()?)?;
    let written = j.to_string();
    (Dec::parse(&written)? == Dec::parse(&text)?
        && written.starts_with('-') == text.starts_with('-'))
    .then_some(j)
}

/// The value of type `ty` that [`to_oxid_json`] wrote (marks are applied apart, with
/// [`Value::mark_paths`]). Numbers read back with 512 bits, as from cty's JSON.
///
/// JSON nested more than [`MAX_DEPTH`] levels is refused, as the decoders refuse it.
pub fn from_oxid_json(j: &Json, ty: &Type) -> Result<Value> {
    from_serde_checked(j, ty, Mode::Oxid)
}

fn from_serde_checked(j: &Json, ty: &Type, mode: Mode) -> Result<Value> {
    fn depth(j: &Json) -> usize {
        match j {
            Json::Array(a) => 1 + a.iter().map(depth).max().unwrap_or(0),
            Json::Object(m) => 1 + m.values().map(depth).max().unwrap_or(0),
            _ => 0,
        }
    }
    if depth(j) > MAX_DEPTH {
        bail!("JSON value nested more than {MAX_DEPTH} levels deep");
    }
    from_tok(&from_serde(j), ty, &mut Path::default(), mode)
}

/// oxid's JSON as plain JSON, for display and Terraform's plan JSON: each value written with
/// its type (see [`TYPED_KEY`]) replaced by the value, as Terraform shows a dynamic value.
pub fn strip_wrappers(j: &mut Json) {
    if let Some((_, v)) = wrapped_json(j) {
        *j = v.clone();
    }
    match j {
        Json::Array(a) => a.iter_mut().for_each(strip_wrappers),
        Json::Object(m) => m.values_mut().for_each(strip_wrappers),
        _ => {}
    }
}

/// Whether two values of oxid's JSON are the same, as cty's `RawEquals` without marks: a value
/// written with its type (see [`TYPED_KEY`]) differs from one written with another type, and
/// equals the same value written plain, as a row an earlier version saved holds it.
pub fn same_json(a: &Json, b: &Json) -> bool {
    match (wrapped_json(a), wrapped_json(b)) {
        (Some((ta, va)), Some((tb, vb))) => ta == tb && same_json(va, vb),
        (Some((_, va)), None) => same_json(va, b),
        (None, Some((_, vb))) => same_json(a, vb),
        (None, None) => match (a, b) {
            (Json::Array(x), Json::Array(y)) => {
                x.len() == y.len() && x.iter().zip(y).all(|(x, y)| same_json(x, y))
            }
            (Json::Object(x), Json::Object(y)) => {
                x.len() == y.len()
                    && x.iter()
                        .all(|(k, v)| y.get(k).is_some_and(|w| same_json(v, w)))
            }
            _ => a == b,
        },
    }
}

/// Whether `j` is null, also a typed null written with its type (cty's `IsNull`).
pub fn is_null_json(j: &Json) -> bool {
    j.is_null() || wrapped_json(j).is_some_and(|(_, v)| v.is_null())
}

/// Whether `j` is a value written with its type (see [`TYPED_KEY`]): a dynamic value, whose
/// objects and maps OpenTofu shows as objects.
pub fn is_wrapped(j: &Json) -> bool {
    wrapped_json(j).is_some()
}

/// oxid's JSON as cty's (Terraform state's): each value written with its type (see
/// [`TYPED_KEY`]) as `{"value": .., "type": ..}`. Dynamic values stored plain by earlier
/// versions stay plain JSON (without a schema they cannot be found).
pub fn wrappers_as_cty(j: &mut Json) {
    if let Some((ty, v)) = wrapped_json(j) {
        let mut m = serde_json::Map::new();
        m.insert("value".into(), v.clone());
        m.insert("type".into(), ty.to_json());
        *j = Json::Object(m);
        return;
    }
    match j {
        Json::Array(a) => a.iter_mut().for_each(wrappers_as_cty),
        Json::Object(m) => m.values_mut().for_each(wrappers_as_cty),
        _ => {}
    }
}

/// [`wrappers_as_cty`] undone, for Terraform state read without a schema (`import tfstate`,
/// `init`, `sync`): each object of exactly `type` (a valid type) and `value` written with its
/// type (see [`TYPED_KEY`]), as oxid stores a dynamic value, so that it reads, shows and
/// compares as the value. An object attribute that only looks so (`{type = "string", value =
/// ...}`) still reads as that object where its schema type is not dynamic (see `from_tok`),
/// and exports unchanged.
pub fn cty_wrappers_as_oxid(j: &mut Json) {
    // A value oxid already wrote with its type is left whole: its type (`["object", {"type":
    // .., "value": ..}]`) and value are not Terraform state's form.
    if wrapped_json(j).is_some() {
        return;
    }
    if let Some(m) = j.as_object() {
        if m.len() == 2 {
            if let (Some(ty), Some(v)) = (m.get("type"), m.get("value")) {
                if Type::from_json(ty).is_ok() {
                    // Inside, values are plain: their types are known from `ty`.
                    let (ty, v) = (ty.clone(), v.clone());
                    let mut w = serde_json::Map::new();
                    w.insert(TYPED_KEY.into(), Json::Array(vec![ty, v]));
                    *j = Json::Object(w);
                    return;
                }
            }
        }
    }
    match j {
        Json::Array(a) => a.iter_mut().for_each(cty_wrappers_as_oxid),
        Json::Object(m) => m.values_mut().for_each(cty_wrappers_as_oxid),
        _ => {}
    }
}

/// Plain JSON (a configuration, a function's result) as a value of type `ty`: as
/// [`from_oxid_json`] reads it, but an object shaped like a wrapped value is an object.
pub fn from_plain_json(j: &Json, ty: &Type) -> Result<Value> {
    from_serde_checked(j, ty, Mode::Plain)
}
