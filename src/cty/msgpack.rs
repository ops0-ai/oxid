//! cty's msgpack encoding, as providers exchange values (go-cty's `msgpack` package).

use std::collections::BTreeMap;

use anyhow::{anyhow, Context, Result};
use rmpv::Value as Mp;

use super::value::element_type_of;
use super::{convert, Number, Path, Step, Type, Value};

fn at(path: &Path, msg: impl std::fmt::Display) -> anyhow::Error {
    match path.0.is_empty() {
        true => anyhow!("{msg}"),
        false => anyhow!("{path}: {msg}"),
    }
}

/// `v` as msgpack of type `ty`, as go-cty's `msgpack.Marshal` writes it: converted to `ty`
/// first; a number as an integer when it is one in 64 bits, a float when a float64 holds it
/// exactly, else its decimal text; an unknown as extension 0; a value in a `Dynamic` position
/// as `[type JSON, value]`. A marked value is refused: the caller unmarks it.
pub fn encode(v: &Value, ty: &Type) -> Result<Vec<u8>> {
    let v = match v.ty().conforms_to(ty) {
        true => v.clone(),
        false => convert(v, ty)?,
    };
    let mp = marshal(&v, ty, &mut Path::default())?;
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &mp).context("Failed to encode value as msgpack")?;
    Ok(buf)
}

fn marshal(v: &Value, ty: &Type, path: &mut Path) -> Result<Mp> {
    if let Value::Marked(..) = v {
        return Err(at(path, "value has marks, so it cannot be serialized"));
    }
    let vty = v.ty();
    if *ty == Type::Dynamic && vty != Type::Dynamic {
        let type_json = vty.to_json().to_string().into_bytes();
        return Ok(Mp::Array(vec![
            Mp::Binary(type_json),
            marshal(v, &vty, path)?,
        ]));
    }
    let mut child = |step: Step, v: &Value, t: &Type| {
        path.0.push(step);
        let r = marshal(v, t, path);
        path.0.pop();
        r
    };
    Ok(match v {
        Value::Unknown(..) => Mp::Ext(0, vec![0]),
        Value::Null(_) => Mp::Nil,
        Value::Bool(b) => Mp::Boolean(*b),
        Value::String(s) => Mp::from(&**s),
        Value::Number(n) => match (n.as_i64(), n.as_f64()) {
            (Some(i), _) => Mp::from(i),
            (None, Some(f)) if !n.is_int() => Mp::F64(f),
            (None, _) => Mp::from(n.text()),
        },
        Value::List(e, items) | Value::Set(e, items) => {
            let e = ty.element_type().unwrap_or(e);
            Mp::Array(
                items
                    .iter()
                    .enumerate()
                    .map(|(i, x)| child(Step::Index(i as u64), x, e))
                    .collect::<Result<_>>()?,
            )
        }
        Value::Tuple(items) => {
            let ts: Vec<Type> = match ty {
                Type::Tuple(ts) => ts.to_vec(),
                _ => items.iter().map(Value::ty).collect(),
            };
            Mp::Array(
                items
                    .iter()
                    .zip(ts.iter())
                    .enumerate()
                    .map(|(i, (x, t))| child(Step::Index(i as u64), x, t))
                    .collect::<Result<_>>()?,
            )
        }
        Value::Map(e, m) => {
            let e = ty.element_type().unwrap_or(e);
            Mp::Map(
                m.iter()
                    .map(|(k, x)| Ok((Mp::from(k.as_str()), child(Step::Key(k.clone()), x, e)?)))
                    .collect::<Result<_>>()?,
            )
        }
        Value::Object(m) => Mp::Map(
            m.iter()
                .map(|(k, x)| {
                    let t = match ty {
                        Type::Object(o) => o.attrs.get(k).cloned().unwrap_or(Type::Dynamic),
                        _ => x.ty(),
                    };
                    Ok((Mp::from(k.as_str()), child(Step::Attr(k.clone()), x, &t)?))
                })
                .collect::<Result<_>>()?,
        ),
        Value::Marked(..) => return Err(at(path, "value has marks, so it cannot be serialized")),
    })
}

/// msgpack of type `ty` as a value, as go-cty's `msgpack.Unmarshal` reads it: any extension
/// is an unknown of the expected type (refinements are not read yet); integers are 64-bit
/// numbers, floats 53-bit, numbers sent as text 512-bit; a `Dynamic` position holds
/// `[type JSON, value]`.
pub fn decode(bytes: &[u8], ty: &Type) -> Result<Value> {
    let mp = rmpv::decode::read_value(&mut &bytes[..]).context("Failed to decode msgpack")?;
    unmarshal(&mp, ty, &mut Path::default())
}

fn unmarshal(mp: &Mp, ty: &Type, path: &mut Path) -> Result<Value> {
    if let Mp::Ext(..) = mp {
        return Ok(Value::unknown(ty.clone()));
    }
    if *ty == Type::Dynamic {
        return match mp {
            Mp::Nil => Ok(Value::null(Type::Dynamic)),
            Mp::Array(pair) if pair.len() == 2 => {
                let type_json = match &pair[0] {
                    Mp::Binary(b) => b.as_slice(),
                    Mp::String(s) => s.as_bytes(),
                    _ => return Err(at(path, "invalid dynamic type")),
                };
                let t = serde_json::from_slice(type_json)
                    .map_err(anyhow::Error::from)
                    .and_then(|j| Type::from_json(&j))
                    .map_err(|e| at(path, e))?;
                unmarshal(&pair[1], &t, path)
            }
            _ => Err(at(
                path,
                "dynamic value array must have exactly two elements",
            )),
        };
    }
    if let Mp::Nil = mp {
        return Ok(Value::null(ty.clone()));
    }
    let mut child = |step: Step, mp: &Mp, t: &Type| {
        path.0.push(step);
        let r = unmarshal(mp, t, path);
        path.0.pop();
        r
    };
    Ok(match (ty, mp) {
        (Type::Bool, Mp::Boolean(b)) => Value::Bool(*b),
        (Type::Number, Mp::Integer(i)) => match (i.as_i64(), i.as_u64()) {
            (Some(i), _) => Value::Number(Number::int(i)),
            (None, Some(u)) => Value::Number(Number::uint(u)),
            _ => return Err(at(path, "number is required")),
        },
        (Type::Number, Mp::F32(f)) => float(f64::from(*f), path)?,
        (Type::Number, Mp::F64(f)) => float(*f, path)?,
        (Type::Number, Mp::String(_) | Mp::Binary(_)) => match text(mp).and_then(Number::parse) {
            Some(n) => Value::Number(n),
            None => return Err(at(path, "number is required")),
        },
        (Type::String, Mp::String(_) | Mp::Binary(_)) => match text(mp) {
            Some(s) => Value::string(s),
            None => return Err(at(path, "string is required")),
        },
        (Type::List(e) | Type::Set(e), Mp::Array(items)) => {
            let elems = items
                .iter()
                .enumerate()
                .map(|(i, x)| child(Step::Index(i as u64), x, e))
                .collect::<Result<Vec<_>>>()?;
            let t = element_type_of(e, elems.iter());
            match ty {
                Type::Set(_) => Value::set(t, elems),
                _ => Value::list(t, elems),
            }
            .map_err(|e| at(path, e))?
        }
        (Type::Map(e), Mp::Map(entries)) => {
            let mut m = BTreeMap::new();
            for (k, x) in entries {
                let Some(k) = k.as_str() else {
                    return Err(at(path, "non-string key in map"));
                };
                m.insert(k.to_string(), child(Step::Key(k.to_string()), x, e)?);
            }
            let t = element_type_of(e, m.values());
            Value::map(t, m).map_err(|e| at(path, e))?
        }
        (Type::Tuple(ts), Mp::Array(items)) => {
            if items.len() != ts.len() {
                return Err(at(
                    path,
                    format!("a tuple of length {} is required", ts.len()),
                ));
            }
            Value::tuple(
                items
                    .iter()
                    .zip(ts.iter())
                    .enumerate()
                    .map(|(i, (x, t))| child(Step::Index(i as u64), x, t))
                    .collect::<Result<_>>()?,
            )
        }
        (Type::Object(o), Mp::Map(entries)) => {
            if entries.len() != o.attrs.len() {
                let (want, given) = (o.attrs.len(), entries.len());
                return Err(at(
                    path,
                    format!("an object with {want} attributes is required ({given} given)"),
                ));
            }
            let mut m = BTreeMap::new();
            for (k, x) in entries {
                let Some(k) = k.as_str() else {
                    return Err(at(path, "all keys must be strings"));
                };
                let Some(t) = o.attrs.get(k) else {
                    return Err(at(
                        path,
                        format!("unsupported attribute {}", super::set::go_quote(k)),
                    ));
                };
                m.insert(k.to_string(), child(Step::Attr(k.to_string()), x, t)?);
            }
            Value::object(m)
        }
        (t, _) => {
            let what = match t {
                Type::List(_) => "a list",
                Type::Set(_) => "a set",
                Type::Map(_) => "a map",
                Type::Tuple(_) => "a tuple",
                Type::Object(_) => "an object",
                Type::Bool => "bool",
                Type::Number => "number",
                _ => "string",
            };
            return Err(at(path, format!("{what} is required")));
        }
    })
}

/// A msgpack string, or binary holding UTF-8, as the Go decoder's `DecodeString` reads both.
fn text(mp: &Mp) -> Option<&str> {
    match mp {
        Mp::String(s) => s.as_str(),
        Mp::Binary(b) => std::str::from_utf8(b).ok(),
        _ => None,
    }
}

fn float(f: f64, path: &Path) -> Result<Value> {
    Number::float(f)
        .map(Value::Number)
        .ok_or_else(|| at(path, "number is required"))
}
