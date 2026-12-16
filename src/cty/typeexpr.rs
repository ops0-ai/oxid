//! Type constraints (`list(object({ a = optional(string, "x") }))`) and their defaults.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{anyhow, bail, Context, Result};
use serde_json::Value as Json;

use super::number::{number_string, parse_number};
use super::set::set_order;
use super::{convert, Type, Value};

/// A variable's `type` (as written, e.g. `list(object({ a = string }))`) as an HCL expression.
pub(crate) fn parse_type(ty: &str) -> Result<hcl::Expression> {
    let body: hcl::Body =
        hcl::from_str(&format!("t = {ty}")).with_context(|| format!("invalid type `{ty}`"))?;
    Ok(body
        .attributes()
        .next()
        .with_context(|| format!("invalid type `{ty}`"))?
        .expr()
        .clone())
}

/// Convert a variable value to its type constraint, as Terraform does: strings, numbers and
/// bools convert to each other where the value allows, collections convert their elements,
/// objects take the declared attributes (missing `optional(...)` ones get their default or
/// null). Anything else is an error naming the path (`[0].port`).
pub(crate) fn convert_to_type(
    v: Json,
    ty: &hcl::Expression,
    path: &str,
    eval_default: &dyn Fn(&hcl::Expression) -> Result<Json>,
) -> Result<Json> {
    use hcl::Expression as E;
    if v.is_null() {
        return Ok(v);
    }
    let at = |what: &str| match path {
        "" => anyhow!("{what} is required"),
        p => anyhow!("{p}: {what} is required"),
    };
    let simple = match ty {
        E::Variable(name) => Some(name.as_str()),
        E::String(name) => Some(name.as_str()),
        _ => None,
    };
    if let Some(name) = simple {
        return match name {
            "any" => Ok(v),
            "string" => match v {
                Json::String(_) => Ok(v),
                Json::Number(n) => Ok(Json::String(number_string(&n))),
                Json::Bool(b) => Ok(Json::String(b.to_string())),
                _ => Err(at("a string")),
            },
            "number" => match &v {
                Json::Number(_) => Ok(v),
                Json::String(s) => parse_number(s)?.ok_or_else(|| at("a number")),
                _ => Err(at("a number")),
            },
            "bool" => match v.as_str() {
                Some("true" | "1") => Ok(Json::Bool(true)),
                Some("false" | "0") => Ok(Json::Bool(false)),
                _ if v.is_boolean() => Ok(v),
                _ => Err(at("a bool")),
            },
            // Legacy bare collection types: of any element type
            "list" | "set" | "map" => {
                convert_to_type(v, &parse_type(&format!("{name}(any)"))?, path, eval_default)
            }
            other => bail!("unknown type `{other}`"),
        };
    }
    let E::FuncCall(f) = ty else {
        bail!("invalid type constraint `{ty}`");
    };
    let kind = f.name.name.as_str();
    let arg = match f.args.as_slice() {
        [a] => a,
        _ => bail!("invalid type constraint `{ty}`"),
    };
    let item = |i: &dyn std::fmt::Display| match path {
        "" => format!("[{i}]"),
        p => format!("{p}[{i}]"),
    };
    Ok(match (kind, v) {
        ("list" | "set", Json::Array(items)) => {
            let items = items
                .into_iter()
                .enumerate()
                .map(|(i, x)| convert_to_type(x, arg, &item(&i), eval_default))
                .collect::<Result<Vec<_>>>()?;
            Json::Array(if kind == "set" {
                set_order(items, None)?
            } else {
                items
            })
        }
        ("list" | "set", _) => return Err(at(&format!("a {kind}"))),
        ("map", Json::Object(m)) => Json::Object(
            m.into_iter()
                .map(|(k, x)| {
                    let p = item(&format!("\"{k}\""));
                    Ok((k, convert_to_type(x, arg, &p, eval_default)?))
                })
                .collect::<Result<_>>()?,
        ),
        ("map", _) => return Err(at("a map")),
        ("tuple", Json::Array(items)) => {
            let E::Array(types) = arg else {
                bail!("invalid type constraint `{ty}`");
            };
            if items.len() != types.len() {
                return Err(at(&format!("a tuple of {} elements", types.len())));
            }
            Json::Array(
                items
                    .into_iter()
                    .zip(types)
                    .enumerate()
                    .map(|(i, (x, t))| convert_to_type(x, t, &item(&i), eval_default))
                    .collect::<Result<_>>()?,
            )
        }
        ("tuple", _) => return Err(at("a tuple")),
        ("object", Json::Object(mut m)) => {
            let E::Object(attrs) = arg else {
                bail!("invalid type constraint `{ty}`");
            };
            let mut out = serde_json::Map::new();
            for (key, attr_ty) in attrs.iter() {
                let name = match key {
                    hcl::ObjectKey::Identifier(id) => id.to_string(),
                    hcl::ObjectKey::Expression(E::String(s)) => s.clone(),
                    hcl::ObjectKey::Expression(E::Variable(v)) => v.to_string(),
                    other => bail!("invalid attribute name `{other:?}` in type `{ty}`"),
                };
                let p = match path {
                    "" => name.clone(),
                    p => format!("{p}.{name}"),
                };
                // optional(type) / optional(type, default)
                let (attr_ty, default, optional) = match attr_ty {
                    E::FuncCall(o) if o.name.name.as_str() == "optional" => match o.args.as_slice()
                    {
                        [t] => (t, None, true),
                        [t, d] => (t, Some(d), true),
                        _ => bail!("invalid `optional` in type `{ty}`"),
                    },
                    t => (t, None, false),
                };
                let value = match m.remove(&name) {
                    Some(x) if !x.is_null() => x,
                    _ if optional => match default {
                        Some(d) => eval_default(d)?,
                        None => Json::Null,
                    },
                    Some(x) => x,
                    None => bail!("{p}: attribute is required"),
                };
                out.insert(name, convert_to_type(value, attr_ty, &p, eval_default)?);
            }
            Json::Object(out)
        }
        ("object", _) => return Err(at("an object")),
        _ => bail!("unsupported type constraint `{ty}`"),
    })
}

// ─── Typed constraints ──────────────────────────────────────────────────────

/// A parsed type constraint: the type, with `optional` attributes marked, and the defaults
/// of those attributes (hcl's `typeexpr.TypeConstraintWithDefaults`).
#[derive(Clone, Debug, PartialEq)]
pub struct TypeConstraint {
    pub ty: Type,
    pub defaults: Option<Defaults>,
}

/// The defaults of a type's optional attributes (hcl's `typeexpr.Defaults`): `values` for
/// the attributes of an object at this level, `children` for the levels below, keyed by
/// attribute name, by element position for a tuple, and `""` for a collection's elements.
#[derive(Clone, Debug, PartialEq)]
pub struct Defaults {
    pub ty: Type,
    pub values: BTreeMap<String, Value>,
    pub children: BTreeMap<String, Defaults>,
}

/// A variable's `type` as written (`list(object({ a = optional(string, "x") }))`).
/// `eval_default` evaluates an `optional` default; OpenTofu allows no references or
/// functions there.
pub fn parse(
    ty: &str,
    eval_default: &dyn Fn(&hcl::Expression) -> Result<Value>,
) -> Result<TypeConstraint> {
    let (ty, defaults) = type_of(&parse_type(ty)?, eval_default, false)?;
    Ok(TypeConstraint { ty, defaults })
}

/// The type and defaults of a type expression; `attr`: it is an object attribute's, where
/// `optional(...)` may appear.
fn type_of(
    e: &hcl::Expression,
    eval_default: &dyn Fn(&hcl::Expression) -> Result<Value>,
    attr: bool,
) -> Result<(Type, Option<Defaults>)> {
    use hcl::Expression as E;
    let keyword = match e {
        E::Variable(name) => Some(name.as_str()),
        E::String(name) => Some(name.as_str()),
        _ => None,
    };
    if let Some(name) = keyword {
        return Ok((
            match name {
                "any" => Type::Dynamic,
                "string" => Type::String,
                "number" => Type::Number,
                "bool" => Type::Bool,
                // Legacy bare collection types: of any element type.
                "list" => Type::list(Type::Dynamic),
                "set" => Type::set(Type::Dynamic),
                "map" => Type::map(Type::Dynamic),
                other => bail!("unknown type `{other}`"),
            },
            None,
        ));
    }
    let E::FuncCall(f) = e else {
        bail!("invalid type constraint `{e}`");
    };
    let kind = f.name.name.as_str();
    let [arg] = f.args.as_slice() else {
        bail!("invalid type constraint `{e}`");
    };
    let collection = |make: fn(Type) -> Type| -> Result<(Type, Option<Defaults>)> {
        let (t, d) = type_of(arg, eval_default, false)?;
        let ty = make(t);
        let children = d.into_iter().map(|d| (String::new(), d)).collect();
        Ok((ty.clone(), defaults(ty, BTreeMap::new(), children)))
    };
    match (kind, arg) {
        ("list", _) => collection(Type::list),
        ("set", _) => collection(Type::set),
        ("map", _) => collection(Type::map),
        ("tuple", E::Array(elems)) => {
            let mut tys = Vec::new();
            let mut children = BTreeMap::new();
            for (i, t) in elems.iter().enumerate() {
                let (t, d) = type_of(t, eval_default, false)?;
                tys.push(t);
                if let Some(d) = d {
                    children.insert(i.to_string(), d);
                }
            }
            let ty = Type::tuple(tys);
            Ok((ty.clone(), defaults(ty, BTreeMap::new(), children)))
        }
        ("object", E::Object(attrs)) => {
            let mut tys = BTreeMap::new();
            let mut optional = BTreeSet::new();
            let mut values = BTreeMap::new();
            let mut children = BTreeMap::new();
            for (key, t) in attrs.iter() {
                let name = match key {
                    hcl::ObjectKey::Identifier(id) => id.to_string(),
                    hcl::ObjectKey::Expression(E::String(s)) => s.clone(),
                    hcl::ObjectKey::Expression(E::Variable(v)) => v.to_string(),
                    other => bail!("invalid attribute name `{other:?}` in type `{e}`"),
                };
                let (t, default) = match t {
                    E::FuncCall(o) if o.name.name.as_str() == "optional" => {
                        optional.insert(name.clone());
                        match o.args.as_slice() {
                            [t] => (t, None),
                            [t, d] => (t, Some(d)),
                            _ => bail!("invalid `optional` in type `{e}`"),
                        }
                    }
                    t => (t, None),
                };
                let (t, d) = type_of(t, eval_default, true)?;
                if let Some(d) = default {
                    let v = convert(&eval_default(d)?, &t).map_err(|err| {
                        anyhow!(
                            "Invalid default value for optional attribute: This default value is \
                             not compatible with the attribute's type constraint: {err}."
                        )
                    })?;
                    values.insert(name.clone(), v);
                }
                if let Some(d) = d {
                    children.insert(name.clone(), d);
                }
                tys.insert(name, t);
            }
            let ty = Type::object_with_optional(tys, optional);
            Ok((ty.clone(), defaults(ty, values, children)))
        }
        ("optional", _) if !attr => {
            bail!("Keyword \"optional\" is valid only as a modifier for object type attributes.")
        }
        _ => bail!("invalid type constraint `{e}`"),
    }
}

fn defaults(
    ty: Type,
    values: BTreeMap<String, Value>,
    children: BTreeMap<String, Defaults>,
) -> Option<Defaults> {
    (!values.is_empty() || !children.is_empty()).then_some(Defaults {
        ty,
        values,
        children,
    })
}

impl TypeConstraint {
    /// `v` with the defaults applied, then converted to the type, as OpenTofu prepares a
    /// variable's value (defaults are not applied to a null value itself).
    pub fn convert(&self, v: &Value) -> Result<Value> {
        let v = match &self.defaults {
            Some(d) if !v.is_null() => d.apply(v.clone())?,
            _ => v.clone(),
        };
        Ok(convert(&v, &self.ty)?)
    }
}

impl Defaults {
    /// hcl's `Defaults.Apply`: in every object (or map) the defaults are for, a missing or null
    /// attribute takes its default, itself with the defaults below applied. Null and unknown
    /// values are left alone; the value need not be converted yet (a tuple for a list).
    pub fn apply(&self, v: Value) -> Result<Value> {
        if !v.is_known() || v.is_null() {
            return Ok(v);
        }
        let (v, marks) = v.unmark();
        let child = |key: &str, i: usize| match &self.ty {
            Type::List(_) | Type::Set(_) | Type::Map(_) => self.children.get(""),
            Type::Tuple(_) => self.children.get(&i.to_string()),
            Type::Object(_) => self.children.get(key),
            _ => None,
        };
        let apply = |key: &str, i: usize, x: &Value| match child(key, i) {
            Some(d) => d.apply(x.clone()),
            None => Ok(x.clone()),
        };
        let slice = |items: &[Value]| {
            items
                .iter()
                .enumerate()
                .map(|(i, x)| apply("", i, x))
                .collect::<Result<Vec<_>>>()
        };
        let v = match &v {
            Value::List(e, items) => {
                let items = slice(items)?;
                Value::list(items.first().map_or_else(|| e.clone(), Value::ty), items)?
            }
            Value::Set(e, items) => {
                let items = slice(items)?;
                Value::set(items.first().map_or_else(|| e.clone(), Value::ty), items)?
            }
            Value::Tuple(items) => Value::tuple(slice(items)?),
            Value::Map(_, m) | Value::Object(m) => {
                let mut out = m
                    .iter()
                    .map(|(k, x)| Ok((k.clone(), apply(k, 0, x)?)))
                    .collect::<Result<BTreeMap<_, _>>>()?;
                for (k, d) in &self.values {
                    if out.get(k).is_none_or(Value::is_null) {
                        let d = match self.children.get(k) {
                            Some(c) => c.apply(d.clone())?,
                            None => d.clone(),
                        };
                        out.insert(k.clone(), d);
                    }
                }
                match &v {
                    Value::Map(e, _) => Value::map(
                        out.values().next().map_or_else(|| e.clone(), Value::ty),
                        out,
                    )?,
                    _ => Value::object(out),
                }
            }
            _ => v.clone(),
        };
        Ok(v.mark(marks))
    }
}
