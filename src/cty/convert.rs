//! cty's conversion and unification (go-cty's `convert` package), and the untyped JSON
//! versions the evaluator still uses.

use std::collections::BTreeMap;

use anyhow::{bail, Context, Result};
use serde_json::Value as Json;

use super::set::go_quote;
use super::value::element_type_of;
use super::{number, Number, Path, Step, Type, Value};

// ─── JSON values ────────────────────────────────────────────────────────────

/// A value's type, as cty unifies types (`null` fits any).
#[derive(Clone, PartialEq)]
pub(crate) enum Ty {
    Null,
    Str,
    Num,
    Bool,
    Tuple(Vec<Ty>),
    Obj(std::collections::BTreeMap<String, Ty>),
    List(Box<Ty>),
    Map(Box<Ty>),
}

pub(crate) fn ty_of(v: &Json) -> Ty {
    match v {
        Json::Null => Ty::Null,
        Json::String(_) => Ty::Str,
        Json::Number(_) => Ty::Num,
        Json::Bool(_) => Ty::Bool,
        Json::Array(a) => Ty::Tuple(a.iter().map(ty_of).collect()),
        Json::Object(m) => Ty::Obj(m.iter().map(|(k, v)| (k.clone(), ty_of(v))).collect()),
    }
}

/// cty's `UnifyUnsafe`: the one type all of `tys` convert to.
pub(crate) fn unify_types(tys: &[Ty]) -> Result<Ty> {
    unify_types_with(tys, false)
}

/// [`unify_types`]; `null_ok`: a bare `null` may stand beside lists and objects here (the
/// values of a map, as `tomap` takes them). Below the top it never may, as in cty.
fn unify_types_with(tys: &[Ty], null_ok: bool) -> Result<Ty> {
    let structured = |t: &Ty| matches!(t, Ty::Tuple(_) | Ty::Obj(_) | Ty::List(_) | Ty::Map(_));
    if !null_ok && tys.contains(&Ty::Null) && tys.iter().any(structured) {
        bail!("cannot convert null and a list or object to one type");
    }
    let tys: Vec<&Ty> = tys.iter().filter(|t| **t != Ty::Null).collect();
    let Some(first) = tys.first() else {
        return Ok(Ty::Null);
    };
    if tys.iter().all(|t| t == first) {
        return Ok((*first).clone());
    }
    let prim = |t: &Ty| matches!(t, Ty::Str | Ty::Num | Ty::Bool);
    if tys.iter().all(|t| prim(t)) {
        if tys.iter().any(|t| **t == Ty::Str) {
            return Ok(Ty::Str);
        }
        bail!("cannot convert numbers and bools to one type");
    }
    let elems = |t: &Ty| -> Option<Vec<Ty>> {
        match t {
            Ty::Tuple(v) => Some(v.clone()),
            Ty::List(e) => Some(vec![(**e).clone()]),
            _ => None,
        }
    };
    // Tuples of one length unify element by element; otherwise into a list.
    let tuples: Option<Vec<&Vec<Ty>>> = tys
        .iter()
        .map(|t| match t {
            Ty::Tuple(v) => Some(v),
            _ => None,
        })
        .collect();
    if let Some(tuples) = tuples {
        if tuples.iter().all(|t| t.len() == tuples[0].len()) {
            return (0..tuples[0].len())
                .map(|k| unify_types(&tuples.iter().map(|t| t[k].clone()).collect::<Vec<_>>()))
                .collect::<Result<Vec<_>>>()
                .map(Ty::Tuple);
        }
    }
    if let Some(all) = tys.iter().map(|t| elems(t)).collect::<Option<Vec<_>>>() {
        let flat: Vec<Ty> = all.into_iter().flatten().collect();
        return Ok(Ty::List(Box::new(unify_types(&flat)?)));
    }
    let objs: Option<Vec<&std::collections::BTreeMap<String, Ty>>> = tys
        .iter()
        .map(|t| match t {
            Ty::Obj(m) => Some(m),
            _ => None,
        })
        .collect();
    if let Some(objs) = objs {
        if objs.iter().all(|m| m.keys().eq(objs[0].keys())) {
            let mut out = std::collections::BTreeMap::new();
            for k in objs[0].keys() {
                let attr: Vec<Ty> = objs.iter().map(|m| m[k].clone()).collect();
                out.insert(k.clone(), unify_types(&attr)?);
            }
            return Ok(Ty::Obj(out));
        }
    }
    let values = |t: &Ty| -> Option<Vec<Ty>> {
        match t {
            Ty::Obj(m) => Some(m.values().cloned().collect()),
            Ty::Map(e) => Some(vec![(**e).clone()]),
            _ => None,
        }
    };
    if let Some(all) = tys.iter().map(|t| values(t)).collect::<Option<Vec<_>>>() {
        let flat: Vec<Ty> = all.into_iter().flatten().collect();
        return Ok(Ty::Map(Box::new(unify_types(&flat)?)));
    }
    bail!("the values have no common type")
}

/// `v` converted to `ty` (one `unify_types` gave).
fn convert_value(v: &Json, ty: &Ty) -> Result<Json> {
    Ok(match (v, ty) {
        (Json::Null, _) | (_, Ty::Null) => v.clone(),
        (Json::Number(n), Ty::Str) => Json::String(number::to_text(n)?),
        (Json::Bool(b), Ty::Str) => Json::String(b.to_string()),
        (Json::Array(a), Ty::List(e)) => Json::Array(
            a.iter()
                .map(|x| convert_value(x, e))
                .collect::<Result<_>>()?,
        ),
        (Json::Array(a), Ty::Tuple(ts)) => Json::Array(
            a.iter()
                .zip(ts)
                .map(|(x, t)| convert_value(x, t))
                .collect::<Result<_>>()?,
        ),
        (Json::Object(m), Ty::Map(e)) => Json::Object(
            m.iter()
                .map(|(k, x)| Ok((k.clone(), convert_value(x, e)?)))
                .collect::<Result<_>>()?,
        ),
        (Json::Object(m), Ty::Obj(ts)) => Json::Object(
            m.iter()
                .map(|(k, x)| {
                    Ok((
                        k.clone(),
                        ts.get(k).map_or(Ok(x.clone()), |t| convert_value(x, t))?,
                    ))
                })
                .collect::<Result<_>>()?,
        ),
        _ => v.clone(),
    })
}

/// Elements of a list or set have one type: cty unifies them (`toset(["b", 1])` is
/// `["1", "b"]`, `tolist([[1], ["a"]])` is `[["1"], ["a"]]`).
/// The elements of a list or set (`tolist`, `toset`, `distinct`, the set functions): as
/// [`unify`], and a bare `null` beside a list or object has no common type, as in cty.
pub(crate) fn unify_elements(items: &[Json]) -> Result<Vec<Json>> {
    let ty = unify_types(&items.iter().map(ty_of).collect::<Vec<_>>())
        .context("cannot convert the values to a list or set of any single type")?;
    items.iter().map(|v| convert_value(v, &ty)).collect()
}

/// Values unified as a map's (`tomap`) or arguments' (`coalesce`): a top-level `null` may
/// stand beside lists and objects.
pub(crate) fn unify_json(items: &[Json]) -> Result<Vec<Json>> {
    let ty = unify_types_with(&items.iter().map(ty_of).collect::<Vec<_>>(), true)
        .context("cannot convert the values to a list or set of any single type")?;
    items.iter().map(|v| convert_value(v, &ty)).collect()
}

// ─── Typed conversion ───────────────────────────────────────────────────────

/// A value that does not convert: cty's message, and where in the value it failed. OpenTofu
/// prints the message alone for a variable ("a number is required"); callers that name an
/// attribute add it themselves.
#[derive(Clone, Debug, PartialEq, thiserror::Error)]
#[error("{msg}")]
pub struct ConvertError {
    pub path: Path,
    pub msg: String,
}

fn fail<T>(path: &Path, msg: impl Into<String>) -> Result<T, ConvertError> {
    Err(ConvertError {
        path: path.clone(),
        msg: msg.into(),
    })
}

/// `v` converted to `want` as go-cty's `convert.Convert` does (its unsafe conversions, as
/// OpenTofu uses): numbers and bools to strings, strings to numbers and bools, tuples to lists
/// and sets, objects to maps and maps to objects, lists and sets to each other, element by
/// element; `Dynamic` takes anything. Optional attributes of `want` may be missing (they
/// become null) and extra attributes are dropped. Marks stay where they were, so element
/// marks reach a set made from a list. Null and unknown values convert to a null or unknown of
/// the wanted type.
pub fn convert(v: &Value, want: &Type) -> Result<Value, ConvertError> {
    let got = v.ty();
    if got == *want {
        return Ok(v.clone());
    }
    if !convertible(&got, want) {
        return fail(&Path::default(), mismatch_message(&got, want));
    }
    conv(v.clone(), want, &mut Path::default())
}

/// Whether go-cty has a conversion from `got` to `want` (`GetConversionUnsafe` is not nil).
fn convertible(got: &Type, want: &Type) -> bool {
    let elem = |g: &Type, w: &Type| g == w || convertible(g, w);
    match (got, want) {
        _ if got == want => true,
        (_, Type::Dynamic) | (Type::Dynamic, _) => true,
        (Type::Number | Type::Bool, Type::String) => true,
        (Type::String, Type::Number | Type::Bool) => true,
        (Type::Object(g), Type::Object(w)) => w.attrs.iter().all(|(k, wt)| match g.attrs.get(k) {
            Some(gt) => elem(gt, wt),
            None => w.optional.contains(k),
        }),
        (Type::Tuple(g), Type::Tuple(w)) => {
            g.len() == w.len() && g.iter().zip(w.iter()).all(|(g, w)| elem(g, w))
        }
        (Type::List(g) | Type::Set(g), Type::List(w) | Type::Set(w)) => elem(g, w),
        (Type::Map(g), Type::Map(w)) => elem(g, w),
        (Type::Tuple(g), Type::List(w) | Type::Set(w)) => structural_element(g, w, true).is_some(),
        (Type::Object(g), Type::Map(w)) => {
            structural_element(&g.attrs.values().cloned().collect::<Vec<_>>(), w, false).is_some()
        }
        // An optional attribute the map's elements do not convert to fails only if present.
        (Type::Map(g), Type::Object(w)) => w
            .attrs
            .iter()
            .all(|(k, wt)| elem(g, wt) || w.optional.contains(k)),
        _ => false,
    }
}

/// The element type a tuple's or object's parts convert to for a list, set or map of `want`:
/// with `want` dynamic, the type they unify to (for a tuple, dynamic only if every part is).
/// `None` when some part does not convert.
fn structural_element(parts: &[Type], want: &Type, tuple: bool) -> Option<Type> {
    if parts.is_empty() {
        return Some(want.clone());
    }
    let ety = match want {
        Type::Dynamic => {
            let t = unify(parts)?;
            if tuple && t == Type::Dynamic && parts.iter().any(|p| *p != Type::Dynamic) {
                return None;
            }
            t
        }
        w => w.clone(),
    };
    parts
        .iter()
        .all(|p| *p == ety || convertible(p, &ety))
        .then_some(ety)
}

/// [`convert`] once the types are known to convert (go-cty's conversion functions, each
/// wrapped as `getConversion` wraps them).
fn conv(v: Value, want: &Type, path: &mut Path) -> Result<Value, ConvertError> {
    if v.ty() == *want {
        return Ok(v);
    }
    let (v, marks) = v.unmark();
    if *want == Type::Dynamic {
        return Ok(v.mark(marks));
    }
    let out = want.without_optional_attrs_deep();
    let converted = match v {
        Value::Unknown(t, _) => Value::unknown(dynamic_replace(&t, &out)),
        Value::Null(t) => Value::null(dynamic_replace(&t, &out)),
        v => conv_known(v, want, path)?,
    };
    Ok(converted.mark(marks))
}

fn conv_known(v: Value, want: &Type, path: &mut Path) -> Result<Value, ConvertError> {
    let got = v.ty();
    let mut at = |step: Step, v: &Value, t: &Type| {
        path.0.push(step);
        let r = conv(v.clone(), t, path);
        path.0.pop();
        r
    };
    Ok(match (v, want) {
        (Value::Number(n), Type::String) => Value::string(&n.text()),
        (Value::Bool(b), Type::String) => Value::string(if b { "true" } else { "false" }),
        (Value::String(s), Type::Number) => match Number::parse(&s) {
            Some(n) => Value::Number(n),
            None => return fail(path, "a number is required"),
        },
        (Value::String(s), Type::Bool) => match &*s {
            "true" | "1" => Value::Bool(true),
            "false" | "0" => Value::Bool(false),
            s => {
                return match s.to_lowercase().as_str() {
                    l @ ("true" | "false") => fail(
                        path,
                        format!(
                            "a bool is required; to convert from string, use lowercase \"{l}\""
                        ),
                    ),
                    _ => fail(path, "a bool is required"),
                }
            }
        },
        (Value::Object(attrs), Type::Object(w)) => {
            let mut out = BTreeMap::new();
            for (k, a) in attrs.iter() {
                if let Some(t) = w.attrs.get(k) {
                    out.insert(k.clone(), at(Step::Attr(k.clone()), a, t)?);
                }
            }
            for k in &w.optional {
                if !out.contains_key(k) {
                    out.insert(
                        k.clone(),
                        Value::null(
                            w.attrs
                                .get(k)
                                .map_or(Type::Dynamic, Type::without_optional_attrs_deep),
                        ),
                    );
                }
            }
            Value::object(out)
        }
        (Value::Tuple(items), Type::Tuple(ts)) => Value::tuple(
            items
                .iter()
                .zip(ts.iter())
                .enumerate()
                .map(|(i, (x, t))| at(Step::Index(i as u64), x, t))
                .collect::<Result<_, _>>()?,
        ),
        (
            v @ (Value::List(..) | Value::Set(..) | Value::Tuple(_)),
            Type::List(w) | Type::Set(w),
        ) => {
            let to_set = matches!(want, Type::Set(_));
            let (items, from_ety): (Vec<Value>, Option<Type>) = match &v {
                Value::List(e, items) | Value::Set(e, items) => (items.to_vec(), Some(e.clone())),
                Value::Tuple(items) => (items.to_vec(), None),
                _ => (Vec::new(), None),
            };
            // A set whose length is not known yet (unknowns that may merge) gives an unknown
            // list, of the set's own element type as go-cty's `conversionCollectionToList` has it.
            if let (false, Value::Set(e, _)) = (to_set, &v) {
                if !v.length().is_ok_and(|l| l.is_known()) {
                    return Ok(Value::unknown(Type::list(e.clone())));
                }
            }
            let ety = match &got {
                Type::Tuple(ts) => structural_element(ts, w, true).unwrap_or_else(|| (**w).clone()),
                _ => (**w).clone(),
            };
            let items = items
                .iter()
                .enumerate()
                .map(|(i, x)| at(Step::Index(i as u64), x, &ety))
                .collect::<Result<Vec<_>, _>>()?;
            // A tuple's elements may still differ below a dynamic part (`list(list(any))` of
            // `[[1], ["a"]]`): go-cty unifies them (`conversionUnifyListElements`).
            let items = match (&got, to_set) {
                (Type::Tuple(_), false) if !items.is_empty() => {
                    // go-cty passes the path of the last element as the list's.
                    let mut at = path.clone();
                    at.0.push(Step::Index(items.len() as u64 - 1));
                    let steps = (0..items.len()).map(|i| Step::Index(i as u64)).collect();
                    unify_elements_typed(items, steps, &mut at)?
                }
                _ => items,
            };
            let empty_ty = match (&from_ety, &ety) {
                (Some(e), Type::Dynamic) => e.clone(),
                _ => ety.without_optional_attrs_deep(),
            };
            collection(to_set, empty_ty, items, path)?
        }
        (v @ (Value::Map(..) | Value::Object(_)), Type::Map(w)) => {
            let (items, from_ety) = match &v {
                Value::Map(e, m) => ((**m).clone(), Some(e.clone())),
                Value::Object(m) => ((**m).clone(), None),
                _ => (BTreeMap::new(), None),
            };
            let ety = match &got {
                Type::Object(o) => {
                    structural_element(&o.attrs.values().cloned().collect::<Vec<_>>(), w, false)
                        .unwrap_or_else(|| (**w).clone())
                }
                _ => (**w).clone(),
            };
            let mut out = BTreeMap::new();
            for (k, x) in items.iter() {
                out.insert(k.clone(), at(Step::Key(k.clone()), x, &ety)?);
            }
            // As for lists (`conversionUnifyCollectionElements`); a map's own elements already
            // share one type, so only an object's can differ here.
            let structured = ety.is_collection() || matches!(ety, Type::Object(_));
            if matches!(got, Type::Object(_)) && structured && !out.is_empty() {
                let keys: Vec<String> = out.keys().cloned().collect();
                let steps = keys.iter().map(|k| Step::Key(k.clone())).collect();
                let unified = unify_elements_typed(out.into_values().collect(), steps, path)?;
                out = keys.into_iter().zip(unified).collect();
            }
            let empty = match (from_ety, &ety) {
                (Some(e), Type::Dynamic) => e,
                _ => ety.without_optional_attrs_deep(),
            };
            let ty = element_type_of(&empty, out.values());
            match Value::map(ty, out) {
                Ok(m) => m,
                Err(_) => {
                    let noun = if matches!(got, Type::Object(_)) {
                        "attribute"
                    } else {
                        "element"
                    };
                    return fail(
                        path,
                        format!("{noun} types must all match for conversion to map"),
                    );
                }
            }
        }
        (Value::Map(e, m), Type::Object(w)) => {
            let mut out = BTreeMap::new();
            for (k, x) in m.iter() {
                let Some(t) = w.attrs.get(k) else {
                    continue;
                };
                if !(*t == e || convertible(&e, t)) {
                    let why = mismatch_message(&x.ty(), t);
                    let k = go_quote(k);
                    return fail(
                        path,
                        format!("map element type is incompatible with attribute {k}: {why}"),
                    );
                }
                out.insert(k.clone(), at(Step::Key(k.clone()), x, t)?);
            }
            for (k, t) in w.attrs.iter() {
                if !out.contains_key(k) {
                    if !w.optional.contains(k) {
                        return fail(
                            path,
                            format!("map has no element for required attribute {}", go_quote(k)),
                        );
                    }
                    out.insert(k.clone(), Value::null(t.without_optional_attrs_deep()));
                }
            }
            Value::object(out)
        }
        (_, w) => return fail(path, mismatch_message(&got, w)),
    })
}

/// A list or set of converted `items`, whose types must agree; `empty` is the element type
/// when there are none.
fn collection(
    to_set: bool,
    empty: Type,
    items: Vec<Value>,
    path: &Path,
) -> Result<Value, ConvertError> {
    let ety = element_type_of(&empty, items.iter());
    let made = match to_set {
        true => Value::set(ety, items),
        false => Value::list(ety, items),
    };
    made.or_else(|_| {
        let kind = if to_set { "set" } else { "list" };
        fail(
            path,
            format!("element types must all match for conversion to {kind}"),
        )
    })
}

/// `items` converted to the type they unify to, each at `path` and its step; an error when
/// they have none.
fn unify_elements_typed(
    items: Vec<Value>,
    steps: Vec<Step>,
    path: &mut Path,
) -> Result<Vec<Value>, ConvertError> {
    let types: Vec<Type> = items.iter().map(Value::ty).collect();
    let Some(ty) = unify(&types) else {
        return fail(path, "cannot find a common base type for all elements");
    };
    items
        .into_iter()
        .zip(steps)
        .map(|(v, step)| {
            if v.ty() == ty {
                return Ok(v);
            }
            path.0.push(step);
            let r = conv(v, &ty, path);
            path.0.pop();
            r
        })
        .collect()
}

/// The type of a null or unknown `in` converted to `out`: `out`, with its `Dynamic` parts
/// taken from `in` (go-cty's `dynamicReplace`).
fn dynamic_replace(input: &Type, out: &Type) -> Type {
    let unified = |ts: &[Type]| unify(ts).unwrap_or(Type::Dynamic);
    match (input, out) {
        (Type::Dynamic, _) => out.clone(),
        (_, Type::Dynamic) => input.clone(),
        (Type::Map(i), Type::Map(o)) => Type::map(dynamic_replace(i, o)),
        (Type::Object(i), Type::Map(o)) => Type::map(dynamic_replace(
            &unified(&i.attrs.values().cloned().collect::<Vec<_>>()),
            o,
        )),
        (Type::Map(i), Type::Object(o)) => Type::object(
            o.attrs
                .iter()
                .map(|(k, t)| (k.clone(), dynamic_replace(i, t)))
                .collect(),
        ),
        (Type::Object(i), Type::Object(o)) => Type::object(
            o.attrs
                .iter()
                .map(|(k, t)| {
                    let t = match i.attrs.get(k) {
                        Some(it) => dynamic_replace(it, t),
                        None => t.clone(),
                    };
                    (k.clone(), t)
                })
                .collect(),
        ),
        (_, Type::Object(_)) => Type::object(BTreeMap::new()),
        (Type::Set(i) | Type::List(i), Type::Set(o)) => Type::set(dynamic_replace(i, o)),
        (Type::Set(i) | Type::List(i), Type::List(o)) => Type::list(dynamic_replace(i, o)),
        (Type::Tuple(i), Type::Set(o)) => Type::set(dynamic_replace(&unified(i), o)),
        (Type::Tuple(i), Type::List(o)) => Type::list(dynamic_replace(&unified(i), o)),
        (Type::Tuple(i), Type::Tuple(o)) => Type::tuple(
            i.iter()
                .zip(o.iter())
                .map(|(i, o)| dynamic_replace(i, o))
                .collect(),
        ),
        _ => out.clone(),
    }
}

// ─── Unification ────────────────────────────────────────────────────────────

/// The one type all of `types` convert to, as go-cty's `convert.UnifyUnsafe` finds it (what
/// OpenTofu uses for conditionals and functions such as `coalesce`): lists, sets, maps, objects
/// and tuples of one kind unify element by element, tuples with lists to a list, objects with
/// maps to a map, objects or tuples that differ in shape to a map or list; otherwise the most
/// general of the types that all the others convert to. `None` when there is none.
///
/// Where a collection, object or tuple meets `Dynamic`, the result is `Dynamic` and go-cty's
/// conversions make every value an unknown (`unifyAllAsDynamic`); callers that convert values
/// do so with [`unify_values`], which follows that rule.
pub fn unify(types: &[Type]) -> Option<Type> {
    if types.is_empty() {
        return None;
    }
    let count = |f: fn(&Type) -> bool| types.iter().filter(|t| f(t)).count();
    let maps = count(|t| matches!(t, Type::Map(_)));
    let lists = count(|t| matches!(t, Type::List(_)));
    let sets = count(|t| matches!(t, Type::Set(_)));
    let objects = count(|t| matches!(t, Type::Object(_)));
    let tuples = count(|t| matches!(t, Type::Tuple(_)));
    let dynamics = count(|t| *t == Type::Dynamic);
    let n = types.len();
    if maps > 0 && maps + dynamics == n {
        return unify_collections(types, dynamics > 0, Type::map);
    } else if maps > 0 && maps + objects + dynamics == n {
        if let Some(t @ Type::Map(_)) = unify_as(types, |t| matches!(t, Type::Object(_)), Type::map)
        {
            return Some(t);
        }
    } else if lists > 0 && lists + dynamics == n {
        return unify_collections(types, dynamics > 0, Type::list);
    } else if lists > 0 && lists + tuples + dynamics == n {
        if let Some(t @ Type::List(_)) =
            unify_as(types, |t| matches!(t, Type::Tuple(_)), Type::list)
        {
            return Some(t);
        }
    } else if sets > 0 && sets + dynamics == n {
        return unify_collections(types, dynamics > 0, Type::set);
    } else if objects > 0 && objects + dynamics == n {
        return unify_objects(types, dynamics > 0);
    } else if tuples > 0 && tuples + dynamics == n {
        return unify_tuples(types, dynamics > 0);
    } else if objects > 0 && tuples > 0 {
        return None;
    }
    // The most general type first (go-cty's `sortTypes`): the first that every type converts
    // to wins.
    preference_order(types)
        .into_iter()
        .map(|i| &types[i])
        .find_map(|want| {
            types
                .iter()
                .all(|t| t == want || convertible(t, want))
                .then(|| want.clone())
        })
}

/// `values` converted to the type their types [`unify`] to, as go-cty's `UnifyUnsafe` and its
/// conversions give them: where lists, sets, maps, objects or tuples meet a dynamic type the
/// result is `Dynamic` and every value becomes an unknown of dynamic type (`unifyAllAsDynamic`),
/// marks kept. `None` when the types do not unify or a value does not convert.
pub fn unify_values(values: &[Value]) -> Option<(Type, Vec<Value>)> {
    let types: Vec<Type> = values.iter().map(Value::ty).collect();
    let ty = unify(&types)?;
    if ty == Type::Dynamic && all_as_dynamic(&types) {
        let unknown = |v: &Value| Value::unknown(Type::Dynamic).mark(v.marks());
        return Some((ty, values.iter().map(unknown).collect()));
    }
    let converted = values
        .iter()
        .map(|v| convert(v, &ty).ok())
        .collect::<Option<Vec<_>>>()?;
    Some((ty, converted))
}

/// Whether [`unify`] takes `types` down go-cty's `unifyAllAsDynamic`: they are all of one
/// structural kind (maps, lists, sets, objects or tuples) besides some dynamic types.
fn all_as_dynamic(types: &[Type]) -> bool {
    let dynamics = types.iter().filter(|t| **t == Type::Dynamic).count();
    let kinds: [fn(&Type) -> bool; 5] = [
        |t| matches!(t, Type::Map(_)),
        |t| matches!(t, Type::List(_)),
        |t| matches!(t, Type::Set(_)),
        |t| matches!(t, Type::Object(_)),
        |t| matches!(t, Type::Tuple(_)),
    ];
    dynamics > 0
        && kinds.iter().any(|kind| {
            let n = types.iter().filter(|t| kind(t)).count();
            n > 0 && n + dynamics == types.len()
        })
}

/// The parts of `ty` that unify into one element type: a collection's element type, an
/// object's attribute types, a tuple's element types.
fn parts(ty: &Type) -> Vec<Type> {
    match ty {
        Type::List(e) | Type::Set(e) | Type::Map(e) => vec![(**e).clone()],
        Type::Object(o) => o.attrs.values().cloned().collect(),
        Type::Tuple(ts) => ts.to_vec(),
        _ => Vec::new(),
    }
}

/// The structural types among `types` unified to a map or list (`make`), then all of them
/// unified again (go-cty's `unifyObjectsAsMaps`, `unifyTuplesAsList`).
fn unify_as(types: &[Type], structural: fn(&Type) -> bool, make: fn(Type) -> Type) -> Option<Type> {
    let structs: Vec<Type> = types.iter().filter(|t| structural(t)).cloned().collect();
    let as_collection = unify_into(&structs, make)?;
    let replaced: Vec<Type> = types
        .iter()
        .map(|t| match structural(t) {
            true => as_collection.clone(),
            false => t.clone(),
        })
        .collect();
    unify(&replaced)
}

/// `make` of the type every part of `types` unifies to, when every type converts to it.
fn unify_into(types: &[Type], make: fn(Type) -> Type) -> Option<Type> {
    let all: Vec<Type> = types.iter().flat_map(parts).collect();
    let ret = make(unify(&all)?);
    types
        .iter()
        .all(|t| *t == ret || convertible(t, &ret))
        .then_some(ret)
}

fn unify_collections(types: &[Type], dynamic: bool, make: fn(Type) -> Type) -> Option<Type> {
    match dynamic {
        true => Some(Type::Dynamic),
        false => unify_into(types, make),
    }
}

/// Objects with the same attribute names unify attribute by attribute, others to a map.
fn unify_objects(types: &[Type], dynamic: bool) -> Option<Type> {
    if dynamic {
        return Some(Type::Dynamic);
    }
    let attrs: Vec<&BTreeMap<String, Type>> = types
        .iter()
        .filter_map(|t| match t {
            Type::Object(o) => Some(&o.attrs),
            _ => None,
        })
        .collect();
    if attrs.iter().any(|a| !a.keys().eq(attrs[0].keys())) {
        return unify_into(types, Type::map);
    }
    let mut out = BTreeMap::new();
    for k in attrs[0].keys() {
        out.insert(
            k.clone(),
            unify(&attrs.iter().map(|a| a[k].clone()).collect::<Vec<_>>())?,
        );
    }
    let ret = Type::object(out);
    match types.iter().all(|t| *t == ret || convertible(t, &ret)) {
        true => Some(ret),
        false => unify_into(types, Type::map),
    }
}

/// Tuples of one length unify element by element, others to a list.
fn unify_tuples(types: &[Type], dynamic: bool) -> Option<Type> {
    if dynamic {
        return Some(Type::Dynamic);
    }
    let elems: Vec<Vec<Type>> = types.iter().map(parts).collect();
    if elems.iter().any(|e| e.len() != elems[0].len()) {
        return unify_into(types, Type::list);
    }
    let ret = Type::tuple(
        (0..elems[0].len())
            .map(|i| unify(&elems.iter().map(|e| e[i].clone()).collect::<Vec<_>>()))
            .collect::<Option<_>>()?,
    );
    match types.iter().all(|t| *t == ret || convertible(t, &ret)) {
        true => Some(ret),
        false => unify_into(types, Type::list),
    }
}

/// Indexes of `types`, most general first (go-cty's `sortTypes`: a topological order of
/// "more general than", ties in their given order).
fn preference_order(types: &[Type]) -> Vec<usize> {
    let n = types.len();
    let mut edges = vec![Vec::new(); n];
    let mut in_degree = vec![0; n];
    for i in 0..n {
        for j in i + 1..n {
            match compare_types(&types[i], &types[j]) {
                c if c < 0 => edges[i].push(j),
                c if c > 0 => edges[j].push(i),
                _ => continue,
            }
        }
    }
    for e in edges.iter().flatten() {
        in_degree[*e] += 1;
    }
    let mut order: Vec<usize> = (0..n).filter(|i| in_degree[*i] == 0).collect();
    let mut k = 0;
    while k < order.len() {
        for &j in &edges[order[k]] {
            in_degree[j] -= 1;
            if in_degree[j] == 0 {
                order.push(j);
            }
        }
        k += 1;
    }
    order
}

/// go-cty's `compareTypes`: negative when `a` is the more general (preferred) type.
fn compare_types(a: &Type, b: &Type) -> i32 {
    use Type as T;
    if *a == T::Dynamic || *b == T::Dynamic {
        return match (a, b) {
            (T::Dynamic, T::Dynamic) => 0,
            (T::Dynamic, _) => 1,
            _ => -1,
        };
    }
    if a.is_primitive() && b.is_primitive() && (*a == T::String || *b == T::String) {
        return match (a, b) {
            (T::String, T::String) => 0,
            (T::String, _) => -1,
            _ => 1,
        };
    }
    match (a, b) {
        (T::List(x), T::List(y)) | (T::Set(x), T::Set(y)) | (T::Map(x), T::Map(y)) => {
            return compare_types(x, y)
        }
        _ => {}
    }
    let (a, b, swap) = match (a, b) {
        (T::Tuple(_), T::List(_))
        | (T::Object(_), T::Map(_))
        | (T::Set(_), T::Tuple(_))
        | (T::Set(_), T::List(_)) => (b, a, -1),
        _ => (a, b, 1),
    };
    match (a, b) {
        (T::Tuple(_) | T::List(_), T::Set(_))
        | (T::List(_), T::Tuple(_))
        | (T::Map(_), T::Object(_)) => -swap,
        (T::Object(x), T::Object(y)) => {
            if x.attrs.len() != y.attrs.len() || !x.attrs.keys().eq(y.attrs.keys()) {
                return 0;
            }
            swap * supertype(
                x.attrs
                    .keys()
                    .map(|k| compare_types(&x.attrs[k], &y.attrs[k])),
            )
        }
        (T::Tuple(x), T::Tuple(y)) if x.len() == y.len() => {
            swap * supertype(x.iter().zip(y.iter()).map(|(p, q)| compare_types(p, q)))
        }
        _ => 0,
    }
}

/// -1 when only the first side has a more general part, 1 when only the second has, else 0.
fn supertype(cmps: impl Iterator<Item = i32>) -> i32 {
    let (mut a, mut b) = (false, false);
    for c in cmps {
        a |= c < 0;
        b |= c > 0;
    }
    match (a, b) {
        (true, false) => -1,
        (false, true) => 1,
        _ => 0,
    }
}

// ─── Messages ───────────────────────────────────────────────────────────────

/// go-cty's `typesAreLikelyToCauseConfusion`: whether naming both types would mislead, so
/// only the wanted one is named. (Its object-and-tuple rule matches a tuple given for an
/// object only.)
fn likely_to_confuse(got: &Type, want: &Type) -> bool {
    let dynamic_elem = |t: &Type| t.element_type().is_some_and(Type::has_dynamic);
    !(got.is_primitive() != want.is_primitive()
        || *want == Type::String
        || matches!(
            (got, want),
            (Type::Bool, Type::Number) | (Type::Number, Type::Bool)
        )
        || (got.is_collection()
            && want.is_collection()
            && !dynamic_elem(got)
            && dynamic_elem(want))
        || matches!((got, want), (Type::Tuple(_), Type::Object(_))))
}

/// Why a `got` value does not convert to `want`, as go-cty's `MismatchMessage` says it.
pub fn mismatch_message(got: &Type, want: &Type) -> String {
    match (got, want) {
        (Type::Object(g), Type::Object(w)) => {
            let missing: Vec<&String> = w
                .attrs
                .keys()
                .filter(|k| !g.attrs.contains_key(*k) && !w.optional.contains(*k))
                .collect();
            match missing.as_slice() {
                [] => {}
                [a] => return format!("attribute {} is required", go_quote(a)),
                [a, b] => {
                    return format!(
                        "attributes {} and {} are required",
                        go_quote(a),
                        go_quote(b)
                    )
                }
                [rest @ .., last] => {
                    let rest: Vec<String> = rest.iter().map(|a| go_quote(a)).collect();
                    return format!(
                        "attributes {}, and {} are required",
                        rest.join(", "),
                        go_quote(last)
                    );
                }
            }
            for (k, wt) in w.attrs.iter() {
                if let Some(gt) = g.attrs.get(k) {
                    if gt != wt && !convertible(gt, wt) {
                        let why = mismatch_message(gt, wt);
                        return format!("attribute {}: {why}", go_quote(k));
                    }
                }
            }
            "incorrect object attributes".into()
        }
        (Type::Tuple(_), Type::List(e)) if **e == Type::Dynamic => {
            "all list elements must have the same type".into()
        }
        (Type::Tuple(_), Type::Set(e)) if **e == Type::Dynamic => {
            "all set elements must have the same type".into()
        }
        (Type::Object(_), Type::Map(e)) if **e == Type::Dynamic => {
            "all map elements must have the same type".into()
        }
        (Type::Tuple(_) | Type::Object(_), w) if w.is_collection() => {
            let required = format!("{} required", w.friendly_name_for_constraint());
            let ety = w.element_type().cloned().unwrap_or(Type::Dynamic);
            let all_elements = format!(
                "all elements must be {}",
                ety.friendly_name_for_constraint()
            );
            match (got, w) {
                (Type::Tuple(ts), Type::List(_) | Type::Set(_)) => ts
                    .iter()
                    .enumerate()
                    .find(|(_, t)| **t != ety && !convertible(t, &ety))
                    .map_or(all_elements.clone(), |(i, t)| {
                        format!("element {i}: {}", mismatch_message(t, &ety))
                    }),
                (Type::Object(o), Type::Map(_)) => o
                    .attrs
                    .iter()
                    .find(|(_, t)| **t != ety && !convertible(t, &ety))
                    .map_or(all_elements, |(k, t)| {
                        format!("element {}: {}", go_quote(k), mismatch_message(t, &ety))
                    }),
                _ => required,
            }
        }
        (g, w) if g.is_collection() && w.is_collection() => {
            let same_kind = matches!(
                (g, w),
                (Type::List(_) | Type::Set(_), Type::List(_) | Type::Set(_))
                    | (Type::Map(_), Type::Map(_))
            );
            if !same_kind {
                return format!("{} required", w.friendly_name_for_constraint());
            }
            let noun = match w {
                Type::List(_) => "list element type",
                Type::Set(_) => "set element type",
                _ => "map element type",
            };
            let (ge, we) = (
                g.element_type().unwrap_or(&Type::Dynamic),
                w.element_type().unwrap_or(&Type::Dynamic),
            );
            format!("incorrect {noun}: {}", mismatch_message(ge, we))
        }
        (g, w) if !likely_to_confuse(g, w) => {
            format!(
                "{} required, but have {}",
                w.friendly_name(),
                g.friendly_name()
            )
        }
        (_, w) => format!("{} required", w.friendly_name_for_constraint()),
    }
}
