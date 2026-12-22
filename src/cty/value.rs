//! cty's values: typed, possibly null or unknown, possibly marked.

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{bail, Result};

use super::{set, Number, Path, Step, Type};

/// Marks a value carries (cty's value marks): sensitivity and ephemerality.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Marks(u8);

impl Marks {
    pub const NONE: Marks = Marks(0);
    pub const SENSITIVE: Marks = Marks(1);
    /// An ephemeral value (OpenTofu 1.11): never stored.
    pub const EPHEMERAL: Marks = Marks(2);

    pub fn is_empty(self) -> bool {
        self.0 == 0
    }

    pub fn union(self, o: Marks) -> Marks {
        Marks(self.0 | o.0)
    }

    /// These marks without those of `o`.
    pub fn without(self, o: Marks) -> Marks {
        Marks(self.0 & !o.0)
    }

    pub fn contains(self, o: Marks) -> bool {
        self.0 & o.0 == o.0
    }
}

/// What is known about an unknown value (cty's refinements). Only "not null" is kept, which a
/// string template with an unknown part gives; a refinement a provider sends is dropped, which
/// only leaves the value less known than in OpenTofu.
#[derive(Clone, Debug, Default)]
pub enum Refinement {
    #[default]
    None,
    NotNull,
}

/// Refinements never make values differ: an unknown is as unknown with or without them (a
/// plan compares values without them, as they come and go with conversions).
impl PartialEq for Refinement {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for Refinement {}

/// A cty value. Collections are built only by the constructors, which check their elements'
/// types, so every value has one type ([`Value::ty`]); sets are in cty's order without
/// duplicates and hold no marks (a set's elements' marks are on the set).
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null(Type),
    Unknown(Type, Refinement),
    Bool(bool),
    Number(Number),
    /// In Unicode normal form C, as cty's `StringVal` makes it.
    String(Arc<str>),
    /// The element type and the elements.
    List(Type, Arc<[Value]>),
    Set(Type, Arc<[Value]>),
    Map(Type, Arc<BTreeMap<String, Value>>),
    Tuple(Arc<[Value]>),
    Object(Arc<BTreeMap<String, Value>>),
    /// Never directly inside another `Marked`, and never with empty marks.
    Marked(Box<Value>, Marks),
}

fn nfc(s: &str) -> String {
    use unicode_normalization::{is_nfc_quick, IsNormalized, UnicodeNormalization};
    match is_nfc_quick(s.chars()) {
        IsNormalized::Yes => s.to_string(),
        _ => s.nfc().collect(),
    }
}

/// The element type: `elem`, or when that is dynamic, the first element's type that is not
/// (cty's `ListVal`, `SetVal` and `MapVal` take it from the elements, so `concat` of a list
/// and an empty `list(dynamic)` holds the list's objects). Every element must be of that type,
/// or a null or unknown of dynamic type, as cty's `ListVal` allows.
fn check_elements<'a>(
    kind: &str,
    elem: Type,
    items: impl Iterator<Item = &'a Value> + Clone,
) -> Result<Type> {
    let elem = match elem {
        Type::Dynamic => (items.clone().map(Value::ty))
            .find(|t| *t != Type::Dynamic)
            .unwrap_or(Type::Dynamic),
        elem => elem,
    };
    for v in items {
        let ty = v.ty();
        if ty != elem && ty != Type::Dynamic {
            bail!(
                "a {kind} of {} cannot hold a {}",
                elem.friendly_name(),
                ty.friendly_name()
            );
        }
    }
    Ok(elem)
}

/// `v` as an element of type `elem`: a null or unknown of dynamic type takes the element type,
/// as it does in go-cty, where a collection keeps the raw value and reads it back typed.
fn as_element(v: Value, elem: &Type) -> Value {
    let (inner, marks) = v.unmark();
    match inner {
        Value::Null(Type::Dynamic) => Value::null(elem.clone()),
        Value::Unknown(Type::Dynamic, r) => Value::Unknown(elem.clone(), r),
        v => v,
    }
    .mark(marks)
}

impl Value {
    pub fn null(ty: Type) -> Value {
        Value::Null(ty)
    }

    pub fn unknown(ty: Type) -> Value {
        Value::Unknown(ty, Refinement::None)
    }

    pub fn string(s: &str) -> Value {
        Value::String(nfc(s).into())
    }

    /// A list (cty's `ListVal`): every element of type `elem`. Element marks stay on the
    /// elements.
    pub fn list(elem: Type, items: Vec<Value>) -> Result<Value> {
        let elem = check_elements("list", elem, items.iter())?;
        let items = items.into_iter().map(|v| as_element(v, &elem));
        Ok(Value::List(elem.clone(), items.collect()))
    }

    /// A set (cty's `SetVal`): duplicates dropped, in cty's order, and the elements' marks moved
    /// to the set.
    pub fn set(elem: Type, items: Vec<Value>) -> Result<Value> {
        let elem = check_elements("set", elem, items.iter())?;
        let mut marks = Marks::NONE;
        let items = items
            .into_iter()
            .map(|v| {
                let (v, m) = as_element(v, &elem).unmark_deep();
                marks = marks.union(m);
                v
            })
            .collect();
        Ok(Value::Set(elem, set::build(items)?.into()).mark(marks))
    }

    /// A map (cty's `MapVal`): every element of type `elem`, keys in normal form C.
    pub fn map(elem: Type, items: BTreeMap<String, Value>) -> Result<Value> {
        let elem = check_elements("map", elem, items.values())?;
        let items = items
            .into_iter()
            .map(|(k, v)| (k, as_element(v, &elem)))
            .collect();
        Ok(Value::Map(elem, Arc::new(nfc_keys(items))))
    }

    pub fn tuple(items: Vec<Value>) -> Value {
        Value::Tuple(items.into())
    }

    /// An object (cty's `ObjectVal`), attribute names in normal form C.
    pub fn object(attrs: BTreeMap<String, Value>) -> Value {
        Value::Object(Arc::new(nfc_keys(attrs)))
    }

    /// The value's type; marks do not change it.
    pub fn ty(&self) -> Type {
        match self {
            Value::Null(t) | Value::Unknown(t, _) => t.clone(),
            Value::Bool(_) => Type::Bool,
            Value::Number(_) => Type::Number,
            Value::String(_) => Type::String,
            Value::List(e, _) => Type::List(Arc::new(e.clone())),
            Value::Set(e, _) => Type::Set(Arc::new(e.clone())),
            Value::Map(e, _) => Type::Map(Arc::new(e.clone())),
            Value::Tuple(items) => Type::tuple(items.iter().map(Value::ty).collect()),
            Value::Object(attrs) => {
                Type::object(attrs.iter().map(|(k, v)| (k.clone(), v.ty())).collect())
            }
            Value::Marked(v, _) => v.ty(),
        }
    }

    /// The value with its own marks removed (an element's marks stay).
    pub fn unmarked(&self) -> &Value {
        match self {
            Value::Marked(v, _) => v,
            v => v,
        }
    }

    /// Whether no unknown in the value could still change its type (cty's
    /// `HasWhollyKnownType`): a null counts as known, an unknown of dynamic type does not.
    pub fn has_wholly_known_type(&self) -> bool {
        match self.unmarked() {
            Value::Null(_) => true,
            Value::Unknown(t, _) => !t.has_dynamic(),
            Value::List(_, items) | Value::Set(_, items) | Value::Tuple(items) => {
                items.iter().all(Value::has_wholly_known_type)
            }
            Value::Map(_, m) | Value::Object(m) => m.values().all(Value::has_wholly_known_type),
            _ => true,
        }
    }

    /// Whether the value itself is known (cty's `IsKnown`): a known list may hold unknowns.
    pub fn is_known(&self) -> bool {
        !matches!(self.unmarked(), Value::Unknown(..))
    }

    /// Whether nothing in the value is unknown (cty's `IsWhollyKnown`).
    pub fn is_wholly_known(&self) -> bool {
        match self.unmarked() {
            Value::Unknown(..) => false,
            Value::List(_, items) | Value::Set(_, items) | Value::Tuple(items) => {
                items.iter().all(Value::is_wholly_known)
            }
            Value::Map(_, m) | Value::Object(m) => m.values().all(Value::is_wholly_known),
            _ => true,
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self.unmarked(), Value::Null(_))
    }

    /// The value's own marks (not its elements').
    pub fn marks(&self) -> Marks {
        match self {
            Value::Marked(_, m) => *m,
            _ => Marks::NONE,
        }
    }

    /// The value with `m` added to its own marks.
    pub fn mark(self, m: Marks) -> Value {
        match self {
            _ if m.is_empty() => self,
            Value::Marked(v, old) => Value::Marked(v, old.union(m)),
            v => Value::Marked(Box::new(v), m),
        }
    }

    /// The value without its own marks `m` (its other marks and its elements' stay).
    pub fn unmark_only(self, m: Marks) -> Value {
        let (v, own) = self.unmark();
        v.mark(own.without(m))
    }

    /// Whether the value or anything in it carries the mark `m`.
    pub fn has_mark(&self, m: Marks) -> bool {
        self.marked_paths().iter().any(|(_, own)| own.contains(m))
    }

    /// The value without its own marks, and those marks (cty's `Unmark`).
    pub fn unmark(self) -> (Value, Marks) {
        match self {
            Value::Marked(v, m) => (*v, m),
            v => (v, Marks::NONE),
        }
    }

    /// The value without any marks, and all of them (cty's `UnmarkDeep`).
    pub fn unmark_deep(self) -> (Value, Marks) {
        if !self.has_marks() {
            return (self, Marks::NONE);
        }
        let (v, mut marks) = self.unmark();
        let mut take = |v: &Value| {
            let (v, m) = v.clone().unmark_deep();
            marks = marks.union(m);
            v
        };
        let v = match v {
            Value::List(e, items) => Value::List(e, items.iter().map(&mut take).collect()),
            Value::Tuple(items) => Value::Tuple(items.iter().map(&mut take).collect()),
            Value::Map(e, m) => Value::Map(
                e,
                Arc::new(m.iter().map(|(k, v)| (k.clone(), take(v))).collect()),
            ),
            Value::Object(m) => Value::Object(Arc::new(
                m.iter().map(|(k, v)| (k.clone(), take(v))).collect(),
            )),
            v => v,
        };
        (v, marks)
    }

    /// Whether the value or anything in it is marked (cty's `ContainsMarked`).
    pub fn has_marks(&self) -> bool {
        match self {
            Value::Marked(..) => true,
            Value::List(_, items) | Value::Tuple(items) => items.iter().any(Value::has_marks),
            Value::Map(_, m) | Value::Object(m) => m.values().any(Value::has_marks),
            _ => false,
        }
    }

    /// Every marked part of the value: its path from the value, and its own marks.
    pub fn marked_paths(&self) -> Vec<(Path, Marks)> {
        let mut out = Vec::new();
        self.collect_marks(&mut Path::default(), &mut out);
        out
    }

    fn collect_marks(&self, at: &mut Path, out: &mut Vec<(Path, Marks)>) {
        if let Value::Marked(_, m) = self {
            out.push((at.clone(), *m));
        }
        let mut each = |step: Step, v: &Value| {
            at.0.push(step);
            v.collect_marks(at, out);
            at.0.pop();
        };
        match self.unmarked() {
            Value::List(_, items) | Value::Tuple(items) => {
                for (i, v) in items.iter().enumerate() {
                    each(Step::Index(i as u64), v);
                }
            }
            Value::Map(_, m) => m.iter().for_each(|(k, v)| each(Step::Key(k.clone()), v)),
            Value::Object(m) => m.iter().for_each(|(k, v)| each(Step::Attr(k.clone()), v)),
            _ => {}
        }
    }

    /// The value with `marks` added at each path (cty's `MarkWithPaths`). A path into a set
    /// marks the set, which holds its elements' marks; a path that leads nowhere marks nothing.
    pub fn mark_paths(self, marks: &[(Path, Marks)]) -> Value {
        marks
            .iter()
            .fold(self, |v, (path, m)| v.mark_at(&path.0, *m))
    }

    fn mark_at(self, steps: &[Step], m: Marks) -> Value {
        let Some((step, rest)) = steps.split_first() else {
            return self.mark(m);
        };
        let (v, own) = self.unmark();
        let v = match (v, step) {
            (Value::List(e, items), Step::Index(i)) if (*i as usize) < items.len() => {
                Value::List(e, with_item(&items, *i as usize, rest, m))
            }
            (Value::Tuple(items), Step::Index(i)) if (*i as usize) < items.len() => {
                Value::Tuple(with_item(&items, *i as usize, rest, m))
            }
            (Value::Map(e, map), Step::Key(k) | Step::Attr(k)) if map.contains_key(k) => {
                Value::Map(e, with_entry(&map, k, rest, m))
            }
            (Value::Object(map), Step::Key(k) | Step::Attr(k)) if map.contains_key(k) => {
                Value::Object(with_entry(&map, k, rest, m))
            }
            (v @ Value::Set(..), _) => v.mark(m),
            (v, _) => v,
        };
        v.mark(own)
    }

    /// The attribute `name` of an object (cty's `GetAttr`): unknown of the attribute's type in
    /// an unknown object; the object's marks added to the attribute's.
    pub fn get_attr(&self, name: &str) -> Result<Value> {
        let marks = self.marks();
        let name = &nfc(name);
        let v = match self.unmarked() {
            Value::Object(m) => match m.get(name) {
                Some(v) => v.clone(),
                None => bail!("object has no attribute \"{name}\""),
            },
            Value::Unknown(Type::Object(o), _) => match o.attrs.get(name) {
                Some(t) => Value::unknown(t.clone()),
                None => bail!("object has no attribute \"{name}\""),
            },
            Value::Unknown(Type::Dynamic, _) => Value::unknown(Type::Dynamic),
            Value::Null(_) => bail!("attempt to get attribute \"{name}\" from null value"),
            v => bail!("{} has no attributes", v.ty().friendly_name()),
        };
        Ok(v.mark(marks))
    }

    /// The element at `key` of a list, tuple or map (cty's `Index`): unknown when the
    /// collection or the key is; the collection's and the key's marks added to the element's.
    pub fn index(&self, key: &Value) -> Result<Value> {
        let marks = self.marks().union(key.marks());
        let (coll, key) = (self.unmarked(), key.unmarked());
        let elem_ty = match coll.ty() {
            Type::List(e) | Type::Map(e) => (*e).clone(),
            _ => Type::Dynamic,
        };
        if !coll.is_known() || !key.is_known() {
            let ty = match (coll.ty(), key) {
                (Type::Tuple(ts), Value::Number(n)) => n
                    .as_i64()
                    .and_then(|i| ts.get(usize::try_from(i).ok()?).cloned())
                    .unwrap_or(Type::Dynamic),
                _ => elem_ty,
            };
            return Ok(Value::unknown(ty).mark(marks));
        }
        let v = match (coll, key) {
            (Value::List(_, items) | Value::Tuple(items), Value::Number(n)) => {
                match n
                    .as_i64()
                    .filter(|_| n.is_int())
                    .and_then(|i| usize::try_from(i).ok())
                {
                    Some(i) if i < items.len() => items[i].clone(),
                    _ => {
                        bail!("the given key does not identify an element in this collection value")
                    }
                }
            }
            (Value::Map(_, m), Value::String(k)) => match m.get(&**k) {
                Some(v) => v.clone(),
                None => {
                    bail!("the given key does not identify an element in this collection value")
                }
            },
            (Value::Null(_), _) => bail!("cannot index a null value"),
            (c, k) => bail!(
                "cannot index a {} with a {}",
                c.ty().friendly_name(),
                k.ty().friendly_name()
            ),
        };
        Ok(v.mark(marks))
    }

    /// The number of elements (cty's `Length`): unknown for an unknown collection, and for a
    /// set holding more than one element when any is not wholly known (they may turn out
    /// equal). A tuple's length is its type's.
    pub fn length(&self) -> Result<Value> {
        let marks = self.marks();
        let n = match (self.unmarked(), self.ty()) {
            (_, Type::Tuple(ts)) => Some(ts.len()),
            (Value::Unknown(..), _) => None,
            (Value::Set(_, items), _)
                if items.len() > 1 && !items.iter().all(Value::is_wholly_known) =>
            {
                None
            }
            (Value::List(_, items) | Value::Set(_, items), _) => Some(items.len()),
            (Value::Map(_, m), _) => Some(m.len()),
            (v, _) => bail!("{} has no length", v.ty().friendly_name()),
        };
        let v = match n {
            Some(n) => Value::Number(Number::int(n as i64)),
            None => Value::unknown(Type::Number),
        };
        Ok(v.mark(marks))
    }

    /// cty's `Equals`: a bool, or an unknown bool when the answer depends on what is not yet
    /// known; values of different types are not equal. The result carries every mark of both
    /// sides. Elements are compared in order and the first unknown or unequal pair decides;
    /// Go walks objects and maps in random order, oxid in key order.
    pub fn equals(&self, other: &Value) -> Value {
        let (a, ma) = self.clone().unmark_deep();
        let (b, mb) = other.clone().unmark_deep();
        match equal(&a, &b) {
            Some(x) => Value::Bool(x),
            None => Value::unknown(Type::Bool),
        }
        .mark(ma.union(mb))
    }

    /// cty's `RawEquals`: the same type, marks, known-ness and value.
    pub fn raw_equals(&self, other: &Value) -> bool {
        self == other
    }
}

/// The element type cty's `ListVal`, `SetVal` and `MapVal` infer for decoded `items` of
/// expected element type `ety`: the first that is not dynamic (a dynamic `ety` may hold
/// values of any one type), else `ety`'s for no elements.
pub(crate) fn element_type_of<'a>(ety: &Type, mut items: impl Iterator<Item = &'a Value>) -> Type {
    let mut seen = false;
    items
        .find_map(|v| {
            seen = true;
            Some(v.ty()).filter(|t| *t != Type::Dynamic)
        })
        .unwrap_or(if seen { Type::Dynamic } else { ety.clone() })
}

fn nfc_keys(m: BTreeMap<String, Value>) -> BTreeMap<String, Value> {
    m.into_iter().map(|(k, v)| (nfc(&k), v)).collect()
}

fn with_item(items: &[Value], i: usize, rest: &[Step], m: Marks) -> Arc<[Value]> {
    let mut items = items.to_vec();
    items[i] = items[i].clone().mark_at(rest, m);
    items.into()
}

fn with_entry(
    map: &BTreeMap<String, Value>,
    k: &str,
    rest: &[Step],
    m: Marks,
) -> Arc<BTreeMap<String, Value>> {
    let mut map = map.clone();
    if let Some(v) = map.get_mut(k) {
        *v = v.clone().mark_at(rest, m);
    }
    Arc::new(map)
}

/// [`Value::equals`] of unmarked values; `None` is unknown.
fn equal(a: &Value, b: &Value) -> Option<bool> {
    let (ta, tb) = (a.ty(), b.ty());
    match (a.is_known(), b.is_known()) {
        (false, false) => return None,
        (true, false) | (false, true) => {
            let (known, unknown_ty, known_ty) = if a.is_known() {
                (a, &tb, &ta)
            } else {
                (b, &ta, &tb)
            };
            let unknown = if a.is_known() { b } else { a };
            if known.is_null() && matches!(unknown, Value::Unknown(_, Refinement::NotNull)) {
                return Some(false);
            }
            // A null equals a null of any type, so a known null waits for the unknown.
            return match known.is_null() || unknown_ty.has_dynamic() || known_ty == unknown_ty {
                true => None,
                false => Some(false),
            };
        }
        _ => {}
    }
    match (a.is_null(), b.is_null()) {
        (true, true) => return Some(true),
        (true, false) | (false, true) => return Some(false),
        _ => {}
    }
    if !a.has_wholly_known_type() || !b.has_wholly_known_type() {
        return match ta.conforms_to(&tb) || tb.conforms_to(&ta) {
            true => None,
            false => Some(false),
        };
    }
    if ta != tb {
        return Some(false);
    }
    let all = |pairs: &mut dyn Iterator<Item = (&Value, &Value)>| {
        for (x, y) in pairs {
            if !equal(x, y)? {
                return Some(false);
            }
        }
        Some(true)
    };
    match (a, b) {
        (Value::Bool(x), Value::Bool(y)) => Some(x == y),
        (Value::Number(x), Value::Number(y)) => Some(x == y),
        (Value::String(x), Value::String(y)) => Some(x == y),
        (Value::List(_, x), Value::List(_, y)) | (Value::Tuple(x), Value::Tuple(y)) => {
            match x.len() == y.len() {
                true => all(&mut x.iter().zip(y.iter())),
                false => Some(false),
            }
        }
        (Value::Map(_, x), Value::Map(_, y)) | (Value::Object(x), Value::Object(y)) => {
            if x.len() != y.len() || x.keys().any(|k| !y.contains_key(k)) {
                return Some(false);
            }
            all(&mut x.iter().map(|(k, v)| (v, &y[k])))
        }
        (Value::Set(_, x), Value::Set(_, y)) => {
            if !x.iter().chain(y.iter()).all(Value::is_known) {
                return None;
            }
            // Only within one hash bucket, as go-cty's `Set.Has` looks: `toset([0]) ==
            // toset([-0])` is false.
            let key = |v: &Value| set::bucket_key(v).ok();
            let has = |s: &[Value], v: &Value| {
                s.iter()
                    .any(|w| key(v) == key(w) && equal(v, w) == Some(true))
            };
            Some(x.iter().all(|v| has(y, v)) && y.iter().all(|v| has(x, v)))
        }
        _ => Some(false),
    }
}
