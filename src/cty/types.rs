//! cty's types: their friendly names, their JSON form (`["list","string"]`) both ways, and the
//! type a provider schema block implies.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use anyhow::{Context, Result};
use serde_json::Value as Json;

/// A cty type. `Dynamic` is cty's `DynamicPseudoType`: any type, or a type not yet known.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Type {
    Bool,
    Number,
    String,
    List(Arc<Type>),
    Set(Arc<Type>),
    Map(Arc<Type>),
    Object(Arc<ObjectType>),
    Tuple(Arc<[Type]>),
    Dynamic,
}

/// An object type's attributes. `optional` names attributes a type constraint marks
/// `optional(...)`; conversion removes them, so values never have them (cty's
/// `ObjectWithOptionalAttrs`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ObjectType {
    pub attrs: BTreeMap<String, Type>,
    pub optional: BTreeSet<String>,
}

impl Type {
    pub fn list(elem: Type) -> Type {
        Type::List(Arc::new(elem))
    }

    pub fn set(elem: Type) -> Type {
        Type::Set(Arc::new(elem))
    }

    pub fn map(elem: Type) -> Type {
        Type::Map(Arc::new(elem))
    }

    pub fn tuple(elems: Vec<Type>) -> Type {
        Type::Tuple(elems.into())
    }

    pub fn object(attrs: BTreeMap<String, Type>) -> Type {
        Type::object_with_optional(attrs, BTreeSet::new())
    }

    pub fn object_with_optional(
        attrs: BTreeMap<String, Type>,
        mut optional: BTreeSet<String>,
    ) -> Type {
        optional.retain(|k| attrs.contains_key(k));
        Type::Object(Arc::new(ObjectType { attrs, optional }))
    }

    pub fn is_primitive(&self) -> bool {
        matches!(self, Type::Bool | Type::Number | Type::String)
    }

    pub fn is_collection(&self) -> bool {
        matches!(self, Type::List(_) | Type::Set(_) | Type::Map(_))
    }

    /// The element type of a list, set or map.
    pub fn element_type(&self) -> Option<&Type> {
        match self {
            Type::List(e) | Type::Set(e) | Type::Map(e) => Some(e),
            _ => None,
        }
    }

    /// Whether `Dynamic` appears anywhere in the type (cty's `HasDynamicTypes`).
    pub fn has_dynamic(&self) -> bool {
        match self {
            Type::Dynamic => true,
            Type::List(e) | Type::Set(e) | Type::Map(e) => e.has_dynamic(),
            Type::Object(o) => o.attrs.values().any(Type::has_dynamic),
            Type::Tuple(ts) => ts.iter().any(Type::has_dynamic),
            _ => false,
        }
    }

    /// The type without optional attribute markers, at every depth.
    pub fn without_optional_attrs_deep(&self) -> Type {
        match self {
            Type::List(e) => Type::list(e.without_optional_attrs_deep()),
            Type::Set(e) => Type::set(e.without_optional_attrs_deep()),
            Type::Map(e) => Type::map(e.without_optional_attrs_deep()),
            Type::Object(o) => Type::object(
                o.attrs
                    .iter()
                    .map(|(k, t)| (k.clone(), t.without_optional_attrs_deep()))
                    .collect(),
            ),
            Type::Tuple(ts) => {
                Type::tuple(ts.iter().map(Type::without_optional_attrs_deep).collect())
            }
            t => t.clone(),
        }
    }

    /// Whether a value of this type conforms to `want` (cty's `TestConformance`): the same
    /// type, with `Dynamic` in `want` standing for anything.
    pub fn conforms_to(&self, want: &Type) -> bool {
        match (self, want) {
            (_, Type::Dynamic) => true,
            (Type::List(a), Type::List(b))
            | (Type::Set(a), Type::Set(b))
            | (Type::Map(a), Type::Map(b)) => a.conforms_to(b),
            (Type::Object(a), Type::Object(b)) => {
                a.attrs.len() == b.attrs.len()
                    && a.attrs
                        .iter()
                        .all(|(k, t)| b.attrs.get(k).is_some_and(|w| t.conforms_to(w)))
            }
            (Type::Tuple(a), Type::Tuple(b)) => {
                a.len() == b.len() && a.iter().zip(b.iter()).all(|(t, w)| t.conforms_to(w))
            }
            (a, b) => a == b,
        }
    }

    /// cty's `FriendlyName`: `list of string`, `object`, `dynamic`.
    pub fn friendly_name(&self) -> String {
        self.friendly(false)
    }

    /// cty's `FriendlyNameForConstraint`: as [`Type::friendly_name`], with `Dynamic` as
    /// `any type` (`any single type` as an element type).
    pub fn friendly_name_for_constraint(&self) -> String {
        self.friendly(true)
    }

    fn friendly(&self, constraint: bool) -> String {
        let elem = |kind: &str, e: &Type| match e {
            Type::Dynamic if constraint => format!("{kind} of any single type"),
            e => format!("{kind} of {}", e.friendly(constraint)),
        };
        match self {
            Type::Bool => "bool".into(),
            Type::Number => "number".into(),
            Type::String => "string".into(),
            Type::List(e) => elem("list", e),
            Type::Set(e) => elem("set", e),
            Type::Map(e) => elem("map", e),
            Type::Object(_) => "object".into(),
            Type::Tuple(_) => "tuple".into(),
            Type::Dynamic if constraint => "any type".into(),
            Type::Dynamic => "dynamic".into(),
        }
    }

    /// cty's JSON form of the type (`"string"`, `["list","string"]`, `["object",{..},[optional]]`).
    pub fn to_json(&self) -> Json {
        match self {
            Type::Bool => "bool".into(),
            Type::Number => "number".into(),
            Type::String => "string".into(),
            Type::Dynamic => "dynamic".into(),
            Type::List(e) => serde_json::json!(["list", e.to_json()]),
            Type::Set(e) => serde_json::json!(["set", e.to_json()]),
            Type::Map(e) => serde_json::json!(["map", e.to_json()]),
            Type::Tuple(ts) => {
                serde_json::json!(["tuple", ts.iter().map(Type::to_json).collect::<Vec<_>>()])
            }
            Type::Object(o) => {
                let attrs: serde_json::Map<String, Json> = o
                    .attrs
                    .iter()
                    .map(|(k, t)| (k.clone(), t.to_json()))
                    .collect();
                if o.optional.is_empty() {
                    serde_json::json!(["object", attrs])
                } else {
                    serde_json::json!(["object", attrs, o.optional])
                }
            }
        }
    }

    /// A type from its cty JSON form.
    pub fn from_json(j: &Json) -> Result<Type> {
        let bad = || anyhow::anyhow!("invalid type {j}");
        Ok(match j {
            Json::String(s) => match s.as_str() {
                "bool" => Type::Bool,
                "number" => Type::Number,
                "string" => Type::String,
                "dynamic" => Type::Dynamic,
                _ => return Err(bad()),
            },
            Json::Array(a) => match (
                a.first().and_then(Json::as_str),
                a.get(1..).unwrap_or_default(),
            ) {
                (Some("list"), [e]) => Type::list(Type::from_json(e)?),
                (Some("set"), [e]) => Type::set(Type::from_json(e)?),
                (Some("map"), [e]) => Type::map(Type::from_json(e)?),
                (Some("tuple"), [Json::Array(ts)]) => {
                    Type::tuple(ts.iter().map(Type::from_json).collect::<Result<_>>()?)
                }
                (Some("object"), [Json::Object(m), rest @ ..]) if rest.len() <= 1 => {
                    let attrs = m
                        .iter()
                        .map(|(k, t)| Ok((k.clone(), Type::from_json(t)?)))
                        .collect::<Result<BTreeMap<_, _>>>()?;
                    let optional = match rest {
                        [Json::Array(names)] => names
                            .iter()
                            .map(|n| match n.as_str() {
                                Some(n) if attrs.contains_key(n) => Ok(n.to_string()),
                                _ => Err(bad()),
                            })
                            .collect::<Result<_>>()?,
                        [] => BTreeSet::new(),
                        _ => return Err(bad()),
                    };
                    Type::object_with_optional(attrs, optional)
                }
                _ => return Err(bad()),
            },
            _ => return Err(bad()),
        })
    }

    /// The type of the object a schema block (`{"attributes", "block_types"}`, as
    /// `ProviderSchema` holds it) decodes to, as OpenTofu's `configschema.Block.ImpliedType`:
    /// attributes have their type (a nested attribute the object of its attributes, in a list,
    /// set or map for those nestings); a nested block is an object, or a list, set or map of
    /// one, except that a list or map block holding a dynamically typed attribute is `Dynamic`
    /// (hcldec's tuple and object block specs).
    pub fn implied_by_block(block: &Json) -> Result<Type> {
        let mut attrs = BTreeMap::new();
        for a in block
            .get("attributes")
            .and_then(Json::as_array)
            .into_iter()
            .flatten()
        {
            let name = a
                .get("name")
                .and_then(Json::as_str)
                .context("attribute without a name")?;
            let ty = match a.get("nested_type").filter(|n| !n.is_null()) {
                Some(n) => nested_attribute_type(n, false)?,
                None => Type::from_json(a.get("type").unwrap_or(&Json::Null))
                    .with_context(|| format!("attribute \"{name}\""))?,
            };
            attrs.insert(name.to_string(), ty);
        }
        for b in block
            .get("block_types")
            .and_then(Json::as_array)
            .into_iter()
            .flatten()
        {
            let name = b
                .get("type_name")
                .and_then(Json::as_str)
                .context("block without a name")?;
            let inner = match b.get("block").filter(|b| !b.is_null()) {
                Some(inner) => Type::implied_by_block(inner)?,
                None => Type::object(BTreeMap::new()),
            };
            let ty = match b.get("nesting").and_then(Json::as_i64) {
                Some(1 | 5) => inner,
                Some(2 | 4) if inner.has_dynamic() => Type::Dynamic,
                Some(2) => Type::list(inner),
                Some(3) => Type::set(inner),
                Some(4) => Type::map(inner),
                // OpenTofu leaves a block of unknown nesting out of the decoder spec.
                _ => continue,
            };
            attrs.insert(name.to_string(), ty);
        }
        Ok(Type::object(attrs))
    }
}

/// The type of a nested attribute (`{"nesting", "attributes"}`): an object of its attributes,
/// or a list, set or map of one (OpenTofu's `configschema.Object.ImpliedType`). With `spec`,
/// the type its configuration converts to (`specType`): each optional or computed attribute
/// is optional, at every depth.
pub fn nested_attribute_type(nested: &Json, spec: bool) -> Result<Type> {
    let mut attrs = BTreeMap::new();
    let mut optional = BTreeSet::new();
    for a in nested
        .get("attributes")
        .and_then(Json::as_array)
        .into_iter()
        .flatten()
    {
        let name = a
            .get("name")
            .and_then(Json::as_str)
            .context("attribute without a name")?;
        let ty = match a.get("nested_type").filter(|n| !n.is_null()) {
            Some(n) => nested_attribute_type(n, spec)?,
            None => Type::from_json(a.get("type").unwrap_or(&Json::Null))
                .with_context(|| format!("attribute \"{name}\""))?,
        };
        let flag = |k: &str| a.get(k).and_then(Json::as_bool).unwrap_or(false);
        if spec && (flag("optional") || flag("computed")) {
            optional.insert(name.to_string());
        }
        attrs.insert(name.to_string(), ty);
    }
    let object = Type::object_with_optional(attrs, optional);
    Ok(match nested.get("nesting").and_then(Json::as_i64) {
        Some(1) => object,
        Some(2) => Type::list(object),
        Some(3) => Type::set(object),
        Some(4) => Type::map(object),
        _ => Type::object(BTreeMap::new()),
    })
}
