//! Resource states for evaluation tests, typed and marked as the engine keeps them (design
//! 0003, 6.3 and 7.1). A test file includes it with `#[path = "common/states.rs"] mod states;`.

use std::sync::Arc;

use dashmap::DashMap;
use oxid::cty::{Type, Value};

/// `state` (oxid's JSON) read with the implied type of `schema` (a provider schema,
/// `{"block": ...}`; without one, the JSON's own type), marked at the schema's sensitive
/// attributes and at the saved marks `marks` (`triggers["y"]`), as a stored row or a planned
/// state is.
pub fn state(
    state: &serde_json::Value,
    schema: Option<&serde_json::Value>,
    marks: &[&str],
) -> Value {
    use oxid::executor::engine::{schema_sensitive_keys, EvalScope, StateType};
    // As the engine does: the schema's type and marks in the scope, read by `state_value`.
    let types = schema
        .map(|s| {
            let ty = Type::implied_by_block(&s["block"]).unwrap();
            let sensitive = schema_sensitive_keys(s);
            [("x.y".to_string(), StateType { ty, sensitive })].into()
        })
        .unwrap_or_default();
    let marks: Vec<String> = marks.iter().map(|m| m.to_string()).collect();
    EvalScope::default()
        .with_types(types)
        .state_value("x.y", state, &marks)
}

/// The shared map of states by address.
#[allow(dead_code)]
pub fn states(
    entries: impl IntoIterator<Item = (&'static str, Value)>,
) -> Arc<DashMap<String, Value>> {
    Arc::new(
        entries
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect(),
    )
}
