//! The fidelity report of an import or sync (design 0010, 7): what oxid wrote compared with the
//! Terraform state it read. A report only: it refuses nothing unless `-strict-fidelity`.

use serde::Serialize;

use crate::state::models::Written;

/// What an import or sync kept of its source. Filled in by track A.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct FidelityReport {
    /// Addresses and root outputs compared.
    pub addresses: usize,
    pub outputs: usize,
    /// Each difference: the address, the element and the path (values redacted).
    pub differences: Vec<String>,
    /// Fields of the source oxid does not read ("unknown, not kept").
    pub unknown: Vec<String>,
}

impl FidelityReport {
    /// The lines to print on stderr after the import or sync (none: nothing to say).
    pub fn lines(&self) -> Vec<String> {
        Vec::new()
    }
}

/// Compare the state `state_json` with what the import or sync `written` in its transaction.
pub fn compare(_state_json: &str, _written: &Written) -> FidelityReport {
    FidelityReport::default()
}

/// The fields of the state `state_json` that oxid does not read, by path (`-strict-fidelity`
/// refuses them). The JSON, not a parsed `TfState`, which drops what it does not know.
pub fn unknown_fields(_state_json: &str) -> Vec<String> {
    Vec::new()
}

/// Whether two Terraform states hold the same `resources` and `outputs`, as content: compared
/// as JSON values with resources keyed by module, mode, type and name, instances by index key
/// and deposed key, and each instance's `sensitive_attributes` and `dependencies` as sets. So
/// the order a writer lists them in (OpenTofu writes `x[2]` before `x[10]`, oxid 0.11.2 did
/// not) never makes equal states differ.
pub fn same_content(a: &str, b: &str) -> bool {
    content_of(a).is_some_and(|a| content_of(b).is_some_and(|b| a == b))
}

/// [`same_content`]'s canonical form of a state: `None` when it is not a state.
pub fn content_of(json: &str) -> Option<(serde_json::Value, serde_json::Value)> {
    use serde_json::Value;
    let v: Value = serde_json::from_str(json).ok()?;
    let text = |v: &Value| v.as_str().unwrap_or_default().to_string();
    let sorted = |v: &mut Value| {
        if let Some(items) = v.as_array_mut() {
            items.sort_by_cached_key(|i| i.to_string());
        }
    };
    let mut resources = serde_json::Map::new();
    for r in v["resources"].as_array().into_iter().flatten() {
        let mut r = r.clone();
        let mut instances = serde_json::Map::new();
        for mut i in r["instances"].as_array().cloned().unwrap_or_default() {
            for field in ["sensitive_attributes", "dependencies"] {
                if let Some(f) = i.get_mut(field) {
                    sorted(f);
                }
            }
            let key = format!("{}|{}", i["index_key"], i["deposed"]);
            instances.insert(key, i);
        }
        if let Some(o) = r.as_object_mut() {
            o.insert("instances".into(), Value::Object(instances));
        }
        let key = ["module", "mode", "type", "name"]
            .map(|k| text(&r[k]))
            .join("|");
        resources.insert(key, r);
    }
    Some((
        Value::Object(resources),
        v.get("outputs").cloned().unwrap_or_default(),
    ))
}
