//! The fidelity report of an import or sync (design 0010, 7): what oxid wrote compared with the
//! Terraform state it read. A report only: it refuses nothing unless `-strict-fidelity`.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;
use serde_json::Value;

use crate::state::models::{DeposedObject, TfState, Written};

/// What an import or sync kept of its source (design 0010, 7). No value is ever in it: a
/// difference names the address, the element and the path only.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct FidelityReport {
    /// Instances compared (current and deposed objects), and root outputs.
    pub addresses: usize,
    pub outputs: usize,
    /// Each difference: `<address>: <element>[ at <path>]`.
    pub differences: Vec<String>,
    /// Fields of the source oxid does not read ("unknown, not kept"), by path.
    pub unknown: Vec<String>,
    /// Fields oxid reads but does not keep, each with why (identity, `create_before_destroy`,
    /// `check_results`).
    pub not_kept: Vec<String>,
    /// What the report does not compare, and why.
    pub notes: Vec<String>,
}

impl FidelityReport {
    /// The lines to print on stderr after the import or sync: one when it was kept exactly,
    /// else a warning and the list.
    pub fn lines(&self) -> Vec<String> {
        let kept = format!(
            "Fidelity: {} addresses, {} outputs",
            self.addresses, self.outputs
        );
        let mut problems = Vec::new();
        if !self.differences.is_empty() {
            problems.push(format!(
                "{} difference(s) between what oxid wrote and the state it read (a bug in oxid: \
                 please report it)",
                self.differences.len()
            ));
        }
        if !self.unknown.is_empty() {
            problems.push(format!(
                "{} field(s) oxid does not read, not kept (-strict-fidelity refuses them)",
                self.unknown.len()
            ));
        }
        let mut out = vec![match problems.is_empty() {
            true => format!("{kept}, kept exactly"),
            false => format!("warning: {kept}: {}", problems.join("; ")),
        }];
        out.extend(self.differences.iter().map(|d| format!("  differs: {d}")));
        out.extend(
            self.unknown
                .iter()
                .map(|u| format!("  unknown, not kept: {u}")),
        );
        out.extend(self.not_kept.iter().map(|n| format!("  not kept: {n}")));
        out.extend(self.notes.iter().map(|n| format!("  note: {n}")));
        out
    }
}

/// Compare the state `state_json` with what the import or sync `written` in its transaction:
/// each instance oxid wrote against the source's, element by element (table of design 0010,
/// 7). An instance the import skipped (already in the workspace) is not compared.
pub fn compare(state_json: &str, written: &Written) -> FidelityReport {
    let mut report = FidelityReport {
        unknown: unknown_fields(state_json),
        not_kept: not_kept(state_json),
        ..Default::default()
    };
    let Ok(state) = TfState::parse(state_json) else {
        return report;
    };
    let mut diffs: Vec<String> = Vec::new();
    let rows: BTreeMap<&str, _> = (written.rows.iter())
        .map(|r| (r.address.as_str(), r))
        .collect();
    let mut seen = BTreeSet::new();
    for (address, r, i) in state.instances() {
        let Some(row) = rows.get(address.as_str()) else {
            continue;
        };
        seen.insert(address.clone());
        report.addresses += 1;
        let stored: Value = serde_json::from_str(&row.attributes_json).unwrap_or(Value::Null);
        let marks = |m: &[String]| m.iter().cloned().collect::<BTreeSet<_>>();
        let elements = [
            ("mode", row.resource_mode == r.mode),
            ("provider", row.provider_source == i.provider_of(r)),
            ("id", stored.get("id") == i.attributes.get("id")),
            (
                "sensitive marks",
                marks(&row.sensitive_attrs) == marks(&i.marks()),
            ),
            ("tainted", row.status == i.row_status()),
            (
                "private",
                row.private == i.private_bytes().unwrap_or_default(),
            ),
            (
                "schema version",
                row.schema_version.unwrap_or(0) == i.schema_version.unwrap_or(0),
            ),
        ];
        for (element, _) in elements.iter().filter(|(_, equal)| !equal) {
            diffs.push(format!("{address}: {element}"));
        }
        // The physical id is its own element above.
        for path in value_diff(&i.attributes, &stored)
            .into_iter()
            .filter(|p| p != ".id")
        {
            diffs.push(format!("{address}: attributes at {path}"));
        }
    }
    for row in written.rows.iter().filter(|r| !seen.contains(&r.address)) {
        diffs.push(format!("{}: written, not in the state read", row.address));
    }

    let source: BTreeMap<_, _> = (state.deposed_ops("", None).into_iter())
        .filter_map(|op| {
            Some((
                (op.address.clone(), DeposedObject::of(&op)?.key.clone()),
                op,
            ))
        })
        .collect();
    for op in &written.deposed {
        let Some(ours) = DeposedObject::of(op) else {
            continue;
        };
        report.addresses += 1;
        let at = format!("{} (deposed {})", op.address, ours.key);
        match source.get(&(op.address.clone(), ours.key.clone())) {
            None => diffs.push(format!("{at}: written, not in the state read")),
            Some(theirs) => {
                let theirs = DeposedObject::of(theirs).unwrap_or_else(|| ours.clone());
                for path in value_diff(&theirs.attributes, &ours.attributes) {
                    diffs.push(format!("{at}: attributes at {path}"));
                }
                let rest = |d: &DeposedObject| {
                    (
                        d.resource_type.clone(),
                        d.provider_source.clone(),
                        d.private_bytes(),
                    )
                };
                if rest(&theirs) != rest(&ours)
                    || theirs.schema_version.unwrap_or(0) != ours.schema_version.unwrap_or(0)
                {
                    diffs.push(format!("{at}: type, provider, private or schema version"));
                }
            }
        }
    }

    let outputs: BTreeMap<&str, _> = (written.outputs.iter())
        .filter(|o| o.module_path.is_empty())
        .map(|o| (o.output_name.as_str(), o))
        .collect();
    for (name, theirs) in &state.outputs {
        report.outputs += 1;
        let at = format!("output.{name}");
        let Some(ours) = outputs.get(name.as_str()) else {
            diffs.push(format!("{at}: not written"));
            continue;
        };
        let value: Value = serde_json::from_str(&ours.output_value).unwrap_or(Value::Null);
        if value != theirs.value {
            diffs.push(format!("{at}: value"));
        }
        if ours.sensitive != theirs.sensitive.unwrap_or(false) {
            diffs.push(format!("{at}: sensitive"));
        }
        if ours.output_type != theirs.type_json() {
            diffs.push(format!("{at}: type"));
        }
    }

    report.differences = diffs;
    let depends = instances_of(state_json)
        .any(|(_, _, i)| i["dependencies"].as_array().is_some_and(|d| !d.is_empty()));
    if depends {
        report.notes.push(
            "dependencies are not compared: oxid keeps none on import and writes them from the \
             configuration on export"
                .into(),
        );
    }
    if state.instances().any(|(_, r, _)| r.mode == "data") {
        report.notes.push(
            "data source instances are kept as imported; oxid's own runs do not store data \
             sources (#32)"
                .into(),
        );
    }
    report
}

/// The fields of a Terraform state oxid reads, at each level; `*_NOT_KEPT` it reads and does
/// not keep (named in the report, never unknown).
const STATE_FIELDS: &[&str] = &[
    "version",
    "terraform_version",
    "serial",
    "lineage",
    "outputs",
    "resources",
];
const STATE_NOT_KEPT: &[(&str, &str)] = &[("check_results", "evaluated again at plan")];
const RESOURCE_FIELDS: &[&str] = &[
    "module",
    "mode",
    "type",
    "name",
    "provider",
    "instances",
    "each",
];
const INSTANCE_FIELDS: &[&str] = &[
    "index_key",
    "status",
    "deposed",
    "schema_version",
    "provider",
    "attributes",
    "attributes_flat",
    "sensitive_attributes",
    "private",
    "dependencies",
    "skip_destroy",
];
const INSTANCE_NOT_KEPT: &[(&str, &str)] = &[
    ("identity", "not kept until 0.11.5"),
    ("identity_schema_version", "not kept until 0.11.5"),
    (
        "create_before_destroy",
        "oxid takes it from the configuration",
    ),
];
const OUTPUT_FIELDS: &[&str] = &["value", "type", "sensitive"];

/// The fields of the state `state_json` that oxid does not read, by path (`-strict-fidelity`
/// refuses them). The JSON, not a parsed `TfState`, which drops what it does not know.
pub fn unknown_fields(state_json: &str) -> Vec<String> {
    let Ok(v) = serde_json::from_str::<Value>(state_json) else {
        return Vec::new();
    };
    let known = |fields: &[&str], not_kept: &[(&str, &str)], k: &str| {
        fields.contains(&k) || not_kept.iter().any(|(n, _)| *n == k)
    };
    let mut out = BTreeSet::new();
    let mut unknown = |obj: &Value, fields: &[&str], not_kept: &[(&str, &str)], at: &str| {
        for k in obj.as_object().into_iter().flat_map(|o| o.keys()) {
            if !known(fields, not_kept, k) {
                out.insert(format!("{at}{k}"));
            }
        }
    };
    unknown(&v, STATE_FIELDS, STATE_NOT_KEPT, "");
    for o in v["outputs"]
        .as_object()
        .into_iter()
        .flat_map(|o| o.values())
    {
        unknown(o, OUTPUT_FIELDS, &[], "outputs.*.");
    }
    for r in v["resources"].as_array().into_iter().flatten() {
        unknown(r, RESOURCE_FIELDS, &[], "resources[].");
        for i in r["instances"].as_array().into_iter().flatten() {
            unknown(
                i,
                INSTANCE_FIELDS,
                INSTANCE_NOT_KEPT,
                "resources[].instances[].",
            );
        }
    }
    out.into_iter().collect()
}

/// The fields of `state_json` oxid reads and does not keep, each with the first address that
/// has it and why.
fn not_kept(state_json: &str) -> Vec<String> {
    let mut out = Vec::new();
    if let Ok(v) = serde_json::from_str::<Value>(state_json) {
        for (field, why) in STATE_NOT_KEPT {
            if v.get(field).is_some_and(|f| !f.is_null()) {
                out.push(format!("{field}: {why}"));
            }
        }
    }
    for (field, why) in INSTANCE_NOT_KEPT {
        let with: Vec<String> = (instances_of(state_json))
            .filter(|(_, _, i)| i.get(field).is_some_and(|f| !f.is_null() && f != false))
            .map(|(r, k, _)| address_of(&r, &k))
            .collect();
        if let Some(first) = with.first() {
            let more = if with.len() > 1 { ", ..." } else { "" };
            out.push(format!(
                "{field} of {} object(s) ({first}{more}): {why}",
                with.len()
            ));
        }
    }
    out
}

/// Each instance of `state_json` as JSON with its resource and index key.
fn instances_of(state_json: &str) -> impl Iterator<Item = (Value, Value, Value)> {
    let v: Value = serde_json::from_str(state_json).unwrap_or_default();
    let resources = v["resources"].as_array().cloned().unwrap_or_default();
    resources.into_iter().flat_map(|r| {
        let instances = r["instances"].as_array().cloned().unwrap_or_default();
        instances
            .into_iter()
            .map(move |i| (r.clone(), i["index_key"].clone(), i))
    })
}

/// A resource instance's address from its JSON (for messages).
fn address_of(r: &Value, key: &Value) -> String {
    let text = |k: &str| r[k].as_str().unwrap_or_default();
    let mut a = match text("mode") {
        "data" => format!("data.{}.{}", text("type"), text("name")),
        _ => format!("{}.{}", text("type"), text("name")),
    };
    if !text("module").is_empty() {
        a = format!("{}.{a}", text("module"));
    }
    match key {
        Value::Null => a,
        Value::String(s) => format!("{a}[{s:?}]"),
        k => format!("{a}[{k}]"),
    }
}

/// The paths at which `a` and `b` differ (`.tags.Name`, `[2]`), at most 20; never a value.
fn value_diff(a: &Value, b: &Value) -> Vec<String> {
    fn walk(a: &Value, b: &Value, at: &str, out: &mut Vec<String>) {
        if out.len() >= 20 || a == b {
            return;
        }
        match (a, b) {
            (Value::Object(x), Value::Object(y)) => {
                let keys: BTreeSet<&String> = x.keys().chain(y.keys()).collect();
                for k in keys {
                    let (l, r) = (
                        x.get(k).unwrap_or(&Value::Null),
                        y.get(k).unwrap_or(&Value::Null),
                    );
                    walk(l, r, &format!("{at}.{k}"), out);
                }
            }
            (Value::Array(x), Value::Array(y)) if x.len() == y.len() => {
                for (n, (l, r)) in x.iter().zip(y).enumerate() {
                    walk(l, r, &format!("{at}[{n}]"), out);
                }
            }
            _ => out.push(if at.is_empty() { ".".into() } else { at.into() }),
        }
    }
    let mut out = Vec::new();
    walk(a, b, "", &mut out);
    out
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
