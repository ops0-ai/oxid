//! The fidelity report of an import or sync (design 0010, 7): what oxid wrote compared with the
//! Terraform state it read. A report only: it refuses nothing unless `-strict-fidelity`.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;
use serde_json::Value;

use base64::Engine;

use crate::state::models::{status, stored_marks, DeposedObject, TfState, Written};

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
        self.lines_named_before(false)
    }

    /// [`Self::lines`]; `named_before`: the workspace's last import or sync named the same
    /// not-kept fields ([`not_kept_fields`]), so one line says so instead of the list.
    pub fn lines_named_before(&self, named_before: bool) -> Vec<String> {
        let kept = format!(
            "Fidelity: {} addresses, {} outputs",
            self.addresses, self.outputs
        );
        let mut problems = Vec::new();
        if !self.differences.is_empty() {
            problems.push(format!(
                "{} difference(s) between what oxid wrote and the state it read (content oxid \
                 cannot represent, or a bug in oxid: please report it)",
                self.differences.len()
            ));
        }
        if !self.unknown.is_empty() {
            problems.push(format!(
                "{} field(s) oxid does not read, not kept (-strict-fidelity refuses them)",
                self.unknown.len()
            ));
        }
        // Fields oxid knows it does not keep are listed below: then it was not kept exactly.
        let mut out = vec![match (problems.is_empty(), self.not_kept.is_empty()) {
            (true, true) => format!("{kept}, kept exactly"),
            (true, false) => format!(
                "{kept}, kept except {} field(s) oxid does not keep (below)",
                self.not_kept.len()
            ),
            (false, _) => format!("warning: {kept}: {}", problems.join("; ")),
        }];
        out.extend(self.differences.iter().map(|d| format!("  differs: {d}")));
        out.extend(
            self.unknown
                .iter()
                .map(|u| format!("  unknown, not kept: {u}")),
        );
        match named_before && !self.not_kept.is_empty() {
            true => out.push(format!(
                "  note: {} field(s) named before are still not kept",
                self.not_kept.len()
            )),
            false => out.extend(self.not_kept.iter().map(|n| format!("  {n}"))),
        }
        out.extend(self.notes.iter().map(|n| format!("  note: {n}")));
        out
    }
}

/// Compare the state `state_json` with what the import or sync `written` in its transaction:
/// each instance oxid wrote against the source's, element by element (table of design 0010,
/// 7). Every instance and deposed object of the state must have been written: for an import
/// that skipped instances already in the workspace, see [`compare_skipping`].
pub fn compare(state_json: &str, written: &Written) -> FidelityReport {
    compare_skipping(state_json, written, 0)
}

/// [`compare`] for an import that skipped `skipped` instances (already in the workspace, so
/// not written): then only that so many instances are missing is checked, and deposed objects
/// the workspace already journaled are not looked for.
pub fn compare_skipping(state_json: &str, written: &Written, skipped: usize) -> FidelityReport {
    let mut report = FidelityReport::default();
    // Parsed once: a state can be large.
    let Ok(raw) = serde_json::from_str::<Value>(state_json) else {
        return report;
    };
    report.unknown = unknown_in(&raw);
    report.not_kept = not_kept(&raw);
    let Ok(state) = TfState::parse(state_json) else {
        return report;
    };
    let mut diffs: Vec<String> = Vec::new();
    let rows: BTreeMap<&str, _> = (written.rows.iter())
        .map(|r| (r.address.as_str(), r))
        .collect();
    let mut seen = BTreeSet::new();
    let mut unwritten = Vec::new();
    for (k, r) in state.resources.iter().enumerate() {
        // The raw instances, in the parsed ones' order (parsing keeps it).
        let raw_instances = raw["resources"][k]["instances"].as_array();
        let raw_at = |j: usize| raw_instances.and_then(|v| v.get(j)).unwrap_or(&Value::Null);
        let current: Vec<_> = (r.instances.iter().enumerate())
            .filter(|(j, _)| raw_at(*j)["deposed"].is_null())
            .collect();
        let n = current.len();
        for (idx, (j, i)) in current.into_iter().enumerate() {
            let key = i.index_key.clone().or_else(|| (n > 1).then(|| idx.into()));
            let address = r.address(key.as_ref());
            let Some(row) = rows.get(address.as_str()) else {
                unwritten.push(address);
                continue;
            };
            seen.insert(address.clone());
            report.addresses += 1;
            let theirs = raw_at(j);
            let stored: Value = serde_json::from_str(&row.attributes_json).unwrap_or(Value::Null);
            let ours: BTreeSet<String> = row.sensitive_attrs.iter().cloned().collect();
            let wanted: BTreeSet<String> =
                stored_marks(&theirs["sensitive_attributes"], &theirs["attributes"])
                    .into_iter()
                    .collect();
            let status = match theirs["status"].as_str() {
                None => Some(status::CREATED),
                Some("tainted") => Some(status::TAINTED),
                Some(_) => None,
            };
            let private = match theirs["private"].as_str() {
                None => Some(Vec::new()),
                Some(p) => base64::engine::general_purpose::STANDARD.decode(p).ok(),
            };
            let elements = [
                ("mode", Some(row.resource_mode == r.mode)),
                ("provider", Some(row.provider_source == i.provider_of(r))),
                (
                    "id",
                    Some(stored.get("id") == theirs["attributes"].get("id")),
                ),
                ("sensitive marks", Some(ours == wanted)),
                ("tainted", status.map(|s| row.status == s)),
                ("private", private.map(|p| row.private == p)),
                (
                    "schema version",
                    Some(row.schema_version.unwrap_or(0) == i.schema_version.unwrap_or(0)),
                ),
                (
                    "skip_destroy",
                    Some(row.skip_destroy == theirs["skip_destroy"].as_bool().unwrap_or(false)),
                ),
            ];
            for (element, equal) in elements {
                match equal {
                    Some(true) => {}
                    Some(false) => diffs.push(format!("{address}: {element}")),
                    None => diffs.push(format!(
                        "{address}: {element} not representable (oxid cannot read its value)"
                    )),
                }
            }
            for widened in widened_marks(&theirs["sensitive_attributes"]) {
                diffs.push(format!(
                    "{address}: sensitive mark not representable: {widened}"
                ));
            }
            // The physical id is its own element above; the source's attributes after oxid's
            // dynamic-value repair (as stored).
            let (paths, more) = value_diff(&i.attributes, &stored, &ours);
            for path in paths.into_iter().filter(|p| p != ".id") {
                diffs.push(format!("{address}: attributes at {path}"));
            }
            if more > 0 {
                diffs.push(format!("{address}: attributes at {more} more path(s)"));
            }
        }
    }
    for row in written.rows.iter().filter(|r| !seen.contains(&r.address)) {
        diffs.push(format!("{}: written, not in the state read", row.address));
    }
    match skipped {
        0 => diffs.extend(unwritten.iter().map(|a| format!("{a}: not written"))),
        n if n != unwritten.len() => diffs.push(format!(
            "{} instance(s) of the state not written, {n} skipped as already in the workspace",
            unwritten.len()
        )),
        _ => {}
    }

    let source: BTreeMap<_, _> = (state.deposed_ops("", None).into_iter())
        .filter_map(|op| {
            Some((
                (op.address.clone(), DeposedObject::of(&op)?.key.clone()),
                op,
            ))
        })
        .collect();
    let mut deposed_seen = BTreeSet::new();
    for op in &written.deposed {
        let Some(ours) = DeposedObject::of(op) else {
            continue;
        };
        report.addresses += 1;
        deposed_seen.insert((op.address.clone(), ours.key.clone()));
        let at = format!("{} (deposed {})", op.address, ours.key);
        match source.get(&(op.address.clone(), ours.key.clone())) {
            None => diffs.push(format!("{at}: written, not in the state read")),
            Some(theirs) => {
                let theirs = DeposedObject::of(theirs).unwrap_or_else(|| ours.clone());
                let (paths, more) =
                    value_diff(&theirs.attributes, &ours.attributes, &BTreeSet::new());
                for path in paths {
                    diffs.push(format!("{at}: attributes at {path}"));
                }
                if more > 0 {
                    diffs.push(format!("{at}: attributes at {more} more path(s)"));
                }
                // The private value as the state wrote it, not decoded.
                let rest = |d: &DeposedObject| {
                    (
                        d.resource_type.clone(),
                        d.provider_source.clone(),
                        d.private.clone(),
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

    if skipped == 0 {
        for (address, key) in source.keys().filter(|k| !deposed_seen.contains(*k)) {
            diffs.push(format!("{address} (deposed {key}): not written"));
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
    let depends = instances_of(&raw)
        .any(|(_, i)| i["dependencies"].as_array().is_some_and(|d| !d.is_empty()));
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
    (
        "identity",
        "oxid does not store resource identity until 0.11.5, so `oxid state export` writes \
         them without it",
    ),
    (
        "identity_schema_version",
        "kept with resource identity, from 0.11.5",
    ),
    (
        "create_before_destroy",
        "oxid takes it from the configuration",
    ),
];
const OUTPUT_FIELDS: &[&str] = &["value", "type", "sensitive"];

/// The fields of the state `state_json` that oxid does not read, by path (`-strict-fidelity`
/// refuses them). The JSON, not a parsed `TfState`, which drops what it does not know.
pub fn unknown_fields(state_json: &str) -> Vec<String> {
    serde_json::from_str::<Value>(state_json).map_or_else(|_| Vec::new(), |v| unknown_in(&v))
}

/// [`unknown_fields`] of the parsed state `v`.
fn unknown_in(v: &Value) -> Vec<String> {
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
    unknown(v, STATE_FIELDS, STATE_NOT_KEPT, "");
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

/// The names of the fields of `state_json` oxid reads and does not keep (`identity`,
/// `check_results`, ...), sorted: what a run records so that the next import or sync of the
/// same fields says so in one line.
pub fn not_kept_fields(state_json: &str) -> Vec<String> {
    let Ok(v) = serde_json::from_str::<Value>(state_json) else {
        return Vec::new();
    };
    let mut out: BTreeSet<&str> = BTreeSet::new();
    for (field, _) in STATE_NOT_KEPT {
        if v.get(field).is_some_and(|f| !f.is_null()) {
            out.insert(field);
        }
    }
    for (field, _) in INSTANCE_NOT_KEPT {
        if instances_of(&v).any(|(_, i)| i.get(field).is_some_and(|f| !f.is_null() && f != false)) {
            out.insert(field);
        }
    }
    out.into_iter().map(str::to_string).collect()
}

/// The fields of the state `v` oxid reads and does not keep, each with the first address that
/// has it and why.
fn not_kept(v: &Value) -> Vec<String> {
    let mut out = Vec::new();
    for (field, why) in STATE_NOT_KEPT {
        if v.get(field).is_some_and(|f| !f.is_null()) {
            out.push(format!("{field} is not kept: {why}"));
        }
    }
    for (field, why) in INSTANCE_NOT_KEPT {
        let with: Vec<String> = (instances_of(v))
            .filter(|(_, i)| i.get(field).is_some_and(|f| !f.is_null() && f != false))
            .map(|(r, i)| address_of(r, &i["index_key"]))
            .collect();
        if let Some(first) = with.first() {
            let more = if with.len() > 1 { ", ..." } else { "" };
            let label = match *field {
                "identity" => "resource identity",
                f => f,
            };
            out.push(format!(
                "{label} of {} object(s) ({first}{more}) is not kept: {why}",
                with.len()
            ));
        }
    }
    out
}

/// Each instance of the state `v` as JSON with its resource.
fn instances_of(v: &Value) -> impl Iterator<Item = (&Value, &Value)> {
    (v["resources"].as_array().into_iter().flatten())
        .flat_map(|r| (r["instances"].as_array().into_iter().flatten()).map(move |i| (r, i)))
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

/// The paths at which `a` and `b` differ (`.tags.Name`, `[2]`), at most 20, and how many more;
/// never a value. A path inside a sensitive mark of `marks` (oxid's: `tags`, `m["k"]`, `l[0]`)
/// ends at the mark, so no key below it is shown.
fn value_diff(a: &Value, b: &Value, marks: &BTreeSet<String>) -> (Vec<String>, usize) {
    // A mark in this function's path form: `m["k"]` is `.m.k`, `l[0]` is `.l[0]`.
    let mark_paths: Vec<String> = (marks.iter())
        .map(|m| {
            let (top, rest) = m.split_once('[').map_or((m.as_str(), ""), |(t, r)| (t, r));
            let mut p = format!(".{top}");
            for step in rest.split('[').map(|s| s.trim_end_matches(']')) {
                match serde_json::from_str::<Value>(step) {
                    Ok(Value::String(k)) => p.push_str(&format!(".{k}")),
                    Ok(Value::Number(n)) => p.push_str(&format!("[{n}]")),
                    _ => {}
                }
            }
            p
        })
        .collect();
    let within = |path: &str| {
        (mark_paths.iter()).find(|m| {
            path == m.as_str()
                || path.starts_with(&format!("{m}."))
                || path.starts_with(&format!("{m}["))
        })
    };
    fn walk(a: &Value, b: &Value, at: &str, out: &mut Vec<String>) {
        if a == b {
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
    let mut all = Vec::new();
    walk(a, b, "", &mut all);
    let mut out: Vec<String> = Vec::new();
    for path in all {
        let shown = match within(&path) {
            Some(m) => format!("{m} (sensitive)"),
            None => path,
        };
        if !out.contains(&shown) {
            out.push(shown);
        }
    }
    let more = out.len().saturating_sub(20);
    out.truncate(20);
    (out, more)
}

/// Each `sensitive_attributes` path oxid can keep only wider than written: a step it cannot
/// address (a set element) cuts the mark there, and a path it cannot read at all marks every
/// attribute. Set elements are never shown (an element can be the secret itself).
fn widened_marks(stored: &Value) -> Vec<String> {
    let Some(items) = stored.as_array() else {
        return match stored.is_null() {
            true => Vec::new(),
            false => vec!["not a list of paths: every attribute but id is marked".into()],
        };
    };
    let mut out = Vec::new();
    for item in items {
        let steps = match item {
            Value::String(_) => continue,
            Value::Array(steps) => steps,
            _ => {
                out.push("a path oxid cannot read: every attribute but id is marked".into());
                continue;
            }
        };
        let name = |s: &Value| -> Option<String> {
            let v = s.get("value")?;
            match s.get("type")?.as_str()? {
                "get_attr" => v.as_str().map(|k| format!(".{k}")),
                "index" => match v.get("value")? {
                    Value::String(k) => Some(format!("[{k:?}]")),
                    Value::Number(n) if n.is_u64() => Some(format!("[{n}]")),
                    _ => None,
                },
                _ => None,
            }
        };
        let first_ok = steps
            .first()
            .is_some_and(|s| s["type"] == "get_attr" && name(s).is_some());
        if !first_ok {
            out.push("a path oxid cannot read: every attribute but id is marked".into());
            continue;
        }
        let kept: Vec<String> = steps.iter().map_while(name).collect();
        if kept.len() < steps.len() {
            out.push(format!(
                "{}[...] is kept as {} (a set element oxid cannot address)",
                kept.concat(),
                kept.concat()
            ));
        }
    }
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
