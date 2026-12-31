//! Design 0010 (7), owned by track A: the fidelity report of import and sync. Each engine's
//! fixture state (`tests/fixtures/fidelity/<engine>-<version>/`, written by `generate.sh`) is
//! kept exactly with no unknown field; a state changed by hand after the import is reported at
//! the element and path, never with a value; unknown fields warn, and refuse only with
//! `-strict-fidelity`.

use std::path::{Path, PathBuf};
use std::process::Command;

use oxid::migration::fidelity::{compare, unknown_fields, FidelityReport};
use oxid::state::backend::StateBackend;
use oxid::state::models::{Written, WORKSPACE_LOCK_ADDRESS};
use oxid::state::sqlite::SqliteBackend;
use serde_json::{json, Value};

const HOLDER: &str = "fidelity-test";

fn fixtures() -> Vec<PathBuf> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/fidelity");
    let mut out: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .flatten()
        .map(|e| e.path().join("terraform.tfstate"))
        .filter(|p| p.is_file())
        .collect();
    out.sort();
    assert!(out.len() >= 2, "fixtures of two engines at least: {out:?}");
    out
}

fn block_on<T>(f: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

/// What an import (or, `sync`, a sync over a first import) of `state` into a new SQLite
/// workspace wrote.
fn written(state: &str, sync: bool) -> Written {
    block_on(async {
        let b = SqliteBackend::open_memory().unwrap();
        b.initialize().await.unwrap();
        let ws = b.create_workspace("default").await.unwrap();
        let all = [WORKSPACE_LOCK_ADDRESS.to_string()];
        b.acquire_locks(&ws, &all, HOLDER, 600).await.unwrap();
        let imported = b.import_tfstate(&ws, state, None, HOLDER).await.unwrap();
        match sync {
            false => imported.written,
            true => {
                b.sync_tfstate(&ws, state, None, HOLDER)
                    .await
                    .unwrap()
                    .written
            }
        }
    })
}

#[test]
fn every_engine_fixture_is_kept_exactly() {
    for path in fixtures() {
        let state = std::fs::read_to_string(&path).unwrap();
        assert_eq!(unknown_fields(&state), Vec::<String>::new(), "{path:?}");
        for sync in [false, true] {
            let r = compare(&state, &written(&state, sync));
            assert_eq!(r.differences, Vec::<String>::new(), "{path:?} sync={sync}");
            assert_eq!((r.addresses, r.outputs), (10, 3), "{path:?}");
            assert!(
                r.not_kept
                    .iter()
                    .any(|n| n
                        .starts_with("create_before_destroy of 1 object(s) (terraform_data.d)")),
                "{path:?}: {:?}",
                r.not_kept
            );
            // A field oxid does not keep (create_before_destroy): not "kept exactly".
            assert!(
                r.lines()[0].contains(", kept except ")
                    && r.lines()[0].ends_with("field(s) oxid does not keep (below)"),
                "{:?}",
                r.lines()
            );
        }
    }
}

/// A state with a deposed object, as Terraform and OpenTofu write one (no fixture engine leaves
/// one behind on its own).
const DEPOSED: &str = r#"{"version":4,"serial":3,"lineage":"l-1","outputs":{},"resources":[
 {"mode":"managed","type":"terraform_data","name":"d","provider":"provider[\"terraform.io/builtin/terraform\"]",
  "instances":[
   {"schema_version":0,"attributes":{"id":"new","input":null,"output":null,"triggers_replace":null},"sensitive_attributes":[]},
   {"deposed":"0aac2ea1","schema_version":0,"attributes":{"id":"old","input":null,"output":null,"triggers_replace":null},"sensitive_attributes":[],"private":"bnVsbA=="}]}]}"#;

#[test]
fn deposed_objects_are_compared() {
    let w = written(DEPOSED, false);
    assert_eq!(w.deposed.len(), 1);
    let r = compare(DEPOSED, &w);
    assert_eq!(r.differences, Vec::<String>::new());
    assert_eq!(r.addresses, 2);

    let mut changed = w.clone();
    let mut planned: Value =
        serde_json::from_str(changed.deposed[0].planned_json.as_ref().unwrap()).unwrap();
    planned["attributes"]["id"] = json!("other");
    changed.deposed[0].planned_json = Some(planned.to_string());
    let r = compare(DEPOSED, &changed);
    assert_eq!(
        r.differences,
        vec!["terraform_data.d (deposed 0aac2ea1): attributes at .id"]
    );
}

#[test]
fn each_element_changed_by_hand_is_reported_at_its_path() {
    let state = std::fs::read_to_string(&fixtures()[0]).unwrap();
    let w = written(&state, false);
    fn at(w: &Written, address: &str) -> usize {
        w.rows.iter().position(|r| r.address == address).unwrap()
    }
    type Change = Box<dyn Fn(&mut Written)>;
    let changes: Vec<(&str, Change)> = vec![
        (
            "terraform_data.c[0]: mode",
            Box::new(|w| {
                let i = at(w, "terraform_data.c[0]");
                w.rows[i].resource_mode = "data".into()
            }),
        ),
        (
            "terraform_data.c[1]: provider",
            Box::new(|w| {
                let i = at(w, "terraform_data.c[1]");
                w.rows[i].provider_source = "provider[\"x/y/z\"]".into()
            }),
        ),
        (
            "terraform_data.e[\"a\"]: id",
            Box::new(|w| {
                let i = at(w, "terraform_data.e[\"a\"]");
                let mut a: Value = serde_json::from_str(&w.rows[i].attributes_json).unwrap();
                a["id"] = json!("other-id");
                w.rows[i].attributes_json = a.to_string();
            }),
        ),
        (
            "terraform_data.e[\"b\"]: attributes at .input.value",
            Box::new(|w| {
                let i = at(w, "terraform_data.e[\"b\"]");
                let mut a: Value = serde_json::from_str(&w.rows[i].attributes_json).unwrap();
                a["input"]["value"] = json!("changed");
                w.rows[i].attributes_json = a.to_string();
            }),
        ),
        (
            "terraform_data.s: sensitive marks",
            Box::new(|w| {
                let i = at(w, "terraform_data.s");
                w.rows[i].sensitive_attrs.clear()
            }),
        ),
        (
            "terraform_data.t: tainted",
            Box::new(|w| {
                let i = at(w, "terraform_data.t");
                w.rows[i].status = "created".into()
            }),
        ),
        (
            "null_resource.p: private",
            Box::new(|w| {
                let i = at(w, "null_resource.p");
                w.rows[i].private = b"other".to_vec()
            }),
        ),
        (
            "terraform_data.d: schema version",
            Box::new(|w| {
                let i = at(w, "terraform_data.d");
                w.rows[i].schema_version = Some(7)
            }),
        ),
        (
            "x.y: written, not in the state read",
            Box::new(|w| {
                let mut extra = w.rows[0].clone();
                extra.address = "x.y".into();
                w.rows.push(extra);
            }),
        ),
        (
            "output.so: value",
            Box::new(|w| {
                let o = w
                    .outputs
                    .iter_mut()
                    .find(|o| o.output_name == "so")
                    .unwrap();
                o.output_value = json!("another-secret-value").to_string();
            }),
        ),
        (
            "output.o: sensitive",
            Box::new(|w| {
                w.outputs
                    .iter_mut()
                    .find(|o| o.output_name == "o")
                    .unwrap()
                    .sensitive = true
            }),
        ),
        (
            "output.obj: type",
            Box::new(|w| {
                w.outputs
                    .iter_mut()
                    .find(|o| o.output_name == "obj")
                    .unwrap()
                    .output_type = None
            }),
        ),
    ];
    for (expected, change) in changes {
        let mut w = w.clone();
        change(&mut w);
        let r = compare(&state, &w);
        assert_eq!(r.differences, vec![expected.to_string()]);
        // Never a value, though both sides hold secrets.
        let text = format!(
            "{} {}",
            serde_json::to_string(&r).unwrap(),
            r.lines().join("\n")
        );
        for value in [
            "fixture-secret-value",
            "another-secret-value",
            "changed",
            "other-id",
        ] {
            assert!(!text.contains(value), "{value} in {text}");
        }
        assert!(
            r.lines()[0].starts_with("warning: Fidelity"),
            "{:?}",
            r.lines()
        );
    }
}

#[test]
fn unknown_fields_are_named_and_not_kept_fields_are_not_unknown() {
    let state = std::fs::read_to_string(&fixtures()[0]).unwrap();
    let mut v: Value = serde_json::from_str(&state).unwrap();
    v["future_top"] = json!(1);
    v["check_results"] = json!([{"object_kind": "resource"}]);
    v["outputs"]["o"]["future_output"] = json!(true);
    v["resources"][0]["future_resource"] = json!("x");
    let i = &mut v["resources"][0]["instances"][0];
    i["future_instance"] = json!({});
    i["identity"] = json!({"id": "x"});
    i["identity_schema_version"] = json!(0);
    let crafted = v.to_string();
    assert_eq!(
        unknown_fields(&crafted),
        vec![
            "future_top",
            "outputs.*.future_output",
            "resources[].future_resource",
            "resources[].instances[].future_instance",
        ]
    );
    let r: FidelityReport = compare(&crafted, &written(&crafted, false));
    assert_eq!(r.differences, Vec::<String>::new());
    let not_kept = r.not_kept.join("\n");
    for field in [
        "check_results",
        "identity of 1",
        "identity_schema_version of 1",
        "create_before_destroy",
    ] {
        assert!(not_kept.contains(field), "{field}: {not_kept}");
    }
    assert!(r.lines()[0].starts_with("warning:"), "{:?}", r.lines());
}

fn oxid(dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env("OXID_AGENT_DETECT", "0")
        .env_remove("OXID_DATABASE_URL")
        .env_remove("OXID_WORKSPACE")
        .env_remove("TF_WORKSPACE")
        .output()
        .unwrap()
}

/// The CLI: `import tfstate -json` carries the report (exit 0 with an unknown field, which
/// warns); `-strict-fidelity` refuses it before writing anything.
#[test]
fn import_reports_and_strict_fidelity_refuses_unknown_fields() {
    let dir = tempfile::tempdir().unwrap();
    let state = std::fs::read_to_string(&fixtures()[0]).unwrap();
    let mut v: Value = serde_json::from_str(&state).unwrap();
    v["resources"][0]["instances"][0]["future_instance"] = json!(1);
    std::fs::write(dir.path().join("s.tfstate"), v.to_string()).unwrap();

    let out = oxid(
        dir.path(),
        &[
            "import",
            "tfstate",
            "s.tfstate",
            "-json",
            "-strict-fidelity",
        ],
    );
    assert_eq!(out.status.code(), Some(1));
    let doc: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["error"]["code"], "unsupported", "{doc}");
    assert_eq!(
        doc["error"]["details"]["unknown_fields"],
        json!(["resources[].instances[].future_instance"])
    );

    let out = oxid(dir.path(), &["import", "tfstate", "s.tfstate", "-json"]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["imported"], 10, "{doc}");
    let f = &doc["fidelity"];
    assert_eq!(f["addresses"], 10);
    assert_eq!(f["differences"], json!([]));
    assert_eq!(
        f["unknown"],
        json!(["resources[].instances[].future_instance"])
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("unknown, not kept: resources[].instances[].future_instance"),
        "{stderr}"
    );
}

/// A one-instance state with `instance` merged into its instance.
fn one(instance: Value) -> String {
    let mut i = json!({"schema_version":0,"attributes":{"id":"x","input":null,"output":null,"triggers_replace":null},"sensitive_attributes":[]});
    for (k, v) in instance.as_object().unwrap() {
        i[k] = v.clone();
    }
    json!({"version":4,"serial":1,"lineage":"l-1","outputs":{},"resources":[{"mode":"managed",
        "type":"terraform_data","name":"a","provider":"provider[\"terraform.io/builtin/terraform\"]",
        "instances":[i]}]})
    .to_string()
}

/// What oxid cannot represent is reported against the state as written, not against oxid's own
/// reading of it: a private value that is not base64, a status it does not know, and a
/// sensitive path through a set element (kept as the whole set).
#[test]
fn what_oxid_cannot_represent_is_reported() {
    let state = one(json!({"private": "%%not-base64%%"}));
    let r = compare(&state, &written(&state, false));
    assert_eq!(
        r.differences,
        vec!["terraform_data.a: private not representable (oxid cannot read its value)"]
    );
    let state = one(json!({
        "attributes": {"id": "x", "input": {"value": ["s3cr3t-in-a-set"], "type": ["set", "string"]}, "output": null, "triggers_replace": null},
        "sensitive_attributes": [[{"type":"get_attr","value":"input"},{"type":"get_attr","value":"value"},
            {"type":"index","value":{"value":"s3cr3t-in-a-set","type":"string"}}]]
    }));
    let r = compare(&state, &written(&state, false));
    assert!(r.differences.is_empty(), "{:?}", r.differences);
    let set_step = one(json!({
        "attributes": {"id": "x", "tags": ["s3cr3t-in-a-set"]},
        "sensitive_attributes": [[{"type":"get_attr","value":"tags"},
            {"type":"index","value":{"value":["s3cr3t-in-a-set"],"type":["set","string"]}}]]
    }));
    let r = compare(&set_step, &written(&set_step, false));
    assert_eq!(
        r.differences,
        vec!["terraform_data.a: sensitive mark not representable: .tags[...] is kept as .tags (a set element oxid cannot address)"]
    );
    assert!(!r.lines()[0].ends_with("kept exactly"));
    assert!(!serde_json::to_string(&r)
        .unwrap()
        .contains("s3cr3t-in-a-set"));
}

#[test]
fn skip_destroy_is_compared() {
    let state = one(json!({"skip_destroy": true}));
    let mut w = written(&state, false);
    assert_eq!(compare(&state, &w).differences, Vec::<String>::new());
    w.rows[0].skip_destroy = false;
    assert_eq!(
        compare(&state, &w).differences,
        vec!["terraform_data.a: skip_destroy"]
    );
}

/// An instance or deposed object of the state that was not written is reported, unless the
/// import skipped that many as already in the workspace.
#[test]
fn unwritten_instances_and_deposed_objects_are_reported() {
    let state = std::fs::read_to_string(&fixtures()[0]).unwrap();
    let mut w = written(&state, false);
    w.rows.retain(|r| r.address != "terraform_data.t");
    assert_eq!(
        compare(&state, &w).differences,
        vec!["terraform_data.t: not written"]
    );
    // Skipped as already there: only the count is checked.
    let skipping = oxid::migration::fidelity::compare_skipping;
    assert_eq!(skipping(&state, &w, 1).differences, Vec::<String>::new());
    assert_eq!(
        skipping(&state, &w, 2).differences,
        vec!["1 instance(s) of the state not written, 2 skipped as already in the workspace"]
    );
    let mut w = written(DEPOSED, false);
    w.deposed.clear();
    assert_eq!(
        compare(DEPOSED, &w).differences,
        vec!["terraform_data.d (deposed 0aac2ea1): not written"]
    );
}

/// Attribute paths: past 20 the rest are counted; under a sensitive mark no key is shown.
#[test]
fn attribute_paths_are_counted_and_sensitive_keys_hidden() {
    let many: serde_json::Map<String, Value> =
        (0..25).map(|n| (format!("k{n:02}"), json!(n))).collect();
    let state = one(json!({
        "attributes": {"id": "x", "zmany": many, "secret": {"hidden-key-0XID": "v"}},
        "sensitive_attributes": [[{"type":"get_attr","value":"secret"}]]
    }));
    let mut w = written(&state, false);
    w.rows[0].attributes_json =
        json!({"id": "x", "zmany": {}, "secret": {"hidden-key-0XID": "w"}}).to_string();
    let r = compare(&state, &w);
    assert_eq!(r.differences.len(), 21, "{:?}", r.differences);
    assert_eq!(
        r.differences[20],
        "terraform_data.a: attributes at 6 more path(s)"
    );
    let text = r.differences.join("\n");
    assert!(text.contains("attributes at .secret (sensitive)"), "{text}");
    assert!(!text.contains("hidden-key-0XID"), "{text}");
}

/// The not-kept fields are listed in full once per workspace and set of fields; a later sync
/// with the same ones says so in one line.
#[test]
fn not_kept_fields_are_listed_once() {
    let dir = tempfile::tempdir().unwrap();
    let state = std::fs::read_to_string(&fixtures()[0]).unwrap();
    std::fs::write(dir.path().join("s.tfstate"), &state).unwrap();
    let out = oxid(dir.path(), &["import", "tfstate", "s.tfstate"]);
    let first = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(out.status.success(), "{first}");
    assert!(
        first.contains("create_before_destroy of 1 object(s) (terraform_data.d) is not kept"),
        "{first}"
    );
    let out = oxid(dir.path(), &["sync", "s.tfstate"]);
    let second = String::from_utf8_lossy(&out.stderr).to_string();
    assert!(out.status.success(), "{second}");
    assert!(
        second.contains("1 field(s) named before are still not kept"),
        "{second}"
    );
    assert!(!second.contains("create_before_destroy of"), "{second}");
}
