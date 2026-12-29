//! Design 0010 (9.1, 5.2, 5.3), owned by track M: a workspace migration from assess to the
//! take-over through the real binary, with OpenTofu on PATH as verify's reference: an http
//! backend Terraform keeps writing (the `Store` stub) and a local state file; each
//! precondition refused by name; a crash after the take-over resumed. SQLite, and PostgreSQL
//! with `OXID_TEST_PG_URL`.

mod common;
#[path = "backend_import/harness.rs"]
mod harness;
#[path = "common/project.rs"]
mod project;
#[path = "common/roots.rs"]
mod roots;

use harness::{config, text, tfstate};
use roots::*;
use serde_json::Value;

/// A root whose state is in `store`, imported (a mirror), with verify's environment.
fn mirrored(base: &std::path::Path, name: &str, store: &Store, db: bool) -> Root {
    let mut r = Root::new(
        base,
        name,
        &format!("{}{}", store.backend(), config(&["a"])),
        db,
    );
    reference(&mut r);
    r.ok(&["init"]);
    r
}

/// verify's environment: OpenTofu on PATH as the reference.
fn reference(r: &mut Root) {
    let tofu = common::require("tofu", "verify's reference").expect("tofu on PATH");
    r.set("OXID_REFERENCE_BIN", tofu.to_str().unwrap());
    r.set("TF_CLI_CONFIG_FILE", "/dev/null");
    r.set("CHECKPOINT_DISABLE", "1");
}

/// `oxid migration <args> -json`: the exit code and the document.
fn doc(r: &Root, args: &[&str]) -> (i32, Value) {
    let mut all = vec!["migration"];
    all.extend_from_slice(args);
    all.push("-json");
    let o = r.run(&all, &[]);
    let v = serde_json::from_slice(&o.stdout)
        .unwrap_or_else(|e| panic!("{args:?}: {e}:\n{}", text(&o)));
    (o.status.code().unwrap_or(-1), v)
}

/// The workspace's active record's state, or `none`.
fn state(r: &Root) -> String {
    let active = if r.is_pg() { "active" } else { "active = 1" };
    r.query(&format!(
        "SELECT state FROM migration_records WHERE {active}"
    ))
    .into_iter()
    .next()
    .unwrap_or_else(|| "none".into())
}

/// The refusal's code and `details.precondition`.
fn refused(v: &Value) -> (String, String) {
    (
        v["error"]["code"].as_str().unwrap_or_default().to_string(),
        v["error"]["details"]["precondition"]
            .as_str()
            .unwrap_or_default()
            .to_string(),
    )
}

/// assess, verify, freeze: the record at `source_frozen`.
fn frozen(r: &Root) {
    let (code, _) = doc(r, &["assess"]);
    assert!(matches!(code, 0 | 2), "assess");
    assert_eq!(state(r), "assessed");
    let (code, v) = doc(r, &["verify"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(state(r), "shadow_verified");
    let (code, v) = doc(
        r,
        &[
            "freeze",
            "-paused",
            "deploy pipeline disabled",
            "-by",
            "alice",
        ],
    );
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["migration"]["state"], "source_frozen");
    assert_eq!(v["migration"]["attestation"]["by"], "alice");
}

fn bumped(json: &str) -> String {
    let mut v: Value = serde_json::from_str(json).unwrap();
    v["serial"] = (v["serial"].as_u64().unwrap() + 1).into();
    v.to_string()
}

/// The full flow on an http backend, then the watch, reconfirm and adopt-source.
fn http_flow(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let r = mirrored(base.path(), "app", &store, db);

    // Nothing is refused by an assessed record; a bare take-over ends it.
    doc(&r, &["assess"]);
    assert_eq!(state(&r), "assessed");
    let (code, v) = doc(&r, &["cutover"]);
    assert_eq!((code, refused(&v).1.as_str()), (1, "state"), "{v}");

    frozen(&r);
    // While a migration is under way: a bare take-over, adopt-lineage and delete are refused.
    let t = r.fails(&["apply", "-auto-approve", "-take-over"]);
    assert!(t.contains("a bare `-take-over` is refused"), "{t}");
    let t = r.fails(&["init", "-adopt-lineage"]);
    assert!(t.contains("adopting another lineage"), "{t}");

    let (code, v) = doc(&r, &["cutover"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["migration"]["state"], "oxid_owned");
    assert_eq!(v["verify"]["result"], "equal");
    assert_eq!(r.last_write("default"), "apply");
    // The cut-over's runs: sync, verify, take-over; events in plan runs only.
    let events = r.query(
        "SELECT operation FROM runs WHERE CAST(provenance_json AS TEXT) LIKE '%migration_event%' AND \
         operation <> 'plan'",
    );
    assert!(events.is_empty(), "{events:?}");
    let (code, v) = doc(&r, &["status"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["watch"]["result"], "same");
    assert!(v["events"].as_array().unwrap().len() >= 6, "{v}");
    r.ok(&["apply", "-auto-approve"]);

    // Terraform writes the source: the next write moves the record and is refused.
    store.set(&bumped(&store.get()));
    let t = r.fails(&["apply", "-auto-approve"]);
    assert!(
        t.contains("source_written") || t.contains("was written by Terraform"),
        "{t}"
    );
    assert_eq!(state(&r), "source_written");
    let o = r.run(&["plan"], &[]);
    assert!(o.status.success(), "{}", text(&o));
    let (code, _) = doc(&r, &["status"]);
    assert_eq!(code, 2);
    // Recovery is never blocked in source_written; reconfirm takes the same content back.
    let (code, v) = doc(&r, &["reconfirm"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(state(&r), "oxid_owned");
    r.ok(&["apply", "-auto-approve"]);

    // A Terraform write that changed a resource: reconfirm refuses, -adopt-source takes it.
    let mut v: Value = serde_json::from_str(&store.get()).unwrap();
    v["serial"] = (v["serial"].as_u64().unwrap() + 1).into();
    v["resources"][0]["instances"][0]["attributes"]["input"] =
        serde_json::json!({ "value": "changed by a teammate", "type": "string" });
    store.set(&v.to_string());
    r.fails(&["apply", "-auto-approve"]);
    let (code, v) = doc(&r, &["reconfirm"]);
    assert_eq!(
        (code, refused(&v)),
        (1, ("migration_precondition".into(), "noop_plan".into())),
        "{v}"
    );
    // The source holds terraform_data.a otherwise: refused until the person accepts it.
    let (_, v) = doc(&r, &["reconfirm", "-adopt-source"]);
    assert_eq!(refused(&v).1, "source_differs", "{v}");
    assert!(
        v["error"]["message"]
            .as_str()
            .unwrap()
            .contains("terraform_data.a"),
        "{v}"
    );
    assert_eq!(state(&r), "source_written");
    let (code, v) = doc(&r, &["reconfirm", "-adopt-source", "-accept-source"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(state(&r), "oxid_owned");
    assert_eq!(r.last_write("default"), "apply");
    let attrs = r.query("SELECT attributes_json FROM resources");
    assert!(attrs[0].contains("changed by a teammate"), "{attrs:?}");

    // Retire: from oxid_owned at any time; the watch stops reading.
    let (code, v) = doc(&r, &["retire", "-attest", "bucket archived"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(state(&r), "none");
    let before = store.requests();
    r.ok(&["apply", "-auto-approve"]);
    assert_eq!(store.requests(), before, "a retired record reads no source");
}

#[test]
fn http_source_cutover_watch_reconfirm_and_retire() {
    for db in dbs() {
        http_flow(db);
    }
}

/// Each precondition refused by name, the record unchanged.
fn preconditions(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let r = mirrored(base.path(), "app", &store, db);
    doc(&r, &["assess"]);
    doc(&r, &["verify"]);
    // No freeze: attestation (the record is shadow_verified, so `state`).
    let (_, v) = doc(&r, &["cutover"]);
    assert_eq!(refused(&v).1, "state", "{v}");
    // A 0.11.3 runner in the window.
    r.exec("UPDATE runs SET oxid_version = '0.11.3' WHERE operation = 'sync'");
    let (_, v) = doc(&r, &["freeze", "-paused", "x"]);
    assert_eq!(refused(&v).1, "old_runner", "{v}");
    assert!(
        v["error"]["message"].as_str().unwrap().contains("0.11.3"),
        "{v}"
    );
    r.exec("UPDATE runs SET oxid_version = NULL WHERE operation = 'sync'");
    let (_, v) = doc(&r, &["freeze", "-paused", "x"]);
    assert_eq!(
        refused(&v).1,
        "old_runner",
        "an unknown version is an older runner: {v}"
    );
    r.exec("UPDATE runs SET oxid_version = '0.11.4' WHERE oxid_version IS NULL");
    // Free text is sanitized.
    let (code, v) = doc(&r, &["freeze", "-paused", "paused\u{1b}[31m red"]);
    assert_eq!(code, 0, "{v}");
    assert!(!v.to_string().contains('\u{1b}'), "{v}");
    // Terraform wrote the source after the freeze: fingerprint.
    let held = store.get();
    store.set(&bumped(&held));
    let (_, v) = doc(&r, &["cutover"]);
    assert_eq!(refused(&v).1, "fingerprint", "{v}");
    assert_eq!(state(&r), "source_frozen");
    store.set(&held);
    // A sync after the freeze invalidates the record: cutover refuses until it is verified.
    r.ok(&["sync"]);
    let (_, v) = doc(&r, &["cutover"]);
    assert_eq!(refused(&v).1, "record_current", "{v}");
    // A verify after the freeze that passes stamps it current again.
    let (code, _) = doc(&r, &["verify"]);
    assert_eq!(code, 0);
    assert_eq!(state(&r), "source_frozen");
    // SQLite under CI: refused as a bare take-over is.
    if !r.is_pg() {
        let o = r.run(&["migration", "cutover", "-json"], &[("CI", "true")]);
        let v: Value = serde_json::from_slice(&o.stdout).unwrap();
        assert_eq!(refused(&v).1, "sqlite_ci", "{v}");
    }
    // Agent mode refuses cutover.
    let o = r.run(
        &["migration", "cutover"],
        &[("OXID_AGENT_ID", "test-agent")],
    );
    assert!(!o.status.success());
    // Abort ends it; a new migration may start.
    let (code, v) = doc(&r, &["abort"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(state(&r), "none");
    doc(&r, &["assess"]);
    assert_eq!(state(&r), "assessed");
}

#[test]
fn each_precondition_is_refused_by_name() {
    for db in dbs() {
        preconditions(db);
    }
}

/// A local state file as the source: the same flow, and a crash between the take-over's
/// commit and its event resumed by the next cutover without syncing again.
fn local_flow(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let state_json = tfstate(base.path(), &["a"], "default");
    let mut r = Root::new(base.path(), "local", &config(&["a"]), db);
    reference(&mut r);
    r.write("terraform.tfstate", &state_json);
    r.ok(&["init"]);
    frozen(&r);
    let (code, v) = doc(&r, &["cutover"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(state(&r), "oxid_owned");
    // A crash after the take-over committed: the record still at cutover_verified.
    r.exec(
        "UPDATE migration_records SET state = 'cutover_verified', \
         last_event_at = '2000-01-01T00:00:00+00:00'",
    );
    let syncs = r
        .query("SELECT id FROM runs WHERE operation = 'sync'")
        .len();
    let (code, v) = doc(&r, &["cutover"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(state(&r), "oxid_owned");
    assert_eq!(
        r.query("SELECT id FROM runs WHERE operation = 'sync'")
            .len(),
        syncs
    );
    // The take-over committed and an apply by someone else followed before the event: step 0
    // finds the take-over among the runs since, not only the newest; abort records oxid_owned.
    r.exec(
        "UPDATE migration_records SET state = 'cutover_verified', \
         last_event_at = '2000-01-01T00:00:00+00:00'",
    );
    r.write("main.tf", &config(&["a", "b"]));
    r.ok(&["apply", "-auto-approve"]);
    let (code, v) = doc(&r, &["abort"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["migration"]["state"], "oxid_owned", "{v}");
    // A forged take-over (another holder) does not satisfy step 0, and abort refuses an owned
    // workspace rather than end its migration.
    r.exec(
        "UPDATE migration_records SET state = 'cutover_verified', \
         last_event_at = '2000-01-01T00:00:00+00:00'",
    );
    r.exec("UPDATE runs SET holder = 'someone-else' WHERE operation = 'apply'");
    let (_, v) = doc(&r, &["abort"]);
    assert_eq!(refused(&v).1, "state", "{v}");
    assert_eq!(state(&r), "cutover_verified");
    // A failed take-over that wrote nothing (crafted: the applies failed, their history gone)
    // does not count either: the rerun syncs, verifies and takes over again.
    r.exec(
        "DELETE FROM resource_history WHERE run_id IN (SELECT id FROM runs WHERE operation = \
         'apply')",
    );
    r.exec("UPDATE runs SET status = 'failed' WHERE operation = 'apply'");
    r.write("main.tf", &config(&["a"]));
    let syncs = r
        .query("SELECT id FROM runs WHERE operation = 'sync'")
        .len();
    let (code, v) = doc(&r, &["cutover"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(state(&r), "oxid_owned");
    assert_eq!(
        r.query("SELECT id FROM runs WHERE operation = 'sync'")
            .len(),
        syncs + 1
    );
}

#[test]
fn local_source_cutover_and_resume_after_a_crash() {
    for db in dbs() {
        local_flow(db);
    }
}

/// Two cutovers at once: one takes the workspace over, the other is refused (the compare and
/// set, or the workspace lock), and exactly one take-over run is recorded.
fn concurrent(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let r = mirrored(base.path(), "app", &store, db);
    frozen(&r);
    let r = std::sync::Arc::new(r);
    let runs: Vec<_> = (0..2)
        .map(|_| {
            let r = std::sync::Arc::clone(&r);
            std::thread::spawn(move || doc(&r, &["cutover"]))
        })
        .collect();
    let results: Vec<(i32, Value)> = runs.into_iter().map(|t| t.join().unwrap()).collect();
    let ok = results.iter().filter(|(c, _)| *c == 0).count();
    assert_eq!(ok, 1, "{results:?}");
    assert_eq!(state(&r), "oxid_owned");
    let takeovers = r.query(
        "SELECT id FROM runs WHERE operation = 'apply' AND status = 'succeeded' AND \
         CAST(provenance_json AS TEXT) LIKE '%take_over%'",
    );
    assert_eq!(takeovers.len(), 1, "{takeovers:?}");
}

#[test]
fn two_concurrent_cutovers_take_over_once() {
    for db in dbs() {
        concurrent(db);
    }
}
