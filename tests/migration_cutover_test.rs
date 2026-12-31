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

/// [`doc`] for a step after a cutover that ended: Windows cannot tell that its process is gone
/// (tests/WINDOWS.md), so there the step waits out a short lease.
fn after_a_cutover(r: &Root, args: &[&str]) -> (i32, Value) {
    if !cfg!(windows) {
        return doc(r, args);
    }
    std::thread::sleep(std::time::Duration::from_millis(1500));
    let mut all = vec!["migration"];
    all.extend_from_slice(args);
    all.push("-json");
    let o = r.run(&all, &[("OXID_TEST_LOCK_TTL_SECS", "1")]);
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

    // A Terraform write that added a resource and an output: reconfirm names both.
    let before = store.get();
    let mut v: Value = serde_json::from_str(&before).unwrap();
    v["serial"] = (v["serial"].as_u64().unwrap() + 1).into();
    let mut b = v["resources"][0].clone();
    b["name"] = "b".into();
    v["resources"].as_array_mut().unwrap().push(b);
    v["outputs"]["extra"] = serde_json::json!({ "value": "x", "type": "string" });
    store.set(&v.to_string());
    r.fails(&["apply", "-auto-approve"]);
    let (code, v) = doc(&r, &["reconfirm"]);
    assert_eq!(refused(&v).1, "noop_plan", "{v}");
    assert_eq!(code, 1, "{v}");
    assert_eq!(v["error"]["details"]["extra"][0], "terraform_data.b", "{v}");
    assert_eq!(v["error"]["details"]["outputs"][0], "extra", "{v}");
    let message = v["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("terraform_data.b") && message.contains("extra"),
        "{v}"
    );
    store.set(&bumped(&bumped(&before)));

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
    // It names what differs, as -adopt-source does.
    assert_eq!(
        v["error"]["details"]["differs"][0], "terraform_data.a",
        "{v}"
    );
    assert!(
        (v["error"]["message"].as_str().unwrap()).contains("terraform_data.a"),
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
    // A take-over whose plan has changes stops before any provider call (noop_plan); the
    // record is left at cutover_verified for a rerun or an abort.
    let tf = r.read("main.tf");
    r.write("main.tf", &format!("{tf}{}", config(&["b"])));
    let (_, v) = doc(&r, &["cutover"]);
    assert_eq!(refused(&v).1, "noop_plan", "{v}");
    assert_eq!(state(&r), "cutover_verified");
    assert_eq!(r.addresses("default"), ["terraform_data.a"]);
    r.write("main.tf", &tf);
    // SQLite under CI: refused as a bare take-over is.
    if !r.is_pg() {
        // After the refused cutover: on Windows, a short lease (see `after_a_cutover`).
        let mut env = vec![("CI", "true")];
        if cfg!(windows) {
            std::thread::sleep(std::time::Duration::from_millis(1500));
            env.push(("OXID_TEST_LOCK_TTL_SECS", "1"));
        }
        let o = r.run(&["migration", "cutover", "-json"], &env);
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
    let (code, v) = after_a_cutover(&r, &["abort"]);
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
    let (code, v) = after_a_cutover(&r, &["cutover"]);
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

/// Kill points (`OXID_TEST_FAULT=kill-at:...`, debug builds): a cutover killed after the final
/// sync committed resumes without syncing again; one killed after the take-over committed
/// records oxid_owned on the next run, without a sync or a second take-over.
fn killed(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let r = mirrored(base.path(), "app", &store, db);
    frozen(&r);
    let count = |op: &str| {
        r.query(&format!(
            "SELECT id FROM runs WHERE operation = '{op}' AND status = 'succeeded'"
        ))
        .len()
    };
    let syncs = count("sync");
    let o = r.run(
        &["migration", "cutover"],
        &[("OXID_TEST_FAULT", "kill-at:sync:finished")],
    );
    assert!(!o.status.success(), "{}", text(&o));
    assert_eq!(state(&r), "source_frozen");
    assert_eq!(count("sync"), syncs + 1);
    r.ok(&["state", "unlock", "__workspace__"]);
    // Windows cannot tell that the killed process is gone (tests/WINDOWS.md): a short lease.
    let mut env = vec![("OXID_TEST_FAULT", "kill-at:apply:finished")];
    if cfg!(windows) {
        std::thread::sleep(std::time::Duration::from_millis(1500));
        env.push(("OXID_TEST_LOCK_TTL_SECS", "1"));
    }
    let o = r.run(&["migration", "cutover"], &env);
    assert!(!o.status.success(), "{}", text(&o));
    assert_eq!(state(&r), "cutover_verified");
    assert_eq!(
        count("sync"),
        syncs + 1,
        "the resumed cutover did not sync again"
    );
    assert_eq!(count("apply"), 1);
    let _ = r.run(&["state", "unlock", "__workspace__"], &[]);
    let (code, v) = doc(&r, &["cutover"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(state(&r), "oxid_owned");
    assert_eq!((count("sync"), count("apply")), (syncs + 1, 1));
    // The take-over run is the one the record stored, and names the migration.
    let stored = r.query("SELECT CAST(verify_json AS TEXT) FROM migration_records");
    let id = r
        .query("SELECT id FROM runs WHERE operation = 'apply'")
        .remove(0);
    assert!(stored[0].contains(&id), "{stored:?}");
    let p = r.query("SELECT CAST(provenance_json AS TEXT) FROM runs WHERE operation = 'apply'");
    let mid = r.query("SELECT id FROM migration_records").remove(0);
    assert!(p[0].contains(&mid), "{p:?}");
}

#[test]
fn a_killed_cutover_resumes() {
    for db in dbs() {
        killed(db);
    }
}

/// A rerun waits on a cutover of another host while it holds a renewed lock, however old the
/// record's last put, also to resume its committed sync; one that failed cleanly (its verify)
/// leaves no stored run to wait on.
fn rerun_guard(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let r = mirrored(base.path(), "app", &store, db);
    frozen(&r);
    let o = r.run(
        &["migration", "cutover"],
        &[("OXID_TEST_FAULT", "kill-at:sync:finished")],
    );
    assert!(!o.status.success(), "{}", text(&o));
    // Crafted alive on another host: its lock renewed, the record's last put long ago.
    let was = r.query("SELECT locked_by FROM resource_locks").remove(0);
    let far = "bob@far pid=1 host=far id=abcdef12";
    let json = match r.is_pg() {
        true => format!("REPLACE(verify_json::text, '{was}', '{far}')::jsonb"),
        false => format!("REPLACE(verify_json, '{was}', '{far}')"),
    };
    r.exec(&format!(
        "UPDATE migration_records SET verify_json = {json}, updated_at = '2026-01-01T00:00:00Z'"
    ));
    r.exec(&format!(
        "UPDATE resource_locks SET locked_by = '{far}', expires_at = '2099-01-01T00:00:00Z'"
    ));
    r.exec(&format!(
        "UPDATE runs SET holder = '{far}' WHERE holder = '{was}'"
    ));
    let (_, v) = doc(&r, &["cutover"]);
    assert_eq!(refused(&v).1, "state", "{v}");
    // Its lock gone and the lock time past: the rerun resumes the sync it committed.
    r.exec("DELETE FROM resource_locks");
    let (code, v) = doc(&r, &["cutover"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(state(&r), "oxid_owned");

    // A verify that fails (the reference's plan does): the record keeps no stored run.
    #[cfg(unix)]
    {
        let base = tempfile::tempdir().unwrap();
        let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
        let r = mirrored(base.path(), "app2", &store, db);
        frozen(&r);
        let tofu = common::require("tofu", "verify's reference").expect("tofu on PATH");
        let wrapper = base.path().join("tofu-fails");
        std::fs::write(
            &wrapper,
            format!(
                "#!/bin/sh\n[ \"$1\" = plan ] && exit 1\nexec '{}' \"$@\"\n",
                tofu.display()
            ),
        )
        .unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
        let o = r.run(
            &["migration", "cutover"],
            &[("OXID_REFERENCE_BIN", wrapper.to_str().unwrap())],
        );
        assert!(!o.status.success(), "{}", text(&o));
        assert_eq!(state(&r), "final_sync");
        let stored = r.query("SELECT CAST(verify_json AS TEXT) FROM migration_records");
        assert!(!stored[0].contains("final_sync_run"), "{stored:?}");
    }
}

/// A final sync that fails (one row's write, injected) leaves no stored run to wait on.
fn failed_final_sync(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let r = mirrored(base.path(), "app", &store, db);
    frozen(&r);
    let o = r.run(
        &["migration", "cutover"],
        &[("OXID_TEST_FAULT", "fail-tfstate-row:terraform_data.a")],
    );
    assert!(!o.status.success(), "{}", text(&o));
    assert!(
        text(&o).contains("injected state write failure"),
        "{}",
        text(&o)
    );
    let stored = r.query("SELECT CAST(verify_json AS TEXT) FROM migration_records");
    assert!(!stored[0].contains("final_sync_run"), "{stored:?}");
    let (code, v) = doc(&r, &["cutover"]);
    assert_eq!(code, 0, "{v}");
}

#[test]
fn a_failed_final_sync_leaves_no_stored_run() {
    for db in dbs() {
        failed_final_sync(db);
    }
}

#[test]
fn a_cutover_rerun_waits_on_a_live_lock_only() {
    for db in dbs() {
        rerun_guard(db);
    }
}

/// A partial configuration (`backend "http" {}` and `-backend-config address=...`): cutover with
/// the flags, then the watch, without them, sees a Terraform write.
fn partial(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let mut r = Root::new(
        base.path(),
        "partial",
        &format!(
            "terraform {{\n  backend \"http\" {{}}\n}}\n{}",
            config(&["a"])
        ),
        db,
    );
    reference(&mut r);
    let flag = format!("-backend-config=address={}/state", store.stub.url());
    r.ok(&["init", &flag]);
    doc(&r, &["assess", &flag]);
    assert_eq!(doc(&r, &["verify", &flag]).0, 0);
    assert_eq!(doc(&r, &["freeze", "-paused", "off", &flag]).0, 0);
    let (code, v) = doc(&r, &["cutover", &flag]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(state(&r), "oxid_owned");
    r.ok(&["apply", "-auto-approve"]);
    assert_eq!(state(&r), "oxid_owned");
    store.set(&bumped(&store.get()));
    let t = r.fails(&["apply", "-auto-approve"]);
    assert!(t.contains("was written by Terraform"), "{t}");
    let (code, v) = doc(&r, &["status"]);
    assert_eq!(
        (code, v["watch"]["result"].as_str()),
        (2, Some("written")),
        "{v}"
    );
}

#[test]
fn a_partial_source_is_cut_over_and_watched() {
    for db in dbs() {
        partial(db);
    }
}

/// Abort waits for no run: refused (`lock_held`) while another process holds a lock.
fn abort_locked(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let r = mirrored(base.path(), "app", &store, db);
    frozen(&r);
    let ws = r
        .query("SELECT id FROM workspaces WHERE name = 'default'")
        .remove(0);
    r.exec(&format!(
        "INSERT INTO resource_locks (resource_address, workspace_id, locked_at, locked_by, \
         lock_id, operation, expires_at) VALUES ('terraform_data.a', '{ws}', \
         '2026-12-01T00:00:00+00:00', 'someone pid=1 host=elsewhere id=1', 'l-1', 'apply', \
         '2099-01-01T00:00:00+00:00')"
    ));
    let (code, v) = doc(&r, &["abort"]);
    assert_eq!(
        (code, v["error"]["code"].as_str()),
        (1, Some("lock_held")),
        "{v}"
    );
    assert_eq!(state(&r), "source_frozen");
    r.exec("DELETE FROM resource_locks WHERE lock_id = 'l-1'");
    assert_eq!(doc(&r, &["abort"]).0, 0);
}

#[test]
fn abort_is_refused_while_a_lock_is_held() {
    for db in dbs() {
        abort_locked(db);
    }
}

/// A sync that commits while verify runs (the reference, a wrapper, runs it before its first
/// plan): the verify is reported but not recorded, so the record stays where it was.
#[cfg(unix)] // a /bin/sh reference wrapper
fn written_during_verify(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let mut r = mirrored(base.path(), "app", &store, db);
    doc(&r, &["assess"]);
    store.set(&bumped(&store.get()));
    let tofu = common::require("tofu", "verify's reference").expect("tofu on PATH");
    let wrapper = base.path().join("tofu-wrap");
    let mark = base.path().join("synced");
    let mut env = String::new();
    for (k, v) in &r.env {
        env.push_str(&format!("export {k}='{v}'\n"));
    }
    std::fs::write(
        &wrapper,
        format!(
            "#!/bin/sh\nif [ \"$1\" = plan ] && [ ! -e '{m}' ]; then touch '{m}'; ({env}cd '{d}' && \
             NO_COLOR=1 OXID_AGENT_DETECT=0 OXID_TEST_PLAIN_HTTP=1 '{oxid}' -c . -w '{w}' sync \
             >/dev/null 2>&1); fi\nexec '{t}' \"$@\"\n",
            m = mark.display(),
            d = r.dir.display(),
            w = r.state.display(),
            oxid = env!("CARGO_BIN_EXE_oxid"),
            t = tofu.display(),
        ),
    )
    .unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
    r.set("OXID_REFERENCE_BIN", wrapper.to_str().unwrap());
    let o = r.run(&["migration", "verify"], &[]);
    assert!(mark.exists(), "{}", text(&o));
    assert!(
        text(&o).contains("was written during this verify"),
        "{}",
        text(&o)
    );
    assert_eq!(state(&r), "assessed");
}

#[cfg(unix)]
#[test]
fn a_write_during_verify_is_not_recorded() {
    for db in dbs() {
        written_during_verify(db);
    }
}

/// A reference wrapper that runs `oxid sync FILE` (a stray state) before its first plan.
#[cfg(unix)]
fn stray_sync_wrapper(r: &Root, base: &std::path::Path, stray: &std::path::Path) -> String {
    let tofu = common::require("tofu", "verify's reference").expect("tofu on PATH");
    let wrapper = base.join("tofu-stray");
    let mark = base.join("stray-synced");
    let mut env = String::new();
    for (k, v) in &r.env {
        env.push_str(&format!("export {k}='{v}'\n"));
    }
    std::fs::write(
        &wrapper,
        format!(
            "#!/bin/sh\nif [ \"$1\" = plan ] && [ ! -e '{m}' ]; then touch '{m}'; ({env}cd '{d}' && \
             NO_COLOR=1 OXID_AGENT_DETECT=0 '{oxid}' -c . -w '{w}' sync '{s}' >/dev/null 2>&1); \
             fi\nexec '{t}' \"$@\"\n",
            m = mark.display(),
            d = r.dir.display(),
            w = r.state.display(),
            s = stray.display(),
            oxid = env!("CARGO_BIN_EXE_oxid"),
            t = tofu.display(),
        ),
    )
    .unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
    wrapper.display().to_string()
}

/// A `sync FILE` while the cutover verifies (refused by its lock), or after a cutover killed
/// past its final sync: never taken over unverified.
#[cfg(unix)]
fn stray_syncs(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let mut r = mirrored(base.path(), "app", &store, db);
    frozen(&r);
    let stray = base.path().join("stray.tfstate");
    std::fs::write(&stray, bumped(&bumped(&store.get()))).unwrap();
    let wrapper = stray_sync_wrapper(&r, base.path(), &stray);
    let o = r.run(
        &["migration", "cutover", "-json"],
        &[("OXID_REFERENCE_BIN", &wrapper)],
    );
    let v: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert!(base.path().join("stray-synced").exists());
    // The verify holds the workspace lock: the stray sync is refused, and what is taken over
    // is what was verified.
    assert_eq!(o.status.code(), Some(0), "{v}");
    assert_eq!(state(&r), "oxid_owned");
    assert_eq!(
        r.query("SELECT id FROM runs WHERE operation = 'sync' AND status = 'succeeded'")
            .len(),
        2,
        "the import's and the final sync's"
    );

    // Killed after the final sync, then a stray sync: the rerun refuses.
    let base2 = tempfile::tempdir().unwrap();
    let store2 = Store::new(Some(tfstate(base2.path(), &["a"], "default")));
    r = mirrored(base2.path(), "app2", &store2, db);
    frozen(&r);
    let o = r.run(
        &["migration", "cutover"],
        &[("OXID_TEST_FAULT", "kill-at:sync:finished")],
    );
    assert!(!o.status.success());
    r.ok(&["state", "unlock", "__workspace__"]);
    let stray = base2.path().join("stray.tfstate");
    std::fs::write(&stray, bumped(&bumped(&store2.get()))).unwrap();
    r.ok(&["sync", stray.to_str().unwrap()]);
    let (_, v) = doc(&r, &["cutover"]);
    assert_eq!(refused(&v).1, "record_current", "{v}");
    assert_eq!(state(&r), "source_frozen");
}

#[cfg(unix)]
#[test]
fn a_stray_sync_is_never_taken_over() {
    for db in dbs() {
        stray_syncs(db);
    }
}

/// A take-over killed between its commit and its end (`kill-at:apply:written`): the rerun
/// ends the migration as oxid_owned.
fn killed_before_end(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let r = mirrored(base.path(), "app", &store, db);
    frozen(&r);
    let o = r.run(
        &["migration", "cutover"],
        &[("OXID_TEST_FAULT", "kill-at:apply:written")],
    );
    assert!(!o.status.success(), "{}", text(&o));
    assert_eq!(state(&r), "cutover_verified");
    let _ = r.run(&["state", "unlock", "__workspace__"], &[]);
    let (code, v) = after_a_cutover(&r, &["cutover"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(state(&r), "oxid_owned");
}

#[test]
fn a_take_over_killed_before_its_end_is_ended() {
    for db in dbs() {
        killed_before_end(db);
    }
}

/// A partial source cut over with no flags after the verify (the kept settings), then handed
/// back: the handback without flags, the sync with them.
fn partial_without_flags(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let mut r = Root::new(
        base.path(),
        "partial",
        &format!(
            "terraform {{\n  backend \"http\" {{}}\n}}\n{}",
            config(&["a"])
        ),
        db,
    );
    reference(&mut r);
    let flag = format!("-backend-config=address={}/state", store.stub.url());
    r.ok(&["init", &flag]);
    doc(&r, &["assess", &flag]);
    assert_eq!(doc(&r, &["verify", &flag]).0, 0);
    let (code, v) = doc(&r, &["freeze", "-paused", "off"]);
    assert_eq!(code, 0, "{v}");
    let (code, v) = doc(&r, &["cutover"]);
    assert_eq!(code, 0, "{v}");
    let _ = std::fs::remove_file(r.dir.join("back.tfstate"));
    let (code, v) = doc(&r, &["handback", "-out", "back.tfstate"]);
    assert_eq!(code, 0, "{v}");
    store.set(&r.read("back.tfstate"));
    r.ok(&["sync", &flag]);
    assert_eq!(state(&r), "none");
}

#[test]
fn a_partial_source_without_flags_after_the_verify() {
    for db in dbs() {
        partial_without_flags(db);
    }
}

/// An abort's record put that lands while the take-over plans (here: when the take-over reads
/// the source the first time, as another host's abort past the lock time would): the
/// take-over's check under the workspace lock refuses it, and nothing is taken over.
fn abort_during_take_over(db: bool) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    let base = tempfile::tempdir().unwrap();
    let object = Arc::new(Mutex::new(tfstate(base.path(), &["a"], "default")));
    let armed = Arc::new(AtomicUsize::new(0));
    type Database = (Vec<(String, String)>, std::path::PathBuf);
    let target: Arc<Mutex<Option<Database>>> = Arc::new(Mutex::new(None));
    let (served, gets, at) = (object.clone(), armed.clone(), target.clone());
    let stub = harness::Stub::start(move |req| {
        if req.method == "GET" && gets.load(Ordering::SeqCst) > 0 {
            // GETs of the cutover: the freeze check, the final sync's check, then the
            // take-over's first read: the abort lands there.
            if gets.fetch_add(1, Ordering::SeqCst) == 3 {
                if let Some((env, state)) = at.lock().unwrap().clone() {
                    exec_on(
                        &env,
                        &state,
                        "UPDATE migration_records SET state = 'aborted', active = ACTIVE_FALSE",
                    );
                }
            }
        }
        match req.method.as_str() {
            "GET" => (200, "application/json", served.lock().unwrap().clone()),
            _ => (405, "text/plain", String::new()),
        }
    });
    let tf = format!(
        "terraform {{\n  backend \"http\" {{\n    address = \"{}/state\"\n  }}\n}}\n{}",
        stub.url(),
        config(&["a"])
    );
    let mut r = Root::new(base.path(), "app", &tf, db);
    reference(&mut r);
    r.ok(&["init"]);
    frozen(&r);
    *target.lock().unwrap() = Some((r.env.clone(), r.state.clone()));
    armed.store(1, Ordering::SeqCst);
    let (_, v) = doc(&r, &["cutover"]);
    // Three reads (the last the take-over's first, after its first check passed): the check
    // under the lock refused before reading again.
    assert_eq!(armed.load(Ordering::SeqCst), 4, "{v}");
    assert_eq!(refused(&v).1, "state", "{v}");
    assert_eq!(
        r.query("SELECT id FROM runs WHERE operation = 'apply' AND status = 'succeeded'")
            .len(),
        0
    );
    assert_eq!(r.last_write("default"), "sync");
}

/// `sql` on the database of a root's `env` and state directory (`ACTIVE_FALSE` is the
/// dialect's false).
fn exec_on(env: &[(String, String)], state: &std::path::Path, sql: &str) {
    let get = |k: &str| env.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone());
    match (get("OXID_DATABASE_URL"), get("OXID_DATABASE_SCHEMA")) {
        (Some(url), Some(schema)) => {
            project::pg_run(&url, Some(&schema), &sql.replace("ACTIVE_FALSE", "false")).unwrap();
        }
        _ => {
            let c = rusqlite::Connection::open(state.join("oxid.db")).unwrap();
            c.execute_batch(&sql.replace("ACTIVE_FALSE", "0")).unwrap();
        }
    }
}

#[test]
fn an_abort_landing_before_the_take_over_lock_refuses_it() {
    for db in dbs() {
        abort_during_take_over(db);
    }
}
