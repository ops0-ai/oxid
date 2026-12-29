//! Design 0010 (9.2, M4.4), owned by track M: `oxid migration handback` after a cut-over from an
//! http backend: refused with unfinished operations, an errored file or `-json` without `-out`;
//! `hand_back_pending` refuses every oxid write (recovery too); `-cancel` checks the handback
//! fingerprint; an export pushed by hand and synced ends the record (`source_owned`); a
//! rollback sync from `oxid_owned` ends it too. SQLite, and PostgreSQL with `OXID_TEST_PG_URL`.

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

fn doc(r: &Root, args: &[&str]) -> (i32, Value) {
    let mut all = vec!["migration"];
    all.extend_from_slice(args);
    all.push("-json");
    let o = r.run(&all, &[]);
    let v = serde_json::from_slice(&o.stdout)
        .unwrap_or_else(|e| panic!("{args:?}: {e}:\n{}", text(&o)));
    (o.status.code().unwrap_or(-1), v)
}

fn state(r: &Root) -> String {
    let active = if r.is_pg() { "active" } else { "active = 1" };
    r.query(&format!(
        "SELECT state FROM migration_records WHERE {active}"
    ))
    .into_iter()
    .next()
    .unwrap_or_else(|| "none".into())
}

fn precondition(v: &Value) -> &str {
    v["error"]["details"]["precondition"]
        .as_str()
        .unwrap_or_default()
}

/// A root on `store` cut over to oxid (oxid_owned).
fn owned(base: &std::path::Path, store: &Store, db: bool) -> Root {
    let mut r = Root::new(
        base,
        "app",
        &format!("{}{}", store.backend(), config(&["a"])),
        db,
    );
    let tofu = common::require("tofu", "verify's reference").expect("tofu on PATH");
    r.set("OXID_REFERENCE_BIN", tofu.to_str().unwrap());
    r.set("TF_CLI_CONFIG_FILE", "/dev/null");
    r.set("CHECKPOINT_DISABLE", "1");
    r.ok(&["init"]);
    doc(&r, &["assess"]);
    assert_eq!(doc(&r, &["verify"]).0, 0);
    assert_eq!(doc(&r, &["freeze", "-paused", "pipelines off"]).0, 0);
    let (code, v) = doc(&r, &["cutover"]);
    assert_eq!(code, 0, "{v}");
    r
}

/// `handback -out FILE`: the record moves to hand_back_pending before the export.
fn hand_back(r: &Root) -> std::process::Output {
    let o = r.run(&["migration", "handback", "-out", "back.tfstate"], &[]);
    assert_eq!(state(r), "hand_back_pending", "{}", text(&o));
    o
}

fn flow(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let mut r = owned(base.path(), &store, db);
    r.write(
        "main.tf",
        &format!("{}{}", store.backend(), config(&["a", "b"])),
    );
    r.ok(&["apply", "-auto-approve"]);

    // -json needs -out (the document is on stdout).
    let o = r.run(&["migration", "handback", "-json"], &[]);
    assert!(!o.status.success());
    assert!(text(&o).contains("-out FILE"), "{}", text(&o));
    // An errored file, or an unfinished operation: refused, nothing moved.
    std::fs::write(r.state.join("errored-run1.json"), "{}").unwrap();
    let (_, v) = doc(&r, &["handback", "-out", "x.tfstate"]);
    assert_eq!(precondition(&v), "pending_operations", "{v}");
    std::fs::remove_file(r.state.join("errored-run1.json")).unwrap();
    let ws = r
        .query("SELECT id FROM workspaces WHERE name = 'default'")
        .remove(0);
    r.exec(&format!(
        "INSERT INTO pending_ops (id, workspace_id, run_id, address, action, created_at) \
         VALUES ('p1', '{ws}', NULL, 'terraform_data.b', 'update', '2026-12-01T00:00:00Z')"
    ));
    let (_, v) = doc(&r, &["handback", "-out", "x.tfstate"]);
    assert_eq!(precondition(&v), "pending_operations", "{v}");
    r.exec("DELETE FROM pending_ops WHERE id = 'p1'");
    assert_eq!(state(&r), "oxid_owned");
    // A 0.11.3 runner: old_runner.
    r.exec("UPDATE runs SET oxid_version = '0.11.3' WHERE operation = 'apply'");
    let (_, v) = doc(&r, &["handback", "-out", "x.tfstate"]);
    assert_eq!(precondition(&v), "old_runner", "{v}");
    r.exec("UPDATE runs SET oxid_version = '0.11.4' WHERE oxid_version = '0.11.3'");

    hand_back(&r);
    for args in [
        &["apply", "-auto-approve"][..],
        &["destroy", "-auto-approve"],
        &["taint", "terraform_data.a"],
        &["state", "rm", "terraform_data.a"],
        &["import", "terraform_data.a", "x"],
        &["workspace", "pin", "HEAD"],
    ] {
        let t = r.fails(args);
        assert!(t.contains("hand_back_pending"), "{args:?}:\n{t}");
    }
    // Recovery is refused in hand_back_pending.
    let t = r.fails(&["state", "recover", "nothing.json"]);
    assert!(t.contains("hand_back_pending"), "{t}");
    // Run again: exports again, no edge.
    hand_back(&r);
    // -cancel with the source unchanged: back to oxid_owned.
    let (code, v) = doc(&r, &["handback", "-cancel"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(state(&r), "oxid_owned");
    r.set("OXID_SOURCE_WATCH_TIMEOUT", "2s");
    // A source that does not answer may hold the pushed export: -cancel fails closed.
    hand_back(&r);
    store.hang.store(true, std::sync::atomic::Ordering::SeqCst);
    let (_, v) = doc(&r, &["handback", "-cancel"]);
    store.hang.store(false, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(precondition(&v), "fingerprint", "{v}");
    assert_eq!(state(&r), "hand_back_pending");
    // A source with no state at all: no push landed; -cancel proceeds.
    let held = store.get();
    *store.object.lock().unwrap() = None;
    let (code, v) = doc(&r, &["handback", "-cancel"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(state(&r), "oxid_owned");
    store.set(&held);

    // Handed back and pushed: -cancel refused; the sync ends the record.
    hand_back(&r);
    let export = r.stdout(&["state", "export"]);
    store.set(&export);
    let (_, v) = doc(&r, &["handback", "-cancel"]);
    assert_eq!(precondition(&v), "fingerprint", "{v}");
    r.ok(&["sync"]);
    assert_eq!(state(&r), "none");
    assert_eq!(
        r.query("SELECT state FROM migration_records WHERE state = 'source_owned'"),
        ["source_owned"]
    );
    assert_eq!(r.last_write("default"), "sync");
}

#[test]
fn handback_refuses_writes_cancels_and_ends_with_the_sync() {
    for db in dbs() {
        flow(db);
    }
}

/// A 0.11.3-style rollback (`state export`, push, `sync`) from oxid_owned ends the record.
fn rollback(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let r = owned(base.path(), &store, db);
    r.ok(&["apply", "-auto-approve"]);
    store.set(&r.stdout(&["state", "export"]));
    r.ok(&["sync"]);
    assert_eq!(state(&r), "none");
    let rows = r.query(
        "SELECT CAST(provenance_json AS TEXT) FROM runs WHERE CAST(provenance_json AS TEXT) \
         LIKE '%handed back outside%'",
    );
    assert_eq!(rows.len(), 1, "{rows:?}");
}

#[test]
fn a_rollback_sync_ends_the_record() {
    for db in dbs() {
        rollback(db);
    }
}

/// `cmd` run by the released 0.11.3 binary (`OXID_PREV_BIN`) in `r`'s directory and database.
fn prev(bin: &str, r: &Root, args: &[&str]) -> std::process::Output {
    let mut cmd = std::process::Command::new(bin);
    cmd.current_dir(&r.dir)
        .args(["-c", ".", "-w", r.state.to_str().unwrap()])
        .args(args)
        .env("NO_COLOR", "1")
        .env("OXID_AGENT_DETECT", "0")
        .env("OXID_TEST_PLAIN_HTTP", "1");
    for var in [
        "OXID_DATABASE_URL",
        "OXID_DATABASE_SCHEMA",
        "OXID_WORKSPACE",
        "TF_WORKSPACE",
    ]
    .iter()
    .chain(common::CI_VARS)
    {
        cmd.env_remove(var);
    }
    for (k, v) in &r.env {
        cmd.env(k, v);
    }
    cmd.output().unwrap()
}

/// A 0.11.3 runner on the same database: its runs (and on PostgreSQL its sighting) refuse the
/// handback; once handed back its writes are refused on PostgreSQL's server and go through on
/// SQLite, which has no server-side guard (design 0010, 15).
fn older_runner(db: bool, bin: &str) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let r = owned(base.path(), &store, db);
    r.write(
        "main.tf",
        &format!("{}{}", store.backend(), config(&["a", "b"])),
    );
    let o = prev(bin, &r, &["apply", "-auto-approve"]);
    assert!(o.status.success(), "{}", text(&o));
    let (_, v) = doc(&r, &["handback", "-out", "x.tfstate"]);
    assert_eq!(precondition(&v), "old_runner", "{v}");
    assert!(
        v["error"]["message"].as_str().unwrap().contains("0.11.3"),
        "{v}"
    );
    // Crafted away (the test's shortcut for the 7-day wait).
    r.exec("UPDATE runs SET oxid_version = '0.11.4' WHERE oxid_version = '0.11.3'");
    if r.is_pg() {
        let (_, v) = doc(&r, &["handback", "-out", "x.tfstate"]);
        assert_eq!(precondition(&v), "old_runner", "a sighting: {v}");
        r.exec("DELETE FROM client_sightings");
    }
    hand_back(&r);
    r.write(
        "main.tf",
        &format!("{}{}", store.backend(), config(&["a", "b", "c"])),
    );
    let o = prev(bin, &r, &["apply", "-auto-approve"]);
    match r.is_pg() {
        true => {
            assert!(!o.status.success(), "{}", text(&o));
            assert!(r
                .addresses("default")
                .iter()
                .all(|a| a != "terraform_data.c"));
        }
        false => assert!(o.status.success(), "{}", text(&o)),
    }
}

#[test]
fn a_0113_runner_refuses_the_handback_and_is_refused_after_it() {
    let Ok(bin) = std::env::var("OXID_PREV_BIN") else {
        common::skip("OXID_PREV_BIN unset (the released 0.11.3 binary)");
        return;
    };
    for db in dbs() {
        older_runner(db, &bin);
    }
}

/// A handback begun in source_written cannot be cancelled back to oxid_owned; a sync that read
/// a file (crafted: 0.11.4 refuses one into an owned workspace) never ends the record, at sync
/// or at status.
fn from_source_written(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let r = owned(base.path(), &store, db);
    let mut v: Value = serde_json::from_str(&store.get()).unwrap();
    v["serial"] = (v["serial"].as_u64().unwrap() + 1).into();
    store.set(&v.to_string());
    r.fails(&["apply", "-auto-approve"]);
    assert_eq!(state(&r), "source_written");
    hand_back(&r);
    let (_, v) = doc(&r, &["handback", "-cancel"]);
    assert_eq!(precondition(&v), "fingerprint", "{v}");
    assert_eq!(state(&r), "hand_back_pending");
    // The newest state-writing run made a sync of a file.
    r.ok(&["state", "export", "-force", "-out", "pushed.tfstate"]);
    r.exec(
        "UPDATE runs SET operation = 'sync', provenance_json = \
         '{\"state_source\":{\"label\":\"pushed.tfstate\",\"backend\":false}}' \
         WHERE operation = 'state export'",
    );
    let (_, v) = doc(&r, &["status"]);
    assert_eq!(v["migration"]["state"], "hand_back_pending", "{v}");
    assert_eq!(state(&r), "hand_back_pending");
}

#[test]
fn a_handback_from_source_written_and_a_file_sync() {
    for db in dbs() {
        from_source_written(db);
    }
}
