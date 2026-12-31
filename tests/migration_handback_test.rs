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
/// `handback -out back.tfstate -json`: it succeeds, the record is hand_back_pending, and the
/// export written is current. Returns the export.
fn hand_back(r: &Root) -> String {
    // An export never replaces a file (it may be the state oxid imported from).
    let _ = std::fs::remove_file(r.dir.join("back.tfstate"));
    let (code, v) = doc(r, &["handback", "-out", "back.tfstate"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(state(r), "hand_back_pending");
    assert_eq!(v["migration"]["state"], "hand_back_pending", "{v}");
    let export = r.read("back.tfstate");
    let e: Value = serde_json::from_str(&export).unwrap();
    assert_eq!(v["export"]["serial"], e["serial"], "{v}");
    assert_eq!(v["export"]["lineage"], e["lineage"], "{v}");
    export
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
    // An export killed midway leaves hand_back_pending; the next handback exports.
    for step in ["begun", "written"] {
        let fault = format!("kill-at:state export:{step}");
        let _ = std::fs::remove_file(r.dir.join("back.tfstate"));
        let o = r.run(
            &["migration", "handback", "-out", "back.tfstate"],
            &[("OXID_TEST_FAULT", &fault)],
        );
        assert!(!o.status.success(), "{}", text(&o));
        assert_eq!(state(&r), "hand_back_pending");
        // The killed process's lock, as its refusal says.
        r.ok(&["state", "unlock", "__workspace__"]);
        hand_back(&r);
    }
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
    // A source with no state at all: Terraform may write elsewhere; -cancel is refused unless
    // a person passes -source-gone-ok (refused in agent mode).
    let held = store.get();
    *store.object.lock().unwrap() = None;
    let (_, v) = doc(&r, &["handback", "-cancel"]);
    assert_eq!(precondition(&v), "source_gone", "{v}");
    assert_eq!(state(&r), "hand_back_pending");
    let o = r.run(
        &["migration", "handback", "-cancel", "-source-gone-ok"],
        &[("OXID_AGENT_ID", "test-agent")],
    );
    assert!(
        !o.status.success() && text(&o).contains("is for a human to run"),
        "{}",
        text(&o)
    );
    assert_eq!(state(&r), "hand_back_pending");
    let (code, v) = doc(&r, &["handback", "-cancel", "-source-gone-ok"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(state(&r), "oxid_owned");
    store.set(&held);

    // Handed back and pushed: -cancel refused; a file sync refused; the sync ends the record.
    // The export is current: it holds what oxid applied after the cut-over.
    let export = hand_back(&r);
    assert!(
        export.contains("\"name\":\"b\"") || export.contains("\"name\": \"b\""),
        "{export}"
    );
    store.set(&export);
    let (_, v) = doc(&r, &["handback", "-cancel"]);
    assert_eq!(precondition(&v), "fingerprint", "{v}");
    r.fails(&["sync", "back.tfstate"]);
    assert_eq!(state(&r), "hand_back_pending");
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
        // CI runs it in the upgrade job, which checks that it ran.
        eprintln!("skipped: OXID_PREV_BIN unset (the released 0.11.3 binary)");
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

/// Ending a handback (design 0010, 9.2): Terraform writing on top of the push is accepted, but
/// a differing address stops the sync until `-accept-source`; Terraform writing instead of
/// pushing (the same serial, other content) is refused, naming `handback -force`.
fn ending(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let r = owned(base.path(), &store, db);
    let export = hand_back(&r);
    // Instead of the push: Terraform's own write at the export's serial.
    let mut instead: Value = serde_json::from_str(&export).unwrap();
    instead["resources"][0]["instances"][0]["attributes"]["input"] =
        serde_json::json!({ "value": "terraform's", "type": "string" });
    store.set(&instead.to_string());
    let t = r.fails(&["sync"]);
    assert!(t.contains("handback -force"), "{t}");
    assert_eq!(state(&r), "hand_back_pending");
    // The push, then a Terraform apply on top that changed terraform_data.a.
    let mut on_top: Value = serde_json::from_str(&export).unwrap();
    on_top["serial"] = (on_top["serial"].as_u64().unwrap() + 1).into();
    on_top["resources"][0]["instances"][0]["attributes"]["input"] =
        serde_json::json!({ "value": "changed on top", "type": "string" });
    store.set(&on_top.to_string());
    let o = r.run(&["sync", "-json"], &[]);
    assert!(!o.status.success(), "{}", text(&o));
    let v: Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(precondition(&v), "source_differs", "{v}");
    assert_eq!(state(&r), "hand_back_pending");
    let o = r.run(&["sync", "-accept-source", "-json"], &[]);
    assert!(o.status.success(), "{}", text(&o));
    assert_eq!(state(&r), "none");
    let attrs = r.query("SELECT attributes_json FROM resources");
    assert!(attrs[0].contains("changed on top"), "{attrs:?}");
}

#[test]
fn ending_a_handback_after_terraform_wrote() {
    for db in dbs() {
        ending(db);
    }
}

/// A Terraform write reconfirmed, then an oxid apply: the handback exports above the source's
/// new serial (reconfirm recorded it). A source written since refuses the handback before the
/// record moves.
fn after_reconfirm(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let r = owned(base.path(), &store, db);
    let bump = |store: &Store| {
        let mut v: Value = serde_json::from_str(&store.get()).unwrap();
        v["serial"] = (v["serial"].as_u64().unwrap() + 1).into();
        store.set(&v.to_string());
    };
    bump(&store);
    r.fails(&["apply", "-auto-approve"]);
    assert_eq!(state(&r), "source_written");
    let (code, v) = doc(&r, &["reconfirm"]);
    assert_eq!(code, 0, "{v}");
    r.write(
        "main.tf",
        &format!("{}{}", store.backend(), config(&["a", "b"])),
    );
    r.ok(&["apply", "-auto-approve"]);
    hand_back(&r);
    let (code, v) = doc(&r, &["handback", "-cancel"]);
    assert_eq!(code, 0, "{v}");
    // Terraform wrote again: refused, and the record is still oxid_owned.
    bump(&store);
    let _ = std::fs::remove_file(r.dir.join("back.tfstate"));
    let (code, v) = doc(&r, &["handback", "-out", "back.tfstate"]);
    assert_ne!(code, 0, "{v}");
    assert!(v.to_string().contains("backend_changed"), "{v}");
    assert_eq!(state(&r), "oxid_owned");
}

#[test]
fn a_handback_after_reconfirm_and_an_apply() {
    for db in dbs() {
        after_reconfirm(db);
    }
}

/// A reconfirm whose record put fails (a handback moved the record during its verify, run by
/// the reference wrapper before its first plan) records no source serial: the source's new
/// serial is saved only once the record moved.
#[cfg(unix)]
fn reconfirm_losing_its_put(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let mut r = owned(base.path(), &store, db);
    let mut v: Value = serde_json::from_str(&store.get()).unwrap();
    v["serial"] = (v["serial"].as_u64().unwrap() + 1).into();
    store.set(&v.to_string());
    r.fails(&["apply", "-auto-approve"]);
    assert_eq!(state(&r), "source_written");
    let tofu = common::require("tofu", "verify's reference").expect("tofu on PATH");
    let wrapper = base.path().join("tofu-handback");
    let mark = base.path().join("handed-back");
    let mut env = String::new();
    for (k, v) in &r.env {
        env.push_str(&format!("export {k}='{v}'\n"));
    }
    std::fs::write(
        &wrapper,
        format!(
            "#!/bin/sh\nif [ \"$1\" = plan ] && [ ! -e '{m}' ]; then touch '{m}'; ({env}cd '{d}' && \
             NO_COLOR=1 OXID_AGENT_DETECT=0 OXID_TEST_PLAIN_HTTP=1 '{oxid}' -c . -w '{w}' \
             migration handback -out back.tfstate >/dev/null 2>&1); fi\nexec '{t}' \"$@\"\n",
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
    let (code, v) = doc(&r, &["reconfirm"]);
    assert!(mark.exists(), "{v}");
    assert_ne!(code, 0, "{v}");
    assert_eq!(state(&r), "hand_back_pending");
    let saved = r.query(
        "SELECT id FROM runs WHERE CAST(provenance_json AS TEXT) LIKE '%migration_verify%' \
         AND CAST(provenance_json AS TEXT) LIKE '%state_source%'",
    );
    assert!(saved.is_empty(), "{saved:?}");
}

#[cfg(unix)]
#[test]
fn a_reconfirm_that_loses_its_put_saves_no_source() {
    for db in dbs() {
        reconfirm_losing_its_put(db);
    }
}
