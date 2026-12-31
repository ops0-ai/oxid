//! Ownership of imported Terraform state (design 0009, section 4): the run operation each
//! command records, so a workspace a Terraform backend still writes is a read-only mirror
//! until a person takes it over; partial configuration through sync, take-over and export;
//! `-adopt-lineage`'s content rule; the rollback; agent mode; and the records a released 0.11.2
//! runner reads the same way (`OXID_PREV_BIN`). SQLite, and PostgreSQL with `OXID_TEST_PG_URL`.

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
use std::path::Path;

/// `json` after a Terraform apply that changed `terraform_data.<name>`'s input: serial up.
fn teammate_update(json: &str) -> String {
    let mut v: Value = serde_json::from_str(json).unwrap();
    v["serial"] = (v["serial"].as_u64().unwrap() + 1).into();
    let r = (v["resources"].as_array_mut().unwrap().iter_mut())
        .next()
        .unwrap();
    r["instances"][0]["attributes"]["input"] =
        serde_json::json!({ "value": "changed by a teammate", "type": "string" });
    v.to_string()
}

/// `json` with its serial up by one, nothing else changed.
fn bumped(json: &str) -> String {
    let mut v: Value = serde_json::from_str(json).unwrap();
    v["serial"] = (v["serial"].as_u64().unwrap() + 1).into();
    v.to_string()
}

/// `json` with another lineage (as `tofu init -migrate-state` to a new backend makes).
fn relineaged(json: &str, lineage: &str) -> String {
    let mut v: Value = serde_json::from_str(json).unwrap();
    v["lineage"] = lineage.into();
    v.to_string()
}

/// `json` without the resource `terraform_data.<name>`, serial up (Terraform destroyed it).
fn without(json: &str, name: &str) -> String {
    let mut v: Value = serde_json::from_str(json).unwrap();
    v["serial"] = (v["serial"].as_u64().unwrap() + 1).into();
    (v["resources"].as_array_mut().unwrap()).retain(|r| r["name"] != name);
    v.to_string()
}

#[track_caller]
fn refused_with(t: &str, code: &str) {
    let ours = match code {
        "mirror_workspace" => ["mirrors", "oxid owns", "is oxid's", "-take-over from CI"]
            .iter()
            .any(|w| t.contains(w)),
        "backend_changed" => t.contains("Nothing was changed") || t.contains("-force"),
        "state_mismatch" => t.contains("names another state") || t.contains("-backend-config"),
        "approval_required" => t.contains("is for a human to run"),
        _ => unreachable!(),
    };
    assert!(ours, "expected {code}:\n{t}");
}

// ─── Rows 1, 4, 17 to 19, 23 to 25, 27 to 30: a remote import, then the take-over ───

/// Init of a remote backend makes a mirror (`sync`): every write is refused while plan, query,
/// output and drift work; a Terraform write refuses the take-over; sync, take-over, an oxid
/// apply (sync then refused), the rollback (export, push, sync) and a Terraform write between
/// push and sync (sync refused).
fn remote_import_then_take_over(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let tf = |names: &[&str]| format!("{}{}", store.backend(), config(names));
    let r = Root::new(base.path(), "app", &tf(&["a"]), db);
    let t = r.ok(&["init"]);
    assert!(t.contains("Imported 1"), "{t}");
    assert!(
        t.contains("Terraform still owns workspace \"default\" (a read-only mirror)")
            && t.contains(
                "`oxid sync`, `oxid plan -detailed-exitcode` and `oxid apply -take-over`"
            )
            && t.contains("`oxid migration`"),
        "{t}"
    );
    let warned = "the state of workspace \"default\" is now only in";
    assert_eq!(t.matches(warned).count(), usize::from(!r.is_pg()), "{t}");
    assert_eq!(r.last_write("default"), "sync");
    for args in [
        &["apply", "-auto-approve"][..],
        &["destroy", "-auto-approve"],
        &["refresh"],
        &["apply", "-refresh-only", "-auto-approve"],
        &["taint", "terraform_data.a"],
        &["state", "rm", "terraform_data.a"],
        &["state", "mv", "terraform_data.a", "terraform_data.z"],
        &["import", "terraform_data.a", "x"],
    ] {
        let t = harness::fails(r.run(args, &[]));
        assert!(t.contains("mirrors"), "{args:?}:\n{t}");
    }
    assert_eq!(r.addresses("default"), ["terraform_data.a"]);
    r.no_changes();
    r.ok(&["output"]);
    let o = r.run(&["drift"], &[]);
    assert!(matches!(o.status.code(), Some(0 | 2)), "{}", text(&o));
    // Row 4: a re-init reads nothing.
    let before = store.requests();
    r.ok(&["init"]);
    assert_eq!(store.requests(), before, "re-init made no backend call");
    // Row 24: written by Terraform since: the take-over is refused.
    store.set(&bumped(&store.get()));
    let t = r.fails(&["apply", "-auto-approve", "-take-over"]);
    assert!(t.contains("was written after oxid last read it"), "{t}");
    assert_eq!(r.last_write("default"), "sync");
    // Rows 17 and 23: synced, then taken over.
    r.ok(&["sync"]);
    r.ok(&["apply", "-auto-approve", "-take-over"]);
    assert_eq!(r.last_write("default"), "apply");
    // A take-over that changed nothing: the backend holds the same content, but nothing was
    // exported, so a leftover sync is refused and does not hand the workspace back.
    let t = r.fails(&["sync"]);
    assert!(t.contains("push oxid's state first"), "{t}");
    assert_eq!(r.last_write("default"), "apply");
    // Row 29: the backend holds what oxid read.
    r.stdout(&["state", "export"]);
    // An export never pushed (a backup) hands nothing back either.
    let t = r.fails(&["sync"]);
    assert!(
        t.contains("does not hold exactly oxid's last export"),
        "{t}"
    );
    assert_eq!(r.last_write("default"), "apply");
    // Pushed, it does: only the serial tells it from the backup, the content is the same.
    store.set(&r.stdout(&["state", "export"]));
    r.ok(&["sync"]);
    assert_eq!(r.last_write("default"), "sync");
    r.ok(&["apply", "-auto-approve", "-take-over"]);
    // Row 18: oxid applied since: sync refused.
    r.write("main.tf", &tf(&["a", "b"]));
    r.ok(&["apply", "-auto-approve"]);
    let t = r.fails(&["sync"]);
    assert!(t.contains("oxid owns workspace \"default\""), "{t}");
    // Row 19: the rollback. Exported and pushed: the sync makes it a mirror again.
    let ours = r.stdout(&["state", "export"]);
    store.set(&ours);
    r.ok(&["sync"]);
    assert_eq!(r.last_write("default"), "sync");
    let rows = r.query(
        "SELECT CAST(provenance_json AS TEXT) FROM runs WHERE operation = 'sync' AND status = \
         'succeeded'",
    );
    let rolled = |p: &String| serde_json::from_str::<Value>(p).unwrap()["rollback"] == true;
    assert_eq!(rows.iter().filter(|p| rolled(p)).count(), 2, "{rows:?}");
    let t = r.fails(&["apply", "-auto-approve"]);
    assert!(t.contains("mirrors"), "{t}");
    // Again, with a Terraform apply between the push and the sync: refused.
    r.ok(&["apply", "-auto-approve", "-take-over"]);
    r.write("main.tf", &tf(&["a", "b", "c"]));
    r.ok(&["apply", "-auto-approve"]);
    store.set(&teammate_update(&r.stdout(&["state", "export"])));
    let t = r.fails(&["sync"]);
    assert!(t.contains("oxid owns workspace \"default\""), "{t}");
    assert_eq!(r.last_write("default"), "apply");
}

#[test]
fn remote_import_is_a_mirror_until_a_person_takes_it_over() {
    for db in dbs() {
        remote_import_then_take_over(db);
    }
}

// ─── Rows 1 and 2: an empty backend, an outputs-only state ───

#[test]
fn empty_backend_is_owned_at_once_and_outputs_only_state_is_a_mirror() {
    for db in dbs() {
        let base = tempfile::tempdir().unwrap();
        let empty = Store::new(None);
        let r = Root::new(
            base.path(),
            "green",
            &format!("{}{}", empty.backend(), config(&["a"])),
            db,
        );
        let t = r.ok(&["init"]);
        assert!(t.contains("No Terraform state at"), "{t}");
        assert!(!t.contains("Terraform still owns"), "{t}");
        assert_eq!(r.last_write("default"), "import");
        r.ok(&["apply", "-auto-approve"]);
        let outputs = r#"{"version":4,"terraform_version":"1.11.5","serial":2,"lineage":"0a0a0a0a-0000-4000-8000-00000000000a","outputs":{"o":{"value":"x","type":"string"}},"resources":[]}"#;
        let store = Store::new(Some(outputs.into()));
        let r = Root::new(
            base.path(),
            "outs",
            &format!("{}output \"o\" {{\n  value = \"x\"\n}}\n", store.backend()),
            db,
        );
        r.ok(&["init"]);
        assert_eq!(r.last_write("default"), "sync");
        let t = r.fails(&["apply", "-auto-approve"]);
        assert!(t.contains("mirrors"), "{t}");
    }
}

// ─── Rows 6 to 11: import tfstate ───

fn imports(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let two = tfstate(base.path(), &["a", "b"], "default");
    let store = Store::new(Some(two.clone()));
    let tf = format!("{}{}", store.backend(), config(&["a", "b"]));
    // Row 7: `tofu state pull | oxid import tfstate -` with a remote backend configured.
    let r = Root::new(base.path(), "piped", &tf, db);
    let t = harness::ok(r.run_in(&["import", "tfstate", "-"], &[], Some(&two)));
    assert!(
        t.contains("Terraform still owns workspace \"default\""),
        "{t}"
    );
    assert_eq!(r.last_write("default"), "sync");
    refused_with(&r.fails(&["apply", "-auto-approve"]), "mirror_workspace");
    // Row 9: into a mirror.
    let t = harness::fails(r.run_in(&["import", "tfstate", "-"], &[], Some(&two)));
    assert!(t.contains("mirrors"), "{t}");
    // Row 6: without a path.
    let r = Root::new(base.path(), "pathless", &tf, db);
    r.ok(&["import", "tfstate"]);
    assert_eq!(r.last_write("default"), "sync");
    // A copy a 0.11.2 runner imported applies; synced over by an import, it loses the rows the
    // new state dropped and becomes a mirror.
    let r = Root::new(base.path(), "copy", &tf, db);
    r.ok(&["init"]);
    r.exec("UPDATE runs SET operation = 'import' WHERE operation = 'sync'");
    assert_eq!(r.last_write("default"), "import");
    r.ok(&["apply", "-auto-approve"]);
    let one = without(&two, "b");
    harness::ok(r.run_in(&["import", "tfstate", "-"], &[], Some(&one)));
    assert_eq!(r.addresses("default"), ["terraform_data.a"]);
    assert_eq!(r.last_write("default"), "sync");
    // Rows 8, 10, 11: an owned workspace with no recorded source.
    let r = Root::new(base.path(), "owned", &config(&["a", "b"]), db);
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve"]);
    assert_eq!(r.last_write("default"), "apply");
    r.write("other.tfstate", &two);
    // With a remote backend configured: refused without -force (row 10)...
    r.write("main.tf", &tf);
    let t = r.fails(&[
        "import",
        "tfstate",
        "other.tfstate",
        "-allow-shared-objects",
    ]);
    assert!(t.contains("is oxid's") && t.contains("-force"), "{t}");
    // ... with -force it stays owned (row 11), and sync is still refused.
    r.ok(&["import", "tfstate", "-force", "other.tfstate"]);
    assert_eq!(r.last_write("default"), "import -force");
    let t = r.fails(&["sync", "other.tfstate"]);
    assert!(t.contains("oxid owns workspace"), "{t}");
    // With a local configuration, no recorded source: imported as before, recorded as owned.
    let r = Root::new(base.path(), "local", &config(&["a"]), db);
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve"]);
    r.write("s.tfstate", &two);
    r.ok(&["import", "tfstate", "s.tfstate", "-allow-shared-objects"]);
    assert_eq!(r.last_write("default"), "import -force");
    // Row 8: a file with no backend configured is a copy.
    let r = Root::new(base.path(), "file", &config(&["a", "b"]), db);
    r.write("s.tfstate", &two);
    r.ok(&["import", "tfstate", "s.tfstate", "-allow-shared-objects"]);
    assert_eq!(r.last_write("default"), "import");
}

#[test]
fn imports_of_files_and_standard_input() {
    for db in dbs() {
        imports(db);
    }
}

// ─── Rows 12 to 16: -adopt-lineage ───

const LINEAGE_2: &str = "22222222-0000-4000-8000-000000000002";
const LINEAGE_3: &str = "33333333-0000-4000-8000-000000000003";
const LINEAGE_4: &str = "44444444-0000-4000-8000-000000000004";

fn adopt_lineage(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let state = tfstate(base.path(), &["a"], "default");
    // Row 12: a mirror.
    let store = Store::new(Some(state.clone()));
    let r = Root::new(
        base.path(),
        "mirror",
        &format!("{}{}", store.backend(), config(&["a"])),
        db,
    );
    r.ok(&["init"]);
    store.set(&relineaged(&state, LINEAGE_2));
    let t = r.fails(&["init", "-adopt-lineage"]);
    assert!(t.contains("`oxid sync -adopt-lineage`"), "{t}");
    assert_eq!(r.last_write("default"), "sync");
    // Row 13: a copy (a local state file), its lineage changed and its content oxid's.
    let r = Root::new(base.path(), "copy", &config(&["a"]), db);
    r.write("terraform.tfstate", &state);
    r.ok(&["init"]);
    assert_eq!(r.last_write("default"), "import");
    r.write("terraform.tfstate", &relineaged(&state, LINEAGE_2));
    let t = r.ok(&["init", "-adopt-lineage"]);
    assert!(t.contains(&format!("adopted lineage {LINEAGE_2}")), "{t}");
    assert_eq!(r.last_write("default"), "import");
    // Row 14: owned (tainted and untainted by oxid), content still equal: adopted, still
    // owned; a sync of a file is still refused.
    r.ok(&["taint", "terraform_data.a"]);
    r.ok(&["untaint", "terraform_data.a"]);
    assert_eq!(r.last_write("default"), "untaint");
    r.write("terraform.tfstate", &relineaged(&state, LINEAGE_3));
    r.ok(&["init", "-adopt-lineage"]);
    assert_eq!(r.last_write("default"), "adopt-lineage");
    let t = r.fails(&["sync", "terraform.tfstate"]);
    assert!(t.contains("oxid owns workspace"), "{t}");
    // Row 15: written by Terraform since, or applied by oxid since: refused, naming how to
    // compare; row 16: -force adopts.
    r.write(
        "terraform.tfstate",
        &relineaged(&teammate_update(&state), LINEAGE_4),
    );
    let t = r.fails(&["init", "-adopt-lineage"]);
    assert!(
        t.contains("tofu state pull") && t.contains("oxid state list") && t.contains("-force"),
        "{t}"
    );
    assert_eq!(r.last_write("default"), "adopt-lineage");
    let t = harness::fails(r.run(
        &["init", "-adopt-lineage", "-force"],
        &[("OXID_AGENT_ID", "bot")],
    ));
    refused_with(&t, "approval_required");
    r.ok(&["init", "-adopt-lineage", "-force"]);
    assert_eq!(r.last_write("default"), "adopt-lineage");
    r.write("main.tf", &config(&["a", "b"]));
    r.ok(&["apply", "-auto-approve"]);
    r.write("terraform.tfstate", &relineaged(&state, LINEAGE_2));
    let t = r.fails(&["init", "-adopt-lineage"]);
    assert!(t.contains("-force"), "{t}");
    // -force is read by -adopt-lineage only.
    let t = r.fails(&["init", "-force"]);
    assert!(t.contains("-force is read by -adopt-lineage only"), "{t}");
    // Without the providers' schemas the export cannot be compared: refused, nothing changed;
    // the rollback sync too.
    let r = Root::new(base.path(), "noschema", &config(&["a"]), db);
    r.write("terraform.tfstate", &state);
    r.ok(&["init"]);
    r.exec(
        "UPDATE resources SET provider_source = 'provider[\"registry.terraform.io/acme/gone\"]'",
    );
    r.write("terraform.tfstate", &relineaged(&state, LINEAGE_2));
    let t = r.fails(&["init", "-adopt-lineage"]);
    assert!(
        t.contains("the providers' schemas are not installed: run `oxid init` once without"),
        "{t}"
    );
    assert_eq!(r.last_write("default"), "import");
    r.exec("UPDATE runs SET operation = 'apply' WHERE operation = 'import'");
    let t = r.fails(&["sync"]);
    assert!(t.contains("run `oxid init` first"), "{t}");
}

#[test]
fn adopt_lineage_keeps_the_class_and_needs_oxids_export() {
    for db in dbs() {
        adopt_lineage(db);
    }
}

// ─── Rows 20 to 22: partial configuration ───

fn partial(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let stub = s3(tfstate(base.path(), &["a"], "default"), &["bkt", "other"]);
    let tf = format!(
        "terraform {{\n  backend \"s3\" {{}}\n}}\n{}",
        config(&["a"])
    );
    let mut r = Root::new(base.path(), "app", &tf, db);
    for (k, v) in AWS {
        r.set(k, v);
    }
    let settings = |bucket: &str| {
        format!(
            "bucket = \"{bucket}\"\nkey = \"app.tfstate\"\nregion = \"eu-central-1\"\nuse_path_style = true\nendpoints = {{ s3 = \"{}\" }}\n",
            stub.url()
        )
    };
    r.write("s3.hcl", &settings("bkt"));
    r.write("other.hcl", &settings("other"));
    let (ours, other) = ("-backend-config=s3.hcl", "-backend-config=other.hcl");
    r.ok(&["init", ours]);
    assert_eq!(r.last_write("default"), "sync");
    // Sync: the flags are needed, and must name the same state.
    let t = r.fails(&["sync"]);
    assert!(
        t.contains("state_mismatch") || t.contains("-backend-config"),
        "{t}"
    );
    assert!(t.contains("pass the same -backend-config flags"), "{t}");
    let t = r.fails(&["sync", other]);
    assert!(t.contains("-backend-config"), "{t}");
    // Flags naming a key that holds no state: they name a state that does not exist.
    r.write(
        "none.hcl",
        &settings("bkt").replace("app.tfstate", "none.tfstate"),
    );
    let t = r.fails(&["sync", "-backend-config=none.hcl"]);
    assert!(
        t.contains("which holds no Terraform state") && !t.contains("tofu state pull"),
        "{t}"
    );
    r.ok(&["sync", ours]);
    let t = r.fails(&["sync", "x.tfstate", ours]);
    assert!(t.contains("omit the file"), "{t}");
    r.no_changes();
    // Export and take-over: without the flags refused (backend_changed), with another bucket
    // refused (state_mismatch), with the same ones checked.
    let t = r.fails(&["state", "export"]);
    assert!(
        t.contains("pass the same -backend-config flags as `oxid init`"),
        "{t}"
    );
    let t = r.fails(&["state", "export", other]);
    assert!(
        t.contains("this run's -backend-config flags do not name"),
        "{t}"
    );
    r.stdout(&["state", "export", ours]);
    let t = r.fails(&["apply", "-auto-approve", ours]);
    assert!(
        t.contains("-backend-config is read by -take-over only"),
        "{t}"
    );
    let t = r.fails(&["apply", "-auto-approve", "-take-over"]);
    assert!(
        t.contains("pass the same -backend-config flags as `oxid init`"),
        "{t}"
    );
    // Refused by the cross-root guard's source check first (design 0009, 5.2), naming the
    // flags, not OXID_WORKSPACE.
    let t = r.fails(&["apply", "-auto-approve", "-take-over", other]);
    assert!(
        t.contains("this run's -backend-config flags do not name")
            && t.contains("set OXID_WORKSPACE for this root"),
        "{t}"
    );
    assert_eq!(r.last_write("default"), "sync");
    r.ok(&["apply", "-auto-approve", "-take-over", ours]);
    assert_eq!(r.last_write("default"), "apply");
}

#[test]
fn partial_configuration_through_sync_take_over_and_export() {
    for db in dbs() {
        partial(db);
    }
}

/// A pathless sync whose backend block now names another state is refused (design 0009, 4.3).
#[test]
fn pathless_sync_refuses_an_edited_backend_block() {
    for db in dbs() {
        let base = tempfile::tempdir().unwrap();
        let state = tfstate(base.path(), &["a"], "default");
        let (one, two) = (Store::new(Some(state.clone())), Store::new(Some(state)));
        let r = Root::new(
            base.path(),
            "app",
            &format!("{}{}", one.backend(), config(&["a"])),
            db,
        );
        r.ok(&["init"]);
        r.ok(&["sync"]);
        r.write("main.tf", &format!("{}{}", two.backend(), config(&["a"])));
        let t = r.fails(&["sync"]);
        assert!(t.contains("this root's backend names another state"), "{t}");
        assert_eq!(two.requests(), 1, "read once, then refused");
    }
}

/// A backend that accepts and never answers: `apply -take-over` and `state export` refuse with
/// `backend_changed` within the reader deadline, changing nothing.
#[test]
fn a_silent_backend_refuses_take_over_and_export() {
    for db in dbs() {
        let base = tempfile::tempdir().unwrap();
        let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
        let mut r = Root::new(
            base.path(),
            "app",
            &format!("{}{}", store.backend(), config(&["a"])),
            db,
        );
        r.ok(&["init"]);
        store.hang.store(true, std::sync::atomic::Ordering::SeqCst);
        r.set("OXID_TEST_READER_TIMEOUT_SECS", "2");
        for args in [
            &["apply", "-auto-approve", "-take-over"][..],
            &["state", "export"],
        ] {
            let started = std::time::Instant::now();
            let t = r.fails(args);
            assert!(
                t.contains("Could not read the Terraform state this configuration names"),
                "{args:?}:\n{t}"
            );
            assert!(
                started.elapsed().as_secs() < 30,
                "{args:?}: {:?}",
                started.elapsed()
            );
        }
        assert_eq!(r.last_write("default"), "sync");
        let exports = r.query("SELECT id FROM runs WHERE operation = 'state export'");
        assert!(exports.is_empty(), "{exports:?}");
    }
}

// ─── Row 26: two databases, one backend ───

#[test]
fn take_over_on_sqlite_is_refused_under_ci() {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let r = Root::new(
        base.path(),
        "app",
        &format!("{}{}", store.backend(), config(&["a"])),
        false,
    );
    r.ok(&["init"]);
    let atlantis = [
        ("BASE_REPO_OWNER", "ops0-ai"),
        ("BASE_REPO_NAME", "infra"),
        ("PULL_NUM", "7"),
        ("HEAD_COMMIT", "abc"),
    ];
    for env in [&[("CI", "true")][..], &atlantis] {
        let t = harness::fails(r.run(&["apply", "-auto-approve", "-take-over"], env));
        assert!(
            t.contains("-take-over from CI is refused") && t.contains("OXID_DATABASE_URL"),
            "{t}"
        );
        let t = harness::fails(r.run(&["apply", "-auto-approve", "-take-over", "-force"], env));
        assert!(t.contains("-take-over from CI is refused"), "{t}");
        assert_eq!(r.last_write("default"), "sync");
    }
    let t = r.ok(&["apply", "-auto-approve", "-take-over"]);
    assert!(
        t.contains("a SQLite file on this machine only") && t.contains("OXID_DATABASE_URL"),
        "{t}"
    );
    assert_eq!(r.last_write("default"), "apply");
    // On PostgreSQL (the shared database) CI takes over.
    if dbs().contains(&true) {
        let store = Store::new(Some(tfstate(base.path(), &["a"], "pg")));
        let r = Root::new(
            base.path(),
            "pg",
            &format!("{}{}", store.backend(), config(&["a"])),
            true,
        );
        r.ok(&["init"]);
        harness::ok(r.run(&["apply", "-auto-approve", "-take-over"], &[("CI", "true")]));
    }
}

// ─── Agent mode and sync (design 0009, 4.7) ───

#[test]
fn agent_syncs_a_mirror_only() {
    for db in dbs() {
        let base = tempfile::tempdir().unwrap();
        let state = tfstate(base.path(), &["a"], "default");
        let store = Store::new(Some(state.clone()));
        let tf = |names: &[&str]| format!("{}{}", store.backend(), config(names));
        let r = Root::new(base.path(), "app", &tf(&["a"]), db);
        let agent = [("OXID_AGENT_ID", "bot-1")];
        // Into N and M, without a path: runs.
        harness::ok(r.run(&["sync"], &agent));
        store.set(&bumped(&state));
        harness::ok(r.run(&["sync"], &agent));
        assert_eq!(r.last_write("default"), "sync");
        // With a path, or -adopt-lineage: for a human.
        r.write("s.tfstate", &state);
        refused_with(
            &harness::fails(r.run(&["sync", "s.tfstate"], &agent)),
            "approval_required",
        );
        refused_with(
            &harness::fails(r.run_in(&["sync", "-"], &agent, Some(&state))),
            "approval_required",
        );
        refused_with(
            &harness::fails(r.run(&["sync", "-adopt-lineage"], &agent)),
            "approval_required",
        );
        // Into a copy: for a human.
        r.exec("UPDATE runs SET operation = 'import' WHERE operation = 'sync'");
        refused_with(
            &harness::fails(r.run(&["sync"], &agent)),
            "approval_required",
        );
        r.ok(&["sync"]);
        // Into an owned workspace: refused, even when the backend holds oxid's export.
        r.ok(&["apply", "-auto-approve", "-take-over"]);
        r.write("main.tf", &tf(&["a", "b"]));
        r.ok(&["apply", "-auto-approve"]);
        store.set(&r.stdout(&["state", "export"]));
        let t = harness::fails(r.run(&["sync"], &agent));
        assert!(t.contains("oxid owns workspace"), "{t}");
        assert_eq!(r.last_write("default"), "apply");
    }
}

// ─── Real OpenTofu: init -migrate-state, state push ───

/// `tofu init -migrate-state` to a new backend (OpenTofu 1.11.5 gives it a new lineage): before
/// an oxid apply the backend holds oxid's export, so `init -adopt-lineage` adopts it; after one
/// it does not, and only -force adopts. Then the rollback through `tofu state push`, and a tofu
/// apply between a push and a sync refusing the sync.
#[test]
fn tofu_migrate_state_and_rollback() {
    let Some(tofu) = project::tofu() else { return };
    let tofu_ok = |dir: &Path, args: &[&str]| project::ok(project::run_tofu(&tofu, dir, args));
    for db in dbs() {
        let base = tempfile::tempdir().unwrap();
        let (one, two) = (Store::new(None), Store::new(None));
        let body = "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\n";
        let r = Root::new(base.path(), "app", body, db);
        tofu_ok(&r.dir, &["init", "-input=false"]);
        tofu_ok(&r.dir, &["apply", "-auto-approve", "-input=false"]);
        r.ok(&["init"]);
        assert_eq!(r.last_write("default"), "import");
        // Before an oxid apply: migrated to an http backend, adopted.
        let local: Value = serde_json::from_str(&r.read("terraform.tfstate")).unwrap();
        r.write("main.tf", &format!("{}{body}", one.backend()));
        tofu_ok(
            &r.dir,
            &["init", "-migrate-state", "-force-copy", "-input=false"],
        );
        let migrated: Value = serde_json::from_str(&one.get()).unwrap();
        assert_ne!(migrated["lineage"], local["lineage"], "a new lineage");
        let t = r.ok(&["init", "-adopt-lineage"]);
        assert!(t.contains("adopted lineage"), "{t}");
        assert_eq!(r.last_write("default"), "import");
        // After an oxid apply: migrated again, refused, then -force.
        let mut tf = format!("{}{}", one.backend(), body.replace("\"x\"", "\"y\""));
        r.write("main.tf", &tf);
        r.ok(&["apply", "-auto-approve"]);
        assert_eq!(r.last_write("default"), "apply");
        tf = format!("{}{}", two.backend(), body.replace("\"x\"", "\"y\""));
        r.write("main.tf", &tf);
        tofu_ok(
            &r.dir,
            &["init", "-migrate-state", "-force-copy", "-input=false"],
        );
        let t = r.fails(&["init", "-adopt-lineage"]);
        assert!(t.contains("oxid state list") && t.contains("-force"), "{t}");
        r.ok(&["init", "-adopt-lineage", "-force"]);
        assert_eq!(r.last_write("default"), "adopt-lineage");
        // The rollback: exported, pushed by tofu, synced: a mirror.
        r.write("oxid.tfstate", &r.stdout(&["state", "export"]));
        tofu_ok(&r.dir, &["state", "push", "oxid.tfstate"]);
        tofu_ok(&r.dir, &["plan", "-detailed-exitcode", "-input=false"]);
        r.ok(&["sync"]);
        assert_eq!(r.last_write("default"), "sync");
        refused_with(&r.fails(&["apply", "-auto-approve"]), "mirror_workspace");
        // Taken over again, an oxid apply, pushed, then a tofu apply before the sync: refused.
        r.ok(&["apply", "-auto-approve", "-take-over"]);
        r.write("main.tf", &tf.replace("\"y\"", "\"z\""));
        r.ok(&["apply", "-auto-approve"]);
        std::fs::remove_file(r.dir.join("oxid.tfstate")).unwrap();
        r.write("oxid.tfstate", &r.stdout(&["state", "export"]));
        tofu_ok(&r.dir, &["state", "push", "oxid.tfstate"]);
        r.write("main.tf", &tf.replace("\"y\"", "\"w\""));
        tofu_ok(&r.dir, &["apply", "-auto-approve", "-input=false"]);
        let t = r.fails(&["sync"]);
        assert!(
            t.contains("oxid owns workspace") && t.contains("Terraform wrote it since"),
            "{t}"
        );
        // The way the refusal names: Terraform's changes imported, pushed again, synced.
        let pulled = project::run_tofu(&tofu, &r.dir, &["state", "pull"]);
        assert!(pulled.status.success(), "{}", text(&pulled));
        let pulled = String::from_utf8(pulled.stdout).unwrap();
        harness::ok(r.run_in(&["import", "tfstate", "-force", "-"], &[], Some(&pulled)));
        std::fs::remove_file(r.dir.join("oxid.tfstate")).unwrap();
        r.write("oxid.tfstate", &r.stdout(&["state", "export"]));
        tofu_ok(&r.dir, &["state", "push", "oxid.tfstate"]);
        r.ok(&["sync"]);
        assert_eq!(r.last_write("default"), "sync");
    }
}

/// OpenTofu's state names `registry.opentofu.org/hashicorp/random`, the lock file `oxid init`
/// writes `registry.terraform.io/hashicorp/random`: one provider. The export loads its schema
/// and keeps the state's address for every resource of it (one oxid created too), and the
/// rollback's sync finds the schemas installed.
#[test]
fn rollback_of_a_state_on_the_opentofu_registry() {
    let Some(tofu) = project::tofu() else { return };
    let tofu_ok = |dir: &Path, args: &[&str]| project::ok(project::run_tofu(&tofu, dir, args));
    for db in dbs() {
        let base = tempfile::tempdir().unwrap();
        let body = "terraform {\n  required_providers {\n    random = { source = \"hashicorp/random\", version = \"3.7.2\" }\n  }\n}\nresource \"random_id\" \"x\" {\n  byte_length = 4\n}\n";
        let r = Root::new(base.path(), "app", body, db);
        tofu_ok(&r.dir, &["init", "-input=false"]);
        tofu_ok(&r.dir, &["apply", "-auto-approve", "-input=false"]);
        // A copy without OpenTofu's lock file: oxid's names the other registry.
        std::fs::remove_file(r.dir.join(".terraform.lock.hcl")).unwrap();
        std::fs::remove_dir_all(r.dir.join(".terraform")).unwrap();
        r.ok(&["init"]);
        assert!(r
            .read(".terraform.lock.hcl")
            .contains("registry.terraform.io/hashicorp/random"));
        let more = format!("{body}resource \"random_id\" \"y\" {{\n  byte_length = 4\n}}\n");
        r.write("main.tf", &more);
        r.ok(&["apply", "-auto-approve"]);
        let t = r.ok(&["state", "export", "-out=oxid.tfstate"]);
        assert!(!t.contains("cannot load the schema"), "{t}");
        let exported: Value = serde_json::from_str(&r.read("oxid.tfstate")).unwrap();
        for res in exported["resources"].as_array().unwrap() {
            assert_eq!(
                res["provider"], "provider[\"registry.opentofu.org/hashicorp/random\"]",
                "{res}"
            );
        }
        std::fs::rename(
            r.dir.join("terraform.tfstate"),
            r.dir.join("pre-oxid.tfstate"),
        )
        .unwrap();
        std::fs::rename(r.dir.join("oxid.tfstate"), r.dir.join("terraform.tfstate")).unwrap();
        r.ok(&["sync"]);
        assert_eq!(r.last_write("default"), "sync");
        refused_with(&r.fails(&["apply", "-auto-approve"]), "mirror_workspace");
    }
}

// ─── A released 0.11.2 runner on the same database ───

/// The released 0.11.2 binary (`OXID_PREV_BIN`; skipped without it, or for another version)
/// reads 0.11.3's records as 0.11.3 does (design 0009, 4.1): nothing to migrate, the same
/// state, a mirror's apply refused, an `adopt-lineage` workspace owned, a rollback a mirror;
/// and a two-root database (`net` in `default`, `app` in `stage`) plans as 0.11.3 does.
#[test]
fn released_runner_reads_ownership_records() {
    let Ok(prev) = std::env::var("OXID_PREV_BIN") else {
        eprintln!("skipped: OXID_PREV_BIN unset (the released 0.11.2 binary)");
        return;
    };
    let version = std::process::Command::new(&prev)
        .arg("version")
        .output()
        .unwrap();
    if !String::from_utf8_lossy(&version.stdout).starts_with("oxid v0.11.2") {
        eprintln!("skipped: OXID_PREV_BIN is not oxid 0.11.2 (these records are 0.11.3's)");
        return;
    }
    for db in dbs() {
        let base = tempfile::tempdir().unwrap();
        let old = |r: &Root, args: &[&str], env: &[(&str, &str)]| {
            let mut cmd = std::process::Command::new(&prev);
            cmd.current_dir(&r.dir)
                .args(["-c", ".", "-w", r.state.to_str().unwrap()])
                .args(args)
                .env("NO_COLOR", "1")
                .env("OXID_AGENT_DETECT", "0")
                .env_remove("OXID_DATABASE_URL")
                .env_remove("OXID_DATABASE_SCHEMA")
                .env_remove("OXID_WORKSPACE")
                .stdin(std::process::Stdio::null());
            for var in common::CI_VARS {
                cmd.env_remove(var);
            }
            cmd.envs(r.env.iter().map(|(k, v)| (k.as_str(), v.as_str())));
            cmd.envs(env.iter().copied());
            cmd.output().unwrap()
        };
        // A mirror: nothing to migrate, the same state, its apply refused.
        let net_store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
        let net = Root::new(
            base.path(),
            "net",
            &format!("{}{}", net_store.backend(), config(&["a"])),
            db,
        );
        net.ok(&["init"]);
        let t = harness::ok(old(&net, &["state", "migrate", "-dry-run"], &[]));
        assert!(t.contains("no migration to apply"), "{t}");
        let listed = old(&net, &["state", "list"], &[]);
        assert!(listed.status.success(), "{}", text(&listed));
        assert_eq!(
            String::from_utf8_lossy(&listed.stdout),
            net.stdout(&["state", "list"])
        );
        let t = harness::fails(old(&net, &["apply", "-auto-approve"], &[]));
        assert!(t.contains("mirrors"), "{t}");
        // Two roots on one database: `app` in `stage`, its backend empty.
        let app_store = Store::new(None);
        let mut app = Root::new(
            base.path(),
            "app",
            &format!("{}{}", app_store.backend(), config(&["x", "y"])),
            db,
        )
        .sharing(&net);
        app.set("OXID_WORKSPACE", "stage");
        app.ok(&["init"]);
        let o = old(&net, &["plan", "-detailed-exitcode"], &[]);
        assert_eq!(o.status.code(), Some(0), "{}", text(&o));
        let o = old(&app, &["plan", "-detailed-exitcode"], &[]);
        assert_eq!(o.status.code(), Some(2), "{}", text(&o));
        assert!(text(&o).contains("2 to add"), "{}", text(&o));
        // adopt-lineage on an owned workspace: owned for 0.11.2 too (its sync refused).
        let state = tfstate(base.path(), &["a"], "local");
        let r = Root::new(base.path(), "owned", &config(&["a"]), db);
        r.write("terraform.tfstate", &state);
        r.ok(&["init"]);
        r.ok(&["taint", "terraform_data.a"]);
        r.ok(&["untaint", "terraform_data.a"]);
        r.write("terraform.tfstate", &relineaged(&state, LINEAGE_2));
        r.ok(&["init", "-adopt-lineage"]);
        assert_eq!(r.last_write("default"), "adopt-lineage");
        let t = harness::fails(old(&r, &["sync", "terraform.tfstate"], &[]));
        assert!(t.contains("oxid owns workspace"), "{t}");
        harness::ok(old(&r, &["apply", "-auto-approve"], &[]));
        // A rollback: a mirror for 0.11.2 too.
        r.write("main.tf", &config(&["a", "b"]));
        r.ok(&["apply", "-auto-approve"]);
        r.write("terraform.tfstate", &r.stdout(&["state", "export"]));
        r.ok(&["sync"]);
        let t = harness::fails(old(&r, &["apply", "-auto-approve"], &[]));
        assert!(t.contains("mirrors"), "{t}");
    }
}

/// The content rule compares content, not the order a writer lists it in: a state OpenTofu
/// wrote with `count = 12` (`x[2]` before `x[10]`), a module, a data source and two sensitive
/// attributes per instance is adopted without `-force`, and oxid's export of it, pushed back by
/// tofu, rolls back. Before 0.11.3's fix the export listed `x[10]` before `x[2]` and both were
/// refused.
#[test]
fn adopt_and_rollback_compare_content_not_order() {
    let Some(tofu) = project::tofu() else { return };
    let tofu_ok = |dir: &Path, args: &[&str]| project::ok(project::run_tofu(&tofu, dir, args));
    let tf = "variable \"pw\" {\n  default   = \"s3cret\"\n  sensitive = true\n}\nresource \"terraform_data\" \"x\" {\n  count = 12\n  input = { a = count.index, b = var.pw, c = var.pw }\n}\nresource \"terraform_data\" \"after\" {\n  input = terraform_data.x[0].id\n}\nmodule \"m\" {\n  source = \"./m\"\n}\ndata \"terraform_remote_state\" \"r\" {\n  backend = \"local\"\n  config  = { path = \"other.tfstate\" }\n}\noutput \"o\" {\n  value = terraform_data.x[11].id\n}\n";
    let other = r#"{"version":4,"terraform_version":"1.11.5","serial":1,"lineage":"aaaaaaaa-0000-4000-8000-00000000000a","outputs":{"v":{"value":"x","type":"string"}},"resources":[]}"#;
    for db in dbs() {
        let base = tempfile::tempdir().unwrap();
        let r = Root::new(base.path(), "app", tf, db);
        std::fs::create_dir_all(r.dir.join("m")).unwrap();
        r.write("m/main.tf", "resource \"terraform_data\" \"in\" {}\n");
        r.write("other.tfstate", other);
        tofu_ok(&r.dir, &["init", "-input=false"]);
        tofu_ok(&r.dir, &["apply", "-auto-approve", "-input=false"]);
        r.ok(&["init"]);
        let tofus = r.read("terraform.tfstate");
        r.write("terraform.tfstate", &relineaged(&tofus, LINEAGE_2));
        let t = r.ok(&["init", "-adopt-lineage"]);
        assert!(t.contains(&format!("adopted lineage {LINEAGE_2}")), "{t}");
        // The export lists instances as OpenTofu does.
        let export: Value = serde_json::from_str(&r.stdout(&["state", "export"])).unwrap();
        let x = (export["resources"].as_array().unwrap().iter())
            .find(|r| r["name"] == "x")
            .unwrap();
        let keys: Vec<u64> = (x["instances"].as_array().unwrap().iter())
            .map(|i| i["index_key"].as_u64().unwrap())
            .collect();
        assert_eq!(keys, (0..12).collect::<Vec<_>>());
        // Owned, then handed back: tofu pushes oxid's export, and the sync rolls back.
        r.ok(&["taint", "terraform_data.after"]);
        r.ok(&["untaint", "terraform_data.after"]);
        r.write("oxid.tfstate", &r.stdout(&["state", "export"]));
        tofu_ok(&r.dir, &["state", "push", "oxid.tfstate"]);
        r.ok(&["sync"]);
        assert_eq!(r.last_write("default"), "sync");
    }
}

#[cfg(feature = "postgres")]
/// The roles `setup-roles` makes and a writer, dropped (with the schema) at the end, even on a
/// panic.
struct Roles {
    url: String,
    schema: String,
    roles: Vec<String>,
}

#[cfg(feature = "postgres")]
impl Drop for Roles {
    fn drop(&mut self) {
        let mut sql = format!(
            "DROP SCHEMA IF EXISTS {s}_redacted CASCADE; DROP SCHEMA IF EXISTS {s} CASCADE;",
            s = self.schema
        );
        for role in &self.roles {
            sql.push_str(&format!(
                "DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{role}') THEN \
                 EXECUTE 'DROP OWNED BY {role} CASCADE'; EXECUTE 'DROP ROLE {role}'; END IF; \
                 END $$;"
            ));
        }
        let _ = project::pg_run(&self.url, None, &sql);
    }
}

#[cfg(feature = "postgres")]
/// A PostgreSQL writer scoped to one module (`setup-roles`, `grant-writer -module`) cannot
/// import, sync or take over a remote backend's state: each changes the whole workspace, so
/// each is refused naming the scope, and nothing outside its scope is written. An
/// administrator's import, sync and take-over work as section 4.2 says.
#[test]
fn a_module_scoped_writer_cannot_change_the_whole_workspace() {
    let Some(url) = common::pg_url() else { return };
    let base = tempfile::tempdir().unwrap();
    // Terraform state with a root resource and one in module.team_a.
    let mut state: Value =
        serde_json::from_str(&tfstate(base.path(), &["o", "r"], "default")).unwrap();
    state["resources"][1]["module"] = "module.team_a".into();
    let store = Store::new(Some(state.to_string()));
    let tf = format!(
        "{}{}module \"team_a\" {{\n  source = \"./a\"\n}}\n",
        store.backend(),
        config(&["o"])
    );
    let mut admin = Root::new(base.path(), "app", &tf, true);
    std::fs::create_dir_all(admin.dir.join("a")).unwrap();
    admin.write("a/main.tf", &config(&["r"]));
    let get = |r: &Root, k: &str| r.env.iter().find(|(n, _)| n == k).unwrap().1.clone();
    let schema = get(&admin, "OXID_DATABASE_SCHEMA");
    let database = project::pg_run(&url, None, "SELECT current_database()::text").unwrap()[0]
        .clone()
        .unwrap();
    let role = format!("w{}", &schema[schema.len() - 10..]);
    let _roles = Roles {
        url: url.clone(),
        schema: schema.clone(),
        roles: vec![
            role.clone(),
            oxid::state::postgres::query_role_name(&database, &schema),
            oxid::state::postgres::roles::writers_role_name(&database, &schema),
            oxid::state::postgres::roles::owner_role_name(&database, &schema),
        ],
    };
    admin.ok(&["state", "migrate"]);
    admin.ok(&["state", "setup-roles", "-auto-approve"]);
    let password = uuid::Uuid::new_v4().simple().to_string();
    admin.set("OXID_WRITER_PASSWORD", &password);
    admin.ok(&[
        "state",
        "grant-writer",
        &role,
        "-login",
        "-workspace",
        "default",
        "-module",
        "module.team_a",
    ]);
    let (scheme, rest) = url.split_once("://").unwrap();
    let host = rest.rsplit_once('@').map_or(rest, |(_, h)| h);
    let mut writer = Root::new(base.path(), "writer", "", false).sharing(&admin);
    writer.dir = admin.dir.clone();
    writer.set(
        "OXID_DATABASE_URL",
        &format!("{scheme}://{role}:{password}@{host}"),
    );
    let scope = format!("database login {role} may not write __workspace__");
    let written = |r: &Root| {
        r.query(&format!(
            "SELECT h.address FROM resource_history h JOIN runs ON runs.id = h.run_id WHERE \
             runs.db_user = '{role}'"
        ))
    };
    // The import (a mirror's sync): refused, nothing imported.
    let t = writer.fails(&["init"]);
    assert!(t.contains(&scope), "{t}");
    assert!(admin.addresses("default").is_empty());
    // An administrator imports: a mirror. The writer's sync and take-over are refused.
    admin.ok(&["init"]);
    assert_eq!(admin.last_write("default"), "sync");
    for args in [&["sync"][..], &["apply", "-auto-approve", "-take-over"]] {
        let t = writer.fails(args);
        assert!(t.contains(&scope), "{args:?}:\n{t}");
    }
    assert_eq!(admin.last_write("default"), "sync");
    // A copy synced over: refused for the writer too, done by the administrator.
    admin.exec("UPDATE runs SET operation = 'import' WHERE operation = 'sync'");
    assert!(writer.fails(&["sync"]).contains(&scope));
    admin.ok(&["sync"]);
    admin.ok(&["apply", "-auto-approve", "-take-over"]);
    assert_eq!(admin.last_write("default"), "apply");
    assert!(written(&admin).is_empty(), "{:?}", written(&admin));
    // Taken over, the writer applies its own module.
    admin.write("a/main.tf", &config(&["r", "s"]));
    harness::ok(writer.run(&["apply", "-auto-approve", "-target", "module.team_a"], &[]));
    assert!(
        written(&admin)
            .iter()
            .all(|a| a.starts_with("module.team_a.")),
        "{:?}",
        written(&admin)
    );
}

// ─── The Terraform workspace a workspace holds ───

/// `TF_WORKSPACE=default OXID_WORKSPACE=app-prod oxid init`, then without TF_WORKSPACE: sync,
/// the take-over, the export and the rollback's sync all read Terraform's `default`, the one the
/// workspace holds. Before, sync read Terraform workspace `app-prod` ("No Terraform state").
/// And workspace `staging` holding Terraform's `staging` with tofu's `default` selected
/// (`.terraform/environment`): sync and the take-over read `staging`, which writes nothing to
/// the backend (before, the take-over was refused naming the selection); a TF_WORKSPACE naming
/// another state is refused by both. A plan of a workspace not imported yet names TF_WORKSPACE
/// in its hint (before, only `OXID_WORKSPACE=<name> oxid init`, which reads another), and
/// init's hint for another Terraform workspace names OXID_WORKSPACE when it is set.
fn recorded_tf_workspace(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let mut r = Root::new(base.path(), "app", &config(&["a"]), db);
    r.write(
        "terraform.tfstate",
        &tfstate(base.path(), &["a"], "default"),
    );
    let staging = "terraform.tfstate.d/staging";
    std::fs::create_dir_all(r.dir.join(staging)).unwrap();
    let state = tfstate(base.path(), &["a"], "staging");
    r.write(&format!("{staging}/terraform.tfstate"), &state);
    let t = text(&r.run(
        &["init"],
        &[("TF_WORKSPACE", "default"), ("OXID_WORKSPACE", "app-prod")],
    ));
    assert!(t.contains("Imported 1"), "{t}");
    // TF_WORKSPACE alone would land in app-prod: the hint names OXID_WORKSPACE too.
    assert!(
        t.contains("import it with `TF_WORKSPACE=staging OXID_WORKSPACE=<name> oxid init`"),
        "{t}"
    );
    // Another root's workspace not imported yet: the hint names the Terraform workspace to read.
    let t = harness::fails(r.run(&["plan"], &[("OXID_WORKSPACE", "net-prod")]));
    assert!(
        t.contains("from Terraform workspace \"net-prod\"")
            && t.contains("`TF_WORKSPACE=default OXID_WORKSPACE=net-prod oxid init`"),
        "{t}"
    );
    r.set("OXID_WORKSPACE", "app-prod");
    let synced = r.ok(&["sync"]);
    assert!(synced.contains("terraform.tfstate"), "{synced}");
    assert_eq!(r.last_write("app-prod"), "sync");
    r.no_changes();
    r.ok(&["apply", "-auto-approve", "-take-over"]);
    assert_eq!(r.last_write("app-prod"), "apply");
    r.write("terraform.tfstate", &r.stdout(&["state", "export"]));
    r.ok(&["sync"]);
    assert_eq!(r.last_write("app-prod"), "sync");

    r.set("OXID_WORKSPACE", "staging");
    r.ok(&["init"]);
    std::fs::create_dir_all(r.dir.join(".terraform")).unwrap();
    r.write(".terraform/environment", "default");
    // TF_WORKSPACE still names the Terraform workspace to read: another state, refused.
    for args in [&["sync"][..], &["apply", "-auto-approve", "-take-over"]] {
        let t = harness::fails(r.run(args, &[("TF_WORKSPACE", "default")]));
        assert!(t.contains("another state"), "{args:?}: {t}");
    }
    assert_eq!(r.last_write("staging"), "import");
    r.ok(&["sync"]);
    r.no_changes();
    r.ok(&["apply", "-auto-approve", "-take-over"]);
    assert_eq!(r.last_write("staging"), "apply");
}

#[test]
fn sync_and_take_over_read_the_terraform_workspace_recorded() {
    for db in dbs() {
        recorded_tf_workspace(db);
    }
}

/// After `TF_WORKSPACE=default OXID_WORKSPACE=<name> oxid init`, with OXID_WORKSPACE only: a
/// re-run of `oxid init` on an s3 backend, and `oxid import tfstate` without a path from a
/// local state file, read Terraform's `default`, the one the workspace holds. Before, the
/// re-run init was refused (the settings for Terraform workspace `app-prod` name another
/// state) and the import found no state in `terraform.tfstate.d/app-dev`.
fn reimport_reads_the_recorded_tf_workspace(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let stub = s3(tfstate(base.path(), &["a"], "default"), &["bkt"]);
    let tf = format!(
        "terraform {{\n  backend \"s3\" {{\n    bucket = \"bkt\"\n    key = \"app.tfstate\"\n    \
         region = \"eu-central-1\"\n    use_path_style = true\n    endpoints = {{ s3 = \"{}\" }}\n  \
         }}\n}}\n{}",
        stub.url(),
        config(&["a"])
    );
    let mut r = Root::new(base.path(), "app", &tf, db);
    for (k, v) in AWS {
        r.set(k, v);
    }
    let t = text(&r.run(
        &["init"],
        &[("TF_WORKSPACE", "default"), ("OXID_WORKSPACE", "app-prod")],
    ));
    assert!(t.contains("Imported 1"), "{t}");
    r.set("OXID_WORKSPACE", "app-prod");
    r.ok(&["init"]);
    // A local state file (a copy, which an import may write): the same for `import tfstate`.
    let mut l = Root::new(base.path(), "local", &config(&["a"]), db);
    l.write(
        "terraform.tfstate",
        &tfstate(base.path(), &["a"], "default"),
    );
    let t = text(&l.run(
        &["init"],
        &[("TF_WORKSPACE", "default"), ("OXID_WORKSPACE", "app-dev")],
    ));
    assert!(t.contains("Imported 1"), "{t}");
    l.set("OXID_WORKSPACE", "app-dev");
    let t = l.ok(&["import", "tfstate"]);
    assert!(
        t.replace('\\', "/")
            .contains("Importing from ./terraform.tfstate"),
        "{t}"
    );
    assert_eq!(l.addresses("app-dev"), ["terraform_data.a"]);
}

#[test]
fn reinit_and_import_read_the_terraform_workspace_recorded() {
    for db in dbs() {
        reimport_reads_the_recorded_tf_workspace(db);
    }
}
