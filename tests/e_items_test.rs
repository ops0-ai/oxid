//! Design 0010 (17, track E): the `main.rs` items the migration workflow builds on. The
//! `noop_plan` stop of a cutover's take-over; the `hand_back_pending` rule of `oxid sync` and
//! `-accept-source` (9.2, and 18.1's M4.4 ending rows); the encryption event runs (12.1);
//! `details.provider_failure` (11, M6.3); the help and docs of the new codes (14). On SQLite, and
//! on PostgreSQL with `OXID_TEST_PG_URL`.

mod common;
#[path = "backend_import/harness.rs"]
mod harness;
#[path = "common/project.rs"]
mod project;
#[path = "common/roots.rs"]
mod roots;

use harness::{config, tfstate};
use project::{Db, Project};
use roots::*;
use serde_json::Value;

fn dbs_projects() -> Vec<Db> {
    let mut dbs = vec![Db::Sqlite];
    dbs.extend(Db::pg());
    dbs
}

/// `json` changed as Terraform would write it: `f` applied, then the serial set to `serial`.
fn edited(json: &str, serial: i64, f: impl FnOnce(&mut Value)) -> String {
    let mut v: Value = serde_json::from_str(json).unwrap();
    f(&mut v);
    v["serial"] = serial.into();
    v.to_string()
}

fn serial(json: &str) -> i64 {
    serde_json::from_str::<Value>(json).unwrap()["serial"]
        .as_i64()
        .unwrap()
}

/// Terraform changed `terraform_data.<name>`'s input.
fn change_input(v: &mut Value, name: &str) {
    let r = (v["resources"].as_array_mut().unwrap().iter_mut())
        .find(|r| r["name"] == name)
        .unwrap();
    r["instances"][0]["attributes"]["input"] =
        serde_json::json!({ "value": "changed by a teammate", "type": "string" });
}

/// The record `oxid migration handback` leaves (design 0010, 9.2 step 4), written directly:
/// track M's command is not built here.
fn hand_back(r: &Root) {
    let ws = r.query("SELECT id FROM workspaces WHERE name = 'default'");
    let now = match r.is_pg() {
        true => "clock_timestamp()",
        false => "strftime('%Y-%m-%dT%H:%M:%fZ', 'now')",
    };
    r.exec(&format!(
        "INSERT INTO migration_records (id, workspace_id, state, active, source_json,
            last_event_at, created_at, updated_at, state_changed_at)
         VALUES ('{}', '{}', 'hand_back_pending', true, '{{}}', {now}, {now}, {now}, {now})",
        uuid::Uuid::new_v4(),
        ws[0]
    ));
}

/// The error code of the newest refused `sync` run.
fn refused_sync(r: &Root) -> String {
    let rows = r.query(
        "SELECT error_code FROM runs WHERE operation = 'sync' AND status = 'refused' \
         ORDER BY started_at DESC LIMIT 1",
    );
    rows.into_iter().next().unwrap_or_default()
}

/// A workspace oxid took over from an http backend, with `terraform_data.a` and `.b`.
fn taken_over(base: &std::path::Path, db: bool) -> (Store, Root) {
    let store = Store::new(Some(tfstate(base, &["a", "b"], "default")));
    let r = Root::new(
        base,
        "app",
        &format!("{}{}", store.backend(), config(&["a", "b"])),
        db,
    );
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve", "-take-over"]);
    (store, r)
}

// ─── The hand_back_pending rule of `oxid sync` (9.2, M4.4 ending) ───

/// Terraform wrote instead of pushing, or pushed another state: refused, naming `handback
/// -force`. Written on top of the push with objects that differ from oxid's: listed, refused
/// (`source_differs`) until `-accept-source`, which a person passes.
fn hand_back_refusals_and_accept_source(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let (store, r) = taken_over(base.path(), db);
    // Outside a handback `-accept-source` means nothing: refused, not ignored.
    let t = r.fails(&["sync", "-accept-source"]);
    assert!(t.contains("-accept-source is read only while"), "{t}");
    hand_back(&r);
    // The handback's export (the `state export` run is exempt from the guard).
    let export = r.stdout(&["state", "export"]);
    let exported = serial(&export);
    let cases = [
        (
            edited(&export, exported, |v| {
                v["lineage"] = "another-lineage".into()
            }),
            "holds lineage another-lineage, not the export's",
        ),
        (
            edited(&export, exported, |v| change_input(v, "a")),
            "the export's, with other content",
        ),
        (
            edited(&export, exported - 1, |_| {}),
            &*format!("below the export's {exported}"),
        ),
    ];
    for (pushed, why) in &cases {
        store.set(pushed);
        let t = r.fails(&["sync"]);
        assert!(t.contains(why), "{why}:\n{t}");
        assert!(t.contains("oxid migration handback -force"), "{t}");
        assert!(
            !t.contains("import tfstate -force"),
            "no 0.11.3 hint here:\n{t}"
        );
        assert_eq!(refused_sync(&r), "migration_in_progress");
        assert_eq!(r.last_write("default"), "apply");
    }
    // Terraform applied on top of the push: `a` changed, `b` destroyed.
    let theirs = edited(&export, exported + 2, |v| {
        change_input(v, "a");
        (v["resources"].as_array_mut().unwrap()).retain(|r| r["name"] != "b");
    });
    store.set(&theirs);
    let t = r.fails(&["sync"]);
    assert!(
        t.contains("oxid managed these; Terraform's state does not have them: terraform_data.b"),
        "{t}"
    );
    assert!(
        t.contains("Terraform's state holds these otherwise than oxid: terraform_data.a"),
        "{t}"
    );
    assert!(t.contains("oxid sync -accept-source"), "{t}");
    assert_eq!(refused_sync(&r), "migration_precondition");
    assert_eq!(
        r.addresses("default"),
        ["terraform_data.a", "terraform_data.b"]
    );
    // An agent may not decide that Terraform's view wins.
    let o = r.run(&["sync", "-accept-source"], &[("OXID_AGENT_ID", "bot")]);
    let t = harness::fails(o);
    assert!(t.contains("-accept-source is for a human to run"), "{t}");
    // A person, after comparing: mirrored, with the list said once more.
    let t = r.ok(&["sync", "-accept-source"]);
    assert!(t.contains("Mirroring it (-accept-source)"), "{t}");
    assert!(t.contains("terraform_data.b"), "{t}");
    assert_eq!(r.addresses("default"), ["terraform_data.a"]);
    assert_eq!(r.last_write("default"), "sync");
}

#[test]
fn hand_back_sync_refuses_other_states_and_differences() {
    for db in dbs() {
        hand_back_refusals_and_accept_source(db);
    }
}

/// The export pushed as it is (same serial and content) is mirrored; so is a higher serial
/// whose objects are oxid's (Terraform wrote on top of the push, changing nothing of them).
fn hand_back_mirrors_the_push(db: bool, on_top: bool) {
    let base = tempfile::tempdir().unwrap();
    let (store, r) = taken_over(base.path(), db);
    hand_back(&r);
    // A sync before the push: the backend holds the take-over's serial, below the export's.
    let export = r.stdout(&["state", "export"]);
    let t = r.fails(&["sync"]);
    assert!(t.contains("below the export's"), "{t}");
    let bumped = serial(&export) + i64::from(on_top);
    store.set(&edited(&export, bumped, |_| {}));
    let t = r.ok(&["sync"]);
    assert!(!t.contains("warning:"), "{t}");
    assert_eq!(r.last_write("default"), "sync");
    assert_eq!(
        r.addresses("default"),
        ["terraform_data.a", "terraform_data.b"]
    );
}

#[test]
fn hand_back_sync_mirrors_the_pushed_export() {
    for db in dbs() {
        hand_back_mirrors_the_push(db, false);
        hand_back_mirrors_the_push(db, true);
    }
}

// ─── The noop_plan stop of a cutover's take-over (9.1 step 6) ───

fn cutover_take_over_must_be_a_no_op(db: &Db) {
    let p = Project::new(db, &config(&["a"]));
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let cutover = [("OXID_TEST_FAULT", "cutover:apply")];
    let refused = |p: &Project| {
        p.query(
            "SELECT error_code FROM runs WHERE status = 'refused' ORDER BY started_at DESC \
             LIMIT 1",
        )
        .into_iter()
        .flatten()
        .next()
    };
    // A resource change, then an output change alone: stopped before any provider applies.
    for (tf, changed) in [
        (config(&["a", "b"]), "terraform_data.b"),
        (
            format!("{}output \"o\" {{\n  value = 1\n}}\n", config(&["a"])),
            "output.o",
        ),
    ] {
        p.write("main.tf", &tf);
        let t = project::fails(p.run(&["apply", "-auto-approve"], &cutover));
        assert!(t.contains("is not a no-op"), "{t}");
        assert!(t.contains(changed), "{changed}:\n{t}");
        assert!(t.contains("Nothing was applied"), "{t}");
        assert_eq!(refused(&p).as_deref(), Some("migration_precondition"));
        let rows = p.query("SELECT address FROM resources ORDER BY address");
        assert_eq!(rows, [Some("terraform_data.a".to_string())]);
    }
    // Without the cutover, the same apply goes ahead.
    let o = p.run(&["apply", "-auto-approve"], &[]);
    assert!(o.status.success(), "{}", project::text(&o));
    // No change: the take-over is a run of its own, recorded as one.
    project::ok(p.run(&["apply", "-auto-approve"], &cutover));
    let last = p.query(
        "SELECT CAST(provenance_json AS TEXT) FROM runs WHERE operation = 'apply' AND status = \
         'succeeded' ORDER BY started_at DESC LIMIT 1",
    );
    let p0: Value = serde_json::from_str(last[0].as_deref().unwrap()).unwrap();
    assert_eq!(p0["take_over"], true, "{p0}");
}

#[test]
fn cutover_take_over_stops_on_any_change() {
    for db in dbs_projects() {
        cutover_take_over_must_be_a_no_op(&db);
    }
}

// ─── Encryption event runs (12.1) ───

fn encryption_events_are_runs(db: &Db) {
    let mut p = Project::new(db, &config(&["a"]));
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.set_env("OXID_STATE_PASSPHRASE", "first-passphrase-long-enough");
    p.set_env("OXID_TEST_PBKDF2_ROUNDS", "1000");
    p.ok(&["state", "encryption", "enable", "-auto-approve"]);
    p.set_env("OXID_STATE_OLD_PASSPHRASE", "first-passphrase-long-enough");
    p.set_env("OXID_STATE_PASSPHRASE", "second-passphrase-long-enough");
    p.ok(&["state", "encryption", "rotate-key"]);
    // rekey: the current key as the old one, the new one as the passphrase.
    p.set_env("OXID_STATE_OLD_PASSPHRASE", "second-passphrase-long-enough");
    p.set_env("OXID_STATE_PASSPHRASE", "first-passphrase-long-enough");
    p.ok(&["state", "encryption", "rekey", "-auto-approve"]);
    p.unset_env("OXID_STATE_OLD_PASSPHRASE");
    let kid = serde_json::from_str::<Value>(&p.stdout(&["state", "encryption", "status", "-json"]))
        .unwrap()["kid"]
        .clone();
    let events: Vec<Value> = p
        .query(
            "SELECT CAST(provenance_json AS TEXT) FROM runs WHERE operation = 'plan' AND status \
             = 'succeeded' ORDER BY started_at",
        )
        .into_iter()
        .flatten()
        .map(|j| serde_json::from_str::<Value>(&j).unwrap()["encryption_event"].clone())
        .filter(|e| !e.is_null())
        .collect();
    let kinds: Vec<&str> = events.iter().map(|e| e["kind"].as_str().unwrap()).collect();
    assert_eq!(kinds, ["enable", "rotate-key", "rekey"], "{events:?}");
    assert!(events
        .iter()
        .all(|e| e["status"] == "succeeded" && e["kid"].is_string()));
    assert_eq!(events[2]["kid"], kid, "rekey names the new data key");
    // Not a state write: the workspace's class is the apply's.
    let last = p.query(
        "SELECT operation FROM runs WHERE status = 'succeeded' AND operation <> 'plan' \
         ORDER BY started_at DESC LIMIT 1",
    );
    assert_eq!(last, [Some("apply".to_string())]);
}

#[test]
fn enable_rotate_key_and_rekey_record_event_runs() {
    for db in dbs_projects() {
        encryption_events_are_runs(&db);
    }
}

// ─── details.provider_failure (11, M6.3) ───

/// A provider that exits before its handshake: the error document of a `-json` command carries
/// the classified failure in `details.provider_failure`.
#[cfg(unix)]
#[test]
fn error_document_carries_the_provider_failure() {
    use std::os::unix::fs::PermissionsExt;
    let p = Project::new(
        &Db::Sqlite,
        "terraform {\n  required_providers {\n    null = { source = \"hashicorp/null\" }\n  }\n}\nresource \"null_resource\" \"a\" {}\n",
    );
    std::fs::create_dir_all(p.join("bin")).unwrap();
    p.write("bin/terraform-provider-null", "#!/bin/sh\nexit 3\n");
    let bin = p.join("bin/terraform-provider-null");
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let rc = format!(
        "provider_installation {{\n  dev_overrides {{\n    \"hashicorp/null\" = \"{}\"\n  }}\n  direct {{}}\n}}\n",
        p.join("bin").display()
    );
    p.write("cli.tfrc", &rc);
    let rc = [(
        "TF_CLI_CONFIG_FILE",
        p.join("cli.tfrc").to_str().unwrap().to_string(),
    )];
    let rc: Vec<(&str, &str)> = rc.iter().map(|(k, v)| (*k, v.as_str())).collect();
    project::ok(p.run(&["init"], &rc));
    let o = p.run(&["refresh", "-json"], &rc);
    assert!(!o.status.success(), "{}", project::text(&o));
    let doc: Value =
        serde_json::from_slice(&o.stdout).unwrap_or_else(|e| panic!("{e}: {}", project::text(&o)));
    let f = &doc["error"]["details"]["provider_failure"];
    assert_eq!(
        f["provider"], "registry.terraform.io/hashicorp/null",
        "{doc}"
    );
    assert_eq!(f["stage"], "start", "{doc}");
    assert_eq!(f["retryable"], false, "{doc}");
}

// ─── Help and docs (14) ───

#[test]
fn state_migrate_help_names_workspace_migrations() {
    let p = Project::new(&Db::Sqlite, "");
    let t = p.ok(&["state", "migrate", "--help"]);
    assert!(t.contains("`oxid migration`"), "{t}");
    let t = p.ok(&["sync", "--help"]);
    assert!(t.contains("-accept-source"), "{t}");
}

#[test]
fn agents_doc_lists_the_new_codes() {
    let doc =
        std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/docs/agents.md")).unwrap();
    for code in [
        "migration_in_progress",
        "migration_precondition",
        "source_written",
        "verify_reference",
        "quarantined",
        "encryption_downgrade",
        "key_succession_unverified",
        "state_corrupt",
        "record_changed",
    ] {
        let row = doc
            .lines()
            .find(|l| l.starts_with(&format!("| `{code}` |")));
        let entry = oxid::agent::codes::lookup(code).unwrap();
        let row = row.unwrap_or_else(|| panic!("no docs/agents.md row of {code}"));
        assert!(row.contains(&format!("`{}`", entry.next)), "{row}");
    }
    let row = doc
        .lines()
        .find(|l| l.starts_with("| `migration_required` |"));
    assert!(row.is_some_and(|r| r.contains("Schema migration")));
    let row = doc
        .lines()
        .find(|l| l.starts_with("| `migration_precondition` |"));
    assert!(row.is_some_and(|r| r.contains("Workspace migration")));
}
