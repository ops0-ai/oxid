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
    hand_back_since(r, None);
}

/// [`hand_back`], the record's move dated `since` (an RFC 3339 time) instead of now.
fn hand_back_since(r: &Root, since: Option<&str>) {
    let ws = r.query("SELECT id FROM workspaces WHERE name = 'default'");
    let now = match r.is_pg() {
        true => "clock_timestamp()",
        false => "strftime('%Y-%m-%dT%H:%M:%fZ', 'now')",
    };
    let changed = since.map(|t| format!("'{t}'")).unwrap_or(now.to_string());
    r.exec(&format!(
        "INSERT INTO migration_records (id, workspace_id, state, active, source_json,
            last_event_at, created_at, updated_at, state_changed_at)
         VALUES ('{}', '{}', 'hand_back_pending', true, '{{}}', {now}, {now}, {now}, {changed})",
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

/// The JSON document (or the UI stream's error diagnostic) a `-json` command printed.
fn document(o: &std::process::Output) -> Value {
    let out = String::from_utf8_lossy(&o.stdout);
    let line = out.lines().rev().find(|l| l.trim_start().starts_with('{'));
    let line = line.unwrap_or_else(|| panic!("no JSON in:\n{}", harness::text(o)));
    serde_json::from_str(line).unwrap()
}

/// A workspace oxid took over from an http backend with `terraform_data.a` and `.b`, then
/// applied twice (adding `.c`, then `.d`): every oxid write raises the workspace serial, so it
/// is well above the backend's when the handback exports.
fn taken_over(base: &std::path::Path, db: bool) -> (Store, Root) {
    let store = Store::new(Some(tfstate(base, &["a", "b"], "default")));
    let tf = |names: &[&str]| format!("{}{}", store.backend(), config(names));
    let r = Root::new(base, "app", &tf(&["a", "b"]), db);
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve", "-take-over"]);
    r.write("main.tf", &tf(&["a", "b", "c"]));
    r.ok(&["apply", "-auto-approve"]);
    r.write("main.tf", &tf(&["a", "b", "c", "d"]));
    r.ok(&["apply", "-auto-approve"]);
    (store, r)
}

const ALL: [&str; 4] = [
    "terraform_data.a",
    "terraform_data.b",
    "terraform_data.c",
    "terraform_data.d",
];

// ─── The hand_back_pending rule of `oxid sync` (9.2, M4.4 ending) ───

/// Terraform wrote instead of pushing, or pushed another state: refused, naming `handback
/// -force`. Written on top of the push with objects that differ from oxid's: listed, refused
/// (`source_differs`, in the JSON document too) until `-accept-source`, which a person passes.
/// A file or standard input never ends a handback.
fn hand_back_refusals_and_accept_source(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let (store, r) = taken_over(base.path(), db);
    // Outside a handback `-accept-source` means nothing: refused (`usage`), not ignored.
    let o = r.run(&["sync", "-accept-source", "-json"], &[]);
    assert!(!o.status.success());
    let doc = document(&o);
    assert_eq!(doc["error"]["code"], "usage", "{doc}");
    assert!(doc["error"]["message"]
        .as_str()
        .unwrap()
        .contains("-accept-source is read only while"));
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
    store.set(&edited(&export, exported - 1, |_| {}));
    let t = r.fails(&["sync"]);
    assert!(t.contains(&format!("below the export's {exported}")), "{t}");
    assert!(t.contains("push the export first"), "{t}");
    // The export itself, from a file or standard input: never ends the handback.
    r.write("pushed.tfstate", &export);
    let t = r.fails(&["sync", "pushed.tfstate"]);
    assert!(
        t.contains("only a sync from the backend it was imported from"),
        "{t}"
    );
    let t = harness::fails(r.run_in(&["sync", "-"], &[], Some(&export)));
    assert!(
        t.contains("only a sync from the backend it was imported from"),
        "{t}"
    );
    assert_eq!(r.last_write("default"), "apply");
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
        t.contains("Terraform's state holds these otherwise than oxid: terraform_data.a."),
        "listed once:\n{t}"
    );
    assert!(t.contains("oxid sync -accept-source"), "{t}");
    assert_eq!(refused_sync(&r), "migration_precondition");
    let o = r.run(&["sync", "-json"], &[]);
    assert!(!o.status.success());
    let doc = document(&o);
    let d = &doc["error"]["details"];
    assert_eq!(doc["error"]["code"], "migration_precondition", "{doc}");
    assert_eq!(d["precondition"], "source_differs", "{doc}");
    assert_eq!(
        d["missing"],
        serde_json::json!(["terraform_data.b"]),
        "{doc}"
    );
    assert_eq!(
        d["differing"],
        serde_json::json!(["terraform_data.a"]),
        "{doc}"
    );
    assert_eq!(d["state"], "hand_back_pending", "{doc}");
    assert!(
        d["migration"].is_string() && d["since"].is_string(),
        "{doc}"
    );
    assert_eq!(r.addresses("default"), ALL);
    // An agent may not decide that Terraform's view wins.
    let o = r.run(&["sync", "-accept-source"], &[("OXID_AGENT_ID", "bot")]);
    let t = harness::fails(o);
    assert!(t.contains("-accept-source is for a human to run"), "{t}");
    // A person, after comparing: mirrored, with the list said once more.
    let t = r.ok(&["sync", "-accept-source"]);
    assert!(t.contains("Mirroring it (-accept-source)"), "{t}");
    assert!(t.contains("terraform_data.b"), "{t}");
    assert_eq!(
        r.addresses("default"),
        ["terraform_data.a", "terraform_data.c", "terraform_data.d"]
    );
    assert_eq!(r.last_write("default"), "sync");
}

#[test]
fn hand_back_sync_refuses_other_states_and_differences() {
    for db in dbs() {
        hand_back_refusals_and_accept_source(db);
    }
}

/// After a take-over and two applies, the export pushed as it is (same serial and content) is
/// mirrored, also when the configuration changed its sensitive marks since the export; so is
/// a higher serial whose objects are oxid's (Terraform wrote on top of the push, changing
/// nothing of them).
fn hand_back_mirrors_the_push(db: bool, on_top: bool) {
    let base = tempfile::tempdir().unwrap();
    let (store, r) = taken_over(base.path(), db);
    hand_back(&r);
    // A sync before the push: the backend holds the take-over's serial, below the export's.
    let export = r.stdout(&["state", "export"]);
    let t = r.fails(&["sync"]);
    assert!(t.contains("below the export's"), "{t}");
    // The configuration marks `a`'s input sensitive after the export: a fresh export would
    // carry the mark, the pushed one does not.
    let marked = format!(
        "{}resource \"terraform_data\" \"a\" {{\n  input = sensitive(terraform.workspace)\n}}\n{}",
        store.backend(),
        config(&["b", "c", "d"])
    );
    r.write("main.tf", &marked);
    // (Not exported again here: that export would be the one a sync compares with.)
    assert!(!export.contains("sensitive_attributes\": [{"), "{export}");
    let bumped = serial(&export) + i64::from(on_top);
    store.set(&edited(&export, bumped, |_| {}));
    let o = r.run(&["sync", "-json"], &[]);
    let t = harness::ok(o.clone());
    assert!(!t.contains("warning: "), "{t}");
    assert_eq!(document(&o)["workspace"], "default", "{t}");
    assert_eq!(r.last_write("default"), "sync");
    assert_eq!(r.addresses("default"), ALL);
}

#[test]
fn hand_back_sync_mirrors_the_pushed_export() {
    for db in dbs() {
        hand_back_mirrors_the_push(db, false);
        hand_back_mirrors_the_push(db, true);
    }
}

/// `state export` holds the workspace lock from its read to its serial's bump: an apply that
/// starts meanwhile is refused `lock_held`.
fn export_holds_the_lock(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let (_store, r) = taken_over(base.path(), db);
    let mut env: Vec<(String, String)> = r.env.clone();
    env.push(("OXID_TEST_FAULT".into(), "hang-start-run:run".into()));
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(&r.dir)
        .args(["-c", ".", "-w", r.state.to_str().unwrap()])
        .args(["state", "export", "-out", "held.tfstate"])
        .env("NO_COLOR", "1")
        .env("OXID_AGENT_DETECT", "0")
        .envs(env)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    for var in common::CI_VARS {
        cmd.env_remove(var);
    }
    let mut child = cmd.spawn().unwrap();
    let held = "SELECT CAST(count(*) AS TEXT) FROM resource_locks WHERE resource_address = \
                '__workspace__'";
    let start = std::time::Instant::now();
    while r.query(held)[0] == "0" {
        assert!(
            start.elapsed() < std::time::Duration::from_secs(20),
            "no lock taken"
        );
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    // An apply with a change to make (one with none takes no lock).
    let tf = r.read("main.tf");
    r.write("main.tf", &format!("{tf}{}", config(&["e"])));
    let o = r.run(&["apply", "-auto-approve", "-json"], &[]);
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(!o.status.success());
    let t = harness::text(&o);
    assert!(t.contains("\"code\":\"lock_held\""), "{t}");
}

#[test]
fn an_apply_during_an_export_is_refused_lock_held() {
    for db in dbs() {
        export_holds_the_lock(db);
    }
}

/// The exports a sync may take as the push: only those since the handback (a backup taken
/// before it, or an export killed before it was recorded, is none), compared with oxid's state
/// now (an older export pushed after oxid changed is `source_differs`), any of them (two
/// exports, the first pushed), and, when the record names its export run, that run alone.
fn hand_back_takes_only_its_exports(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let (store, r) = taken_over(base.path(), db);
    // A backup export, then an apply, then the handback (recorded as begun before both, so the
    // backup counts as its export): the backup pushed is not oxid's state.
    let backup = r.stdout(&["state", "export"]);
    let tf = r.read("main.tf");
    r.write("main.tf", &format!("{tf}{}", config(&["e"])));
    r.ok(&["apply", "-auto-approve"]);
    hand_back_since(&r, Some("2000-01-01T00:00:00Z"));
    store.set(&backup);
    let o = r.run(&["sync", "-json"], &[]);
    assert!(!o.status.success(), "{}", harness::text(&o));
    let doc = document(&o);
    assert_eq!(
        doc["error"]["details"]["precondition"], "source_differs",
        "{doc}"
    );
    assert_eq!(
        doc["error"]["details"]["missing"],
        serde_json::json!(["terraform_data.e"])
    );
    assert_eq!(r.last_write("default"), "apply");
    // A handback now: the backup is older than it, and an export killed once it wrote its
    // file (before its run was recorded) is no export either.
    r.exec("DELETE FROM migration_records");
    hand_back(&r);
    let killed = r.run(
        // -force: the backend holds the backup pushed above, which is not oxid's state.
        &["state", "export", "-force", "-out", "killed.tfstate"],
        &[("OXID_TEST_FAULT", "kill-at:state export:begun")],
    );
    assert!(!killed.status.success());
    // Its lock, left by the killed process, released as the refusal says.
    r.ok(&["state", "unlock", "__workspace__"]);
    store.set(&r.read("killed.tfstate"));
    let t = r.fails(&["sync"]);
    assert!(
        t.contains("no export of it is recorded since it was handed back"),
        "{t}"
    );
    // Two exports, the first pushed: either is the push.
    let first = r.stdout(&["state", "export"]);
    r.stdout(&["state", "export"]);
    store.set(&first);
    // The record names another run as its export: no export counts.
    let named = |id: &str, holder: &str| {
        let v = serde_json::json!({ "handback_export": { "run_id": id, "holder": holder } });
        r.exec(&format!("UPDATE migration_records SET verify_json = '{v}'"));
    };
    named("forged", "nobody");
    let t = r.fails(&["sync"]);
    assert!(t.contains("no export of it is recorded"), "{t}");
    // Naming the first export's run: that one, pushed, ends it.
    let runs = r.query(
        "SELECT id || ' ' || holder FROM runs WHERE operation = 'state export' AND status = \
         'succeeded' ORDER BY started_at DESC LIMIT 2",
    );
    let (id, holder) = runs[1].split_once(' ').unwrap();
    named(id, holder);
    r.ok(&["sync"]);
    assert_eq!(r.last_write("default"), "sync");
}

#[test]
fn hand_back_sync_takes_only_the_handbacks_exports() {
    for db in dbs() {
        hand_back_takes_only_its_exports(db);
    }
}

/// The round trip through OpenTofu: oxid's export pushed with `tofu state push` to a local
/// backend keeps its digest, so `oxid sync` takes it as the push.
#[test]
fn tofu_pushed_export_ends_the_handback() {
    let Some(tofu) = project::tofu() else { return };
    let base = tempfile::tempdir().unwrap();
    let state = tfstate(base.path(), &["a", "b"], "default");
    let backend = "terraform {\n  backend \"local\" {\n    path = \"tf.tfstate\"\n  }\n}\n";
    let r = Root::new(
        base.path(),
        "app",
        &format!("{backend}{}", config(&["a", "b"])),
        false,
    );
    r.write("tf.tfstate", &state);
    r.ok(&["init"]);
    r.ok(&["apply", "-auto-approve", "-take-over"]);
    hand_back(&r);
    r.ok(&["state", "export", "-out", "oxid.tfstate"]);
    let o = project::run_tofu(&tofu, &r.dir, &["init", "-input=false"]);
    assert!(o.status.success(), "{}", project::text(&o));
    let o = project::run_tofu(&tofu, &r.dir, &["state", "push", "oxid.tfstate"]);
    assert!(o.status.success(), "{}", project::text(&o));
    assert_ne!(r.read("tf.tfstate"), state, "tofu wrote the push");
    let t = r.ok(&["sync"]);
    assert!(!t.contains("warning: "), "{t}");
    assert_eq!(r.last_write("default"), "sync");
}

/// A record in `state` written directly (`hand_back`'s, for another state).
fn record_in(r: &Root, state: &str) {
    let ws = r.query("SELECT id FROM workspaces WHERE name = 'default'");
    let now = match r.is_pg() {
        true => "clock_timestamp()",
        false => "strftime('%Y-%m-%dT%H:%M:%fZ', 'now')",
    };
    r.exec(&format!(
        "INSERT INTO migration_records (id, workspace_id, state, active, source_json,
            last_event_at, created_at, updated_at, state_changed_at)
         VALUES ('{}', '{}', '{state}', true, '{{}}', {now}, {now}, {now}, {now})",
        uuid::Uuid::new_v4(),
        ws[0]
    ));
}

/// `migration status -no-watch` shows the record it read (and reads no source); a cutover
/// without a reference is refused before it writes anything; a handback without -out leaves
/// standard output to the state alone.
fn migration_commands_before_writes(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let (store, r) = taken_over(base.path(), db);
    record_in(&r, "oxid_owned");
    let before = store.requests();
    let o = r.run(&["migration", "status", "-no-watch", "-json"], &[]);
    let doc = document(&o);
    assert_eq!(doc["migration"]["state"], "oxid_owned", "{doc}");
    assert_eq!(store.requests(), before, "-no-watch reads no source");
    // The state the record moves through is the server's: no reference, nothing written.
    let version = || r.query("SELECT CAST(version AS TEXT) FROM migration_records");
    let was = version();
    r.exec("UPDATE migration_records SET state = 'source_frozen'");
    let t = r.fails(&["migration", "cutover"]);
    assert!(t.contains("name the reference"), "{t}");
    assert_eq!(version(), was, "nothing written");
    r.exec("UPDATE migration_records SET state = 'oxid_owned'");
    let o = r.run(&["migration", "handback"], &[]);
    assert!(o.status.success(), "{}", harness::text(&o));
    let state: Value = serde_json::from_slice(&o.stdout)
        .unwrap_or_else(|e| panic!("{e}: stdout is not the state:\n{}", harness::text(&o)));
    assert!(state["lineage"].is_string(), "{state}");
    assert!(String::from_utf8_lossy(&o.stderr).contains("Handing back"));
}

#[test]
fn migration_commands_check_before_they_write() {
    for db in dbs() {
        migration_commands_before_writes(db);
    }
}

/// `-strict-fidelity` with a difference after the rows are written: refused `unsupported`, and
/// the run is recorded as failed (it never ends a handback).
fn strict_fidelity_fails_the_run(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let r = Root::new(
        base.path(),
        "app",
        &format!("{}{}", store.backend(), config(&["a"])),
        db,
    );
    r.ok(&["init"]);
    // Content oxid cannot represent: a `private` that is not base64.
    let mut v: Value = serde_json::from_str(&store.get()).unwrap();
    v["serial"] = (v["serial"].as_i64().unwrap() + 1).into();
    v["resources"][0]["instances"][0]["private"] = "%%not-base64%%".into();
    store.set(&v.to_string());
    let o = r.run(&["sync", "-strict-fidelity", "-json"], &[]);
    assert!(!o.status.success(), "{}", harness::text(&o));
    let doc = document(&o);
    assert_eq!(doc["error"]["code"], "unsupported", "{doc}");
    assert_eq!(doc["error"]["details"]["fidelity_differences"], 1, "{doc}");
    let runs = r.query(
        "SELECT status || ' ' || error_code FROM runs WHERE operation = 'sync' ORDER BY \
         started_at DESC LIMIT 1",
    );
    assert_eq!(runs, ["failed unsupported"]);
}

#[test]
fn strict_fidelity_records_a_failed_run() {
    for db in dbs() {
        strict_fidelity_fails_the_run(db);
    }
}

// ─── The noop_plan stop of a cutover's take-over (9.1 step 6) ───

/// A configuration with a plain data source and a check block's data source (both read at
/// every plan, neither a change).
const READS: &str = r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
  }
}
data "null_data_source" "plain" {
  inputs = { a = "b" }
}
check "reads" {
  data "null_data_source" "scoped" {
    inputs = { a = "b" }
  }
  assert {
    condition     = data.null_data_source.scoped.outputs["a"] == "b"
    error_message = "unexpected"
  }
}
"#;

/// A mirror of an http backend's state with `READS` and `terraform_data.a`, and the cutover
/// run (JSON) whose take-over reads that state.
fn mirror_with_reads(base: &std::path::Path, db: bool) -> (Store, Root, String, String) {
    let store = Store::new(Some(tfstate(base, &["a"], "default")));
    let tf = format!("{}{READS}{}", store.backend(), config(&["a"]));
    let r = Root::new(base, "app", &tf, db);
    r.ok(&["init"]);
    let run_id = uuid::Uuid::new_v4().to_string();
    let version = oxid::state::source::SourceVersion::of_body(&store.get());
    let run = serde_json::json!({
        "run_id": run_id, "migration_id": "m-1", "source_version": version,
    });
    (store, r, run.to_string(), run_id)
}

/// The cutover's take-over: anything but a whole, refreshed plan is refused before planning;
/// a plan that changes, moves or forgets anything stops before it is applied (`noop_plan`,
/// `details.changes` in the UI stream too); reads (a data source, a check block) pass, and the
/// take-over records the cutover's run id even on the apply path the check reads take.
fn cutover_take_over_must_be_a_no_op(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let (store, r, run, run_id) = mirror_with_reads(base.path(), db);
    let tf = |rest: &str| format!("{}{READS}{rest}", store.backend());
    let cutover = [
        ("OXID_TEST_FAULT", "cutover:apply"),
        ("OXID_TEST_CUTOVER_RUN", &run),
    ];
    // The flag without the run it hands over is never a take-over.
    let t = harness::fails(r.run(&["apply", "-auto-approve"], &cutover[..1]));
    assert!(t.contains("needs its run"), "{t}");
    r.ok(&["plan", "-out", "tfplan"]);
    for args in [
        &["apply", "-auto-approve", "tfplan"][..],
        &["apply", "-auto-approve", "-refresh=false"],
        &["apply", "-auto-approve", "-refresh-only"],
        &["apply", "-auto-approve", "-target", "terraform_data.a"],
        &["apply", "-auto-approve", "-exclude", "terraform_data.a"],
        &["apply", "-auto-approve", "-replace", "terraform_data.a"],
    ] {
        let t = harness::fails(r.run(args, &cutover));
        // A refresh-only apply of a mirror is refused as a mirror's write first.
        let refused = t.contains("must plan the whole configuration with refresh")
            || (args.contains(&"-refresh-only") && t.contains("mirrors"));
        assert!(refused, "{args:?}:\n{t}");
        let code = refused_code(&r);
        assert!(
            code == "migration_precondition"
                || (args.contains(&"-refresh-only") && code == "mirror_workspace"),
            "{args:?}: {code}"
        );
    }
    let moved = "moved {\n  from = terraform_data.a\n  to   = terraform_data.z\n}\n";
    let removed =
        "removed {\n  from = terraform_data.a\n  lifecycle {\n    destroy = false\n  }\n}\n";
    for (rest, changed, listed) in [
        (config(&["a", "b"]), "terraform_data.b", true),
        (
            format!("{}output \"o\" {{\n  value = 1\n}}\n", config(&["a"])),
            "output.o",
            true,
        ),
        (
            format!("{moved}{}", config(&["z"])),
            "the addresses of objects",
            false,
        ),
        (removed.to_string(), "it changes terraform_data.a", false),
    ] {
        r.write("main.tf", &tf(&rest));
        let t = harness::fails(r.run(&["apply", "-auto-approve"], &cutover));
        assert!(t.contains("is not a no-op"), "{t}");
        assert!(t.contains(changed), "{changed}:\n{t}");
        assert!(t.contains("Nothing was applied"), "{t}");
        assert_eq!(refused_code(&r).as_str(), "migration_precondition");
        assert_eq!(r.addresses("default"), ["terraform_data.a"]);
        assert_eq!(r.last_write("default"), "sync");
        if listed {
            // The UI stream's diagnostic carries the details.
            let o = r.run(&["apply", "-auto-approve", "-json"], &cutover);
            let out = String::from_utf8_lossy(&o.stdout).into_owned();
            let diag = out
                .lines()
                .filter_map(|l| serde_json::from_str::<Value>(l).ok())
                .find(|v| v["diagnostic"]["code"] == "migration_precondition")
                .unwrap_or_else(|| panic!("no diagnostic in:\n{out}"));
            let d = &diag["diagnostic"]["details"];
            assert_eq!(d["precondition"], "noop_plan", "{diag}");
            assert_eq!(d["changes"], serde_json::json!([changed]), "{diag}");
        }
    }
    // Reads only: the take-over, with the cutover's run id and migration.
    r.write("main.tf", &tf(&config(&["a"])));
    harness::ok(r.run(&["apply", "-auto-approve"], &cutover));
    let last = r.query(&format!(
        "SELECT CAST(provenance_json AS TEXT) FROM runs WHERE id = '{run_id}' AND status = \
         'succeeded'"
    ));
    let p0: Value = serde_json::from_str(&last[0]).unwrap();
    assert_eq!(
        (&p0["take_over"], &p0["migration"]),
        (&true.into(), &"m-1".into()),
        "{p0}"
    );
    assert_eq!(r.last_write("default"), "apply");
    // Nothing of the cutover reaches a later run.
    r.write("main.tf", &tf(&config(&["a", "b"])));
    r.ok(&["apply", "-auto-approve"]);
    let last = r.query(
        "SELECT CAST(provenance_json AS TEXT) FROM runs WHERE operation = 'apply' AND status = \
         'succeeded' ORDER BY started_at DESC LIMIT 1",
    );
    let p1: Value = serde_json::from_str(&last[0]).unwrap();
    assert!(
        p1["take_over"].is_null() && p1["migration"].is_null(),
        "{p1}"
    );
}

#[test]
fn cutover_take_over_stops_on_any_change() {
    for db in dbs() {
        cutover_take_over_must_be_a_no_op(db);
    }
}

/// The newest refused run's error code.
fn refused_code(r: &Root) -> String {
    let rows = r.query(
        "SELECT error_code FROM runs WHERE status = 'refused' ORDER BY started_at DESC LIMIT 1",
    );
    rows.into_iter().next().unwrap_or_default()
}

/// A cutover's take-over of a mirror: refused unless it reads the object the final sync read;
/// then recorded with the run id the cutover chose and the migration's id.
fn cutover_take_over_reads_the_final_sync(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let store = Store::new(Some(tfstate(base.path(), &["a"], "default")));
    let r = Root::new(
        base.path(),
        "app",
        &format!("{}{}", store.backend(), config(&["a"])),
        db,
    );
    r.ok(&["init"]);
    let run_id = uuid::Uuid::new_v4().to_string();
    let run = |version: &oxid::state::source::SourceVersion| {
        serde_json::json!({
            "run_id": run_id, "migration_id": "m-1", "source_version": version,
        })
        .to_string()
    };
    let read = oxid::state::source::SourceVersion::of_body(&store.get());
    let other = oxid::state::source::SourceVersion::of_body("{}");
    for (version, ok) in [(None, false), (Some(&other), false), (Some(&read), true)] {
        let given = match version {
            Some(v) => run(v),
            None => serde_json::json!({ "run_id": run_id, "migration_id": "m-1" }).to_string(),
        };
        let env = [
            ("OXID_TEST_FAULT", "cutover:apply"),
            ("OXID_TEST_CUTOVER_RUN", given.as_str()),
        ];
        let o = r.run(&["apply", "-auto-approve"], &env);
        let t = harness::text(&o);
        assert_eq!(o.status.success(), ok, "{t}");
        if !ok {
            assert!(t.contains("is not the one the final sync read"), "{t}");
            assert_eq!(r.last_write("default"), "sync");
        }
    }
    let last = r.query(&format!(
        "SELECT CAST(provenance_json AS TEXT) FROM runs WHERE id = '{run_id}' AND operation = \
         'apply' AND status = 'succeeded'"
    ));
    let p0: Value = serde_json::from_str(&last[0]).unwrap();
    assert_eq!(
        (&p0["take_over"], &p0["migration"]),
        (&true.into(), &"m-1".into()),
        "{p0}"
    );
    assert_eq!(r.last_write("default"), "apply");
}

#[test]
fn cutover_take_over_reads_the_final_syncs_object_with_its_run_id() {
    for db in dbs() {
        cutover_take_over_reads_the_final_sync(db);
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

/// A rotate-key that fails (no old key given) is recorded too, as a failed event.
fn failed_encryption_event(db: &Db) {
    let mut p = Project::new(db, &config(&["a"]));
    p.set_env("OXID_STATE_PASSPHRASE", "first-passphrase-long-enough");
    p.set_env("OXID_TEST_PBKDF2_ROUNDS", "1000");
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.fails(&["state", "encryption", "rotate-key"]);
    let rows = p.query(
        "SELECT CAST(provenance_json AS TEXT) FROM runs WHERE operation = 'plan' AND status \
         = 'failed'",
    );
    let event = serde_json::from_str::<Value>(rows[0].as_deref().unwrap()).unwrap()
        ["encryption_event"]
        .clone();
    assert_eq!(event["kind"], "rotate-key", "{event}");
    assert_eq!(event["status"], "failed", "{event}");
}

#[test]
fn a_failed_rotate_key_records_a_failed_event() {
    for db in dbs_projects() {
        failed_encryption_event(&db);
    }
}

/// Every state-writing run of an encrypted workspace names its key (`details.kid`, design
/// 0010, 16.2), so key rows removed by hand are refused at the next write
/// (`encryption_downgrade`) without any encryption event.
fn writes_name_their_kid(db: &Db) {
    let mut p = Project::new(db, &config(&["a"]));
    p.set_env("OXID_STATE_PASSPHRASE", "first-passphrase-long-enough");
    p.set_env("OXID_TEST_PBKDF2_ROUNDS", "1000");
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let kid = p.query("SELECT kid FROM encryption_keys")[0]
        .clone()
        .unwrap();
    let last = p.query(
        "SELECT CAST(provenance_json AS TEXT) FROM runs WHERE operation = 'apply' AND status = \
         'succeeded' ORDER BY started_at DESC LIMIT 1",
    );
    let details: Value = serde_json::from_str(last[0].as_deref().unwrap()).unwrap();
    assert_eq!(details["kid"], kid.as_str(), "{details}");
    let events = p.query("SELECT count(*) FROM runs WHERE operation = 'plan'");
    assert_eq!(events, [Some("0".to_string())], "no encryption event here");
    p.exec("DELETE FROM encryption_keys");
    p.write("main.tf", &config(&["a", "b"]));
    let o = p.run(&["apply", "-auto-approve", "-json"], &[]);
    let t = project::text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(t.contains("\"code\":\"encryption_downgrade\""), "{t}");
    assert!(t.contains(&kid), "{t}");
    // And an `encryption disable` run names the key it removes.
    p.ok(&["state", "encryption", "enable", "-auto-approve"]);
    p.ok(&["state", "encryption", "disable", "-auto-approve"]);
    let rows = p.query(
        "SELECT CAST(provenance_json AS TEXT) FROM runs WHERE operation = 'encryption disable'",
    );
    let details: Value = serde_json::from_str(rows[0].as_deref().unwrap()).unwrap();
    assert!(details["kid"].is_string(), "{details}");
}

/// A disable that failed removed no key: it does not end the evidence, so key rows deleted
/// afterwards are still refused at the next write.
fn failed_disable_keeps_the_evidence(db: &Db) {
    let mut p = Project::new(db, &config(&["a"]));
    p.set_env("OXID_STATE_PASSPHRASE", "first-passphrase-long-enough");
    p.set_env("OXID_TEST_PBKDF2_ROUNDS", "1000");
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.set_env("OXID_STATE_PASSPHRASE", "a-wrong-passphrase-entirely");
    p.fails(&["state", "encryption", "disable", "-auto-approve"]);
    let failed = p.query(
        "SELECT status FROM runs WHERE operation = 'encryption disable' ORDER BY started_at DESC",
    );
    assert_eq!(failed, [Some("failed".to_string())]);
    p.set_env("OXID_STATE_PASSPHRASE", "first-passphrase-long-enough");
    p.exec("DELETE FROM encryption_keys");
    p.write("main.tf", &config(&["a", "b"]));
    let o = p.run(&["apply", "-auto-approve", "-json"], &[]);
    let t = project::text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(t.contains("\"code\":\"encryption_downgrade\""), "{t}");
}

#[test]
fn a_failed_disable_does_not_end_the_downgrade_evidence() {
    for db in dbs_projects() {
        failed_disable_keeps_the_evidence(&db);
    }
}

#[test]
fn state_writing_runs_name_the_kid() {
    for db in dbs_projects() {
        writes_name_their_kid(&db);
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

/// A provider call of a resource that fails (an import's read past its deadline): the error
/// document of `import -json` carries `details.provider_failure`, retryable.
#[test]
fn import_failure_carries_the_provider_failure() {
    let p = Project::new(
        &Db::Sqlite,
        "terraform {\n  required_providers {\n    null = { source = \"hashicorp/null\", version = \"3.2.4\" }\n  }\n}\nresource \"null_resource\" \"a\" {}\n",
    );
    p.ok(&["init"]);
    let o = p.run(
        &["import", "-json", "null_resource.a", "x"],
        &[
            ("OXID_TEST_FAULT", "hang-rpc:ImportResourceState"),
            ("OXID_PROVIDER_RPC_TIMEOUT", "1s"),
        ],
    );
    assert!(!o.status.success(), "{}", project::text(&o));
    let doc = document(&o);
    let f = &doc["error"]["details"]["provider_failure"];
    assert_eq!(f["stage"], "import", "{doc}");
    assert_eq!(f["retryable"], true, "{doc}");
    assert_eq!(
        f["provider"], "registry.terraform.io/hashicorp/null",
        "{doc}"
    );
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
