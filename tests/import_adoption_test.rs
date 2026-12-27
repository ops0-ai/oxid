//! Adopting an existing Terraform/OpenTofu state with `oxid import tfstate`, through the real
//! binary, on SQLite and on PostgreSQL (`OXID_TEST_PG_URL`, own schema): the first apply after
//! the import works (dynamically typed attributes).

mod common;
#[path = "common/project.rs"]
mod project;

use project::{Db, Project};

/// A `terraform_data` whose dynamically typed `input`/`output` are in Terraform state's
/// `{"value", "type"}` form, and an output that reads into it.
const CONFIG: &str = r#"
resource "terraform_data" "cfg" {
  input = { rev = "v1" }
}
output "rev" { value = terraform_data.cfg.output.rev }
"#;

fn tfstate(lineage: &str, serial: u64) -> String {
    tfstate_with_id(lineage, serial, "5d1c0d6a-1b7e-2f3b-9a40-6b2f8c1d0e11")
}

/// [`tfstate`] whose object has id `id` (another Terraform workspace's objects are others).
fn tfstate_with_id(lineage: &str, serial: u64, id: &str) -> String {
    serde_json::json!({
        "version": 4,
        "terraform_version": "1.11.5",
        "serial": serial,
        "lineage": lineage,
        "outputs": { "rev": { "value": "v1", "type": "string" } },
        "resources": [{
            "mode": "managed",
            "type": "terraform_data",
            "name": "cfg",
            "provider": "provider[\"terraform.io/builtin/terraform\"]",
            "instances": [{
                "schema_version": 0,
                "attributes": {
                    "id": id,
                    "input": { "value": { "rev": "v1" }, "type": ["object", { "rev": "string" }] },
                    "output": { "value": { "rev": "v1" }, "type": ["object", { "rev": "string" }] },
                    "triggers_replace": null
                },
                "sensitive_attributes": []
            }]
        }]
    })
    .to_string()
}

fn imported_then_noop_apply(db: &Db) {
    let p = Project::new(db, CONFIG);
    p.write(
        "adopt.tfstate",
        &tfstate("0b6e5c9e-4a39-4f7d-8b1e-3c2a1d0f9e8a", 3),
    );
    p.ok(&["init"]);
    p.ok(&["import", "tfstate", "adopt.tfstate"]);
    let plan = project::text(&p.run(&["plan", "-detailed-exitcode"], &[]));
    assert!(plan.contains("No changes"), "{plan}");
    // The first apply after an import reads `output.rev` from the imported row.
    let apply = p.ok(&["apply", "-auto-approve"]);
    assert!(!apply.contains("unsupported attribute"), "{apply}");
    assert_eq!(p.stdout(&["output", "-raw", "rev"]), "v1");
}

#[test]
fn test_import_then_noop_apply_reads_dynamic_attributes_sqlite() {
    imported_then_noop_apply(&Db::Sqlite);
}

#[test]
fn test_import_then_noop_apply_reads_dynamic_attributes_postgres() {
    if let Some(db) = Db::pg() {
        imported_then_noop_apply(&db);
    }
}

/// A 0.10 row stored in Terraform state's form (as 0.10's import wrote it) reads as its value.
fn stored_wire_form_row_reads(db: &Db) {
    let p = Project::new(db, CONFIG);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    // Rewrite the row as 0.10's import left it.
    let wire = r#"{"id":"x-1","input":{"value":{"rev":"v1"},"type":["object",{"rev":"string"}]},"output":{"value":{"rev":"v1"},"type":["object",{"rev":"string"}]},"triggers_replace":null}"#;
    p.exec(&format!(
        "UPDATE resources SET attributes_json = '{wire}' WHERE address = 'terraform_data.cfg'"
    ));
    let plan = project::text(&p.run(&["plan", "-detailed-exitcode"], &[]));
    assert!(plan.contains("No changes"), "{plan}");
    p.ok(&["apply", "-auto-approve"]);
}

#[test]
fn test_stored_wire_form_row_reads_sqlite() {
    stored_wire_form_row_reads(&Db::Sqlite);
}

#[test]
fn test_stored_wire_form_row_reads_postgres() {
    if let Some(db) = Db::pg() {
        stored_wire_form_row_reads(&db);
    }
}

// ─── Lineage and serial ───

fn json_file(p: &Project, name: &str) -> serde_json::Value {
    serde_json::from_str(&std::fs::read_to_string(p.join(name)).unwrap()).unwrap()
}

/// Import keeps the state's lineage and serial; export writes that lineage and a serial above.
fn keeps_lineage_and_serial(db: &Db) {
    let lineage = "0b6e5c9e-4a39-4f7d-8b1e-3c2a1d0f9e8a";
    let p = Project::new(db, CONFIG);
    p.write("adopt.tfstate", &tfstate(lineage, 7));
    p.ok(&["init"]);
    p.ok(&["import", "tfstate", "adopt.tfstate"]);
    let row = p.query("SELECT lineage || ' ' || serial FROM workspaces WHERE name = 'default'");
    assert_eq!(row, [Some(format!("{lineage} 7"))]);
    // Imported from a file this configuration does not name: oxid cannot check the live
    // state, so the export needs -force.
    p.ok(&["state", "export", "-force", "-out", "back.tfstate"]);
    let back = json_file(&p, "back.tfstate");
    assert_eq!(back["lineage"], lineage);
    assert_eq!(back["serial"], 8);
    // Another state into the workspace, now not empty, is refused; its lineage stays.
    p.write(
        "other.tfstate",
        &tfstate("11111111-2222-4333-8444-555555555555", 2),
    );
    let out = p.fails(&["import", "tfstate", "other.tfstate"]);
    assert!(out.contains("has lineage"), "{out}");
    let row = p.query("SELECT lineage FROM workspaces WHERE name = 'default'");
    assert_eq!(row, [Some(lineage.to_string())]);
}

#[test]
fn test_import_keeps_lineage_and_serial_sqlite() {
    keeps_lineage_and_serial(&Db::Sqlite);
}

#[test]
fn test_import_keeps_lineage_and_serial_postgres() {
    if let Some(db) = Db::pg() {
        keeps_lineage_and_serial(&db);
    }
}

/// An empty workspace that was never imported or applied is not exported (backends F7).
fn empty_export_refused(db: &Db) {
    let p = Project::new(db, CONFIG);
    p.ok(&["init"]);
    let out = p.fails(&["state", "export", "-out", "empty.tfstate"]);
    assert!(out.contains("--allow-empty-state"), "{out}");
    assert!(!p.join("empty.tfstate").exists());
    p.ok(&[
        "--allow-empty-state",
        "state",
        "export",
        "-out",
        "empty.tfstate",
    ]);
}

#[test]
fn test_export_of_never_imported_workspace_refused_sqlite() {
    empty_export_refused(&Db::Sqlite);
}

#[test]
fn test_export_of_never_imported_workspace_refused_postgres() {
    if let Some(db) = Db::pg() {
        empty_export_refused(&db);
    }
}

/// The round trip with the real `tofu`: its state imported, exported back and pushed without
/// `-force`, right after the import and after an oxid apply; tofu then plans no changes.
fn tofu_round_trip(db: &Db) {
    let Some(tofu) = project::tofu() else {
        return;
    };
    let t = tempfile::tempdir().unwrap();
    std::fs::write(t.path().join("main.tf"), CONFIG).unwrap();
    let tf = |args: &[&str]| project::ok(project::run_tofu(&tofu, t.path(), args));
    tf(&["init", "-input=false"]);
    tf(&["apply", "-auto-approve", "-input=false"]);
    let p = Project::new(db, CONFIG);
    std::fs::copy(t.path().join("terraform.tfstate"), p.join("adopt.tfstate")).unwrap();
    p.ok(&["init"]);
    p.ok(&["import", "tfstate", "adopt.tfstate"]);
    // tofu's state is in another directory, which this configuration does not name: oxid
    // cannot check it, so each export needs -force (tofu's own serial check still runs).
    p.ok(&["state", "export", "-force", "-out", "back1.tfstate"]);
    let back1 = p.join("back1.tfstate");
    tf(&["state", "push", back1.to_str().unwrap()]);
    let changed = CONFIG.replace("\"v1\"", "\"v2\"");
    p.write("main.tf", &changed);
    p.ok(&["apply", "-auto-approve"]);
    p.ok(&["state", "export", "-force", "-out", "back2.tfstate"]);
    let back2 = p.join("back2.tfstate");
    tf(&["state", "push", back2.to_str().unwrap()]);
    std::fs::write(t.path().join("main.tf"), changed).unwrap();
    tf(&["plan", "-input=false", "-detailed-exitcode"]);
}

#[test]
fn test_export_pushes_back_to_tofu_without_force_sqlite() {
    tofu_round_trip(&Db::Sqlite);
}

#[test]
fn test_export_pushes_back_to_tofu_without_force_postgres() {
    if let Some(db) = Db::pg() {
        tofu_round_trip(&db);
    }
}

// ─── OpenTofu-encrypted state round trip ───

const ENCRYPTED: &str = r#"
variable "pass" {
  type      = string
  sensitive = true
}
terraform {
  encryption {
    key_provider "pbkdf2" "main" {
      passphrase = var.pass
    }
    method "aes_gcm" "main" {
      keys = key_provider.pbkdf2.main
    }
    state {
      method = method.aes_gcm.main
    }
  }
}
resource "terraform_data" "cfg" {
  input = { rev = "v1" }
}
output "rev" { value = terraform_data.cfg.output.rev }
"#;

/// tofu's encrypted state imported by `init`, exported encrypted as the configuration says,
/// and read back by tofu with no changes.
fn encrypted_round_trip(db: &Db) {
    let Some(tofu) = project::tofu() else {
        return;
    };
    let mut p = Project::new(db, ENCRYPTED);
    let pass = "correct horse battery staple";
    p.set_env("TF_VAR_pass", pass);
    let tf = |args: &[&str]| {
        let mut cmd = std::process::Command::new(&tofu);
        cmd.current_dir(p.path())
            .args(args)
            .env("TF_VAR_pass", pass)
            .env("TF_IN_AUTOMATION", "1")
            .env("NO_COLOR", "1")
            .env_remove("TF_ENCRYPTION")
            .stdin(std::process::Stdio::null());
        project::ok(cmd.output().unwrap())
    };
    tf(&["init", "-input=false"]);
    tf(&["apply", "-auto-approve", "-input=false"]);
    let original = json_file(&p, "terraform.tfstate");
    assert!(original.get("encrypted_data").is_some(), "{original}");
    p.ok(&["init"]);
    let plan = project::text(&p.run(&["plan", "-detailed-exitcode"], &[]));
    assert!(plan.contains("No changes"), "{plan}");
    std::fs::rename(p.join("terraform.tfstate"), p.join("tofu.tfstate.orig")).unwrap();
    // tofu's state was moved aside, so nothing is there to check: -force.
    p.ok(&["state", "export", "-force", "-out", "terraform.tfstate"]);
    let back = json_file(&p, "terraform.tfstate");
    let mut keys: Vec<&String> = back.as_object().unwrap().keys().collect();
    keys.sort();
    assert_eq!(
        keys,
        [
            "encrypted_data",
            "encryption_version",
            "lineage",
            "meta",
            "serial"
        ]
    );
    assert_eq!(back["lineage"], original["lineage"]);
    tf(&["plan", "-input=false", "-detailed-exitcode"]);
    // -unencrypted writes plain text.
    p.ok(&["state", "export", "-unencrypted", "-out", "plain.tfstate"]);
    assert!(json_file(&p, "plain.tfstate").get("resources").is_some());
}

#[test]
fn test_encrypted_state_round_trip_sqlite() {
    encrypted_round_trip(&Db::Sqlite);
}

#[test]
fn test_encrypted_state_round_trip_postgres() {
    if let Some(db) = Db::pg() {
        encrypted_round_trip(&db);
    }
}

// ─── Legacy state ───

/// `tfstate` with its provider address replaced by `provider` and an output of `type`.
fn legacy_state(provider: &str, output: serde_json::Value) -> String {
    let mut state: serde_json::Value =
        serde_json::from_str(&tfstate("0b6e5c9e-1111-4f7d-8b1e-3c2a1d0f9e8a", 1)).unwrap();
    state["resources"][0]["provider"] = provider.into();
    state["outputs"]["list"] = output;
    state.to_string()
}

fn legacy_imports(db: &Db) {
    let p = Project::new(db, CONFIG);
    p.ok(&["init"]);
    // Terraform 0.12's form, and 0.13's legacy namespace, as today's hashicorp address.
    let list = serde_json::json!({"value": ["a", "b"], "type": ["list", "string"]});
    p.write("legacy.tfstate", &legacy_state("provider.terraform", list));
    p.ok(&["import", "tfstate", "legacy.tfstate"]);
    let provider = p.query("SELECT provider_source FROM resources");
    // 0.12's `terraform` provider is the built-in one.
    assert_eq!(
        provider,
        [Some(
            "provider[\"terraform.io/builtin/terraform\"]".to_string()
        )]
    );
    // Dynamic values stored in oxid's form: `show -json` and `oxid query` show the value.
    let attrs = p.query("SELECT attributes_json FROM resources");
    let attrs = attrs[0].as_deref().unwrap();
    assert!(attrs.contains("oxid:typed"), "{attrs}");
    let show: serde_json::Value = serde_json::from_str(&p.stdout(&["show", "-json"])).unwrap();
    let values = &show["values"]["root_module"]["resources"][0]["values"];
    assert_eq!(values["output"], serde_json::json!({"rev": "v1"}), "{show}");
    // The output's type is kept: a list exports as a list (imported from a file this
    // configuration does not name, so -force).
    p.ok(&["state", "export", "-force", "-out", "back.tfstate"]);
    let back = json_file(&p, "back.tfstate");
    assert_eq!(
        back["outputs"]["list"]["type"],
        serde_json::json!(["list", "string"])
    );
}

#[test]
fn test_legacy_providers_dynamic_values_and_output_types_sqlite() {
    legacy_imports(&Db::Sqlite);
}

#[test]
fn test_legacy_providers_dynamic_values_and_output_types_postgres() {
    if let Some(db) = Db::pg() {
        legacy_imports(&db);
    }
}

/// Terraform 0.11's `attributes_flat` is refused, never imported as an empty object.
#[test]
fn test_attributes_flat_refused() {
    let p = Project::new(&Db::Sqlite, CONFIG);
    p.ok(&["init"]);
    let mut state: serde_json::Value =
        serde_json::from_str(&tfstate("0b6e5c9e-2222-4f7d-8b1e-3c2a1d0f9e8a", 1)).unwrap();
    let instance = &mut state["resources"][0]["instances"][0];
    instance.as_object_mut().unwrap().remove("attributes");
    instance["attributes_flat"] = serde_json::json!({"id": "x", "input.%": "1"});
    p.write("flat.tfstate", &state.to_string());
    let out = p.fails(&["import", "tfstate", "flat.tfstate"]);
    assert!(out.contains("attributes_flat"), "{out}");
    assert_eq!(
        p.query("SELECT COUNT(*) FROM resources"),
        [Some("0".to_string())]
    );
}

/// `state replace-provider` takes a 0.10 row's legacy address (`-/terraform` stored as is).
#[test]
fn test_replace_provider_accepts_legacy_rows() {
    let p = Project::new(&Db::Sqlite, CONFIG);
    p.ok(&["init"]);
    p.write(
        "adopt.tfstate",
        &tfstate("0b6e5c9e-3333-4f7d-8b1e-3c2a1d0f9e8a", 1),
    );
    p.ok(&["import", "tfstate", "adopt.tfstate"]);
    p.exec(
        "UPDATE resources SET provider_source = 'provider[\"registry.terraform.io/-/terraform\"]'",
    );
    p.ok(&[
        "state",
        "replace-provider",
        "-auto-approve",
        "registry.terraform.io/-/terraform",
        "registry.terraform.io/hashicorp/terraform",
    ]);
    assert_eq!(
        p.query("SELECT provider_source FROM resources"),
        [Some(
            "provider[\"registry.terraform.io/hashicorp/terraform\"]".to_string()
        )]
    );
}

/// The rewrite of Terraform state's dynamic values (import, migration 12) leaves values oxid
/// wrote with their type whole, also one whose type is an object of `type` and `value`.
#[test]
fn test_dynamic_rewrite_leaves_oxids_own_typed_values() {
    use oxid::cty::json::cty_wrappers_as_oxid;
    let typed = serde_json::json!({"input": {"\u{0}oxid:typed": [
        ["object", {"type": "string", "value": "string"}],
        {"type": "a", "value": "b"}
    ]}});
    let mut v = typed.clone();
    cty_wrappers_as_oxid(&mut v);
    assert_eq!(v, typed);
    let mut w = serde_json::json!({"input": {"type": ["object", {"rev": "string"}], "value": {"rev": "v1"}}});
    cty_wrappers_as_oxid(&mut w);
    assert_eq!(
        w["input"]["\u{0}oxid:typed"],
        serde_json::json!([["object", {"rev": "string"}], {"rev": "v1"}])
    );
}

// ─── Upgrade from 0.10 ───

/// The first 0.11 command on a 0.10 file says so once, keeps a copy of the old file, and
/// rewrites rows 0.10 imported in Terraform state's form.
#[test]
fn test_upgrade_from_010_announced_and_backed_up() {
    let p = Project::new(&Db::Sqlite, "");
    std::fs::create_dir_all(p.join(".oxid")).unwrap();
    let db = p.join(".oxid/oxid.db");
    std::fs::copy("tests/fixtures/upgrade/oxid-0.10.0.db", &db).unwrap();
    // A row as 0.10's import stored it.
    let wire = r#"{"id":"x","input":{"value":"a","type":"string"},"output":{"value":"a","type":"string"},"triggers_replace":null}"#;
    p.exec(&format!(
        "UPDATE resources SET attributes_json = '{wire}' WHERE address = 'terraform_data.kept'"
    ));
    let out = p.ok(&["state", "list"]);
    assert!(
        out.contains("upgraded the state database from schema version 10"),
        "{out}"
    );
    assert!(
        out.contains("oxid 0.10 and older can no longer open it"),
        "{out}"
    );
    let copy = p.join(".oxid/oxid.db.pre-0.11");
    let old = rusqlite::Connection::open(&copy).unwrap();
    let v: i64 = old
        .query_row("SELECT MAX(version) FROM schema_migrations", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(v, 10);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&copy).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }
    let attrs =
        p.query("SELECT attributes_json FROM resources WHERE address = 'terraform_data.kept'");
    assert!(
        attrs[0].as_deref().unwrap().contains("oxid:typed"),
        "{attrs:?}"
    );
    // Said once.
    let again = p.ok(&["state", "list"]);
    assert!(!again.contains("upgraded the state database"), "{again}");
}

/// Two processes upgrading one 0.10 file at once leave one complete copy of it as it was (one
/// could find the other's copy half made, fail to write its own, and delete the other's).
#[test]
fn concurrent_upgrades_keep_one_backup() {
    for _ in 0..10 {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("oxid.db");
        std::fs::copy("tests/fixtures/upgrade/oxid-0.10.0.db", &db).unwrap();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let upgrades: Vec<_> = (0..2)
            .map(|_| {
                let (db, barrier) = (db.clone(), barrier.clone());
                std::thread::spawn(move || {
                    let mut conn = rusqlite::Connection::open(&db).unwrap();
                    conn.busy_timeout(std::time::Duration::from_secs(30))
                        .unwrap();
                    barrier.wait();
                    oxid::state::migration::migrate_sqlite(&mut conn, false).map(drop)
                })
            })
            .collect();
        for u in upgrades {
            u.join().unwrap().unwrap();
        }
        let copy = rusqlite::Connection::open(dir.path().join("oxid.db.pre-0.11")).unwrap();
        let v: i64 = copy
            .query_row("SELECT MAX(version) FROM schema_migrations", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(v, 10);
        let left: Vec<_> = (std::fs::read_dir(dir.path()).unwrap().flatten())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .filter(|n| n.ends_with(".tmp"))
            .collect();
        assert!(left.is_empty(), "{left:?}");
    }
}

/// A temporary copy an upgrade killed mid-copy left is removed by the next upgrade once it is
/// an hour old; a younger one (another upgrade's, in progress) stays.
#[test]
fn stale_backup_temporaries_are_removed() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("oxid.db");
    std::fs::copy("tests/fixtures/upgrade/oxid-0.10.0.db", &db).unwrap();
    let stale = dir.path().join("oxid.db.pre-0.11.0123abcd.tmp");
    let fresh = dir.path().join("oxid.db.pre-0.11.4567cdef.tmp");
    for f in [&stale, &fresh] {
        std::fs::write(f, b"partial").unwrap();
    }
    let two_hours = std::time::Duration::from_secs(7200);
    let f = std::fs::File::options().write(true).open(&stale).unwrap();
    f.set_modified(std::time::SystemTime::now() - two_hours)
        .unwrap();
    let mut conn = rusqlite::Connection::open(&db).unwrap();
    oxid::state::migration::migrate_sqlite(&mut conn, false).unwrap();
    assert!(!stale.exists());
    assert!(fresh.exists());
    assert!(dir.path().join("oxid.db.pre-0.11").exists());
}

// ─── Named workspaces, shared objects, serials, -adopt-lineage ───

const LINEAGE_A: &str = "0b6e5c9e-4a39-4f7d-8b1e-3c2a1d0f9e8a";
const LINEAGE_B: &str = "7c1f2a3b-4d5e-4f60-8a71-92b3c4d5e6f7";
const OTHER_ID: &str = "9e8d7c6b-5a49-4382-a716-05f4e3d2c1b0";

/// A Terraform workspace `stage` with state of its own: a new oxid workspace `stage` is not
/// planned as empty (every resource a duplicate), but refused with the init that imports it;
/// that init imports it and the plan has no changes.
fn named_workspace_with_terraform_state(db: &Db) {
    let p = Project::new(db, CONFIG);
    p.write("terraform.tfstate", &tfstate(LINEAGE_A, 3));
    std::fs::create_dir_all(p.join("terraform.tfstate.d/stage")).unwrap();
    p.write(
        "terraform.tfstate.d/stage/terraform.tfstate",
        &tfstate_with_id(LINEAGE_B, 2, OTHER_ID),
    );
    p.ok(&["init"]);
    let new = p.ok(&["workspace", "new", "stage"]);
    assert!(new.contains("OXID_WORKSPACE=stage oxid init"), "{new}");
    for cmd in [&["plan"][..], &["apply", "-auto-approve"]] {
        let out = p.fails(cmd);
        assert!(
            out.contains("Terraform workspace \"stage\" has state")
                && out.contains("OXID_WORKSPACE=stage oxid init"),
            "{out}"
        );
    }
    let stage = [("OXID_WORKSPACE", "stage")];
    let init = project::ok(p.run(&["init"], &stage));
    assert!(init.contains("Imported 1"), "{init}");
    let plan = project::ok(p.run(&["plan", "-detailed-exitcode"], &stage));
    assert!(plan.contains("No changes"), "{plan}");
}

#[test]
fn test_named_workspace_with_terraform_state_sqlite() {
    named_workspace_with_terraform_state(&Db::Sqlite);
}

#[test]
fn test_named_workspace_with_terraform_state_postgres() {
    if let Some(db) = Db::pg() {
        named_workspace_with_terraform_state(&db);
    }
}

/// `OXID_WORKSPACE=b oxid init` where Terraform workspace `b` has no state but `default` does:
/// which is meant is not guessed; the refusal names both commands and creates nothing.
#[test]
fn test_init_of_named_workspace_without_its_own_state_says_how() {
    let p = Project::new(&Db::Sqlite, CONFIG);
    p.write("terraform.tfstate", &tfstate(LINEAGE_A, 3));
    let out = project::fails(p.run(&["init"], &[("OXID_WORKSPACE", "b")]));
    assert!(
        out.contains("TF_WORKSPACE=default OXID_WORKSPACE=b oxid init")
            && out.contains("TF_WORKSPACE=b OXID_WORKSPACE=b oxid init"),
        "{out}"
    );
    assert!(!p.join(".oxid/oxid.db").exists(), "nothing created");
    let both = [("OXID_WORKSPACE", "b"), ("TF_WORKSPACE", "default")];
    let init = project::ok(p.run(&["init"], &both));
    assert!(init.contains("Imported 1"), "{init}");
}

/// The same objects under a new lineage, into a second workspace: refused (two workspaces
/// would manage them) unless -allow-shared-objects.
fn shared_objects_refused(db: &Db) {
    let p = Project::new(db, CONFIG);
    p.write("terraform.tfstate", &tfstate(LINEAGE_A, 3));
    p.ok(&["init"]);
    p.write("copy.tfstate", &tfstate(LINEAGE_B, 3));
    let objs = [("OXID_WORKSPACE", "objs")];
    let out = project::fails(p.run(&["import", "tfstate", "copy.tfstate"], &objs));
    assert!(
        out.contains("already holds 1 of this state's 1 objects")
            && out.contains("-allow-shared-objects"),
        "{out}"
    );
    let rows = p.query("SELECT name FROM workspaces WHERE name = 'objs'");
    assert!(rows.is_empty(), "no workspace left: {rows:?}");
    let args = ["import", "tfstate", "-allow-shared-objects", "copy.tfstate"];
    project::ok(p.run(&args, &objs));
}

#[test]
fn test_shared_objects_refused_sqlite() {
    shared_objects_refused(&Db::Sqlite);
}

#[test]
fn test_shared_objects_refused_postgres() {
    if let Some(db) = Db::pg() {
        shared_objects_refused(&db);
    }
}

/// The same state imported again: an older serial is refused; a newer one says that rows
/// already there were kept.
#[test]
fn test_reimport_serial_rules() {
    let p = Project::new(&Db::Sqlite, CONFIG);
    p.write("s7.tfstate", &tfstate(LINEAGE_A, 7));
    p.ok(&["init"]);
    p.ok(&["import", "tfstate", "s7.tfstate"]);
    p.write("s5.tfstate", &tfstate(LINEAGE_A, 5));
    let out = p.fails(&["import", "tfstate", "s5.tfstate"]);
    assert!(out.contains("older than serial 7"), "{out}");
    p.write("s9.tfstate", &tfstate(LINEAGE_A, 9));
    let out = p.ok(&["import", "tfstate", "s9.tfstate"]);
    assert!(out.contains("This state is newer (serial 9"), "{out}");
}

/// A workspace imported by 0.10 (no recorded source, a random lineage): `init -adopt-lineage`
/// takes the state file's lineage and serial, and export hands it back with them.
#[test]
fn test_init_adopt_lineage_for_a_workspace_imported_before() {
    let p = Project::new(&Db::Sqlite, CONFIG);
    p.write("terraform.tfstate", &tfstate(LINEAGE_A, 7));
    p.ok(&["init"]);
    // As 0.10 left it.
    p.exec("UPDATE runs SET provenance_json = '{}'");
    p.exec("UPDATE workspaces SET lineage = '11111111-0000-4000-8000-000000000010', serial = 0");
    // The file holds exactly what `oxid state export` writes: adopted (design 0009, 4.5).
    let out = p.ok(&["init", "-adopt-lineage"]);
    assert!(
        out.contains(&format!("adopted lineage {LINEAGE_A} (serial 7)")),
        "{out}"
    );
    p.ok(&["state", "export", "-out", "back.tfstate"]);
    let back = json_file(&p, "back.tfstate");
    assert_eq!(back["lineage"], LINEAGE_A);
    assert!(back["serial"].as_u64().unwrap() > 7, "{back}");
    // Another state is not adopted.
    p.write(
        "terraform.tfstate",
        &tfstate_with_id(LINEAGE_B, 2, OTHER_ID),
    );
    p.exec("UPDATE runs SET provenance_json = '{}'");
    // Not oxid's export: refused, and with -force refused as another state.
    let out = p.fails(&["init", "-adopt-lineage"]);
    assert!(out.contains("pass -force"), "{out}");
    let out = p.fails(&["init", "-adopt-lineage", "-force"]);
    assert!(out.contains("mostly not in workspace"), "{out}");
}

/// `state export -unencrypted` to standard output writes no file.
#[test]
fn test_unencrypted_export_to_stdout_writes_nothing() {
    let p = Project::new(&Db::Sqlite, CONFIG);
    p.write("terraform.tfstate", &tfstate(LINEAGE_A, 3));
    p.ok(&["init"]);
    let before: Vec<_> = std::fs::read_dir(p.path())
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .collect();
    let out = p.stdout(&["state", "export", "-unencrypted"]);
    let state: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(state["lineage"], LINEAGE_A);
    let after: Vec<_> = std::fs::read_dir(p.path())
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .collect();
    assert_eq!(before.len(), after.len(), "{after:?}");
}

/// PostgreSQL, a sensitive output and no key: refused before providers are installed or a
/// workspace row is written, naming the keys that work.
#[test]
fn test_postgres_sensitive_output_without_key_refused_early() {
    let Some(db) = Db::pg() else { return };
    let mut p = Project::new(&db, CONFIG);
    p.unset_env("OXID_STATE_ENCRYPTION_KEY");
    p.unset_env("OXID_STATE_PASSPHRASE");
    let mut state: serde_json::Value = serde_json::from_str(&tfstate(LINEAGE_A, 3)).unwrap();
    state["outputs"]["rev"]["sensitive"] = true.into();
    p.write("terraform.tfstate", &state.to_string());
    let out = p.fails(&["init"]);
    assert!(
        out.contains("OXID_STATE_PASSPHRASE") && out.contains("OXID_STATE_ENCRYPTION_KEY"),
        "{out}"
    );
    assert!(
        !out.contains("provider"),
        "refused before installing: {out}"
    );
    let rows = p.query("SELECT name FROM workspaces");
    assert!(rows.is_empty(), "{rows:?}");
}

/// A workspace imported before and written by oxid since is not imported into again: the
/// import only adds rows, so it would track again an object oxid removed. `-force` imports
/// anyway, and is refused in agent mode.
fn reimport_into_owned_workspace(db: &Db) {
    let p = Project::new(db, CONFIG);
    p.write("adopt.tfstate", &tfstate(LINEAGE_A, 3));
    p.ok(&["init"]);
    p.ok(&["import", "tfstate", "adopt.tfstate"]);
    // Imported again with no write between: as before.
    p.write("adopt.tfstate", &tfstate(LINEAGE_A, 4));
    p.ok(&["import", "tfstate", "adopt.tfstate"]);
    // oxid removes the object (the configuration no longer has it).
    p.write("main.tf", "");
    p.ok(&["apply", "-auto-approve"]);
    assert!(p.query("SELECT address FROM resources").is_empty());
    p.write("adopt.tfstate", &tfstate(LINEAGE_A, 5));
    let out = p.fails(&["import", "tfstate", "adopt.tfstate"]);
    assert!(out.contains("oxid has written to it since"), "{out}");
    assert!(p.query("SELECT address FROM resources").is_empty());
    let out = project::fails(p.run(
        &["import", "tfstate", "-force", "adopt.tfstate"],
        &[("OXID_AGENT_ID", "agent-1")],
    ));
    assert!(out.contains("agent mode"), "{out}");
    p.ok(&["import", "tfstate", "-force", "adopt.tfstate"]);
    assert_eq!(
        p.query("SELECT address FROM resources"),
        [Some("terraform_data.cfg".to_string())]
    );
}

#[test]
fn test_reimport_into_owned_workspace_sqlite() {
    reimport_into_owned_workspace(&Db::Sqlite);
}

#[test]
fn test_reimport_into_owned_workspace_postgres() {
    if let Some(db) = Db::pg() {
        reimport_into_owned_workspace(&db);
    }
}

/// Resource identity is not stored yet: an import that drops it says so.
#[test]
fn import_says_resource_identity_is_dropped() {
    let p = Project::new(&Db::Sqlite, CONFIG);
    let mut state: serde_json::Value = serde_json::from_str(&tfstate(LINEAGE_A, 3)).unwrap();
    state["resources"][0]["instances"][0]["identity_schema_version"] = 0.into();
    state["resources"][0]["instances"][0]["identity"] = serde_json::json!({"id": "x"});
    p.write("adopt.tfstate", &state.to_string());
    p.ok(&["init"]);
    let out = p.ok(&["import", "tfstate", "adopt.tfstate"]);
    assert!(
        out.contains("resource identity of 1 object(s) (terraform_data.cfg) is not kept"),
        "{out}"
    );
}
