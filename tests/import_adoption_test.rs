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
                    "id": "5d1c0d6a-1b7e-2f3b-9a40-6b2f8c1d0e11",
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
    p.ok(&["state", "export", "-out", "back.tfstate"]);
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
    p.ok(&["state", "export", "-out", "back1.tfstate"]);
    let back1 = p.join("back1.tfstate");
    tf(&["state", "push", back1.to_str().unwrap()]);
    let changed = CONFIG.replace("\"v1\"", "\"v2\"");
    p.write("main.tf", &changed);
    p.ok(&["apply", "-auto-approve"]);
    p.ok(&["state", "export", "-out", "back2.tfstate"]);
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
    p.ok(&["state", "export", "-out", "terraform.tfstate"]);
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
    // The output's type is kept: a list exports as a list.
    p.ok(&["state", "export", "-out", "back.tfstate"]);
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
    assert!(out.contains("before 0.11 can no longer open it"), "{out}");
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
