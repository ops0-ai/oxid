//! Adopting Terraform and OpenTofu state as it is found: deposed objects, providers that left
//! the configuration. The oxid binary with `terraform_data` (built in), on SQLite and, with
//! `OXID_TEST_PG_URL`, on PostgreSQL (each test in its own schema).

#![cfg(feature = "postgres")]

mod common;

use std::path::Path;
use std::process::{Command, Output, Stdio};

/// Where the state lives.
#[derive(Clone)]
enum Db {
    Sqlite,
    Pg { url: String, schema: String },
}

impl Db {
    fn pg() -> Option<Db> {
        let url = common::pg_url()?;
        let schema = format!("oxid_ag_{}", uuid::Uuid::new_v4().simple());
        Some(Db::Pg { url, schema })
    }
}

impl Drop for Db {
    fn drop(&mut self) {
        if let Db::Pg { url, schema } = self {
            let (url, schema) = (url.clone(), schema.clone());
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                if let Ok(pool) = sqlx::PgPool::connect(&url).await {
                    for s in [format!("{schema}_redacted"), schema] {
                        let _ = sqlx::query(&format!("DROP SCHEMA IF EXISTS {s} CASCADE"))
                            .execute(&pool)
                            .await;
                    }
                }
            });
        }
    }
}

fn oxid(db: &Db, dir: &Path, args: &[&str]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .args(args)
        .env("NO_COLOR", "1")
        .env("OXID_AGENT_DETECT", "0")
        .stdin(Stdio::null());
    for v in [
        "OXID_DATABASE_URL",
        "OXID_DATABASE_SCHEMA",
        "OXID_WORKSPACE",
        "TF_WORKSPACE",
        "OXID_AGENT_ID",
        "CLAUDECODE",
        "AI_AGENT",
        "OXID_STATE_PASSPHRASE",
        "TF_ENCRYPTION",
    ] {
        cmd.env_remove(v);
    }
    if let Db::Pg { url, schema } = db {
        cmd.env("OXID_DATABASE_URL", url)
            .env("OXID_DATABASE_SCHEMA", schema);
    }
    cmd.output().unwrap()
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

fn ok(o: Output) -> String {
    assert!(o.status.success(), "{}", text(&o));
    text(&o)
}

const BUILTIN: &str = "provider[\\\"terraform.io/builtin/terraform\\\"]";

/// State as Terraform leaves it when a create_before_destroy replacement created the new
/// object but did not destroy the old one: the instance's current object and a deposed one.
fn deposed_state() -> String {
    format!(
        r#"{{"version":4,"terraform_version":"1.11.5","serial":3,"lineage":"b0f0c0a0-0000-4000-8000-000000000001","outputs":{{}},
"resources":[{{"mode":"managed","type":"terraform_data","name":"r","provider":"{BUILTIN}","instances":[
{{"schema_version":0,"attributes":{{"id":"new-id","input":{{"value":"v2","type":"string"}},"output":{{"value":"v2","type":"string"}},"triggers_replace":null}},"sensitive_attributes":[]}},
{{"deposed":"00000001","schema_version":0,"attributes":{{"id":"old-id","input":{{"value":"v1","type":"string"}},"output":{{"value":"v1","type":"string"}},"triggers_replace":null}},"sensitive_attributes":[]}}
]}}]}}"#
    )
}

const CONFIG: &str = r#"resource "terraform_data" "r" {
  input = "v2"
  lifecycle {
    create_before_destroy = true
  }
}
"#;

/// A deposed object in imported state is imported as one: the plan destroys it (and only
/// it), apply destroys it, and the next plan is clean.
fn deposed_objects_are_imported_and_destroyed(db: &Db) {
    let dir = tempfile::TempDir::new().unwrap();
    let d = dir.path();
    std::fs::write(d.join("main.tf"), CONFIG).unwrap();
    std::fs::write(d.join("terraform.tfstate"), deposed_state()).unwrap();
    let out = ok(oxid(db, d, &["init"]));
    assert!(out.contains("Imported 1 resource"), "{out}");
    let plan = oxid(db, d, &["plan", "-detailed-exitcode"]);
    assert_eq!(plan.status.code(), Some(2), "{}", text(&plan));
    let shown = text(&plan);
    assert!(
        shown.contains("# terraform_data.r (deposed object 00000001) will be destroyed"),
        "{shown}"
    );
    assert!(shown.contains("\"old-id\""), "{shown}");
    assert!(
        shown.contains("Plan: 0 to add, 0 to change, 1 to destroy."),
        "{shown}"
    );
    // Not an unfinished operation to clear by hand.
    assert!(!shown.contains("pending clear"), "{shown}");
    ok(oxid(db, d, &["plan", "-out", "tfplan"]));
    let show = oxid(db, d, &["show", "-json", "tfplan"]);
    assert!(show.status.success(), "{}", text(&show));
    let doc: serde_json::Value = serde_json::from_slice(&show.stdout).unwrap();
    let changes = doc["resource_changes"].as_array().unwrap();
    assert!(
        changes
            .iter()
            .any(|c| c["deposed"] == "00000001" && c["change"]["actions"][0] == "delete"),
        "{doc}"
    );
    // Exported state hands the deposed object over, still to destroy.
    let export = oxid(db, d, &["state", "export"]);
    assert!(export.status.success(), "{}", text(&export));
    let exported: serde_json::Value = serde_json::from_slice(&export.stdout).unwrap();
    let instances = exported["resources"][0]["instances"].as_array().unwrap();
    assert_eq!(instances.len(), 2, "{exported}");
    assert_eq!(instances[1]["deposed"], "00000001", "{exported}");
    assert_eq!(instances[1]["attributes"]["id"], "old-id", "{exported}");
    let applied = ok(oxid(db, d, &["apply", "tfplan"]));
    assert!(
        applied.contains("terraform_data.r (deposed object 00000001): Destruction complete"),
        "{applied}"
    );
    assert!(applied.contains("1 destroyed"), "{applied}");
    let again = oxid(db, d, &["plan", "-detailed-exitcode"]);
    assert_eq!(again.status.code(), Some(0), "{}", text(&again));
    // The current object is untouched.
    let state = ok(oxid(db, d, &["state", "show", "terraform_data.r"]));
    assert!(state.contains("new-id"), "{state}");
}

#[test]
fn sqlite_deposed_objects_are_imported_and_destroyed() {
    deposed_objects_are_imported_and_destroyed(&Db::Sqlite);
}

#[test]
fn pg_deposed_objects_are_imported_and_destroyed() {
    if let Some(db) = Db::pg() {
        deposed_objects_are_imported_and_destroyed(&db);
    }
}

/// A whole destroy destroys the deposed objects too.
fn destroy_destroys_deposed_objects(db: &Db) {
    let dir = tempfile::TempDir::new().unwrap();
    let d = dir.path();
    std::fs::write(d.join("main.tf"), CONFIG).unwrap();
    std::fs::write(d.join("terraform.tfstate"), deposed_state()).unwrap();
    ok(oxid(db, d, &["init"]));
    let out = ok(oxid(db, d, &["destroy", "-auto-approve"]));
    assert!(
        out.contains("terraform_data.r (deposed object 00000001): Destruction complete"),
        "{out}"
    );
    assert!(out.contains("2 destroyed"), "{out}");
    let plan = ok(oxid(db, d, &["plan"]));
    assert!(!plan.contains("deposed"), "{plan}");
}

#[test]
fn sqlite_destroy_destroys_deposed_objects() {
    destroy_destroys_deposed_objects(&Db::Sqlite);
}

#[test]
fn pg_destroy_destroys_deposed_objects() {
    if let Some(db) = Db::pg() {
        destroy_destroys_deposed_objects(&db);
    }
}

/// Provider `for_each` (OpenTofu 1.9): refused at init, before anything is imported, never
/// passed to the provider as an argument.
#[test]
fn provider_for_each_is_refused_before_import() {
    let db = Db::Sqlite;
    let dir = tempfile::TempDir::new().unwrap();
    let d = dir.path();
    std::fs::write(
        d.join("main.tf"),
        r#"variable "regions" {
  type    = set(string)
  default = ["a", "b"]
}
provider "terraform" {
  alias    = "by_region"
  for_each = var.regions
}
resource "terraform_data" "r" {
  input = "v2"
}
"#,
    )
    .unwrap();
    std::fs::write(d.join("terraform.tfstate"), deposed_state()).unwrap();
    let o = oxid(&db, d, &["init"]);
    assert!(!o.status.success(), "{}", text(&o));
    let out = text(&o);
    assert!(out.contains("`for_each` in a provider block"), "{out}");
    assert!(out.contains("not supported yet"), "{out}");
    let list = oxid(&db, d, &["state", "list"]);
    assert!(
        String::from_utf8_lossy(&list.stdout).trim().is_empty(),
        "{}",
        text(&list)
    );
}

/// A resource whose provider left the configuration (only the state names it): init installs
/// and locks that provider as OpenTofu does, and the plan destroys the resource.
fn orphan_providers_are_installed_from_state(db: &Db) {
    let dir = tempfile::TempDir::new().unwrap();
    let d = dir.path();
    std::fs::write(
        d.join("main.tf"),
        "resource \"terraform_data\" \"kept\" {}\n",
    )
    .unwrap();
    let state = r#"{"version":4,"terraform_version":"1.11.5","serial":2,"lineage":"b0f0c0a0-0000-4000-8000-000000000002","outputs":{},
"resources":[
{"mode":"managed","type":"terraform_data","name":"kept","provider":"provider[\"terraform.io/builtin/terraform\"]","instances":[
 {"schema_version":0,"attributes":{"id":"kept-id","input":null,"output":null,"triggers_replace":null},"sensitive_attributes":[]}]},
{"mode":"managed","type":"null_resource","name":"gone","provider":"provider[\"registry.terraform.io/hashicorp/null\"]","instances":[
 {"schema_version":0,"attributes":{"id":"1234","triggers":null},"sensitive_attributes":[]}]}]}"#;
    std::fs::write(d.join("terraform.tfstate"), state).unwrap();
    let out = ok(oxid(db, d, &["init"]));
    assert!(out.contains("hashicorp/null"), "{out}");
    let lock = std::fs::read_to_string(d.join(".terraform.lock.hcl")).unwrap();
    assert!(
        lock.contains("registry.terraform.io/hashicorp/null"),
        "{lock}"
    );
    let plan = oxid(db, d, &["plan", "-detailed-exitcode"]);
    assert_eq!(plan.status.code(), Some(2), "{}", text(&plan));
    let shown = text(&plan);
    assert!(
        shown.contains("# null_resource.gone will be destroyed"),
        "{shown}"
    );
    assert!(
        shown.contains("Plan: 0 to add, 0 to change, 1 to destroy."),
        "{shown}"
    );
    ok(oxid(db, d, &["apply", "-auto-approve"]));
    let again = oxid(db, d, &["plan", "-detailed-exitcode"]);
    assert_eq!(again.status.code(), Some(0), "{}", text(&again));
}

#[test]
fn sqlite_orphan_providers_are_installed_from_state() {
    orphan_providers_are_installed_from_state(&Db::Sqlite);
}

#[test]
fn pg_orphan_providers_are_installed_from_state() {
    if let Some(db) = Db::pg() {
        orphan_providers_are_installed_from_state(&db);
    }
}
