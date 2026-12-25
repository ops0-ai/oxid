//! `-replace` (design 0007, 5.1) and `-exclude` (5.3) through the CLI with `terraform_data`
//! (built in), on SQLite and PostgreSQL, and `-exclude` in `ResourceEngine::destroy_excluding`
//! (the destroy command's selection). Reasons and counts were compared with `tofu plan` 1.11.5.

#![cfg(unix)]

#[path = "support/plan_modes.rs"]
mod support;

use serde_json::json;
use support::{fails, ok, Db, Project};

/// `b` reads `a`; `c` stands alone.
const ABC: &str = r#"
resource "terraform_data" "a" { input = "a" }
resource "terraform_data" "b" { input = terraform_data.a.output }
resource "terraform_data" "c" { input = "c" }
"#;

fn reason(json: &serde_json::Value, address: &str) -> serde_json::Value {
    let changes = json["resource_changes"].as_array().unwrap();
    let c = changes.iter().find(|c| c["address"] == address).unwrap();
    c["action_reason"].clone()
}

/// A no-op and an update replaced as requested; applied, the object is new.
fn replace(db: &Db) {
    let p = Project::new(db, ABC);
    p.apply();
    let id = p.attr("terraform_data.c", "id");
    let (t, code) = p.plan_code(&["-replace=terraform_data.c"]);
    assert_eq!(code, 2, "{t}");
    assert!(
        t.contains("# terraform_data.c will be replaced, as requested"),
        "{t}"
    );
    assert!(
        t.contains("Plan: 1 to add, 0 to change, 1 to destroy."),
        "{t}"
    );
    let json = p.plan_json(&["-replace=terraform_data.c"]);
    assert_eq!(reason(&json, "terraform_data.c"), "replace_by_request");

    let t = ok(p.run(&["apply", "-auto-approve", "-replace=terraform_data.c"]));
    assert!(t.contains("1 added, 0 changed, 1 destroyed"), "{t}");
    assert_ne!(p.attr("terraform_data.c", "id"), id);
    let history = p.history();
    for h in [
        "terraform_data.c replace-create",
        "terraform_data.c replace-destroy",
    ] {
        assert!(history.contains(&h.to_string()), "{history:?}");
    }

    // An update replaced instead.
    p.write(&ABC.replace("input = \"c\"", "input = \"c2\""));
    let json = p.plan_json(&["-replace=terraform_data.c"]);
    assert_eq!(reason(&json, "terraform_data.c"), "replace_by_request");
    // An address not in state: ignored, no warning (as tofu 1.11.5).
    let (t, code) = p.plan_code(&["-replace=terraform_data.nope"]);
    assert_eq!(code, 2, "{t}");
    assert!(!t.contains("nope"), "{t}");
}
both!(replace, replace_sqlite, replace_postgres);

/// The reasons when others hold too: a trigger that fires wins (`replace_by_triggers`), a change
/// the provider replaces anyway gives `replace_by_request`; `create_before_destroy` keeps its
/// order; `prevent_destroy` refuses; a saved plan replaces as planned.
#[test]
fn replace_with_other_reasons() {
    let config = |v: &str, lifecycle: &str| {
        format!(
            r#"
resource "terraform_data" "t" {{ input = "{v}" }}
resource "terraform_data" "u" {{ triggers_replace = "{v}" }}
resource "terraform_data" "r" {{
  triggers_replace = "{v}"
  lifecycle {{
    replace_triggered_by = [terraform_data.t]
    {lifecycle}
  }}
}}
"#
        )
    };
    let p = Project::new(&Db::Sqlite, &config("1", ""));
    p.apply();
    p.write(&config("2", ""));
    let json = p.plan_json(&["-replace=terraform_data.r"]);
    assert_eq!(reason(&json, "terraform_data.r"), "replace_by_triggers");
    let json = p.plan_json(&["-replace=terraform_data.t"]);
    assert_eq!(reason(&json, "terraform_data.t"), "replace_by_request");
    // `u`'s new `triggers_replace` makes the provider replace it.
    let json = p.plan_json(&[]);
    assert_eq!(
        reason(&json, "terraform_data.u"),
        "replace_because_cannot_update"
    );
    let json = p.plan_json(&["-replace=terraform_data.u"]);
    assert_eq!(reason(&json, "terraform_data.u"), "replace_by_request");

    p.write(&config("1", "create_before_destroy = true"));
    let (t, _) = p.plan_code(&["-replace=terraform_data.r"]);
    assert!(t.contains("+/- create replacement and then destroy"), "{t}");
    ok(p.run(&["plan", "-replace=terraform_data.r", "-out", "p.bin"]));
    let t = ok(p.run(&["apply", "p.bin"]));
    assert!(t.contains("1 added, 0 changed, 1 destroyed"), "{t}");

    p.write(&config("1", "prevent_destroy = true"));
    let t = fails(p.run(&["plan", "-replace=terraform_data.r"]));
    assert!(t.contains("prevent_destroy"), "{t}");
}

/// The excluded and what depends on them left out; an orphan the exclusion names is kept.
fn exclude(db: &Db) {
    let p = Project::new(db, ABC);
    let (t, _) = p.plan_code(&["-exclude=terraform_data.a"]);
    assert!(t.contains("terraform_data.c will be created"), "{t}");
    assert!(!t.contains("terraform_data.a will"), "{t}");
    assert!(!t.contains("terraform_data.b will"), "{t}");
    ok(p.run(&["apply", "-auto-approve", "-exclude=terraform_data.b"]));
    assert_eq!(p.addresses(), ["terraform_data.a", "terraform_data.c"]);
    p.apply();

    // `c` removed from the configuration: kept by its exclusion.
    p.write(&ABC.replace("resource \"terraform_data\" \"c\" { input = \"c\" }", ""));
    let (t, code) = p.plan_code(&["-exclude=terraform_data.c"]);
    assert_eq!(code, 0, "{t}");
    let (t, _) = p.plan_code(&[]);
    assert!(t.contains("terraform_data.c will be destroyed"), "{t}");
}
both!(exclude, exclude_sqlite, exclude_postgres);

/// A destroy keeps the excluded and what they depend on: excluding `b` keeps `a` too, in
/// `plan -destroy` and the destroy command.
fn destroy_exclude(db: &Db) {
    let p = Project::new(db, ABC);
    p.apply();
    let json = p.plan_json(&["-destroy", "-exclude=terraform_data.b"]);
    let mut deleted: Vec<String> = (json["resource_changes"].as_array().unwrap().iter())
        .filter(|c| c["change"]["actions"] == json!(["delete"]))
        .map(|c| c["address"].as_str().unwrap().to_string())
        .collect();
    deleted.sort();
    assert_eq!(deleted, ["terraform_data.c"], "{json:#}");
    // Excluding `a` keeps only `a`: what depends on it may go.
    let json = p.plan_json(&["-destroy", "-exclude=terraform_data.a"]);
    let deleted = (json["resource_changes"].as_array().unwrap().iter())
        .filter(|c| c["change"]["actions"] == json!(["delete"]))
        .count();
    assert_eq!(deleted, 2, "{json:#}");
    assert_eq!(p.addresses().len(), 3);

    // The destroy command keeps the same: `b` and what it depends on, `a`.
    let t = ok(p.run(&["destroy", "-exclude=terraform_data.b", "-auto-approve"]));
    assert!(t.contains("Resource targeting is in effect"), "{t}");
    assert_eq!(p.addresses(), ["terraform_data.a", "terraform_data.b"]);
    let history = p.history();
    assert!(
        history.contains(&"terraform_data.c delete".to_string()),
        "{history:?}"
    );
}
both!(
    destroy_exclude,
    destroy_exclude_sqlite,
    destroy_exclude_postgres
);

/// What the destroy command selects and destroys with `-exclude` (`destroy_addresses`,
/// `ResourceEngine::destroy_excluding`), the same as `plan -destroy -exclude`.
#[test]
fn engine_destroy_excluding() {
    let p = Project::new(&Db::Sqlite, ABC);
    p.apply();
    let ws = oxid::config::loader::load_workspace(p.path()).unwrap();
    let db = p.path().join(".oxid/oxid.db");
    let backend = oxid::state::sqlite::SqliteBackend::open(db.to_str().unwrap()).unwrap();
    let backend: std::sync::Arc<dyn oxid::state::backend::StateBackend> =
        std::sync::Arc::new(backend);
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let id = backend.get_workspace("default").await.unwrap().unwrap().id;
        // The destroy writes under this process's locks.
        let all = [oxid::state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
        let holder = oxid::state::lock::process_holder();
        backend.acquire_locks(&id, &all, holder, 0).await.unwrap();
        let filter = oxid::state::models::ResourceFilter::default();
        let rows = backend.list_resources(&id, &filter).await.unwrap();
        let excludes = ["terraform_data.b".to_string()];
        let selected =
            oxid::executor::engine::destroy_addresses(&ws, &[], &excludes, &rows).unwrap();
        assert_eq!(selected, ["terraform_data.c"]);

        let pm = oxid::provider::manager::ProviderManager::new(p.path().join(".oxid/providers"));
        let engine = oxid::executor::engine::ResourceEngine::new(std::sync::Arc::new(pm), 2);
        let summary = engine
            .destroy_excluding(&ws, backend.clone(), &id, (&[], &excludes), None, None)
            .await
            .unwrap();
        engine.shutdown().await.unwrap();
        assert_eq!(summary.destroyed, 1);
    });
    assert_eq!(p.addresses(), ["terraform_data.a", "terraform_data.b"]);
}

/// A resource failure whose text shows a sensitive value is stored masked in `run_resources`,
/// as in `runs`.
fn failure_text_masked(db: &Db) {
    let p = Project::new(
        db,
        r#"
variable "s" {
  sensitive = true
  default   = "hunter2-secret"
}
resource "terraform_data" "a" {
  input = var.s
  lifecycle {
    postcondition {
      condition     = self.output == "no"
      error_message = "got ${nonsensitive(self.output)}"
    }
  }
}
"#,
    );
    let t = fails(p.run(&["apply", "-auto-approve"]));
    assert!(t.contains("Resource postcondition failed"), "{t}");
    let stored = p.query("SELECT COALESCE(error_message, '') FROM run_resources");
    assert!(
        stored
            .iter()
            .any(|m| m.contains("Resource postcondition failed")),
        "{stored:?}"
    );
    let runs = p.query("SELECT COALESCE(error_message, '') FROM runs");
    for m in stored.iter().chain(&runs) {
        assert!(!m.contains("hunter2-secret"), "{m}");
    }
}
both!(
    failure_text_masked,
    failure_text_masked_sqlite,
    failure_text_masked_postgres
);
