//! `-refresh-only` and `refresh` (design 0007, 5.2) through the CLI with hashicorp/local's
//! `local_file` (its file deleted out of band) and `terraform_data`, on SQLite and PostgreSQL:
//! the drift shown, nothing written by the plan, and the apply saving only state. Compared with
//! `tofu plan -refresh-only` and `tofu apply -refresh-only` 1.11.5.

#[path = "support/plan_modes.rs"]
mod support;

use support::{fails, ok, Db, Project};

const CONFIG: &str = r#"
terraform {
  required_providers {
    local = { source = "hashicorp/local", version = "2.5.3" }
  }
}
resource "local_file" "a" {
  filename = "${path.module}/a.txt"
  content  = "a"
}
resource "local_file" "b" {
  filename = "${path.module}/b.txt"
  content  = "b"
}
resource "terraform_data" "c" { input = "c" }
output "c" { value = terraform_data.c.output }
"#;

/// Applied, then `b.txt` deleted out of band.
fn drifted(db: &Db) -> Project {
    let p = Project::new(db, CONFIG);
    p.apply();
    std::fs::remove_file(p.path().join("b.txt")).unwrap();
    p
}

fn plan_writes_nothing(db: &Db) {
    let p = drifted(db);
    let history = p.history();
    let (t, code) = p.plan_code(&["-refresh-only"]);
    assert_eq!(code, 2, "{t}");
    assert!(
        t.contains("Note: Objects have changed outside of Oxid"),
        "{t}"
    );
    assert!(t.contains("# local_file.b has been deleted"), "{t}");
    assert!(t.contains("This is a refresh-only plan"), "{t}");
    assert!(!t.contains("Plan:"), "{t}");
    assert!(!t.contains("forget"), "{t}");
    let json = p.plan_json(&["-refresh-only"]);
    assert_eq!(
        json["resource_drift"][0]["address"], "local_file.b",
        "{json:#}"
    );
    assert_eq!(
        json["resource_drift"][0]["change"]["actions"],
        serde_json::json!(["delete"])
    );
    assert!(json.get("resource_changes").is_none(), "{json:#}");
    // Only the gone object is drift: the others read as stored.
    assert_eq!(
        json["resource_drift"].as_array().unwrap().len(),
        1,
        "{json:#}"
    );
    // A refresh-only plan changes nothing.
    assert_eq!(p.history(), history);
    assert_eq!(
        p.addresses(),
        ["local_file.a", "local_file.b", "terraform_data.c"]
    );
    // And a plain one plans the file again.
    let (t, _) = p.plan_code(&[]);
    assert!(t.contains("# local_file.b will be created"), "{t}");
}
both!(
    plan_writes_nothing,
    plan_writes_nothing_sqlite,
    plan_writes_nothing_postgres
);

/// The gone object's row removed (history `refresh`, run `refresh`), nothing created, outputs
/// saved; then no drift: "No changes.", exit 0.
fn apply_saves_state(db: &Db) {
    let p = drifted(db);
    let t = ok(p.run(&["apply", "-refresh-only", "-auto-approve"]));
    assert!(
        t.contains("Apply complete! Resources: 0 added, 0 changed, 0 destroyed."),
        "{t}"
    );
    assert!(!p.path().join("b.txt").exists());
    assert_eq!(p.addresses(), ["local_file.a", "terraform_data.c"]);
    // Only the gone object's row is written.
    let refreshes: Vec<String> = (p.history().into_iter())
        .filter(|h| h.ends_with(" refresh"))
        .collect();
    assert_eq!(refreshes, ["local_file.b refresh"]);
    let ops = p.query("SELECT operation FROM runs ORDER BY started_at");
    assert_eq!(ops.last().map(String::as_str), Some("refresh"), "{ops:?}");
    assert_eq!(
        p.query("SELECT output_value FROM resource_outputs WHERE output_name = 'c'"),
        ["\"c\""]
    );
    let (t, code) = p.plan_code(&["-refresh-only"]);
    assert_eq!(code, 0, "{t}");
    assert!(t.contains("No changes."), "{t}");
}
both!(
    apply_saves_state,
    apply_saves_state_sqlite,
    apply_saves_state_postgres
);

/// `oxid refresh` is `apply -refresh-only -auto-approve`; `--json` names what it removed.
#[test]
fn refresh_command() {
    let p = drifted(&Db::Sqlite);
    let o = p.run(&["refresh", "--json"]);
    assert!(o.status.success(), "{}", support::text(&o));
    let doc: serde_json::Value =
        serde_json::from_slice(&o.stdout).unwrap_or_else(|e| panic!("{e}: {}", support::text(&o)));
    assert_eq!(
        doc["removed"],
        serde_json::json!(["local_file.b"]),
        "{doc:#}"
    );
    // Every object read again and kept (not only those whose value changed).
    assert_eq!(
        doc["refreshed"],
        serde_json::json!(["local_file.a", "terraform_data.c"]),
        "{doc:#}"
    );
    assert_eq!(p.addresses(), ["local_file.a", "terraform_data.c"]);
}

/// A saved refresh-only plan is applied as made, and refused once a row it read changed.
fn saved_plan(db: &Db) {
    let p = drifted(db);
    ok(p.run(&["plan", "-refresh-only", "-out", "p.bin"]));
    ok(p.run(&["apply", "p.bin"]));
    assert_eq!(p.addresses(), ["local_file.a", "terraform_data.c"]);

    // Created again, deleted again; its row changed after the plan.
    p.apply();
    std::fs::remove_file(p.path().join("b.txt")).unwrap();
    ok(p.run(&["plan", "-refresh-only", "-out", "p.bin"]));
    ok(p.run(&["state", "rm", "local_file.b"]));
    let t = fails(p.run(&["apply", "p.bin"]));
    assert!(
        t.contains("local_file.b changed in state after this plan was made"),
        "{t}"
    );
}
both!(saved_plan, saved_plan_sqlite, saved_plan_postgres);

/// Not with `-refresh=false`, `-destroy` or `-replace`, as OpenTofu.
#[test]
fn refused_combinations() {
    let p = Project::new(&Db::Sqlite, "resource \"terraform_data\" \"a\" {}\n");
    for (args, error) in [
        (&["-refresh=false"][..], "Incompatible refresh options"),
        (&["-destroy"][..], "Incompatible plan mode options"),
        (&["-replace=terraform_data.a"][..], "Unsupported plan mode"),
    ] {
        let t = fails(p.run(&[&["plan", "-refresh-only"], args].concat()));
        assert!(t.contains(error), "{args:?}: {t}");
    }
}

/// An output reading an object found gone is stored null, as OpenTofu stores an output it
/// cannot know: the refresh-only apply succeeds.
fn output_of_gone_object(db: &Db) {
    let p = Project::new(
        db,
        &format!("{CONFIG}output \"b\" {{ value = local_file.b.content }}\n"),
    );
    p.apply();
    std::fs::remove_file(p.path().join("b.txt")).unwrap();
    let t = ok(p.run(&["apply", "-refresh-only", "-auto-approve"]));
    assert!(t.contains("Apply complete!"), "{t}");
    assert_eq!(p.addresses(), ["local_file.a", "terraform_data.c"]);
    assert_eq!(
        p.query("SELECT output_value FROM resource_outputs WHERE output_name = 'b'"),
        ["null"]
    );
    assert_eq!(
        p.query("SELECT output_value FROM resource_outputs WHERE output_name = 'c'"),
        ["\"c\""]
    );
}
both!(
    output_of_gone_object,
    output_of_gone_object_sqlite,
    output_of_gone_object_postgres
);

/// A stored object lacking a schema attribute the provider reads back null is no drift: the
/// streamed `resource_drift` messages and the plan's `resource_drift` agree, as OpenTofu's do.
#[test]
fn a_missing_null_attribute_is_no_drift() {
    let p = Project::new(&Db::Sqlite, CONFIG);
    p.apply();
    let conn = rusqlite::Connection::open(p.path().join(".oxid/oxid.db")).unwrap();
    let stripped = conn
        .execute(
            "UPDATE resources SET attributes_json = json_remove(attributes_json, \
             '$.triggers_replace') WHERE address = 'terraform_data.c'",
            [],
        )
        .unwrap();
    assert_eq!(stripped, 1);
    let json = p.plan_json(&[]);
    assert!(json.get("resource_drift").is_none(), "{json:#}");
    let streamed = ok(p.run(&["plan", "-json"]));
    assert!(
        !streamed.contains("\"type\":\"resource_drift\""),
        "{streamed}"
    );
}
