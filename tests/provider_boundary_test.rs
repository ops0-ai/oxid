//! Values crossing to and from the real hashicorp/null and random providers with the schema's
//! types (downloaded and verified on first use, so these tests need network access).

use std::path::Path;
use std::process::{Command, Output, Stdio};

fn oxid(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .env_remove("OXID_TEST_FAULT")
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

#[track_caller]
fn run(dir: &Path, args: &[&str], success: bool) -> String {
    let o = oxid(dir, args);
    let t = format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    assert_eq!(o.status.success(), success, "{args:?} ({}):\n{t}", o.status);
    t
}

fn project(resources: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let config = format!(
        r#"terraform {{
  required_providers {{
    null   = {{ source = "hashicorp/null", version = "3.2.4" }}
    random = {{ source = "hashicorp/random", version = "3.7.2" }}
  }}
}}
{resources}"#
    );
    std::fs::write(dir.path().join("main.tf"), config).unwrap();
    dir
}

/// The stored attributes of `address`.
fn stored(dir: &Path, address: &str) -> serde_json::Value {
    let db = rusqlite::Connection::open(dir.join(".oxid/oxid.db")).unwrap();
    let text: String = db
        .query_row(
            "SELECT attributes_json FROM resources WHERE address = ?1",
            [address],
            |r| r.get(0),
        )
        .unwrap();
    serde_json::from_str(&text).unwrap()
}

#[test]
fn a_map_of_lists_for_a_map_of_strings_is_refused_before_the_provider() {
    let dir = project(r#"resource "null_resource" "a" { triggers = { x = ["a", "b"] } }"#);
    run(dir.path(), &["init"], true);
    let out = run(dir.path(), &["plan"], false);
    // `tofu validate` with null 3.2.4 gives the same text
    assert!(
        out.contains(
            "Inappropriate value for attribute \"triggers\": element \"x\": string required, \
             but have tuple."
        ),
        "{out}"
    );
    assert!(!out.contains("msgpack"), "{out}");
}

#[test]
fn configuration_reaches_the_provider_with_the_schema_types() {
    let dir = project(
        r#"
resource "random_integer" "n" {
  min = "1"
  max = "3"
}
resource "null_resource" "a" {
  triggers = { n = 5, b = true }
}
"#,
    );
    run(dir.path(), &["init"], true);
    run(dir.path(), &["apply", "--auto-approve"], true);
    assert_eq!(
        stored(dir.path(), "null_resource.a")["triggers"],
        serde_json::json!({"n": "5", "b": "true"})
    );
    let n = &stored(dir.path(), "random_integer.n");
    assert_eq!(n["min"], 1);
    assert!((1..=3).contains(&n["result"].as_i64().unwrap()), "{n}");
    let plan = run(dir.path(), &["plan"], true);
    assert!(plan.contains("No changes"), "{plan}");
}

/// A row with a top-level attribute the schema lacks still plans (padding and the local strip
/// both drop it; nested cases are in provider_compat_test, as these providers have no object
/// attributes).
#[test]
fn a_stored_top_level_attribute_the_schema_no_longer_has_is_dropped() {
    let dir = project(r#"resource "null_resource" "a" { triggers = { k = "v" } }"#);
    run(dir.path(), &["init"], true);
    run(dir.path(), &["apply", "--auto-approve"], true);
    // As a row written with an older provider schema at the same version
    let db = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
    let mut state = stored(dir.path(), "null_resource.a");
    state["gone"] = serde_json::json!({"nested": 1});
    db.execute(
        "UPDATE resources SET attributes_json = ?1 WHERE address = 'null_resource.a'",
        [state.to_string()],
    )
    .unwrap();
    let plan = run(dir.path(), &["plan"], true);
    assert!(plan.contains("No changes"), "{plan}");
}
