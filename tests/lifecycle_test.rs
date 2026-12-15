//! Execution order and provider lifecycle against the real hashicorp/null, random and time
//! providers (downloaded and verified on first use, so these tests need network access):
//! create_before_destroy ordering and propagation, apply deadlines, provider shutdown.

use std::path::Path;
use std::process::{Command, Output, Stdio};

fn oxid_cmd(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .env_remove("OXID_TEST_FAULT")
        .stdin(Stdio::null());
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd
}

fn oxid_env(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    oxid_cmd(dir, args, env).output().unwrap()
}

fn oxid(dir: &Path, args: &[&str]) -> Output {
    oxid_env(dir, args, &[])
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

#[track_caller]
fn ok(o: Output) -> String {
    let t = text(&o);
    assert!(o.status.success(), "command failed ({}):\n{t}", o.status);
    t
}

#[track_caller]
fn fails(o: Output) -> String {
    let t = text(&o);
    assert!(!o.status.success(), "command succeeded:\n{t}");
    t
}

fn project(config: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), config).unwrap();
    dir
}

/// Rows of `oxid query -f json` (empty for "No results.").
fn query(dir: &Path, sql: &str) -> Vec<serde_json::Value> {
    let o = oxid(dir, &["query", sql, "-f", "json"]);
    let stdout = String::from_utf8_lossy(&o.stdout).to_string();
    ok(o);
    match stdout.find('[') {
        Some(start) => serde_json::from_str(stdout[start..].trim()).unwrap(),
        None => Vec::new(),
    }
}

/// The replacement steps saved to history, in the order they were saved.
fn replace_history(dir: &Path) -> Vec<String> {
    query(
        dir,
        "SELECT address, action FROM resource_history \
         WHERE action LIKE 'replace-%' OR action = 'deposed' ORDER BY rowid",
    )
    .iter()
    .map(|r| {
        format!(
            "{} {}",
            r["action"].as_str().unwrap(),
            r["address"].as_str().unwrap()
        )
    })
    .collect()
}

const PROVIDERS: &str = r#"
terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.2.4" }
    random = { source = "hashicorp/random", version = "3.7.2" }
    time   = { source = "hashicorp/time", version = "0.13.1" }
  }
}
variable "k" { default = "one" }
"#;

/// P0-8: a create_before_destroy replacement's old object is destroyed only after what
/// depends on it has moved to the new one (create new, update dependents, destroy old).
#[test]
fn cbd_old_object_is_destroyed_after_its_dependents_are_replaced() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "random_id" "a" {{
  byte_length = 4
  keepers     = {{ k = var.k }}
  lifecycle {{ create_before_destroy = true }}
}}
resource "null_resource" "user" {{
  triggers = {{ a = random_id.a.id }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let out = ok(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("TF_VAR_k", "two")],
    ));
    assert_eq!(
        replace_history(dir.path()),
        [
            "replace-create random_id.a",
            "replace-destroy null_resource.user",
            "replace-create null_resource.user",
            "replace-destroy random_id.a",
        ],
        "{out}"
    );
    assert!(
        out.contains("random_id.a (deposed object): Destroying..."),
        "{out}"
    );
    assert!(query(dir.path(), "SELECT id FROM pending_ops").is_empty());
}

/// P0-8: as in Terraform, what a create_before_destroy resource depends on is
/// create_before_destroy too, so an old dependency outlives its dependents' old objects.
#[test]
fn cbd_propagates_to_dependencies() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "random_id" "dep" {{
  byte_length = 4
  keepers     = {{ k = var.k }}
}}
resource "random_id" "user" {{
  byte_length = 4
  keepers     = {{ dep = random_id.dep.id }}
  lifecycle {{ create_before_destroy = true }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let out = ok(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("TF_VAR_k", "two")],
    ));
    assert_eq!(
        replace_history(dir.path()),
        [
            "replace-create random_id.dep",
            "replace-create random_id.user",
            "replace-destroy random_id.user",
            "replace-destroy random_id.dep",
        ],
        "{out}"
    );
}

/// P0-8: when a dependent fails, the old object it may still use is kept (in history as
/// `deposed`, journaled as a pending replace-destroy), not destroyed under it.
#[test]
fn cbd_old_object_is_kept_when_a_dependent_fails() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "random_id" "a" {{
  byte_length = 4
  keepers     = {{ k = var.k }}
  lifecycle {{ create_before_destroy = true }}
}}
resource "null_resource" "user" {{
  triggers = {{ a = random_id.a.id }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let out = fails(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[
            ("TF_VAR_k", "two"),
            ("OXID_TEST_FAULT", "apply-diagnostic:null_resource"),
        ],
    ));
    let history = replace_history(dir.path());
    assert!(
        !history.contains(&"replace-destroy random_id.a".to_string()),
        "{history:?}\n{out}"
    );
    assert!(
        history.contains(&"deposed random_id.a".to_string()),
        "{history:?}\n{out}"
    );
    let pending = query(dir.path(), "SELECT address, action FROM pending_ops");
    assert!(
        pending
            .iter()
            .any(|p| p["address"] == "random_id.a" && p["action"] == "replace-destroy"),
        "{pending:?}\n{out}"
    );
}
