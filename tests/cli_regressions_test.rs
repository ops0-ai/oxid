//! CLI regressions against the real hashicorp/null, random and time providers (downloaded and
//! verified on first use, so these tests need network access). Each test runs `oxid` in its own
//! temporary directory (lock file, `.oxid` state and provider cache).

use std::path::Path;
use std::process::{Command, Output, Stdio};

fn oxid(dir: &Path, args: &[&str]) -> Output {
    oxid_env(dir, args, &[])
}

fn oxid_env(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .stdin(Stdio::null());
    for (k, v) in env {
        cmd.env(k, v);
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

#[track_caller]
fn ok(o: Output) -> String {
    let t = text(&o);
    assert!(o.status.success(), "command failed:\n{t}");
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

/// Addresses in state.
fn state_addresses(dir: &Path) -> Vec<String> {
    query(dir, "SELECT address FROM resources ORDER BY address")
        .iter()
        .map(|r| r["address"].as_str().unwrap().to_string())
        .collect()
}

const NULL_ONLY: &str = r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
  }
}
"#;

#[test]
fn targeted_destroy_destroys_targets_and_dependents_only() {
    let dir = project(&format!(
        r#"{NULL_ONLY}
resource "null_resource" "a" {{}}
resource "null_resource" "b" {{ triggers = {{ a = null_resource.a.id }} }}
resource "null_resource" "c" {{}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert_eq!(state_addresses(dir.path()).len(), 3);

    let out = ok(oxid(
        dir.path(),
        &["destroy", "--target", "null_resource.a", "--auto-approve"],
    ));
    assert!(out.contains("2 destroyed"), "{out}");
    assert_eq!(state_addresses(dir.path()), ["null_resource.c"]);
}

#[test]
fn module_blocks_are_refused() {
    let dir = project(&format!(
        r#"{NULL_ONLY}
module "vpc" {{ source = "./vpc" }}
resource "null_resource" "a" {{}}
"#
    ));
    for args in [&["validate"][..], &["plan"], &["init"]] {
        let o = oxid(dir.path(), args);
        assert!(!o.status.success(), "{args:?} should fail:\n{}", text(&o));
        assert!(
            text(&o).contains("modules are not supported yet"),
            "{args:?}: {}",
            text(&o)
        );
    }
}

#[test]
fn unknown_resource_arguments_and_blocks_are_refused() {
    for (body, needle) in [
        ("bogus = 1", "Unsupported argument"),
        ("foo {}", "Unsupported block type"),
        (
            "triggers = { a = \"1\" }\n  lifecycle { create_before_destroy = true }",
            "",
        ),
    ] {
        let dir = project(&format!(
            "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{\n  count = 1\n  {body}\n}}\n"
        ));
        ok(oxid(dir.path(), &["init"]));
        let o = oxid(dir.path(), &["plan"]);
        if needle.is_empty() {
            ok(o);
            continue;
        }
        assert!(!o.status.success(), "{body} should fail:\n{}", text(&o));
        let t = text(&o);
        assert!(t.contains(needle) && t.contains("null_resource.a"), "{t}");
    }
}

#[test]
fn changing_a_locked_version_needs_init_upgrade() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    let lock = || std::fs::read_to_string(dir.path().join(".terraform.lock.hcl")).unwrap();
    assert!(lock().contains("version     = \"3.2.4\""), "{}", lock());

    std::fs::write(
        dir.path().join("main.tf"),
        NULL_ONLY.replace("3.2.4", "3.2.3") + "resource \"null_resource\" \"a\" {}\n",
    )
    .unwrap();
    for args in [&["plan"][..], &["init"]] {
        let o = oxid(dir.path(), args);
        assert!(!o.status.success(), "{args:?} should fail");
        assert!(text(&o).contains("oxid init -upgrade"), "{}", text(&o));
    }
    ok(oxid(dir.path(), &["init", "-upgrade"]));
    assert!(lock().contains("version     = \"3.2.3\""), "{}", lock());
    ok(oxid(dir.path(), &["plan"]));
}

#[test]
fn second_init_reports_cached_provider() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    let out = ok(oxid(dir.path(), &["init"]));
    assert!(out.contains("Using cached provider"), "{out}");
    assert!(!out.contains("Downloaded"), "{out}");
}

#[test]
fn plan_output_shows_values_masks_secrets_and_counts_replacements() {
    let dir = project(
        r#"
terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.2.4" }
    random = { source = "hashicorp/random", version = "3.7.2" }
  }
}
variable "secret" {
  type      = string
  sensitive = true
  default   = "s3cr3t-value-123"
}
variable "v" {
  type    = string
  default = "one"
}
data "null_data_source" "d" {
  inputs = { x = "y" }
}
resource "null_resource" "r" {
  triggers = { v = var.v }
}
resource "null_resource" "s" {
  triggers = { s = var.secret }
}
resource "random_password" "p" {
  length  = 20
  keepers = { v = var.v }
}
output "greeting" { value = "hello-${var.v}" }
output "pw" { value = random_password.p.result }
"#,
    );
    ok(oxid(dir.path(), &["init"]));
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("\"hello-one\""), "known output value: {plan}");
    assert!(!plan.contains("s3cr3t-value-123"), "{plan}");
    assert!(plan.contains("(sensitive value)"), "{plan}");
    assert!(!plan.contains("will be read during apply"), "{plan}");

    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(!apply.contains("s3cr3t-value-123"), "{apply}");

    let rows = query(
        dir.path(),
        "SELECT attributes_json FROM resources WHERE address = 'random_password.p'",
    );
    let attrs = &rows[0]["attributes_json"];
    let attrs: serde_json::Value = match attrs {
        serde_json::Value::String(s) => serde_json::from_str(s).unwrap(),
        v => v.clone(),
    };
    let password = attrs["result"].as_str().unwrap().to_string();

    // Changing `v` replaces random_password.p and null_resource.r.
    let plan = ok(oxid_env(dir.path(), &["plan"], &[("TF_VAR_v", "two")]));
    assert!(
        plan.contains("Plan: 2 to add, 0 to change, 2 to destroy."),
        "{plan}"
    );
    assert!(plan.contains("\"one\" -> \"two\""), "{plan}");
    assert!(!plan.contains(&password), "{plan}");
    assert!(!plan.contains("s3cr3t-value-123"), "{plan}");

    let apply = ok(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("TF_VAR_v", "two")],
    ));
    assert!(apply.contains("2 added, 0 changed, 2 destroyed"), "{apply}");
    assert!(!apply.contains(&password), "{apply}");
    // An output showing a schema-sensitive attribute is masked, at apply and in later plans.
    assert!(
        apply.contains("pw") && apply.contains("<sensitive>"),
        "{apply}"
    );
    let rows = query(
        dir.path(),
        "SELECT attributes_json FROM resources WHERE address = 'random_password.p'",
    );
    let attrs: serde_json::Value = match &rows[0]["attributes_json"] {
        serde_json::Value::String(s) => serde_json::from_str(s).unwrap(),
        v => v.clone(),
    };
    let password = attrs["result"].as_str().unwrap().to_string();
    assert!(!apply.contains(&password), "{apply}");
    let plan = ok(oxid_env(dir.path(), &["plan"], &[("TF_VAR_v", "two")]));
    assert!(!plan.contains(&password), "{plan}");
    let shown = ok(oxid(dir.path(), &["state", "show", "random_password.p"]));
    assert!(
        !shown.contains(&password) && shown.contains("(sensitive)"),
        "{shown}"
    );
}

/// Ctrl-C (to the whole process group, as a terminal sends it) lets the operation in progress
/// finish and be saved, starts nothing new, releases the run's locks and exits 130 with no
/// provider process left behind.
#[cfg(unix)]
#[test]
fn ctrl_c_finishes_in_flight_work_releases_locks_and_exits_130() {
    use std::io::{BufRead, BufReader};
    use std::os::unix::process::CommandExt;

    let dir = project(
        r#"
terraform {
  required_providers {
    time = { source = "hashicorp/time", version = "0.13.1" }
  }
}
resource "time_sleep" "first" { create_duration = "4s" }
resource "time_sleep" "second" {
  create_duration = "1s"
  triggers        = { after = time_sleep.first.id }
}
"#,
    );
    ok(oxid(dir.path(), &["init"]));
    let mut child = Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir.path())
        .args(["-c", ".", "-w", ".oxid", "apply", "--auto-approve"])
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        // Own process group, so Ctrl-C reaches oxid and its providers as from a terminal.
        .process_group(0)
        .spawn()
        .unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let stdout = child.stdout.take().unwrap();
    // Keep reading to the end: a closed pipe would kill oxid with SIGPIPE.
    let reader = std::thread::spawn(move || {
        let mut all = String::new();
        for line in BufReader::new(stdout).lines() {
            let line = line.unwrap();
            if line.contains("time_sleep.first: Creating") {
                tx.send(()).unwrap();
            }
            all.push_str(&line);
            all.push('\n');
        }
        all
    });
    rx.recv_timeout(std::time::Duration::from_secs(60))
        .expect("apply never started time_sleep.first");
    unsafe {
        libc::kill(-(child.id() as i32), libc::SIGINT);
    }
    let status = child.wait().unwrap();
    let out = reader.join().unwrap();
    assert_eq!(status.code(), Some(130), "{status:?}\n{out}");
    // No provider process outlives oxid (they share its process group).
    std::thread::sleep(std::time::Duration::from_millis(500));
    let group_alive = unsafe { libc::kill(-(child.id() as i32), 0) } == 0;
    assert!(!group_alive, "provider processes left running");

    assert_eq!(
        state_addresses(dir.path()),
        ["time_sleep.first"],
        "the in-flight create is saved, the next one never starts\n{out}"
    );
    let rows = query(dir.path(), "SELECT COUNT(*) AS n FROM resource_locks");
    assert_eq!(rows[0]["n"], 0, "locks left behind");
    let rows = query(dir.path(), "SELECT status FROM runs");
    assert_eq!(
        rows[0]["status"], "failed",
        "an interrupted run is not a success"
    );
}
