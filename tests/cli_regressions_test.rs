//! CLI regressions against the real hashicorp/null, random and time providers (downloaded and
//! verified on first use, so these tests need network access). Each test runs `oxid` in its own
//! temporary directory (lock file, `.oxid` state and provider cache).

#[allow(dead_code)]
mod common;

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
    assert!(o.status.success(), "command failed ({}):\n{t}", o.status);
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
fn module_blocks_run() {
    let dir = project(&format!(
        r#"{NULL_ONLY}
module "vpc" {{ source = "./vpc" }}
resource "null_resource" "a" {{}}
"#
    ));
    std::fs::create_dir(dir.path().join("vpc")).unwrap();
    std::fs::write(
        dir.path().join("vpc/main.tf"),
        "resource \"null_resource\" \"b\" {}\n",
    )
    .unwrap();
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["validate"]));
    let out = ok(oxid(dir.path(), &["plan"]));
    assert!(
        out.contains("# module.vpc.null_resource.b will be created"),
        "{out}"
    );
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert_eq!(
        state_addresses(dir.path()),
        ["module.vpc.null_resource.b", "null_resource.a"]
    );
}

#[test]
fn unknown_resource_arguments_and_blocks_are_refused() {
    for (body, needle) in [
        (
            "bogus = 1",
            "null_resource.a[0]: Unsupported argument: An argument named \"bogus\" is not expected here.",
        ),
        // An object-valued typo is an argument, as in OpenTofu
        (
            "trigers = { a = \"1\" }",
            "null_resource.a[0]: Unsupported argument: An argument named \"trigers\" is not expected here.",
        ),
        (
            "foo {}",
            "null_resource.a[0]: Unsupported block type: Blocks of type \"foo\" are not expected here.",
        ),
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
output "pw" {
  value     = random_password.p.result
  sensitive = true
}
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

    let password = attributes(dir.path(), "random_password.p")["result"]
        .as_str()
        .unwrap()
        .to_string();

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
    // An output of a schema-sensitive attribute (declared sensitive) is masked, at apply and
    // in later plans.
    assert!(
        apply.contains("pw") && apply.contains("<sensitive>"),
        "{apply}"
    );
    let password = attributes(dir.path(), "random_password.p")["result"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(!apply.contains(&password), "{apply}");
    let plan = ok(oxid_env(dir.path(), &["plan"], &[("TF_VAR_v", "two")]));
    assert!(!plan.contains(&password), "{plan}");
    let shown = ok(oxid(dir.path(), &["state", "show", "random_password.p"]));
    assert!(
        !shown.contains(&password) && shown.contains("(sensitive)"),
        "{shown}"
    );
}

/// `oxid query` shows no secret of a resource added by `oxid import resource`: it is saved
/// with the marks of the provider schema (it had none), in its row and its history.
#[test]
fn imported_resource_secrets_are_not_queryable() {
    let dir = project(
        r#"
terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "3.7.2" }
  }
}
resource "random_password" "p" { length = 20 }
"#,
    );
    ok(oxid(dir.path(), &["init"]));
    let import = ["import", "resource", "random_password.p", "imp0rted-s3cret"];
    ok(oxid(dir.path(), &import));
    for table in ["resources", "resource_history"] {
        let rows = query(dir.path(), &format!("SELECT * FROM {table}"));
        let text = serde_json::to_string(&rows).unwrap();
        assert!(!rows.is_empty(), "{table}");
        assert!(!text.contains("imp0rted-s3cret"), "{table}: {text}");
    }
    let shown = ok(oxid(dir.path(), &["state", "show", "random_password.p"]));
    assert!(!shown.contains("imp0rted-s3cret"), "{shown}");
}

/// Ctrl-C (to the whole process group, as a terminal sends it) asks providers to stop the
/// operation in progress, as Terraform does, saves what they report (this time_sleep
/// finishes anyway), starts nothing new, releases the run's locks and exits 130 with no
/// provider process left behind.
#[cfg(unix)]
#[test]
fn ctrl_c_stops_in_flight_work_releases_locks_and_exits_130() {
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
    let mut stderr = child.stderr.take().unwrap();
    let errors = std::thread::spawn(move || {
        let mut all = String::new();
        std::io::Read::read_to_string(&mut stderr, &mut all).unwrap();
        all
    });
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
    // The message says what happens: providers are asked to stop, not left to finish.
    let errors = errors.join().unwrap();
    assert!(
        errors.contains("providers are asked to stop the operations in progress")
            && !errors.contains("letting them finish"),
        "{errors}"
    );
    // No provider process outlives oxid (they share its process group): the group empties
    // once the providers it stopped have exited and been reaped, within 10 s on a busy host.
    let group_alive = || unsafe { libc::kill(-(child.id() as i32), 0) } == 0;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while group_alive() && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert!(!group_alive(), "provider processes left running");

    // What the stopped provider reports is saved: the create when it finished first, nothing
    // when it cancelled (a busy machine). The next one never starts.
    let saved = state_addresses(dir.path());
    assert!(
        saved.is_empty() || saved == ["time_sleep.first"],
        "only the in-flight create may be saved: {saved:?}\n{out}"
    );
    let rows = query(dir.path(), "SELECT COUNT(*) AS n FROM resource_locks");
    assert_eq!(rows[0]["n"], 0, "locks left behind");
    let rows = query(dir.path(), "SELECT status FROM runs");
    assert_eq!(
        rows[0]["status"], "failed",
        "an interrupted run is not a success"
    );
}

/// Resources in state that the configuration no longer declares are destroyed: a lowered
/// `count`, a removed block (whose `prevent_destroy` went with it, as in Terraform) and a
/// resource whose provider nothing configured uses any more (started from the provider in state).
#[test]
fn orphaned_resources_are_planned_and_destroyed() {
    let config = |body: &str| {
        format!(
            r#"
terraform {{
  required_providers {{
    null   = {{ source = "hashicorp/null", version = "3.2.4" }}
    random = {{ source = "hashicorp/random", version = "3.7.2" }}
  }}
}}
{body}
"#
        )
    };
    let dir = project(&config(
        r#"
resource "null_resource" "n" { count = 3 }
resource "null_resource" "kept" {}
resource "null_resource" "gone" {
  lifecycle { prevent_destroy = true }
}
resource "random_pet" "p" {}
"#,
    ));
    let write = |body: &str| std::fs::write(dir.path().join("main.tf"), config(body)).unwrap();
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert_eq!(state_addresses(dir.path()).len(), 6);

    // count 3 -> 1
    write(
        r#"
resource "null_resource" "n" { count = 1 }
resource "null_resource" "kept" {}
resource "null_resource" "gone" {
  lifecycle { prevent_destroy = true }
}
resource "random_pet" "p" {}
"#,
    );
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(
        plan.contains("0 to add, 0 to change, 2 to destroy"),
        "{plan}"
    );
    assert!(plan.contains("null_resource.n[2]"), "{plan}");
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(apply.contains("0 added, 0 changed, 2 destroyed"), "{apply}");
    assert_eq!(
        state_addresses(dir.path()),
        [
            "null_resource.gone",
            "null_resource.kept",
            "null_resource.n[0]",
            "random_pet.p"
        ]
    );

    // Blocks removed; the random provider is not even required any more (it is still in
    // the lock file, so the one recorded in state may run).
    std::fs::write(
        dir.path().join("main.tf"),
        format!("{NULL_ONLY}\nresource \"null_resource\" \"n\" {{ count = 1 }}\nresource \"null_resource\" \"kept\" {{}}\n"),
    )
    .unwrap();
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("2 to destroy"), "{plan}");
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(apply.contains("2 destroyed"), "{apply}");
    assert_eq!(
        state_addresses(dir.path()),
        ["null_resource.kept", "null_resource.n[0]"]
    );
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes"), "{plan}");

    // A state row naming a provider nothing trusts is refused, not downloaded and run.
    let conn = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
    conn.execute(
        "INSERT INTO resources (id, workspace_id, resource_type, resource_name, address, status,
             provider_source, attributes_json, created_at, updated_at, version)
         SELECT 'x', id, 'evil_thing', 'x', 'evil_thing.x', 'created', 'evil.example.com/e/evil',
             '{\"id\":\"1\"}', '', '', 1000 FROM workspaces",
        [],
    )
    .unwrap();
    let o = oxid(dir.path(), &["plan"]);
    assert!(!o.status.success(), "{}", text(&o));
    assert!(
        text(&o).contains("neither in `required_providers`"),
        "{}",
        text(&o)
    );
    conn.execute("DELETE FROM resources WHERE address = 'evil_thing.x'", [])
        .unwrap();

    // A full destroy includes what is only in state.
    write("resource \"null_resource\" \"kept\" {}\n");
    let out = ok(oxid(dir.path(), &["destroy", "--auto-approve"]));
    assert!(out.contains("2 destroyed"), "{out}");
    assert!(state_addresses(dir.path()).is_empty());
}

/// An apply waiting at its prompt must not go on once another run has replaced a resource it
/// is about to change, even when the new row ends up with the same version number.
fn stale_plan_after_concurrent_replace(force_same_version: bool) {
    use std::io::{BufRead, BufReader, Read, Write};
    let dir = project(&format!(
        r#"{NULL_ONLY}
variable "v" {{
  type    = string
  default = "one"
}}
resource "null_resource" "a" {{
  triggers = {{ v = var.v }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let object = || {
        query(dir.path(), "SELECT attributes_json FROM resources")[0]["attributes_json"].to_string()
    };
    let planned_version = query(dir.path(), "SELECT version FROM resources")[0]["version"]
        .as_i64()
        .unwrap();

    let mut r1 = Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir.path())
        .args(["-c", ".", "-w", ".oxid", "apply"])
        .env("NO_COLOR", "1")
        .env("TF_VAR_v", "two")
        .env_remove("OXID_DATABASE_URL")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let stdout = r1.stdout.take().unwrap();
    let reader = std::thread::spawn(move || {
        let mut all = String::new();
        for line in BufReader::new(stdout).lines() {
            let line = line.unwrap();
            if line.contains("Do you want to perform these actions") {
                tx.send(()).unwrap();
            }
            all.push_str(&line);
            all.push('\n');
        }
        all
    });
    rx.recv_timeout(std::time::Duration::from_secs(120))
        .expect("first apply never prompted");

    // R2 replaces the resource (destroy, then create) while R1 waits at its prompt.
    ok(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("TF_VAR_v", "three")],
    ));
    let replaced = object();
    if force_same_version {
        let conn = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
        conn.execute("UPDATE resources SET version = ?1", [planned_version])
            .unwrap();
    }

    r1.stdin.take().unwrap().write_all(b"yes\n").unwrap();
    let status = r1.wait().unwrap();
    let mut err = String::new();
    r1.stderr.take().unwrap().read_to_string(&mut err).unwrap();
    let out = reader.join().unwrap() + &err;
    assert!(!status.success(), "the stale plan was applied:\n{out}");
    assert!(
        out.contains("changed in state after this plan was made"),
        "{out}"
    );
    assert_eq!(object(), replaced, "R2's object must be left alone");
}

#[test]
fn stale_plan_is_refused_after_a_concurrent_replace() {
    stale_plan_after_concurrent_replace(false);
}

#[test]
fn stale_plan_is_refused_when_the_replaced_object_reuses_the_version() {
    stale_plan_after_concurrent_replace(true);
}

/// A run that lost its locks (another run wrote the resource meanwhile) must not overwrite
/// that write when its in-flight operation finishes.
#[test]
fn apply_does_not_overwrite_a_row_written_after_it_started() {
    use std::io::{BufRead, BufReader, Read};
    let dir = project(
        r#"
terraform {
  required_providers {
    time = { source = "hashicorp/time", version = "0.13.1" }
  }
}
resource "time_sleep" "a" { create_duration = "4s" }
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
        .spawn()
        .unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let stdout = child.stdout.take().unwrap();
    let reader = std::thread::spawn(move || {
        let mut all = String::new();
        for line in BufReader::new(stdout).lines() {
            let line = line.unwrap();
            if line.contains("time_sleep.a: Creating") {
                tx.send(()).unwrap();
            }
            all.push_str(&line);
            all.push('\n');
        }
        all
    });
    rx.recv_timeout(std::time::Duration::from_secs(60))
        .expect("apply never started time_sleep.a");
    // Another run, after this one's locks were lost, saved its own object at the address.
    let conn = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
    conn.execute(
        "INSERT INTO resources (id, workspace_id, resource_type, resource_name, address, status,
             attributes_json, created_at, updated_at, version)
         SELECT 'other', id, 'time_sleep', 'a', 'time_sleep.a', 'created', '{\"id\":\"other\"}',
             '', '', 1000 FROM workspaces",
        [],
    )
    .unwrap();
    let status = child.wait().unwrap();
    let mut err = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut err)
        .unwrap();
    let out = reader.join().unwrap() + &err;
    assert!(!status.success(), "{out}");
    assert!(out.contains("changed concurrently"), "{out}");
    let rows = query(dir.path(), "SELECT attributes_json FROM resources");
    assert_eq!(
        rows[0]["attributes_json"],
        serde_json::json!({"id": "other"})
    );
}

/// Outputs removed from the configuration are removed from state.
#[test]
fn removed_outputs_are_removed_from_state() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{}}\noutput \"keep\" {{ value = 1 }}\noutput \"gone\" {{ value = 2 }}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let names = |dir: &Path| -> Vec<String> {
        query(
            dir,
            "SELECT output_name FROM resource_outputs ORDER BY output_name",
        )
        .iter()
        .map(|r| r["output_name"].as_str().unwrap().to_string())
        .collect()
    };
    assert_eq!(names(dir.path()), ["gone", "keep"]);
    std::fs::write(
        dir.path().join("main.tf"),
        format!(
            "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{}}\noutput \"keep\" {{ value = 1 }}\n"
        ),
    )
    .unwrap();
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert_eq!(names(dir.path()), ["keep"]);
    std::fs::write(
        dir.path().join("main.tf"),
        format!("{NULL_ONLY}\nresource \"null_resource\" \"a\" {{}}\n"),
    )
    .unwrap();
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(names(dir.path()).is_empty());
}

/// `lifecycle.ignore_changes` naming an attribute the resource does not have is an error.
#[test]
fn ignore_changes_must_name_schema_attributes() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{\n  lifecycle {{ ignore_changes = [trigers] }}\n}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    let o = oxid(dir.path(), &["plan"]);
    assert!(!o.status.success(), "{}", text(&o));
    assert!(
        text(&o).contains("ignore_changes refers to `trigers`"),
        "{}",
        text(&o)
    );
    std::fs::write(
        dir.path().join("main.tf"),
        format!("{NULL_ONLY}\nresource \"null_resource\" \"a\" {{\n  lifecycle {{ ignore_changes = [triggers] }}\n}}\n"),
    )
    .unwrap();
    ok(oxid(dir.path(), &["plan"]));
}

/// `state mv` updates the name and index of the moved row and refuses another type.
#[test]
fn state_mv_updates_name_and_index() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{}}\nresource \"null_resource\" \"c\" {{}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    ok(oxid(
        dir.path(),
        &["state", "mv", "null_resource.a", "null_resource.b[\"k\"]"],
    ));
    let rows = query(
        dir.path(),
        "SELECT address, resource_type, resource_name, index_key FROM resources ORDER BY address",
    );
    assert_eq!(
        rows[0],
        serde_json::json!({"address": "null_resource.b[\"k\"]", "resource_type": "null_resource",
            "resource_name": "b", "index_key": "k"})
    );
    let o = oxid(
        dir.path(),
        &["state", "mv", "null_resource.c", "random_pet.c"],
    );
    assert!(!o.status.success(), "{}", text(&o));
    assert!(text(&o).contains("resource types differ"), "{}", text(&o));
    assert_eq!(rows.len(), 2);
}

/// `plan -out` writes an owner-only file (it holds sensitive values, as Terraform's does), and
/// `oxid show` masks them.
#[cfg(unix)]
#[test]
fn saved_plans_are_private_and_show_no_secrets() {
    use std::os::unix::fs::PermissionsExt;
    let dir = project(&format!(
        r#"{NULL_ONLY}
variable "secret" {{
  type      = string
  sensitive = true
  default   = "s3cr3t-value-123"
}}
resource "null_resource" "a" {{
  triggers = {{ s = var.secret }}
}}
output "o" {{
  value     = var.secret
  sensitive = true
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["plan", "--out", "p.json"]));
    let file = dir.path().join("p.json");
    let mode = std::fs::metadata(&file).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);
    let shown = ok(oxid(dir.path(), &["show", "p.json"]));
    assert!(shown.contains("null_resource.a"), "{shown}");
    assert!(!shown.contains("s3cr3t-value-123"), "{shown}");
}

/// `TF_VAR_*` values of a collection type are parsed as HCL, then converted to the type.
#[test]
fn tf_var_values_follow_the_variable_type() {
    let dir = project(&format!(
        "{NULL_ONLY}\nvariable \"ids\" {{ type = list(number) }}\nresource \"null_resource\" \"a\" {{}}\noutput \"o\" {{ value = var.ids }}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    let plan = ok(oxid_env(
        dir.path(),
        &["plan"],
        &[("TF_VAR_ids", "[\"1\", 2]")],
    ));
    assert!(
        plan.contains("+ o = [\n      + 1,\n      + 2,\n    ]"),
        "{plan}"
    );
    let o = oxid_env(dir.path(), &["plan"], &[("TF_VAR_ids", "[\"x\"]")]);
    assert!(!o.status.success(), "{}", text(&o));
    assert!(text(&o).contains("a number is required"), "{}", text(&o));
}

/// A provider named `null` keeps its alias: `provider = null.west` is `hashicorp/null`.
#[test]
fn aliased_null_provider_resolves() {
    let dir = project(&format!(
        "{NULL_ONLY}\nprovider \"null\" {{\n  alias = \"west\"\n}}\nresource \"null_resource\" \"a\" {{\n  provider = null.west\n}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("1 to add"), "{plan}");
}

/// Outputs are masked when they are sensitive (as OpenTofu requires of outputs referencing
/// a secret), not when they share a value with an attribute that was masked only because it
/// also shows a sensitive variable.
#[test]
fn output_masking_follows_sensitivity() {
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
resource "random_pet" "p" {}
resource "random_password" "pw" { length = 12 }
resource "null_resource" "a" {
  triggers = { s = var.secret, pet = random_pet.p.id }
}
output "pet" { value = random_pet.p.id }
output "pw" {
  value     = random_password.pw.result
  sensitive = true
}
output "derived" {
  value     = "x-${var.secret}"
  sensitive = true
}
"#,
    );
    ok(oxid(dir.path(), &["init"]));
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let rows = query(
        dir.path(),
        "SELECT output_name, sensitive FROM resource_outputs ORDER BY output_name",
    );
    let sensitive: Vec<(String, bool)> = rows
        .iter()
        .map(|r| {
            let s = &r["sensitive"];
            (
                r["output_name"].as_str().unwrap().to_string(),
                s.as_bool().unwrap_or(s.as_i64() == Some(1)),
            )
        })
        .collect();
    assert_eq!(
        sensitive,
        [
            ("derived".to_string(), true),
            ("pet".to_string(), false),
            ("pw".to_string(), true)
        ],
        "{apply}"
    );
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(!plan.contains("s3cr3t-value-123"), "{plan}");
}

/// The `attributes_json` of the row at `address`.
/// The stored attributes at `address`, secrets included: read from the database file, since
/// `oxid query` redacts them.
fn attributes(dir: &Path, address: &str) -> serde_json::Value {
    let conn = rusqlite::Connection::open(dir.join(".oxid/oxid.db")).unwrap();
    let json: String = conn
        .query_row(
            "SELECT attributes_json FROM resources WHERE address = ?1",
            [address],
            |r| r.get(0),
        )
        .unwrap();
    serde_json::from_str(&json).unwrap()
}

/// Terraform state with `for_each` instances is imported at the addresses the configuration
/// expands to (`x["a"]`), so a matching configuration plans no changes; an imported data
/// source is stored as `data.…` and is not something destroy removes.
#[test]
fn imported_for_each_instances_match_the_configuration() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"x\" {{\n  for_each = toset([\"a\", \"b\"])\n}}\n"
    ));
    let instance = |key: &str, id: &str| {
        format!(
            r#"{{"index_key":"{key}","schema_version":0,"attributes":{{"id":"{id}","triggers":null}}}}"#
        )
    };
    let provider = r#""provider":"provider[\"registry.terraform.io/hashicorp/null\"]""#;
    let tfstate = format!(
        r#"{{"version":4,"terraform_version":"1.5.7","serial":1,"lineage":"l","outputs":{{}},"resources":[
  {{"mode":"managed","type":"null_resource","name":"x",{provider},"instances":[{},{}]}},
  {{"mode":"data","type":"null_data_source","name":"d",{provider},"instances":[{{"schema_version":0,"attributes":{{"id":"static"}}}}]}}]}}"#,
        instance("a", "111"),
        instance("b", "222"),
    );
    std::fs::write(dir.path().join("imported.tfstate"), tfstate).unwrap();
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["import", "tfstate", "imported.tfstate"]));
    assert_eq!(
        state_addresses(dir.path()),
        [
            "data.null_data_source.d",
            "null_resource.x[\"a\"]",
            "null_resource.x[\"b\"]"
        ]
    );
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes"), "{plan}");

    let out = ok(oxid(dir.path(), &["destroy", "--auto-approve"]));
    assert!(out.contains("destroy 2 resource(s)"), "{out}");
    assert!(out.contains("2 destroyed"), "{out}");
    assert_eq!(state_addresses(dir.path()), ["data.null_data_source.d"]);
}

/// Adding `count` to a resource moves `x` to `x[0]`, and removing it moves it back, as
/// Terraform's implied moves do: the object is kept, not destroyed and recreated.
#[test]
fn adding_or_removing_count_moves_the_instance() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{}}\n"
    ));
    let write = |body: &str| {
        std::fs::write(dir.path().join("main.tf"), format!("{NULL_ONLY}\n{body}\n")).unwrap()
    };
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let id = attributes(dir.path(), "null_resource.a")["id"].clone();

    for (body, from, to) in [
        (
            "resource \"null_resource\" \"a\" { count = 1 }",
            "null_resource.a",
            "null_resource.a[0]",
        ),
        (
            "resource \"null_resource\" \"a\" {}",
            "null_resource.a[0]",
            "null_resource.a",
        ),
    ] {
        write(body);
        let plan = ok(oxid(dir.path(), &["plan"]));
        assert!(
            plan.contains(&format!("{from} has moved to {to}")),
            "{plan}"
        );
        assert!(
            plan.contains("0 to add, 0 to change, 0 to destroy"),
            "{plan}"
        );
        let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
        assert!(apply.contains("0 added, 0 changed, 0 destroyed"), "{apply}");
        assert_eq!(state_addresses(dir.path()), [to]);
        assert_eq!(attributes(dir.path(), to)["id"], id, "the same object");
        let plan = ok(oxid(dir.path(), &["plan"]));
        assert!(plan.contains("No changes"), "{plan}");
    }
}

/// Replacing `count` with `for_each` deletes `x[0]` and creates `x["0"]`, as OpenTofu 1.11.5
/// plans it (it implies moves only between no key and `[0]`), with a warning naming the
/// move; a `moved` block keeps the object. Rows imported by an oxid before 0.5 with numeric
/// `for_each` keys (stored unquoted, `x[1]`) take the same path.
#[test]
fn count_to_for_each_replaces_unless_moved() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"x\" {{ count = 2 }}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let id = attributes(dir.path(), "null_resource.x[1]")["id"].clone();
    let write = |extra: &str| {
        let body = "resource \"null_resource\" \"x\" { for_each = toset([\"1\", \"0\"]) }";
        std::fs::write(
            dir.path().join("main.tf"),
            format!("{NULL_ONLY}\n{body}\n{extra}"),
        )
        .unwrap()
    };
    write("");
    let plan = ok(oxid(dir.path(), &["plan"]));
    for line in [
        "# null_resource.x[0] will be destroyed",
        "# null_resource.x[1] will be destroyed",
        "# null_resource.x[\"0\"] will be created",
        "# null_resource.x[\"1\"] will be created",
        "Plan: 2 to add, 0 to change, 2 to destroy.",
        "possible move: null_resource.x[1] is destroyed and null_resource.x[\"1\"] created",
    ] {
        assert!(plan.contains(line), "{line}:\n{plan}");
    }
    assert!(!plan.contains("has moved to"), "{plan}");

    write("moved {\n  from = null_resource.x[1]\n  to   = null_resource.x[\"1\"]\n}\n");
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(
        plan.contains("null_resource.x[1] has moved to null_resource.x[\"1\"]"),
        "{plan}"
    );
    assert!(
        plan.contains("1 to add, 0 to change, 1 to destroy"),
        "{plan}"
    );
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(apply.contains("1 added, 0 changed, 1 destroyed"), "{apply}");
    assert_eq!(
        state_addresses(dir.path()),
        ["null_resource.x[\"0\"]", "null_resource.x[\"1\"]"]
    );
    assert_eq!(attributes(dir.path(), "null_resource.x[\"1\"]")["id"], id);
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes"), "{plan}");
}

/// A row stored as `x[1]` whose first history entry is an import (oxid before 0.5 imported
/// numeric `for_each` keys unquoted) is not deleted when `x["1"]` is configured: plan refuses,
/// naming a moved block; a targeted plan may delete it on purpose.
#[test]
fn imported_numeric_keys_are_not_deleted_for_their_quoted_address() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"x\" {{ count = 2 }}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let conn = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
    conn.execute(
        "UPDATE resource_history SET action = 'import' WHERE address = 'null_resource.x[1]'",
        [],
    )
    .unwrap();
    std::fs::write(
        dir.path().join("main.tf"),
        format!("{NULL_ONLY}\nresource \"null_resource\" \"x\" {{ for_each = toset([\"1\"]) }}\n"),
    )
    .unwrap();
    let plan = oxid(dir.path(), &["plan"]);
    let t = text(&plan);
    assert!(!plan.status.success(), "{t}");
    assert!(
        t.contains("null_resource.x[1] was imported and null_resource.x[\"1\"] is configured"),
        "{t}"
    );
    // Named by -target, it is deleted (the count row x[0] is not imported: no refusal).
    let plan = ok(oxid(dir.path(), &["plan", "-target=null_resource.x[1]"]));
    assert!(
        plan.contains("# null_resource.x[1] will be destroyed"),
        "{plan}"
    );
}

/// A removed resource holding the id of one that is replaced is destroyed before that
/// replacement (a subnet before its VPC is replaced), and the plan shows what is destroyed.
#[test]
fn orphans_are_destroyed_before_what_they_hold_is_replaced() {
    let config = |subnet: bool| {
        format!(
            r#"{NULL_ONLY}
variable "v" {{
  type    = string
  default = "one"
}}
resource "null_resource" "vpc" {{
  triggers = {{ v = var.v }}
}}
{}
"#,
            if subnet {
                "resource \"null_resource\" \"subnet\" {\n  triggers = { vpc = null_resource.vpc.id }\n}"
            } else {
                ""
            }
        )
    };
    let dir = project(&config(true));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let subnet_id = attributes(dir.path(), "null_resource.subnet")["id"]
        .as_str()
        .unwrap()
        .to_string();

    std::fs::write(dir.path().join("main.tf"), config(false)).unwrap();
    let env = [("TF_VAR_v", "two")];
    let plan = ok(oxid_env(dir.path(), &["plan"], &env));
    assert!(
        plan.contains("null_resource.subnet will be destroyed"),
        "{plan}"
    );
    assert!(plan.contains(&subnet_id), "the orphan's attributes: {plan}");
    let apply = ok(oxid_env(dir.path(), &["apply", "--auto-approve"], &env));
    assert!(apply.contains("1 added, 0 changed, 2 destroyed"), "{apply}");
    let order: Vec<String> = query(
        dir.path(),
        "SELECT address || ' ' || action AS e FROM resource_history
         WHERE action IN ('delete', 'replace-destroy') ORDER BY rowid",
    )
    .iter()
    .map(|r| r["e"].as_str().unwrap().to_string())
    .collect();
    assert_eq!(
        order,
        [
            "null_resource.subnet delete",
            "null_resource.vpc replace-destroy"
        ]
    );
}

/// A value of another resource's sensitive attribute is masked wherever it shows: in the
/// plan, the saved plan file and `state show`.
#[test]
fn values_of_sensitive_attributes_are_masked_in_other_resources() {
    let dir = project(
        r#"
terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.2.4" }
    random = { source = "hashicorp/random", version = "3.7.2" }
  }
}
resource "random_password" "p" { length = 16 }
resource "null_resource" "b" {
  triggers = { x = random_password.p.result }
}
"#,
    );
    ok(oxid(dir.path(), &["init"]));
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    // Not known when planned, but still marked (through the reference) and saved.
    assert!(apply.contains("\"x\" = (sensitive value)"), "{apply}");
    assert_eq!(
        saved_marks(dir.path(), "null_resource.b"),
        [r#"triggers["x"]"#]
    );
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes"), "{plan}");
    let password = attributes(dir.path(), "random_password.p")["result"]
        .as_str()
        .unwrap()
        .to_string();
    let plan = ok(oxid(dir.path(), &["plan", "--out", "p.json"]));
    assert!(!plan.contains(&password), "{plan}");
    let shown = ok(oxid(dir.path(), &["state", "show", "null_resource.b"]));
    assert!(!shown.contains(&password), "{shown}");
    assert!(shown.contains("\"x\" = (sensitive value)"), "{shown}");
}

/// A removed resource whose attributes showed a sensitive variable stays masked after the
/// variable is gone too: in the plan (with `-` lines for what is destroyed), `oxid show` of
/// the saved plan and `state show`.
#[test]
fn removed_resources_keep_their_values_masked() {
    let dir = project(&format!(
        r#"{NULL_ONLY}
variable "pw" {{
  default   = "SuperSecret123"
  sensitive = true
}}
resource "null_resource" "n" {{
  triggers = {{ p = var.pw, q = "plain" }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    std::fs::write(dir.path().join("main.tf"), NULL_ONLY).unwrap();
    let plan = ok(oxid(dir.path(), &["plan", "--out", "p.json"]));
    assert!(plan.contains("will be destroyed"), "{plan}");
    assert!(!plan.contains("SuperSecret123"), "{plan}");
    assert!(plan.contains("(sensitive value)"), "{plan}");
    let shown = ok(oxid(dir.path(), &["show", "p.json"]));
    assert!(!shown.contains("SuperSecret123"), "{shown}");
    let state = ok(oxid(dir.path(), &["state", "show", "null_resource.n"]));
    assert!(!state.contains("SuperSecret123"), "{state}");
}

/// The attributes of a destroyed object, maps included, show as `-` lines.
#[test]
fn destroyed_maps_show_minus_lines() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"n\" {{\n  triggers = {{ q = \"plain\" }}\n}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    std::fs::write(dir.path().join("main.tf"), NULL_ONLY).unwrap();
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("- \"q\" = \"plain\""), "{plan}");
    assert!(!plan.contains("+ \"q\""), "{plan}");
}

/// The `sensitive_attrs` saved with the row at `address`.
fn saved_marks(dir: &Path, address: &str) -> Vec<String> {
    let rows = query(
        dir,
        &format!("SELECT sensitive_attrs FROM resources WHERE address = '{address}'"),
    );
    match &rows[0]["sensitive_attrs"] {
        serde_json::Value::String(s) => serde_json::from_str(s).unwrap(),
        v => serde_json::from_value(v.clone()).unwrap(),
    }
}

fn pw_config(value: &str, sensitive: bool) -> String {
    format!(
        r#"{NULL_ONLY}
variable "pw" {{
  default   = "{value}"
  sensitive = {sensitive}
}}
resource "null_resource" "n" {{
  triggers = {{ p = var.pw }}
}}
"#
    )
}

/// A value that becomes sensitive after its resource exists is an in-place update saving
/// the mark (as in OpenTofu), so it stays masked once the variable and resource are gone.
#[test]
fn values_that_become_sensitive_keep_their_mark() {
    let dir = project(&pw_config("HuntEr2Secret", false));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    std::fs::write(dir.path().join("main.tf"), pw_config("HuntEr2Secret", true)).unwrap();
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("will be updated in-place"), "{plan}");
    assert!(!plan.contains("HuntEr2Secret"), "{plan}");
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(apply.contains("1 changed"), "{apply}");
    assert_eq!(
        saved_marks(dir.path(), "null_resource.n"),
        [r#"triggers["p"]"#]
    );
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes"), "{plan}");

    std::fs::write(dir.path().join("main.tf"), NULL_ONLY).unwrap();
    let plan = ok(oxid(dir.path(), &["plan", "--out", "p.json"]));
    assert!(!plan.contains("HuntEr2Secret"), "{plan}");
    let shown = ok(oxid(dir.path(), &["show", "p.json"]));
    assert!(!shown.contains("HuntEr2Secret"), "{shown}");
    let state = ok(oxid(dir.path(), &["state", "show", "null_resource.n"]));
    assert!(!state.contains("HuntEr2Secret"), "{state}");
}

/// Marks are saved from the new configuration only: once a value is no longer sensitive,
/// its later changes show.
#[test]
fn marks_go_away_with_the_sensitivity() {
    let dir = project(&pw_config("HuntEr2Secret", true));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    std::fs::write(dir.path().join("main.tf"), pw_config("plainvalue1", false)).unwrap();
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(!apply.contains("HuntEr2Secret"), "{apply}");
    assert!(saved_marks(dir.path(), "null_resource.n").is_empty());
    std::fs::write(dir.path().join("main.tf"), pw_config("plainvalue2", false)).unwrap();
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("plainvalue2"), "{plan}");
}

/// A value copied into another resource's sensitive attribute after apply (here an id) does
/// not plan an update of the resource it came from: matching values cannot tell which way
/// the value flowed.
#[test]
fn values_copied_into_sensitive_attributes_plan_no_changes() {
    let dir = project(
        r#"
terraform {
  required_providers {
    null  = { source = "hashicorp/null", version = "3.2.4" }
    local = { source = "hashicorp/local", version = "2.5.2" }
  }
}
resource "null_resource" "a" {}
resource "local_sensitive_file" "f" {
  content  = null_resource.a.id
  filename = "${path.module}/f.txt"
}
"#,
    );
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes"), "{plan}");
}

/// A plain value copied into a schema-sensitive attribute stays plain at its source, in
/// other values containing it and in an output of the source: sensitivity flows from a
/// sensitive source through references, never back by matching equal values. The output
/// needs no `sensitive = true` and is stored as a plain output (on PostgreSQL a sensitive
/// one fails apply without an encryption key).
#[test]
fn values_copied_into_sensitive_attributes_stay_plain_elsewhere() {
    let dir = project(&format!(
        r#"{NULL_RANDOM_LOCAL}
resource "null_resource" "b" {{ triggers = {{ name = "oxid-q2-plain-name" }} }}
resource "local_sensitive_file" "p" {{
  content  = null_resource.b.triggers.name
  filename = "${{path.module}}/oxid-q2-plain-name.txt"
}}
output "bucket" {{ value = null_resource.b.triggers.name }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(
        plan.contains(r#""name" = "oxid-q2-plain-name""#),
        "source masked: {plan}"
    );
    assert!(
        plan.contains("/oxid-q2-plain-name.txt"),
        "value containing it masked: {plan}"
    );
    assert!(
        plan.contains(r#"bucket = "oxid-q2-plain-name""#),
        "output masked: {plan}"
    );
    // The sensitive attribute itself stays masked.
    let content_masked = |text: &str, masked: &str| {
        text.lines().any(|l| {
            l.trim_start()
                .trim_start_matches("+ ")
                .starts_with("content ")
                && l.contains(masked)
        })
    };
    assert!(content_masked(&plan, "(sensitive value)"), "{plan}");
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(
        apply.contains(r#"bucket = "oxid-q2-plain-name""#),
        "{apply}"
    );
    let rows = query(
        dir.path(),
        "SELECT sensitive FROM resource_outputs WHERE output_name = 'bucket'",
    );
    assert_eq!(rows[0]["sensitive"], serde_json::json!(0), "{rows:?}");
    let shown = ok(oxid(dir.path(), &["state", "show", "null_resource.b"]));
    assert!(shown.contains("oxid-q2-plain-name"), "{shown}");
    let shown = ok(oxid(
        dir.path(),
        &["state", "show", "local_sensitive_file.p"],
    ));
    assert!(content_masked(&shown, "(sensitive)"), "{shown}");
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes"), "{plan}");

    // An output earlier versions stored sensitive (by value) stays sensitive: masked and
    // stored so, with a note, never silently made plain.
    let conn = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
    conn.execute(
        "UPDATE resource_outputs SET sensitive = 1 WHERE output_name = 'bucket'",
        [],
    )
    .unwrap();
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes"), "{plan}");
    std::fs::write(
        dir.path().join("extra.tf"),
        "resource \"null_resource\" \"c\" {}\n",
    )
    .unwrap();
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(
        !apply.contains(r#"bucket = "oxid-q2-plain-name""#),
        "{apply}"
    );
    assert!(apply.contains("<sensitive>"), "{apply}");
    assert!(apply.contains("stays sensitive"), "{apply}");
    let rows = query(
        dir.path(),
        "SELECT sensitive FROM resource_outputs WHERE output_name = 'bucket'",
    );
    assert_eq!(rows[0]["sensitive"], serde_json::json!(1), "{rows:?}");
}

/// A resource imported from Terraform 1.5 state (no schema marks in `sensitive_attributes`)
/// shows its schema-sensitive values masked in `state show` and `history` before any apply.
#[test]
fn imported_rows_without_schema_marks_stay_masked() {
    let dir = project(&format!(
        r#"{NULL_RANDOM_LOCAL}
resource "random_password" "p" {{ length = 16 }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let password = attributes(dir.path(), "random_password.p")["result"]
        .as_str()
        .unwrap()
        .to_string();
    ok(oxid(dir.path(), &["state", "export", "-out=tf15.tfstate"]));
    let file = dir.path().join("tf15.tfstate");
    let mut state: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
    // As Terraform 1.5 saves it: no marks the provider schema gives.
    for r in state["resources"].as_array_mut().unwrap() {
        for i in r["instances"].as_array_mut().unwrap() {
            i["sensitive_attributes"] = serde_json::json!([]);
        }
    }
    std::fs::write(&file, serde_json::to_string(&state).unwrap()).unwrap();
    ok(oxid(dir.path(), &["workspace", "new", "b"]));
    // A copy of default's objects, on purpose.
    let args = ["import", "tfstate", "-allow-shared-objects", "tf15.tfstate"];
    ok(oxid(dir.path(), &args));
    let shown = ok(oxid(dir.path(), &["state", "show", "random_password.p"]));
    assert!(!shown.contains(&password), "{shown}");
    let history = ok(oxid(dir.path(), &["history", "random_password.p"]));
    assert!(history.contains("random_password.p"), "{history}");
    assert!(!history.contains(&password), "{history}");
}

/// `plan --json` marks sensitive attributes in `planned_values` as in `resource_changes`, so a
/// tool reading planned values knows which ones hold secrets.
#[test]
fn json_plan_marks_sensitive_planned_values() {
    let dir = project(&format!(
        r#"{NULL_RANDOM_LOCAL}
variable "s" {{
  default   = "HuntEr2Secret"
  sensitive = true
}}
resource "random_password" "p" {{ length = 16 }}
resource "null_resource" "n" {{ triggers = {{ s = var.s }} }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let o = oxid(dir.path(), &["plan", "--json"]);
    let stdout = String::from_utf8_lossy(&o.stdout).to_string();
    ok(o);
    let plan: serde_json::Value =
        serde_json::from_str(&stdout[stdout.find('{').unwrap()..]).unwrap();
    let planned = |address: &str| {
        plan["planned_values"]["root_module"]["resources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["address"] == address)
            .unwrap()["sensitive_values"]
            .clone()
    };
    assert_eq!(planned("random_password.p")["result"], true, "{stdout}");
    // At its path, as OpenTofu 1.11.5 writes it.
    assert_eq!(
        planned("null_resource.n")["triggers"],
        serde_json::json!({"s": true}),
        "{stdout}"
    );
}

/// A removed resource stored without marks (as `import tfstate` of Terraform 1.5 state saves
/// it) still shows its schema-sensitive attributes masked when its deletion is planned.
#[test]
fn removed_resources_without_stored_marks_stay_masked() {
    let config = |with_pw: bool| {
        format!(
            r#"{NULL_RANDOM_LOCAL}
resource "null_resource" "n" {{}}
{}
"#,
            if with_pw {
                r#"resource "random_password" "p" { length = 16 }"#
            } else {
                ""
            }
        )
    };
    let dir = project(&config(true));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let password = attributes(dir.path(), "random_password.p")["result"]
        .as_str()
        .unwrap()
        .to_string();
    let conn = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
    conn.execute(
        "UPDATE resources SET sensitive_attrs = '[]' WHERE address = 'random_password.p'",
        [],
    )
    .unwrap();
    std::fs::write(dir.path().join("main.tf"), config(false)).unwrap();
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(
        plan.contains("random_password.p will be destroyed"),
        "{plan}"
    );
    assert!(!plan.contains(&password), "{plan}");
}

/// A sensitive value not known until apply (a new random_password) does not mask the other
/// unknown values, and a stored mark on an `id` does not hide values containing that id.
#[test]
fn unknown_and_id_values_are_not_secrets() {
    let config = r#"
terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.2.4" }
    random = { source = "hashicorp/random", version = "3.7.2" }
  }
}
resource "random_password" "p" { length = 16 }
resource "null_resource" "n" {
  triggers = { x = "none-of-these" }
}
"#;
    let dir = project(config);
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    for address in ["null_resource.n", "random_password.p"] {
        let marks = saved_marks(dir.path(), address);
        assert!(!marks.contains(&"id".to_string()), "{address}: {marks:?}");
    }

    // As saved before this was fixed: random_password's id ("none") marked.
    let conn = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
    conn.execute(
        "UPDATE resources SET sensitive_attrs = '[\"bcrypt_hash\",\"id\",\"result\"]'
         WHERE address = 'random_password.p'",
        [],
    )
    .unwrap();
    let shown = ok(oxid(dir.path(), &["state", "show", "null_resource.n"]));
    assert!(shown.contains("none-of-these"), "{shown}");
    std::fs::write(
        dir.path().join("main.tf"),
        config.replace(r#"resource "random_password" "p" { length = 16 }"#, ""),
    )
    .unwrap();
    ok(oxid(dir.path(), &["plan", "--out", "p.json"]));
    let saved = std::fs::read_to_string(dir.path().join("p.json")).unwrap();
    assert!(saved.contains("none-of-these"), "{saved}");
}

const NULL_RANDOM_LOCAL: &str = r#"
terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.2.4" }
    random = { source = "hashicorp/random", version = "3.7.2" }
    local  = { source = "hashicorp/local", version = "2.5.2" }
  }
}
"#;

/// Marks follow references, as in OpenTofu: `prefix` (set from a sensitive variable) is
/// marked, the computed `id` is not, so what uses the id is not either, and the plan right
/// after apply has no changes.
#[test]
fn computed_values_of_marked_resources_plan_no_changes() {
    let dir = project(&format!(
        r#"{NULL_RANDOM_LOCAL}
variable "pw" {{
  default   = "HuntEr2Secret"
  sensitive = true
}}
resource "random_pet" "q" {{ prefix = var.pw }}
resource "null_resource" "n" {{ triggers = {{ p = random_pet.q.id }} }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert_eq!(saved_marks(dir.path(), "random_pet.q"), ["prefix"]);
    assert!(saved_marks(dir.path(), "null_resource.n").is_empty());
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes"), "{plan}");
}

/// Only the attributes whose expression references a secret are marked, not every value
/// unknown next to it; a value derived from a secret (`upper(...)`) keeps its mark for good.
#[test]
fn only_attributes_referencing_secrets_are_marked() {
    let dir = project(&format!(
        r#"{NULL_RANDOM_LOCAL}
resource "random_pet" "x" {{}}
resource "random_password" "p" {{ length = 16 }}
resource "local_file" "f" {{
  filename = "${{path.module}}/out-${{random_pet.x.id}}.txt"
  content  = random_password.p.result
}}
resource "null_resource" "a" {{ triggers = {{ x = upper(random_password.p.result) }} }}
resource "null_resource" "b" {{ triggers = {{ aid = null_resource.a.id }} }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert_eq!(
        saved_marks(dir.path(), "local_file.f"),
        ["content", "sensitive_content"]
    );
    assert_eq!(
        saved_marks(dir.path(), "null_resource.a"),
        [r#"triggers["x"]"#]
    );
    assert!(saved_marks(dir.path(), "null_resource.b").is_empty());
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes"), "{plan}");
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert_eq!(
        saved_marks(dir.path(), "null_resource.a"),
        [r#"triggers["x"]"#]
    );

    let upper = attributes(dir.path(), "null_resource.a")["triggers"]["x"]
        .as_str()
        .unwrap()
        .to_string();
    ok(oxid(dir.path(), &["plan", "--out", "p.json"]));
    let shown = ok(oxid(dir.path(), &["show", "p.json"]));
    assert!(!shown.contains(&upper), "{shown}");
    let shown = ok(oxid(dir.path(), &["state", "show", "null_resource.a"]));
    assert!(!shown.contains(&upper), "{shown}");
}

/// `-target` warns that the run may leave changes out, as Terraform's "Resource targeting is
/// in effect"; a run without it does not.
#[test]
fn target_warns_that_targeting_is_in_effect() {
    let dir = project(&format!(
        r#"{NULL_ONLY}
resource "null_resource" "a" {{}}
resource "null_resource" "b" {{}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(!plan.contains("targeting is in effect"), "{plan}");
    for args in [
        &["plan", "-target=null_resource.a"][..],
        &["apply", "-auto-approve", "-target=null_resource.a"],
    ] {
        let out = ok(oxid(dir.path(), args));
        assert!(out.contains("Resource targeting is in effect"), "{out}");
    }
}

/// Apply progress counts the resources it changes: the first completion is [1/N], and
/// unchanged resources and outputs count for nothing.
#[test]
fn progress_counters_count_changed_resources_only() {
    let config = |third: bool| {
        format!(
            r#"{NULL_ONLY}
resource "null_resource" "a" {{}}
resource "null_resource" "b" {{}}
{}
output "a" {{ value = null_resource.a.id }}
"#,
            if third {
                r#"resource "null_resource" "c" {}"#
            } else {
                ""
            }
        )
    };
    let dir = project(&config(false));
    ok(oxid(dir.path(), &["init"]));
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(
        apply.contains("[1/2]") && apply.contains("[2/2]"),
        "{apply}"
    );
    std::fs::write(dir.path().join("main.tf"), config(true)).unwrap();
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(
        apply.contains("null_resource.c: Creation complete") && apply.contains("[1/1]"),
        "{apply}"
    );
}

/// Map entries that do not change show without `+` in an in-place update and in `state show`,
/// as in Terraform: they are not being added.
#[test]
fn unchanged_map_entries_show_no_plus() {
    let config = |sensitive: bool| {
        format!(
            r#"{NULL_ONLY}
variable "pw" {{
  default   = "HuntEr2Secret"
  sensitive = {sensitive}
}}
resource "null_resource" "x" {{ triggers = {{ owner = "oxid-qa", s = var.pw }} }}
"#
        )
    };
    let dir = project(&config(true));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let shown = ok(oxid(dir.path(), &["state", "show", "null_resource.x"]));
    assert!(shown.contains(r#""owner" = "oxid-qa""#), "{shown}");
    assert!(!shown.contains(r#"+ "owner""#), "{shown}");
    // Only the marks change: an in-place update with `triggers` unchanged.
    std::fs::write(dir.path().join("main.tf"), config(false)).unwrap();
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(
        plan.contains("null_resource.x will be updated in-place"),
        "{plan}"
    );
    assert!(plan.contains(r#""owner" = "oxid-qa""#), "{plan}");
    assert!(!plan.contains(r#"+ "owner""#), "{plan}");
}

/// A removed resource's secret values only mask what shows them: the resource that no longer
/// uses a sensitive variable is updated to drop its mark in the same plan, as in OpenTofu.
#[test]
fn removed_resources_do_not_keep_marks_on_others() {
    let config = |sensitive: bool, both: bool| {
        let x = r#"resource "null_resource" "x" { triggers = { p = var.pw } }"#;
        format!(
            r#"{NULL_ONLY}
variable "pw" {{
  default   = "HuntEr2Secret"
  sensitive = {sensitive}
}}
resource "null_resource" "y" {{ triggers = {{ p = var.pw }} }}
{}
"#,
            if both { x } else { "" }
        )
    };
    let dir = project(&config(true, true));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    std::fs::write(dir.path().join("main.tf"), config(false, false)).unwrap();
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(
        plan.contains("Plan: 0 to add, 1 to change, 1 to destroy."),
        "{plan}"
    );
    assert!(
        plan.contains("null_resource.y will be updated in-place"),
        "{plan}"
    );
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(saved_marks(dir.path(), "null_resource.y").is_empty());
}

/// An output referencing a sensitive value must be declared sensitive (OpenTofu's "Output
/// refers to sensitive values"), unless `nonsensitive()` lifts the mark. Sensitive outputs
/// are masked in plans, apply and the `oxid output` listing, and shown when asked for with
/// `-raw` or `--json`.
#[test]
fn outputs_referencing_secrets_must_be_sensitive() {
    // `min_lower`: the upper-cased password must differ from it.
    let body = r#"
resource "random_password" "p" {
  length    = 16
  min_lower = 1
}
output "plain" { value = nonsensitive(upper(random_password.p.result)) }
"#;
    let dir = project(&format!(
        "{NULL_RANDOM_LOCAL}{body}output \"u\" {{ value = length(random_password.p.result) }}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    for args in [&["plan"][..], &["apply", "--auto-approve"]] {
        let o = oxid(dir.path(), args);
        assert!(!o.status.success(), "{}", text(&o));
        let t = text(&o);
        assert!(
            t.contains("output \"u\": Output refers to sensitive values"),
            "{t}"
        );
        assert!(t.contains("sensitive = true"), "{t}");
    }
    assert!(state_addresses(dir.path()).is_empty());

    std::fs::write(
        dir.path().join("main.tf"),
        format!(
            "{NULL_RANDOM_LOCAL}{body}output \"u\" {{\n  value     = random_password.p.result\n  sensitive = true\n}}\n"
        ),
    )
    .unwrap();
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("+ u     = (sensitive value)"), "{plan}");
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let password = attributes(dir.path(), "random_password.p")["result"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(!apply.contains(&password), "{apply}");
    assert!(apply.contains("u     = <sensitive>"), "{apply}");
    assert!(apply.contains(&password.to_uppercase()), "{apply}");
    let listed = ok(oxid(dir.path(), &["output"]));
    assert!(
        listed.contains("u = <sensitive>") && !listed.contains(&password),
        "{listed}"
    );
    let raw = oxid(dir.path(), &["output", "-raw", "u"]);
    assert_eq!(String::from_utf8_lossy(&raw.stdout), password);
    // As `terraform output -json NAME`: the value alone (sensitive too); without a name,
    // each output with its type and sensitivity.
    let one = stdout_json(&oxid(dir.path(), &["output", "--json", "u"]));
    assert_eq!(one, serde_json::json!(password));
    let all = stdout_json(&oxid(dir.path(), &["output", "--json"]));
    assert_eq!(
        all["u"],
        serde_json::json!({"sensitive": true, "type": "string", "value": password})
    );
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(
        plan.contains("No changes") && !plan.contains(&password),
        "{plan}"
    );
}

const SECRET_VAR: &str = r#"
variable "secret" {
  type      = string
  sensitive = true
  default   = "hunter2"
}
"#;

/// Marks follow paths into objects, tuples, `for` loops and resource collections, as in
/// OpenTofu: plain parts of a value holding a secret are not secret. Saved marks are as
/// precise, and a plan right after apply has no changes.
#[test]
fn plain_parts_of_values_holding_secrets_are_not_marked() {
    let dir = project(&format!(
        r#"{NULL_RANDOM_LOCAL}{SECRET_VAR}
locals {{
  obj = {{ pw = var.secret, name = "n" }}
  lst = [var.secret, "plain"]
}}
resource "null_resource" "s" {{ triggers = {{ v = var.secret, w = "plain" }} }}
resource "null_resource" "a" {{ triggers = {{ pw = var.secret, host = "h" }} }}
resource "null_resource" "b" {{ triggers = {{ h = null_resource.a.triggers.host }} }}
resource "random_password" "pc" {{
  count  = 2
  length = 8
}}
output "o1" {{ value = local.obj.name }}
output "o2" {{ value = local.obj["name"] }}
output "o3" {{ value = local.lst[1] }}
output "o4" {{ value = try(local.obj.name, "z") }}
output "o5" {{ value = {{ for k, v in local.obj : k => v if k == "name" }} }}
output "o6" {{ value = null_resource.s.triggers.w }}
output "o7" {{ value = [for r in random_password.pc : r.id] }}
output "o8" {{ value = null_resource.b.triggers }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(apply.contains("o6 = \"plain\""), "{apply}");
    assert!(!apply.contains("hunter2"), "{apply}");
    assert_eq!(
        saved_marks(dir.path(), "null_resource.s"),
        [r#"triggers["v"]"#]
    );
    assert!(saved_marks(dir.path(), "null_resource.b").is_empty());
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes"), "{plan}");
    let shown = ok(oxid(dir.path(), &["state", "show", "null_resource.s"]));
    assert!(
        shown.contains("\"plain\"") && !shown.contains("hunter2"),
        "{shown}"
    );
}

/// What OpenTofu rejects stays rejected: a secret in either branch of a conditional, through
/// functions and templates, splats and indexes of a sensitive attribute, whole objects.
#[test]
fn outputs_deriving_from_secrets_are_still_refused() {
    let dir = project(NULL_RANDOM_LOCAL);
    ok(oxid(dir.path(), &["init"]));
    for value in [
        "var.c ? local.obj.name : var.secret",
        "var.c ? var.secret : \"x\"",
        "coalesce(local.obj.pw, \"x\")",
        "\"a${local.obj.pw}\"",
        "jsonencode(local.obj)",
        "length(var.secret)",
        "keys(var.smap)",
        "random_password.pc[*].result",
        "random_password.pc[0].result",
        "[for r in random_password.pc : r.result]",
        "merge(local.obj, {})",
        "random_password.pc[0]",
        "null_resource.s",
        "null_resource.s.triggers",
        "local.obj",
        "local.lst[0]",
        "{ for k, v in local.obj : k => v if k != \"name\" }",
    ] {
        std::fs::write(
            dir.path().join("main.tf"),
            format!(
                r#"{NULL_RANDOM_LOCAL}{SECRET_VAR}
variable "c" {{ default = true }}
variable "smap" {{
  type      = map(string)
  sensitive = true
  default   = {{ a = "x" }}
}}
locals {{
  obj = {{ pw = var.secret, name = "n" }}
  lst = [var.secret, "plain"]
}}
resource "null_resource" "s" {{ triggers = {{ v = var.secret, w = "plain" }} }}
resource "random_password" "pc" {{
  count  = 2
  length = 8
}}
output "o" {{ value = {value} }}
"#
            ),
        )
        .unwrap();
        let o = oxid(dir.path(), &["plan"]);
        let t = text(&o);
        assert!(
            !o.status.success() && t.contains("Output refers to sensitive values"),
            "{value}: {t}"
        );
    }
}

/// `each.value` carries the marks of its element of `for_each`, per instance as in OpenTofu;
/// a sensitive `for_each` value itself is refused.
#[test]
fn each_value_is_marked_per_instance() {
    let config = |for_each: &str, output: &str| {
        format!(
            r#"{NULL_ONLY}{SECRET_VAR}
variable "smap" {{
  type      = map(string)
  sensitive = true
  default   = {{ a = "x" }}
}}
locals {{
  m = {{ a = var.secret, b = "plain" }}
}}
resource "null_resource" "fe" {{
  for_each = {for_each}
  triggers = {{ v = upper(each.value) }}
}}
output "o" {{ value = {output} }}
"#
        )
    };
    let dir = project(&config("local.m", "null_resource.fe[\"a\"].triggers.v"));
    ok(oxid(dir.path(), &["init"]));
    let o = oxid(dir.path(), &["plan"]);
    let t = text(&o);
    assert!(
        !o.status.success() && t.contains("Output refers to sensitive values"),
        "{t}"
    );
    assert!(!t.contains("HUNTER2"), "{t}");

    std::fs::write(
        dir.path().join("main.tf"),
        config("local.m", "null_resource.fe[\"b\"].triggers.v"),
    )
    .unwrap();
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(!apply.contains("HUNTER2"), "{apply}");
    assert!(apply.contains("o = \"PLAIN\""), "{apply}");
    assert_eq!(
        saved_marks(dir.path(), "null_resource.fe[\"a\"]"),
        [r#"triggers["v"]"#]
    );
    assert!(saved_marks(dir.path(), "null_resource.fe[\"b\"]").is_empty());
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes"), "{plan}");

    for for_each in [
        "var.smap",
        "sensitive(local.m)",
        "tomap(var.smap)",
        "toset([var.secret, \"x\"])",
        "{ for k, v in local.m : v => k }",
    ] {
        std::fs::write(dir.path().join("main.tf"), config(for_each, "1")).unwrap();
        let o = oxid(dir.path(), &["plan"]);
        let t = text(&o);
        assert!(
            !o.status.success() && t.contains("Invalid for_each argument"),
            "{for_each}: {t}"
        );
    }
    std::fs::write(
        dir.path().join("main.tf"),
        config("merge(local.m, {})", "1"),
    )
    .unwrap();
    ok(oxid(dir.path(), &["plan"]));
}

/// State saved by 0.5.0 pre-releases marks whole attributes: read as such, it plans no
/// changes (a note says its marks will be refreshed), and apply saves the precise marks
/// without a provider call, then nothing is left to refresh.
#[test]
fn whole_attribute_marks_from_earlier_builds_update_once() {
    let dir = project(&format!(
        r#"{NULL_ONLY}{SECRET_VAR}
resource "null_resource" "s" {{ triggers = {{ v = var.secret, w = "plain" }} }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let conn = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
    conn.execute(
        "UPDATE resources SET sensitive_attrs = '[\"triggers\"]'",
        [],
    )
    .unwrap();
    drop(conn);
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(
        plan.contains("No changes") && plan.contains("saved sensitivity records"),
        "{plan}"
    );
    let o = oxid(dir.path(), &["plan", "--detailed-exitcode"]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert_eq!(
        saved_marks(dir.path(), "null_resource.s"),
        [r#"triggers["v"]"#]
    );
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(
        plan.contains("No changes") && !plan.contains("saved sensitivity"),
        "{plan}"
    );
}

/// An untyped secret, as `jsondecode` and `flatten` see it.
const UNTYPED_SECRET: &str = r#"
variable "secret" {
  sensitive = true
  default   = "s3cr3tz"
}
locals {
  parts = ["{\"", var.secret, "\": \"v\"}"]
  m     = jsondecode(join("", local.parts))
  lst   = [var.secret, "plain"]
  obj   = { pw = var.secret, name = "n" }
  users = [{ name = "alice", pw = var.secret }, { name = "bob", pw = "x" }]
  umap  = { a = { name = "alice", pw = var.secret }, b = { name = "bob", pw = "x" } }
}
"#;

/// A function given a value holding a secret marks its whole result unless it keeps
/// elements apart (`concat`, `flatten`, `values`, `lookup`, `element`), as in OpenTofu: keys,
/// lengths and `for_each` over such a result are refused, while plain elements stay plain.
#[test]
fn functions_over_secrets_mark_their_result() {
    let dir = project(NULL_ONLY);
    ok(oxid(dir.path(), &["init"]));
    let write = |body: &str| {
        std::fs::write(
            dir.path().join("main.tf"),
            format!("{NULL_ONLY}{UNTYPED_SECRET}{body}\n"),
        )
        .unwrap();
    };
    for (body, error) in [
        (
            r#"output "o" { value = [for k, v in local.m : upper(k)] }"#,
            "Output refers to sensitive values",
        ),
        (
            r#"output "o" { value = length(join("", local.lst)) }"#,
            "Output refers to sensitive values",
        ),
        (
            r#"output "o" { value = keys(local.m) }"#,
            "Output refers to sensitive values",
        ),
        (
            r#"output "o" { value = element(local.lst, 0) }"#,
            "Output refers to sensitive values",
        ),
        (
            r#"output "o" { value = lookup(local.obj, "pw") }"#,
            "Output refers to sensitive values",
        ),
        (
            r#"output "o" { value = flatten([local.lst])[0] }"#,
            "Output refers to sensitive values",
        ),
        (
            r#"output "o" { value = values(local.obj)[1] }"#,
            "Output refers to sensitive values",
        ),
        (
            r#"resource "null_resource" "x" { for_each = local.m }"#,
            "Invalid for_each argument",
        ),
    ] {
        write(body);
        let o = oxid(dir.path(), &["plan"]);
        let t = text(&o);
        assert!(!o.status.success() && t.contains(error), "{body}: {t}");
        assert!(!t.to_lowercase().contains("s3cr3tz"), "{body}: {t}");
    }
    for (body, shown) in [
        (
            r#"output "o" { value = element(local.lst, 1) }"#,
            "\"plain\"",
        ),
        (
            r#"output "o" { value = lookup(local.obj, "name") }"#,
            "\"n\"",
        ),
        (
            r#"output "o" { value = flatten([local.lst])[1] }"#,
            "\"plain\"",
        ),
        (
            r#"output "o" { value = concat(local.lst, ["a"])[2] }"#,
            "\"a\"",
        ),
        (r#"output "o" { value = length(local.lst) }"#, "2"),
    ] {
        write(body);
        let plan = ok(oxid(dir.path(), &["plan"]));
        assert!(plan.contains(&format!("+ o = {shown}")), "{body}: {plan}");
    }
    for collection in [
        "flatten([local.users])",
        "concat(local.users, [])",
        "values(local.umap)",
        "tolist(local.users)",
    ] {
        write(&format!(
            r#"resource "null_resource" "x" {{ for_each = {{ for u in {collection} : u.name => u.pw }} }}"#
        ));
        let plan = ok(oxid(dir.path(), &["plan"]));
        assert!(plan.contains("Plan: 2 to add"), "{collection}: {plan}");
        assert!(!plan.contains("s3cr3tz"), "{collection}: {plan}");
    }
}

/// A refused `for_each` key is never shown, not even in the debug log.
#[test]
fn refused_for_each_keys_are_not_logged() {
    let dir = project(NULL_ONLY);
    ok(oxid(dir.path(), &["init"]));
    for for_each in ["toset([var.secret])", "var.secret"] {
        std::fs::write(
            dir.path().join("main.tf"),
            format!(
                "{NULL_ONLY}{UNTYPED_SECRET}resource \"null_resource\" \"x\" {{ for_each = {for_each} }}\n"
            ),
        )
        .unwrap();
        let o = oxid(dir.path(), &["-v", "plan"]);
        let t = text(&o);
        assert!(
            !o.status.success() && t.contains("Invalid for_each argument"),
            "{for_each}: {t}"
        );
        assert!(!t.contains("s3cr3tz"), "{for_each}: {t}");
    }
}

/// Plans list only outputs that change, as OpenTofu does: `+` added, `~` changed, `-`
/// removed, sensitive ones masked. A plan right after apply has no changes.
#[test]
fn plans_show_only_changed_outputs() {
    let config = |outputs: &str| {
        format!(
            r#"{NULL_ONLY}{SECRET_VAR}
resource "null_resource" "r" {{}}
{outputs}
"#
        )
    };
    let dir = project(&config(
        r#"output "a" { value = "one" }
output "b" { value = "keep" }
output "c" { value = "gone" }
output "s" {
  value     = var.secret
  sensitive = true
}"#,
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes."), "{plan}");
    assert!(!plan.contains("Changes to Outputs"), "{plan}");

    std::fs::write(
        dir.path().join("main.tf"),
        config(
            r#"resource "null_resource" "n" {}
output "a" { value = "two" }
output "b" { value = "keep" }
output "d" { value = "new" }
output "u" { value = null_resource.n.id }
output "s" {
  value     = "${var.secret}x"
  sensitive = true
}"#,
        ),
    )
    .unwrap();
    let plan = ok(oxid(dir.path(), &["plan"]));
    for line in [
        "~ a = \"one\" -> \"two\"",
        "- c = \"gone\" -> null",
        "+ d = \"new\"",
        "~ s = (sensitive value)",
        "+ u = (known after apply)",
    ] {
        assert!(plan.contains(line), "{line}: {plan}");
    }
    assert!(!plan.contains(" b ") && !plan.contains("hunter2"), "{plan}");

    // Output changes alone: no resource changes, a note that apply saves them.
    std::fs::write(
        dir.path().join("main.tf"),
        config(
            r#"output "a" { value = "two" }
output "b" { value = "keep" }
output "c" { value = "gone" }
output "s" {
  value     = var.secret
  sensitive = true
}"#,
        ),
    )
    .unwrap();
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("~ a = \"one\" -> \"two\""), "{plan}");
    assert!(!plan.contains("No changes"), "{plan}");
    assert!(plan.contains("save these new output values"), "{plan}");
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(
        plan.contains("No changes.") && !plan.contains("Changes to Outputs"),
        "{plan}"
    );
}

/// The stored JSON text of output `name`.
fn stored_output(dir: &Path, name: &str) -> String {
    let conn = rusqlite::Connection::open(dir.join(".oxid/oxid.db")).unwrap();
    conn.query_row(
        "SELECT output_value FROM resource_outputs WHERE output_name = ?1",
        [name],
        |r| r.get(0),
    )
    .unwrap()
}

/// Functions OpenTofu keeps element marks apart through, and those whose result is not
/// marked: what OpenTofu shows is shown, the secret's own element is still refused.
#[test]
fn marks_follow_elements_through_list_functions() {
    let dir = project("");
    let write = |output: &str| {
        std::fs::write(
            dir.path().join("main.tf"),
            format!(
                r#"{SECRET_VAR}
locals {{
  lst = ["plain", var.secret]
  obj = {{ pw = var.secret, name = "n" }}
}}
output "o" {{ value = {output} }}
"#
            ),
        )
        .unwrap();
    };
    ok(oxid(dir.path(), &["init"]));
    for (output, shown) in [
        ("can(var.secret)", "true"),
        ("reverse(local.lst)[1]", "\"plain\""),
        ("slice(local.lst, 0, 1)", "[\n      + \"plain\",\n    ]"),
        ("zipmap([\"a\", \"b\"], local.lst)[\"a\"]", "\"plain\""),
        ("values(local.obj)[0]", "\"n\""),
        ("element(local.lst, 2)", "\"plain\""),
        ("one(slice(local.lst, 0, 1))", "\"plain\""),
    ] {
        write(output);
        let plan = ok(oxid(dir.path(), &["plan"]));
        assert!(plan.contains(&format!("+ o = {shown}")), "{output}: {plan}");
    }
    for output in [
        "reverse(local.lst)[0]",
        "slice(local.lst, 1, 2)",
        "zipmap([\"a\", \"b\"], local.lst)[\"b\"]",
        "zipmap([var.secret], [\"x\"])",
        "values(local.obj)[1]",
        "element(local.lst, 3)",
        "one(slice(local.lst, 1, 2))",
    ] {
        write(output);
        let o = oxid(dir.path(), &["plan"]);
        let t = text(&o);
        assert!(
            !o.status.success() && t.contains("Output refers to sensitive values"),
            "{output}: {t}"
        );
        assert!(!t.contains("hunter2"), "{output}: {t}");
    }
}

/// A resource with `count = 0` has no instances: a splat over it is a known empty list with
/// nothing marked, so a `for_each` over it plans no instances, as in OpenTofu.
#[test]
fn for_each_over_a_resource_without_instances_is_empty() {
    let dir = project(&format!(
        r#"{NULL_RANDOM_LOCAL}
resource "random_password" "z" {{
  count  = 0
  length = 8
}}
resource "null_resource" "x" {{
  for_each = toset(random_password.z[*].result)
}}
resource "null_resource" "y" {{
  for_each = null_resource.x
}}
resource "null_resource" "z" {{
  count = 0
}}
resource "null_resource" "w" {{
  for_each = toset(null_resource.z[*].id)
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes."), "{plan}");
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(state_addresses(dir.path()).is_empty());
}

/// Changed outputs show as OpenTofu 1.11 shows them (this block is its plan for the same
/// change): nested diffs, escaped strings, heredocs, exact big integers, a null output
/// that gets a value as added and a removed sensitive one as `-> null`.
#[test]
fn output_changes_show_as_in_opentofu() {
    let config = |outputs: &str| format!("{SECRET_VAR}{outputs}");
    let dir = project(&config(
        r#"
output "pw" {
  value     = var.secret
  sensitive = true
}
output "lst" { value = ["a", "b", "c"] }
output "m" { value = { a = "1", b = "2" } }
output "n" { value = null }
output "q" { value = "say \"hi\"" }
output "ml" { value = "l1\nl2\n" }
output "big" { value = 12345678901234567890 }
output "nested" { value = { x = [1, 2], y = { z = "q" } } }
output "gone" { value = ["g1", "g2"] }
output "long" { value = ["a", "b", "c", "d", "e", "f", "g"] }
output "lo" { value = [{ a = 1, b = 2 }, { a = 3, b = 4 }] }
"#,
    ));
    ok(oxid(dir.path(), &["init"]));
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    for shown in [
        "12345678901234567890",
        r#""say \"hi\"""#,
        "<<EOT\nl1\nl2\n\nEOT",
    ] {
        assert!(apply.contains(shown), "{shown}: {apply}");
    }
    assert_eq!(stored_output(dir.path(), "big"), "12345678901234567890");
    std::fs::write(
        dir.path().join("main.tf"),
        config(
            r#"
output "lst" { value = ["a", "x", "c", "d"] }
output "m" { value = { a = "1", b = "3", c = "4" } }
output "n" { value = "now" }
output "q" { value = "say \"bye\"" }
output "ml" { value = "l1\nl3\n" }
output "big" { value = 12345678901234567890 + 1 }
output "nested" { value = { x = [1, 3], y = { z = "r" } } }
output "new" { value = "x\ty\"z" }
output "long" { value = ["a", "b", "c", "X", "e", "f", "g"] }
output "lo" { value = [{ a = 1, b = 2 }, { a = 3, b = 5 }] }
output "obj" { value = { a = "1", "b c" = ["2"], d = {} } }
output "ml2" { value = "a\nb" }
"#,
        ),
    )
    .unwrap();
    let plan = ok(oxid(dir.path(), &["plan"]));
    let tofu = r#"Changes to Outputs:
  ~ big    = 12345678901234567890 -> 12345678901234567891
  - gone   = [
      - "g1",
      - "g2",
    ] -> null
  ~ lo     = [
        {
            a = 1
            b = 2
        },
      ~ {
          ~ b = 4 -> 5
            # (1 unchanged attribute hidden)
        },
    ]
  ~ long   = [
        # (2 unchanged elements hidden)
        "c",
      - "d",
      + "X",
        "e",
        # (2 unchanged elements hidden)
    ]
  ~ lst    = [
        "a",
      - "b",
      + "x",
        "c",
      + "d",
    ]
  ~ m      = {
      ~ b = "2" -> "3"
      + c = "4"
        # (1 unchanged attribute hidden)
    }
  ~ ml     = <<-EOT
        l1
      - l2
      + l3
    EOT
  + ml2    = <<-EOT
        a
        b
    EOT
  + n      = "now"
  ~ nested = {
      ~ x = [
            1,
          - 2,
          + 3,
        ]
      ~ y = {
          ~ z = "q" -> "r"
        }
    }
  + new    = "x\ty\"z"
  + obj    = {
      + a     = "1"
      + "b c" = [
          + "2",
        ]
      + d     = {}
    }
  - pw     = (sensitive value) -> null
  ~ q      = "say \"hi\"" -> "say \"bye\""
"#;
    assert!(plan.contains(tofu), "{plan}");
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert_eq!(stored_output(dir.path(), "big"), "12345678901234567891");
}

/// Output changes alone are saved only once confirmed, as in OpenTofu: anything but `yes`
/// (here: no input) writes nothing and fails with "Apply cancelled." (exit 1).
#[test]
fn apply_asks_before_saving_output_changes() {
    let dir = project(r#"output "v" { value = "one" }"#);
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    std::fs::write(
        dir.path().join("main.tf"),
        r#"output "v" { value = "two" }"#,
    )
    .unwrap();
    let o = oxid(dir.path(), &["apply"]);
    let apply = text(&o);
    assert_eq!(o.status.code(), Some(1), "{apply}");
    assert!(apply.contains("Apply cancelled."), "{apply}");
    assert_eq!(stored_output(dir.path(), "v"), "\"one\"");
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert_eq!(stored_output(dir.path(), "v"), "\"two\"");
}

/// Every command that expands `for_each` refuses one made from a secret before showing a
/// key.
#[test]
fn commands_never_show_for_each_keys_made_from_secrets() {
    let dir = project(&format!(
        r#"{NULL_ONLY}{SECRET_VAR}
resource "null_resource" "x" {{
  for_each = toset([var.secret])
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    for args in [&["graph"][..], &["drift"]] {
        let o = oxid(dir.path(), args);
        let t = text(&o);
        assert!(
            !o.status.success() && t.contains("Invalid for_each argument"),
            "{args:?}: {t}"
        );
        assert!(!t.contains("hunter2"), "{args:?}: {t}");
    }
}

/// A data source depending on a resource with changes pending is read during apply, as in
/// OpenTofu, even when its arguments are known; dependents get its value, and the plan
/// right after apply has no changes.
#[test]
fn data_sources_depending_on_pending_changes_are_read_during_apply() {
    let dir = project(&format!(
        r#"{NULL_RANDOM_LOCAL}
resource "local_file" "f" {{
  filename = "${{path.module}}/f.txt"
  content  = "hello"
}}
data "local_file" "r" {{
  filename = local_file.f.filename
}}
resource "null_resource" "u" {{
  triggers = {{ c = data.local_file.r.content }}
}}
output "c" {{ value = data.local_file.r.content }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(
        plan.contains("data.local_file.r will be read during apply"),
        "{plan}"
    );
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(apply.contains("c = \"hello\""), "{apply}");
    assert_eq!(
        attributes(dir.path(), "null_resource.u")["triggers"]["c"],
        "hello"
    );
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes."), "{plan}");
}

/// A data source whose only pending dependency is a data source read during apply is read
/// during the plan, as in OpenTofu 1.11 (`b`); unknown arguments still defer it (`e`).
#[test]
fn data_sources_depending_only_on_deferred_data_sources_are_read_during_plan() {
    let dir = project(&format!(
        r#"{NULL_RANDOM_LOCAL}
resource "local_file" "f" {{
  filename = "${{path.module}}/f.txt"
  content  = "static.txt"
}}
data "local_file" "a" {{
  filename = local_file.f.filename
}}
data "local_file" "b" {{
  filename   = "${{path.module}}/static.txt"
  depends_on = [data.local_file.a]
}}
data "local_file" "e" {{
  filename = "${{path.module}}/${{data.local_file.a.content}}"
}}
"#
    ));
    std::fs::write(dir.path().join("static.txt"), "s").unwrap();
    ok(oxid(dir.path(), &["init"]));
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("data.local_file.b: Read complete"), "{plan}");
    assert!(!plan.contains("data.local_file.b will be read"), "{plan}");
    assert!(
        plan.contains("data.local_file.a will be read during apply"),
        "{plan}"
    );
    assert!(
        plan.contains("data.local_file.e will be read during apply"),
        "{plan}"
    );
}

/// A pending change defers a data source's read only through `depends_on` and the managed
/// resources its own arguments name, as OpenTofu's `forcePlanReadData` decides it: one that
/// reaches the resource through a local or a module variable is read at plan (checked with
/// `tofu plan`: `direct` deferred, the others read).
#[test]
fn data_sources_reaching_pending_changes_through_locals_are_read_during_plan() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("m")).unwrap();
    std::fs::write(dir.path().join("x.txt"), "hi").unwrap();
    std::fs::write(
        dir.path().join("m/main.tf"),
        r#"variable "v" {}
data "local_file" "via_var" {
  filename = "${path.root}/${var.v}.txt"
}
resource "terraform_data" "own" {
  input = var.v
}
data "local_file" "direct" {
  filename = "${path.root}/${terraform_data.own.input}.txt"
}
"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("main.tf"),
        format!(
            r#"{NULL_RANDOM_LOCAL}
resource "terraform_data" "t" {{
  input = "x"
}}
locals {{
  v = terraform_data.t.input
}}
data "local_file" "via_local" {{
  filename = "${{path.module}}/${{local.v}}.txt"
}}
data "local_file" "direct" {{
  filename = "${{path.module}}/${{terraform_data.t.input}}.txt"
}}
module "m" {{
  source = "./m"
  v      = terraform_data.t.input
}}
"#
        ),
    )
    .unwrap();
    ok(oxid(dir.path(), &["init"]));
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(
        plan.contains("data.local_file.via_local: Read complete"),
        "{plan}"
    );
    assert!(
        plan.contains("module.m.data.local_file.via_var: Read complete"),
        "{plan}"
    );
    for direct in ["data.local_file.direct", "module.m.data.local_file.direct"] {
        assert!(
            plan.contains(&format!("{direct} will be read during apply")),
            "{plan}"
        );
    }
}

/// A provider's log lines that oxid shows (local's `ERROR Response contains error
/// diagnostic`) are colored as the rest of the output: not with `NO_COLOR` (which `oxid`
/// sets here) or `-no-color`, even when `CLICOLOR_FORCE` would color.
#[test]
fn provider_log_lines_honor_no_color() {
    let dir = project(&format!(
        r#"{NULL_RANDOM_LOCAL}
data "local_file" "missing" {{
  filename = "${{path.module}}/missing.txt"
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let stderr = |o: Output| String::from_utf8_lossy(&o.stderr).into_owned();
    let plain = stderr(oxid(dir.path(), &["plan"]));
    assert!(
        plain.contains("Response contains error diagnostic"),
        "{plain}"
    );
    assert!(!plain.contains('\u{1b}'), "{plain:?}");
    let forced = [("CLICOLOR_FORCE", "1")];
    let colored = stderr(oxid_env(dir.path(), &["plan"], &forced));
    assert!(colored.contains("\u{1b}["), "{colored:?}");
    let no_color = stderr(oxid_env(dir.path(), &["plan", "-no-color"], &forced));
    assert!(
        no_color.contains("Response contains error diagnostic"),
        "{no_color}"
    );
    assert!(!no_color.contains('\u{1b}'), "{no_color:?}");
}

/// A targeted apply skips outputs that depend on something untargeted, as the plan does
/// and as OpenTofu does, instead of failing on them.
#[test]
fn targeted_apply_skips_outputs_depending_on_untargeted_data_sources() {
    let dir = project(&format!(
        r#"{NULL_RANDOM_LOCAL}
resource "null_resource" "noop" {{}}
resource "local_file" "f" {{
  filename = "${{path.module}}/f.txt"
  content  = "x"
}}
data "local_file" "d" {{
  filename = local_file.f.filename
}}
output "c" {{ value = data.local_file.d.content }}
output "n" {{ value = null_resource.noop.id }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let apply = ok(oxid(
        dir.path(),
        &["apply", "--auto-approve", "-t", "null_resource.noop"],
    ));
    assert!(apply.contains("n = \""), "{apply}");
    assert!(!apply.contains("c = "), "{apply}");
    // The skipped data source is not read, so no "Reading..." for it.
    assert!(!apply.contains("data.local_file.d"), "{apply}");
    assert_eq!(state_addresses(dir.path()), ["null_resource.noop"]);
}

/// `drift` knows a `count = 0` resource has no values, as plan does: a `for_each` over a
/// splat of its sensitive attribute is empty, not refused.
#[test]
fn drift_allows_for_each_over_a_resource_without_instances() {
    let dir = project(&format!(
        r#"{NULL_ONLY}{SECRET_VAR}
resource "null_resource" "z" {{
  count    = 0
  triggers = {{ s = var.secret }}
}}
resource "null_resource" "ok" {{
  for_each = toset(null_resource.z[*].triggers.s)
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    // Expanded as plan expands it: `ok` has no instances (`z` has none), so there is no
    // drift (exit 0); before T6 drift reported the whole resource as new.
    let o = oxid(dir.path(), &["drift"]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
}

/// A provider that crashes mid-call fails the apply (OpenTofu: "Plugin did not respond")
/// instead of waiting forever; random 3.7.2 panics with "invalid argument to Intn".
#[test]
fn provider_crash_fails_the_apply_instead_of_hanging() {
    let dir = project(
        r#"
terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "3.7.2" }
  }
}
resource "random_integer" "r" {
  min = -9223372036854775807
  max = 9223372036854775807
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
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if std::time::Instant::now() > deadline {
            child.kill().unwrap();
            panic!("apply still running 60s after the provider crashed");
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
    };
    assert!(!status.success());
}

/// Output display as in OpenTofu 1.11.5: a removed null map entry is `- w = null`, numbers
/// show all digits, and `oxid output` quotes and escapes strings.
#[test]
fn output_values_display_as_opentofu() {
    let config = |v: &str| {
        format!(
            r#"variable "v" {{
  default = {v}
}}
output "m" {{
  value = var.v == 1 ? tomap({{ w = null, x = "1" }}) : tomap({{ x = "2" }})
}}
output "q" {{ value = "say \"hi\"" }}
output "big" {{ value = 1e20 }}
"#
        )
    };
    let dir = project(&config("1"));
    ok(oxid(dir.path(), &["init"]));
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(apply.contains("big = 100000000000000000000\n"), "{apply}");
    let listed = ok(oxid(dir.path(), &["output"]));
    assert!(listed.contains("q = \"say \\\"hi\\\"\"\n"), "{listed}");
    assert!(listed.contains("big = 100000000000000000000\n"), "{listed}");
    let q = ok(oxid(dir.path(), &["output", "q"]));
    assert!(q.contains("\"say \\\"hi\\\"\"\n"), "{q}");
    std::fs::write(dir.path().join("main.tf"), config("2")).unwrap();
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("      - w = null\n"), "{plan}");
    assert!(!plan.contains("null -> null"), "{plan}");
}

/// Nothing else on the machine can reach a running provider (which holds cloud
/// credentials) through oxid: oxid listens on no TCP port during a run.
#[test]
fn provider_is_not_reachable_through_a_tcp_listener() {
    use std::io::{BufRead, BufReader};

    let dir = project(
        r#"
terraform {
  required_providers {
    time = { source = "hashicorp/time", version = "0.13.1" }
  }
}
resource "time_sleep" "s" { create_duration = "3s" }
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
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let stdout = child.stdout.take().unwrap();
    // Keep reading to the end: a closed pipe would kill oxid with SIGPIPE.
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines() {
            if line.unwrap().contains("time_sleep.s: Creating") {
                let _ = tx.send(());
            }
        }
    });
    rx.recv_timeout(std::time::Duration::from_secs(60))
        .expect("apply never started time_sleep.s");
    // oxid's own listening TCP sockets (the provider's, on Windows behind mutual TLS, are
    // not oxid's): lsof, or netstat's PID column on Windows.
    #[cfg(unix)]
    let listening = {
        let lsof = Command::new("lsof")
            .args(["-a", "-n", "-P", "-iTCP", "-sTCP:LISTEN", "-p"])
            .arg(child.id().to_string())
            .output()
            .expect("lsof");
        String::from_utf8_lossy(&lsof.stdout).to_string()
    };
    #[cfg(windows)]
    let listening = {
        let netstat = Command::new("netstat")
            .args(["-ano", "-p", "TCP"])
            .output()
            .expect("netstat");
        let pid = child.id().to_string();
        String::from_utf8_lossy(&netstat.stdout)
            .lines()
            .filter(|l| {
                l.contains("LISTENING") && l.split_whitespace().last() == Some(pid.as_str())
            })
            .collect::<Vec<_>>()
            .join("\n")
    };
    let status = child.wait().unwrap();
    reader.join().unwrap();
    assert!(
        listening.trim().is_empty(),
        "oxid listens on TCP:\n{listening}"
    );
    assert!(status.success());
}

/// An unchanged force-new attribute next to a changed in-place one plans an update, not a
/// replacement; changing the force-new one replaces and marks only it.
#[test]
fn unchanged_force_new_attribute_does_not_force_replacement() {
    let config = |duration: &str, trigger: &str| {
        format!(
            r#"
terraform {{
  required_providers {{
    time = {{ source = "hashicorp/time", version = "0.13.1" }}
  }}
}}
resource "time_sleep" "s" {{
  create_duration = "{duration}"
  triggers        = {{ k = "{trigger}" }}
}}
"#
        )
    };
    let dir = project(&config("1s", "a"));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));

    std::fs::write(dir.path().join("main.tf"), config("2s", "a")).unwrap();
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(
        plan.contains("time_sleep.s will be updated in-place"),
        "{plan}"
    );
    assert!(!plan.contains("forces replacement"), "{plan}");
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(!apply.contains("Destroying"), "{apply}");

    std::fs::write(dir.path().join("main.tf"), config("3s", "b")).unwrap();
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("must be replaced"), "{plan}");
    // The map's marker is on its opening brace, as OpenTofu shows it.
    let marked: Vec<&str> = plan
        .lines()
        .filter(|l| l.contains("# forces replacement"))
        .collect();
    assert_eq!(
        marked,
        ["      ~ triggers        = { # forces replacement"],
        "{plan}"
    );
}

/// Replacement markers as OpenTofu 1.11.5 prints them: none on `terraform_data`'s dynamic
/// `triggers_replace`, and on both sides of a value becoming unknown (`time_static.rfc3339`).
#[test]
fn replacement_markers_match_opentofu() {
    let config = |t: &str| {
        format!(
            r#"
terraform {{
  required_providers {{
    time = {{ source = "hashicorp/time", version = "0.13.1" }}
  }}
}}
resource "terraform_data" "r" {{
  triggers_replace = "{t}"
  input            = {{ k = "v" }}
}}
resource "time_static" "s" {{
  triggers = {{ k = "{t}" }}
}}
"#
        )
    };
    let dir = project(&config("a"));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    std::fs::write(dir.path().join("main.tf"), config("b")).unwrap();
    let plan = ok(oxid(dir.path(), &["plan"]));
    // `terraform_data.r`'s block, but for its random `id`, as OpenTofu prints it.
    let block: Vec<&str> = (plan.lines())
        .skip_while(|l| !l.contains("# terraform_data.r must be replaced"))
        .take_while(|l| *l != "    }")
        .filter(|l| !l.starts_with("      ~ id "))
        .collect();
    assert_eq!(
        block.join("\n"),
        r#"  # terraform_data.r must be replaced
-/+ resource "terraform_data" "r" {
      ~ output           = {
          - k = "v"
        } -> (known after apply)
      ~ triggers_replace = "a" -> "b"
        # (1 unchanged attribute hidden)"#,
        "{plan}"
    );
    let marked: Vec<&str> = (plan.lines())
        .filter(|l| l.contains("# forces replacement"))
        .collect();
    assert_eq!(marked.len(), 2, "{plan}");
    assert!(
        marked[0].starts_with("      ~ rfc3339  = \"")
            && marked[0]
                .ends_with("\" # forces replacement -> (known after apply) # forces replacement"),
        "{plan}"
    );
    assert_eq!(
        marked[1], "      ~ triggers = { # forces replacement",
        "{plan}"
    );
}

// ─── Docs audit regressions ─────────────────────────────────────────────────

/// `oxid` with `input` on stdin.
fn oxid_input(dir: &Path, args: &[&str], input: &str) -> Output {
    use std::io::Write;
    let mut child = Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    child.wait_with_output().unwrap()
}

#[track_caller]
fn stdout_json(o: &Output) -> serde_json::Value {
    let stdout = String::from_utf8_lossy(&o.stdout);
    assert!(o.status.success(), "command failed:\n{}", text(o));
    serde_json::from_str(&stdout).unwrap_or_else(|e| panic!("stdout is not JSON ({e}):\n{stdout}"))
}

/// With `--json` (`-f json`), stdout holds only the JSON document; progress goes to stderr.
#[test]
fn json_commands_print_only_json_on_stdout() {
    let dir = project(&format!(
        r#"{NULL_ONLY}
resource "null_resource" "a" {{}}
output "id" {{ value = null_resource.a.id }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let plan = oxid(dir.path(), &["plan", "--json", "--out", "p.json"]);
    stdout_json(&plan);
    let stderr = String::from_utf8_lossy(&plan.stderr);
    assert!(stderr.contains("Refreshing state"), "{stderr}");
    stdout_json(&oxid(dir.path(), &["show", "--json", "p.json"]));
    stdout_json(&oxid(dir.path(), &["output", "--json"]));
    stdout_json(&oxid(
        dir.path(),
        &["query", "SELECT address FROM resources", "-f", "json"],
    ));
    stdout_json(&oxid(dir.path(), &["history", "null_resource.a", "--json"]));
}

/// Output `precondition` blocks are checked, as in OpenTofu: a false one fails the plan with
/// its error_message; one not known until apply is checked by apply.
#[test]
fn output_preconditions_are_checked() {
    let dir = project(&format!(
        r#"{NULL_ONLY}
variable "v" {{ default = 1 }}
resource "null_resource" "a" {{}}
output "id" {{
  value = null_resource.a.id
  precondition {{
    condition     = null_resource.a.id != ""
    error_message = "id is empty"
  }}
}}
output "p" {{
  value = var.v
  precondition {{
    condition     = var.v > 5
    error_message = "v must exceed 5"
  }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let o = oxid(dir.path(), &["plan"]);
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(t.contains("precondition failed: v must exceed 5"), "{t}");
    ok(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("TF_VAR_v", "6")],
    ));

    // The same in .tf.json, where a check block is read too.
    let json = tempfile::tempdir().unwrap();
    std::fs::write(
        json.path().join("main.tf.json"),
        r#"{"variable": {"v": {"default": 1}},
            "output": {"p": {"value": "${var.v}",
              "precondition": [{"condition": "${var.v > 5}", "error_message": "v must exceed 5"}]}}}"#,
    )
    .unwrap();
    ok(oxid(json.path(), &["init"]));
    let o = oxid(json.path(), &["plan"]);
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(t.contains("precondition failed: v must exceed 5"), "{t}");
    std::fs::write(
        json.path().join("check.tf.json"),
        r#"{"check": {"c": {"assert": [{"condition": "${true}", "error_message": "x"}]}}}"#,
    )
    .unwrap();
    // An assertion that refers to nothing is OpenTofu's error.
    let t = text(&oxid(json.path(), &["validate"]));
    assert!(t.contains("Invalid assert expression"), "{t}");
    std::fs::write(
        json.path().join("check.tf.json"),
        r#"{"check": {"c": {"assert": [{"condition": "${var.v > 0}", "error_message": "x"}]}}}"#,
    )
    .unwrap();
    ok(oxid(json.path(), &["validate"]));
}

/// `required_version` names Terraform/OpenTofu versions; oxid warns when it excludes the
/// OpenTofu release it follows instead of ignoring it.
#[test]
fn required_version_is_reported() {
    let dir = project("terraform {\n  required_version = \">= 99.0\"\n}\n");
    let t = ok(oxid(dir.path(), &["validate"]));
    assert!(t.contains("warning: required_version = \">= 99.0\""), "{t}");
    let dir = project("terraform {\n  required_version = \">= 1.5, < 2.0\"\n}\n");
    let t = ok(oxid(dir.path(), &["validate"]));
    assert!(!t.contains("required_version"), "{t}");
}

/// `workspace select` applies to the commands that follow.
#[test]
fn selected_workspace_is_used() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["workspace", "new", "dev"]));
    ok(oxid(dir.path(), &["workspace", "select", "dev"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let list = ok(oxid(dir.path(), &["workspace", "list"]));
    assert!(list.contains("* dev"), "{list}");
    assert!(ok(oxid(dir.path(), &["state", "list"])).contains("null_resource.a"));
    let t = text(&oxid(dir.path(), &["workspace", "delete", "dev"]));
    assert!(t.contains("active workspace"), "{t}");
    ok(oxid(dir.path(), &["workspace", "select", "default"]));
    assert!(!ok(oxid(dir.path(), &["state", "list"])).contains("null_resource.a"));
    let rows = query(
        dir.path(),
        "SELECT w.name FROM resources r JOIN workspaces w ON w.id = r.workspace_id",
    );
    assert_eq!(rows, vec![serde_json::json!({"name": "dev"})]);
}

/// `drift` lists a resource deleted outside oxid once and exits 2 when it finds drift.
#[test]
fn drift_lists_deleted_resource_once_and_exits_2() {
    let dir = project(
        r#"
terraform {
  required_providers {
    local = { source = "hashicorp/local", version = "2.5.2" }
  }
}
resource "local_file" "f" {
  filename = "${path.module}/f.txt"
  content  = "x"
}
"#,
    );
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let o = oxid(dir.path(), &["drift"]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
    std::fs::remove_file(dir.path().join("f.txt")).unwrap();
    let o = oxid(dir.path(), &["drift"]);
    let t = text(&o);
    assert_eq!(o.status.code(), Some(2), "{t}");
    assert_eq!(t.matches("local_file.f").count(), 1, "{t}");
    assert!(t.contains("(1 issue)"), "{t}");
}

/// `drift` of a state imported from OpenTofu skips its data sources, as plan does: no
/// "in state but not in config", no read of a data source as a managed resource.
#[test]
fn drift_skips_imported_data_sources() {
    let dir = project(
        "data \"terraform_remote_state\" \"p\" {\n  backend = \"local\"\n  config  = { path = \"p.tfstate\" }\n}\nresource \"terraform_data\" \"a\" {\n  input = data.terraform_remote_state.p.outputs.v\n}\n",
    );
    let producer = r#"{"version":4,"terraform_version":"1.11.5","serial":1,"lineage":"aaaa","outputs":{"v":{"value":"x","type":"string"}},"resources":[]}"#;
    std::fs::write(dir.path().join("p.tfstate"), producer).unwrap();
    // As OpenTofu 1.11.5 wrote it for this configuration.
    let state = r#"{"version":4,"terraform_version":"1.11.5","serial":1,"lineage":"b77adbd0-cc6f-f079-816d-a3dd15452e7e","outputs":{},"resources":[{"mode":"data","type":"terraform_remote_state","name":"p","provider":"provider[\"terraform.io/builtin/terraform\"]","instances":[{"schema_version":0,"attributes":{"backend":"local","config":{"value":{"path":"p.tfstate"},"type":["object",{"path":"string"}]},"defaults":null,"outputs":{"value":{"v":"x"},"type":["object",{"v":"string"}]},"workspace":null},"sensitive_attributes":[]}]},{"mode":"managed","type":"terraform_data","name":"a","provider":"provider[\"terraform.io/builtin/terraform\"]","instances":[{"schema_version":0,"attributes":{"id":"0f174dcf-5e88-e116-351b-c20b390ec795","input":{"value":"x","type":"string"},"output":{"value":"x","type":"string"},"triggers_replace":null},"sensitive_attributes":[],"dependencies":["data.terraform_remote_state.p"]}]}],"check_results":null}"#;
    std::fs::write(dir.path().join("terraform.tfstate"), state).unwrap();
    ok(oxid(dir.path(), &["init"]));
    let o = oxid(dir.path(), &["drift"]);
    let t = text(&o);
    assert_eq!(o.status.code(), Some(0), "{t}");
    assert!(!t.contains("data.terraform_remote_state.p"), "{t}");
}

/// `watch` reads `elapsed_seconds`, as Terraform and OpenTofu write it.
#[test]
fn watch_reads_elapsed_seconds() {
    let fixture = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/watch/tofu-1.11.5-apply.jsonl"),
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let t = ok(oxid_input(dir.path(), &["watch"], &fixture));
    assert!(t.contains("time_sleep.wait: Complete after 2.0s"), "{t}");
    // Planned, then applied: still one resource
    assert!(t.contains("Watched 1 resource(s)"), "{t}");
}

/// `-c` takes a single file as well as a directory, and a stray .yaml next to .tf files is
/// not read.
#[test]
fn config_file_and_stray_yaml() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{}}\n"
    ));
    std::fs::write(dir.path().join("docker-compose.yaml"), "services: {}\n").unwrap();
    ok(oxid(dir.path(), &["validate"]));
    let o = Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir.path())
        .args(["-c", "main.tf", "validate"])
        .env("NO_COLOR", "1")
        .output()
        .unwrap();
    ok(o);
}

/// `state unlock` says when there was no lock; `state list --filter` takes a bare type and
/// refuses filters it does not know.
#[test]
fn state_unlock_and_list_filter() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let t = ok(oxid(dir.path(), &["state", "unlock", "null_resource.a"]));
    assert!(t.contains("No lock on null_resource.a"), "{t}");
    assert!(!t.contains("Released"), "{t}");
    for f in ["null_resource", "type=null_resource"] {
        let t = ok(oxid(dir.path(), &["state", "list", "--filter", f]));
        assert!(t.contains("null_resource.a"), "{f}: {t}");
    }
    let t = ok(oxid(
        dir.path(),
        &["state", "list", "--filter", "random_pet"],
    ));
    assert!(!t.contains("null_resource.a"), "{t}");
    let o = oxid(dir.path(), &["state", "list", "--filter", "kind=null"]);
    assert!(!o.status.success(), "{}", text(&o));
}

/// `providers` lists the required providers with their source and locked version.
#[test]
fn providers_lists_required_with_locked_versions() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{}}\n"
    ));
    let t = ok(oxid(dir.path(), &["providers"]));
    assert!(t.contains("registry.terraform.io/hashicorp/null"), "{t}");
    assert!(t.contains("not installed"), "{t}");
    ok(oxid(dir.path(), &["init"]));
    let t = ok(oxid(dir.path(), &["providers"]));
    assert!(
        t.contains("registry.terraform.io/hashicorp/null (3.2.4) locked 3.2.4"),
        "{t}"
    );
}

/// Declining the apply prompt fails with "Apply cancelled." (exit 1), as in OpenTofu;
/// `plan --detailed-exitcode` exits 2 on changes; Terraform's single-dash flags work.
#[test]
fn apply_cancel_detailed_exitcode_and_single_dash_flags() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{}}\nresource \"null_resource\" \"b\" {{}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    let o = oxid_input(dir.path(), &["apply"], "no\n");
    let t = text(&o);
    assert_eq!(o.status.code(), Some(1), "{t}");
    assert!(t.contains("Apply cancelled."), "{t}");
    let o = oxid(dir.path(), &["plan", "--detailed-exitcode"]);
    let t = text(&o);
    assert_eq!(o.status.code(), Some(2), "{t}");
    assert!(t.contains("2 to add"), "{t}");
    ok(oxid(
        dir.path(),
        &["apply", "-auto-approve", "-target=null_resource.a"],
    ));
    assert_eq!(state_addresses(dir.path()), vec!["null_resource.a"]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    let o = oxid(
        dir.path(),
        &["plan", "-refresh=false", "-detailed-exitcode"],
    );
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));
}

/// What `tofu init` 1.11.5 writes for `hashicorp/null` 3.2.4.
const OPENTOFU_LOCK: &str = r#"# This file is maintained automatically by "tofu init".
# Manual edits may be lost in future updates.

provider "registry.opentofu.org/hashicorp/null" {
  version     = "3.2.4"
  constraints = "3.2.4"
  hashes = [
    "h1:i+WKhUHL2REY5EGmiHjfUljJB8UKZ9QdhdM5uTeUhC4=",
    "zh:1769783386610bed8bb1e861a119fe25058be41895e3996d9216dd6bb8a7aee3",
    "zh:32c62a9387ad0b861b5262b41c5e9ed6e940eda729c2a0e58100e6629af27ddb",
    "zh:339bf8c2f9733fce068eb6d5612701144c752425cebeafab36563a16be460fb2",
    "zh:36731f23343aee12a7e078067a98644c0126714c4fe9ac930eecb0f2361788c4",
    "zh:3d106c7e32a929e2843f732625a582e562ff09120021e510a51a6f5d01175b8d",
    "zh:74bcb3567708171ad83b234b92c9d63ab441ef882b770b0210c2b14fdbe3b1b6",
    "zh:90b55bdbffa35df9204282251059e62c178b0ac7035958b93a647839643c0072",
    "zh:ae24c0e5adc692b8f94cb23a000f91a316070fdc19418578dcf2134ff57cf447",
    "zh:b5c10d4ad860c4c21273203d1de6d2f0286845edf1c64319fa2362df526b5f58",
    "zh:e05bbd88e82e1d6234988c85db62fd66f11502645838fff594a2ec25352ecd80",
  ]
}
"#;

/// State OpenTofu 1.11.5 wrote for `null_resource.a`, with the provider under `host`.
fn opentofu_state(host: &str) -> String {
    format!(
        r#"{{"version":4,"terraform_version":"1.11.5","serial":1,"lineage":"f99b44b1-87af-8139-451e-8ed2ccec4606","outputs":{{}},"resources":[{{"mode":"managed","type":"null_resource","name":"a","provider":"provider[\"{host}/hashicorp/null\"]","instances":[{{"schema_version":0,"attributes":{{"id":"7650260939235291581","triggers":null}},"sensitive_attributes":[]}}]}}],"check_results":null}}"#
    )
}

/// `oxid init` on a project OpenTofu applied keeps using registry.opentofu.org for hostless
/// sources, so the lock file gains no registry.terraform.io entry OpenTofu has no package for;
/// imported rows keep their provider.
#[test]
fn init_keeps_opentofu_lock_file_usable_and_shows_imported_providers() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{}}\n"
    ));
    std::fs::write(dir.path().join(".terraform.lock.hcl"), OPENTOFU_LOCK).unwrap();
    std::fs::write(
        dir.path().join("terraform.tfstate"),
        opentofu_state("registry.opentofu.org"),
    )
    .unwrap();
    // The provider the state records is the configured one: listed and counted once.
    let init = ok(oxid(dir.path(), &["init"]));
    let listed = (init.lines())
        .filter(|l| {
            (l.starts_with("  + ") || l.starts_with("  - ")) && l.contains("hashicorp/null")
        })
        .count();
    assert_eq!(listed, 1, "{init}");
    let counts = ["Downloaded 1 provider(s).", "Using 1 cached provider(s)."];
    assert_eq!(
        counts.iter().filter(|c| init.contains(*c)).count(),
        1,
        "{init}"
    );
    let lock = std::fs::read_to_string(dir.path().join(".terraform.lock.hcl")).unwrap();
    assert!(!lock.contains("registry.terraform.io"), "{lock}");
    assert!(lock.contains("version     = \"3.2.4\""), "{lock}");
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes."), "{plan}");

    for host in ["registry.opentofu.org", "registry.terraform.io"] {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("t.tfstate"), opentofu_state(host)).unwrap();
        ok(oxid(dir.path(), &["init"]));
        ok(oxid(dir.path(), &["import", "tfstate", "t.tfstate"]));
        let list = ok(oxid(dir.path(), &["state", "list"]));
        assert!(
            list.lines().any(|l| l == "null_resource.a"),
            "{host}: {list}"
        );
        let show = ok(oxid(dir.path(), &["state", "show", "null_resource.a"]));
        assert!(
            show.contains(&format!("{host}/hashicorp/null")),
            "{host}: {show}"
        );
    }
}

/// A row recorded under the other default registry host than the one the lock file pins (state
/// written under registry.terraform.io, an OpenTofu lock file, a hostless source) is destroyed
/// by the configured provider once its resource is removed: one provider installed, none
/// refused as not locked.
#[test]
fn an_orphan_recorded_under_the_other_registry_host_is_destroyed() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"b\" {{}}\n"
    ));
    std::fs::write(dir.path().join(".terraform.lock.hcl"), OPENTOFU_LOCK).unwrap();
    std::fs::write(
        dir.path().join("terraform.tfstate"),
        opentofu_state("registry.terraform.io"),
    )
    .unwrap();
    let init = ok(oxid(dir.path(), &["init"]));
    let listed = (init.lines())
        .filter(|l| {
            (l.starts_with("  + ") || l.starts_with("  - ")) && l.contains("hashicorp/null")
        })
        .count();
    assert_eq!(listed, 1, "{init}");
    let apply = ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    assert!(
        apply.contains("null_resource.a: Destruction complete"),
        "{apply}"
    );
    assert_eq!(state_addresses(dir.path()), vec!["null_resource.b"]);
    let lock = std::fs::read_to_string(dir.path().join(".terraform.lock.hcl")).unwrap();
    assert!(!lock.contains("registry.terraform.io"), "{lock}");
}

/// State OpenTofu applied, then a configuration naming the provider on the other default
/// registry: one provider is installed, nothing changes, and the rows (so the export) move to
/// the registry the configuration names.
/// `init` with no provider to install makes no lock file, and one with nothing to change is
/// not rewritten, as `tofu init`: a `git merge` into the directory is never blocked by a lock
/// file `init` made (before, the lock pruning wrote one every time).
#[test]
fn init_leaves_the_lock_file_alone_when_nothing_changes() {
    let dir = project("resource \"terraform_data\" \"a\" { input = 1 }\n");
    ok(oxid(dir.path(), &["init"]));
    assert!(!dir.path().join(".terraform.lock.hcl").exists());
    let config = "terraform {\n  required_providers {\n    null = { source = \"hashicorp/null\", version = \"3.2.4\" }\n  }\n}\nresource \"null_resource\" \"a\" {}\n";
    std::fs::write(dir.path().join("main.tf"), config).unwrap();
    ok(oxid(dir.path(), &["init"]));
    let lock = dir.path().join(".terraform.lock.hcl");
    let written = std::fs::metadata(&lock).unwrap().modified().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1100));
    ok(oxid(dir.path(), &["init"]));
    assert_eq!(
        std::fs::metadata(&lock).unwrap().modified().unwrap(),
        written
    );
}

#[test]
fn naming_the_other_registry_keeps_one_provider() {
    let config = |extra: &str| {
        format!(
            "terraform {{\n  required_providers {{\n    null = {{ source = \"registry.terraform.io/hashicorp/null\", version = \"3.2.4\" }}\n  }}\n}}\nresource \"null_resource\" \"a\" {{}}\n{extra}"
        )
    };
    let dir = project(&config(""));
    std::fs::write(dir.path().join(".terraform.lock.hcl"), OPENTOFU_LOCK).unwrap();
    std::fs::write(
        dir.path().join("terraform.tfstate"),
        opentofu_state("registry.opentofu.org"),
    )
    .unwrap();
    let init = ok(oxid(dir.path(), &["init"]));
    let listed: Vec<&str> = (init.lines())
        .filter(|l| {
            (l.starts_with("  + ") || l.starts_with("  - ")) && l.contains("hashicorp/null")
        })
        .collect();
    assert_eq!(listed.len(), 1, "{init}");
    assert!(listed[0].contains("registry.terraform.io"), "{init}");
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes."), "{plan}");
    std::fs::write(
        dir.path().join("main.tf"),
        config("resource \"null_resource\" \"b\" {}\n"),
    )
    .unwrap();
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    let init = ok(oxid(dir.path(), &["init"]));
    assert!(!init.contains("registry.opentofu.org"), "{init}");
    // The other host's lock entry leaves with the last row that used it, as `tofu init` drops
    // entries nothing uses.
    let lock = std::fs::read_to_string(dir.path().join(".terraform.lock.hcl")).unwrap();
    assert!(!lock.contains("registry.opentofu.org"), "{lock}");
    assert!(
        lock.contains("provider \"registry.terraform.io/hashicorp/null\""),
        "{lock}"
    );
    ok(oxid(dir.path(), &["state", "export", "-out=x.tfstate"]));
    let exported = std::fs::read_to_string(dir.path().join("x.tfstate")).unwrap();
    assert!(!exported.contains("registry.opentofu.org"), "{exported}");
    assert_eq!(
        exported
            .matches("registry.terraform.io/hashicorp/null")
            .count(),
        2,
        "{exported}"
    );
}

/// An untyped variable set by `TF_VAR_n=2` is the string "2", which `count` converts to a
/// number, as in OpenTofu; a string that is not a number is still refused.
#[test]
fn count_converts_a_numeric_string() {
    let dir = project(&format!(
        "{NULL_ONLY}\nvariable \"n\" {{}}\nresource \"null_resource\" \"a\" {{ count = var.n }}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    let plan = ok(oxid_env(dir.path(), &["plan"], &[("TF_VAR_n", "2")]));
    assert!(plan.contains("Plan: 2 to add"), "{plan}");
    let o = oxid_env(dir.path(), &["plan"], &[("TF_VAR_n", "x")]);
    assert!(!o.status.success(), "{}", text(&o));
    assert!(
        text(&o).contains("Invalid expression value: a number is required."),
        "{}",
        text(&o)
    );
}

/// Variable values, lowest to highest precedence, as in Terraform and OpenTofu 1.11: defaults,
/// `TF_VAR_*`, terraform.tfvars, terraform.tfvars.json, then *.auto.tfvars and
/// *.auto.tfvars.json together in lexical order. Expected values were checked with `tofu plan`.
#[test]
fn variable_values_follow_terraform_precedence() {
    let names = ["def", "env", "tfv", "json", "auto", "aj", "b"];
    let mut config = String::new();
    for n in names {
        config += &format!("variable \"v_{n}\" {{ default = \"default\" }}\n");
    }
    config +=
        "variable \"t\" {}\nvariable \"nn\" {\n  default  = \"decl\"\n  nullable = false\n}\n";
    config += "output \"o\" { value = join(\",\", [var.v_def, var.v_env, var.v_tfv, var.v_json, var.v_auto, var.v_aj, var.v_b, var.t, var.nn]) }\n";
    let dir = project(&config);
    for (file, body) in [
        (
            "terraform.tfvars",
            "v_tfv = \"tfvars\"\nv_json = \"tfvars\"\nv_auto = \"tfvars\"\n",
        ),
        // JSON strings are literals, not templates; null for a non-nullable variable is its
        // declared default, even over TF_VAR_nn.
        (
            "terraform.tfvars.json",
            r#"{"v_json": "tfvars.json", "v_auto": "tfvars.json", "v_aj": "tfvars.json", "t": "${x}", "nn": null}"#,
        ),
        (
            "a.auto.tfvars",
            "v_auto = \"a.auto.tfvars\"\nv_aj = \"a.auto.tfvars\"\nv_b = \"a.auto.tfvars\"\n",
        ),
        (
            "a.auto.tfvars.json",
            r#"{"v_aj": "a.auto.tfvars.json", "v_b": "a.auto.tfvars.json"}"#,
        ),
        ("b.auto.tfvars", "v_b = \"b.auto.tfvars\"\n"),
    ] {
        std::fs::write(dir.path().join(file), body).unwrap();
    }
    let env: Vec<String> = names[1..]
        .iter()
        .map(|n| format!("TF_VAR_v_{n}"))
        .chain(["TF_VAR_nn".to_string()])
        .collect();
    let env: Vec<(&str, &str)> = env.iter().map(|k| (k.as_str(), "env")).collect();
    ok(oxid(dir.path(), &["init"]));
    let plan = ok(oxid_env(dir.path(), &["plan"], &env));
    assert!(
        plan.contains(
            r#"+ o = "default,env,tfvars,tfvars.json,a.auto.tfvars,a.auto.tfvars.json,b.auto.tfvars,${x},decl""#
        ),
        "{plan}"
    );
}

/// A replacement is logged as `replace-destroy` of the old object and `replace-create` of the
/// new one (in the order they happen), never as an `update`.
#[test]
fn replacements_are_logged_as_replace_create() {
    for (cbd, expected) in [
        (false, ["create", "replace-destroy", "replace-create"]),
        (true, ["create", "replace-create", "replace-destroy"]),
    ] {
        let dir = project(&format!(
            "{NULL_ONLY}\nvariable \"v\" {{}}\nresource \"null_resource\" \"a\" {{\n  triggers = {{ v = var.v }}\n  lifecycle {{ create_before_destroy = {cbd} }}\n}}\n"
        ));
        ok(oxid(dir.path(), &["init"]));
        for v in ["one", "two"] {
            ok(oxid_env(
                dir.path(),
                &["apply", "--auto-approve"],
                &[("TF_VAR_v", v)],
            ));
        }
        let actions: Vec<String> = query(
            dir.path(),
            "SELECT action FROM resource_history ORDER BY rowid",
        )
        .iter()
        .map(|r| r["action"].as_str().unwrap().to_string())
        .collect();
        assert_eq!(actions, expected, "create_before_destroy = {cbd}");
        let history = ok(oxid(dir.path(), &["history", "null_resource.a"]));
        assert!(history.contains("+  replace"), "{history}");
    }
}

/// The `oxid history` footer offers more rows only when there are more.
#[test]
fn history_footer_offers_more_only_when_there_is_more() {
    let dir = project(&format!(
        "{NULL_ONLY}\nvariable \"v\" {{}}\nresource \"null_resource\" \"a\" {{ triggers = {{ v = var.v }} }}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    for v in ["one", "two"] {
        ok(oxid_env(
            dir.path(),
            &["apply", "--auto-approve"],
            &[("TF_VAR_v", v)],
        ));
    }
    // create, replace-destroy, replace-create
    let all = ok(oxid(dir.path(), &["history", "null_resource.a"]));
    assert!(all.contains("3 entries shown\n"), "{all}");
    assert!(!all.contains("for more"), "{all}");
    let two = ok(oxid(dir.path(), &["history", "null_resource.a", "-n", "2"]));
    assert!(
        two.contains("2 entries shown (use -n 50 for more)"),
        "{two}"
    );
}

/// Plan calls the provider's ValidateResourceConfig for resources that change, as Terraform
/// does, so validators that PlanResourceChange does not run fail the plan with their error.
#[test]
fn plan_runs_provider_config_validation() {
    let dir = project(
        r#"
terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "3.7.2" }
  }
}
resource "random_password" "p" { length = 0 }
"#,
    );
    ok(oxid(dir.path(), &["init"]));
    let o = oxid(dir.path(), &["plan"]);
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(
        t.contains("random_password.p: invalid configuration")
            && t.contains(
                "Invalid Attribute Value: Attribute length value must be at least 1, got: 0"
            ),
        "{t}"
    );
}

/// `oxid graph` labels a data source by its address, `data.<type>.<name>`.
#[test]
fn graph_labels_data_sources_once() {
    let dir = project(&format!(
        "{NULL_ONLY}\ndata \"null_data_source\" \"d\" {{}}\nresource \"null_resource\" \"a\" {{}}\n"
    ));
    let dot = ok(oxid(dir.path(), &["graph"]));
    assert!(
        dot.contains("label=\"data.null_data_source.d\\nnull_data_source\""),
        "{dot}"
    );
    assert!(!dot.contains("data.data."), "{dot}");
}

/// `oxid graph` escapes the quotes in `for_each` instance keys, so Graphviz reads the output.
#[test]
fn graph_escapes_for_each_instance_keys() {
    let dir = project(&format!(
        "{NULL_ONLY}\nmodule \"a\" {{\n  source   = \"./m\"\n  for_each = toset([\"x\"])\n}}\n"
    ));
    std::fs::create_dir(dir.path().join("m")).unwrap();
    std::fs::write(
        dir.path().join("m/main.tf"),
        "resource \"null_resource\" \"r\" {}\n",
    )
    .unwrap();
    ok(oxid(dir.path(), &["init"]));
    let o = oxid(dir.path(), &["graph"]);
    let dot = String::from_utf8_lossy(&o.stdout).to_string();
    ok(o);
    assert!(
        dot.contains(r#"label="module.a[\"x\"].null_resource.r\nnull_resource""#),
        "{dot}"
    );
    // Graphviz, when installed, must parse it.
    if let Ok(mut child) = Command::new("dot")
        .arg("-Tsvg")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
    {
        use std::io::Write;
        child
            .stdin
            .take()
            .unwrap()
            .write_all(dot.as_bytes())
            .unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(
            out.status.success() && out.stderr.is_empty(),
            "dot rejected the graph: {}\n{dot}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

// ─── v0.5.0 release fixes ──────────────────────────────────────────────────────

/// `oxid` with `input` on stdin (for confirmation prompts).
fn oxid_stdin(dir: &Path, args: &[&str], input: &str) -> Output {
    use std::io::Write;
    let mut child = Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    child.wait_with_output().unwrap()
}

const RANDOM_PW: &str = r#"
terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "3.7.2" }
  }
}
resource "random_password" "p" { length = 16 }
"#;

/// As in OpenTofu: `workspace new` switches to the new workspace, prompts name a workspace
/// other than `default`, and a declined destroy fails.
#[test]
fn workspace_new_switches_and_prompts_name_the_workspace() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"n\" {{}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    let created = ok(oxid(dir.path(), &["workspace", "new", "dev"]));
    assert!(
        created.contains("Created and switched to workspace \"dev\"!"),
        "{created}"
    );
    let list = ok(oxid(dir.path(), &["workspace", "list"]));
    assert!(list.contains("* dev"), "{list}");

    let declined = oxid_stdin(dir.path(), &["apply"], "no\n");
    let t = text(&declined);
    assert!(!declined.status.success(), "{t}");
    assert!(
        t.contains("Do you want to perform these actions in workspace \"dev\"?"),
        "{t}"
    );
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));

    let declined = oxid_stdin(dir.path(), &["destroy"], "no\n");
    let t = text(&declined);
    assert_eq!(declined.status.code(), Some(1), "{t}");
    assert!(t.contains("Destroy cancelled."), "{t}");
    assert!(
        t.contains("Do you really want to destroy all resources in workspace \"dev\"?"),
        "{t}"
    );
    assert_eq!(state_addresses(dir.path()), ["null_resource.n"]);
}

/// As in OpenTofu, a workspace still tracking resources is deleted only with `-force`.
#[test]
fn workspace_delete_refuses_a_workspace_tracking_resources() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"n\" {{}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["workspace", "new", "dev"]));
    ok(oxid(dir.path(), &["workspace", "select", "dev"]));
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    ok(oxid(dir.path(), &["workspace", "select", "default"]));
    let refused = oxid(dir.path(), &["workspace", "delete", "dev"]);
    let t = text(&refused);
    assert!(!refused.status.success(), "{t}");
    assert!(t.contains("Workspace is not empty"), "{t}");
    assert!(t.contains("null_resource.n"), "{t}");
    ok(oxid(dir.path(), &["workspace", "delete", "-force", "dev"]));
    let list = ok(oxid(dir.path(), &["workspace", "list"]));
    assert!(!list.contains("dev"), "{list}");
}

/// A declined destroy fails; the default workspace's prompt does not name it (as in
/// OpenTofu).
#[test]
fn declined_destroy_in_default_workspace_exits_1() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"n\" {{}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let declined = oxid_stdin(dir.path(), &["destroy"], "no\n");
    let t = text(&declined);
    assert_eq!(declined.status.code(), Some(1), "{t}");
    assert!(
        t.contains("Do you really want to destroy all resources?"),
        "{t}"
    );
    assert!(t.contains("Destroy cancelled."), "{t}");
    assert_eq!(state_addresses(dir.path()), ["null_resource.n"]);
}

/// Sensitive attributes are masked in `history`, text and JSON, also once the resource is
/// gone from state; `state show` masks them too.
#[test]
fn history_masks_sensitive_attributes() {
    let dir = project(RANDOM_PW);
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    let secret = attributes(dir.path(), "random_password.p")["result"]
        .as_str()
        .unwrap()
        .to_string();
    let check = |dir: &Path| {
        for args in [
            &["history", "random_password.p", "--json"][..],
            &["history", "random_password.p"],
        ] {
            let shown = ok(oxid(dir, args));
            assert!(!shown.contains(&secret), "{args:?}: {shown}");
        }
    };
    check(dir.path());
    let json = ok(oxid(
        dir.path(),
        &["history", "random_password.p", "--json"],
    ));
    assert!(json.contains("(sensitive value)"), "{json}");
    let state = ok(oxid(dir.path(), &["state", "show", "random_password.p"]));
    assert!(!state.contains(&secret), "{state}");

    // Removed from the configuration: destroyed, its history stays masked.
    std::fs::write(
        dir.path().join("main.tf"),
        RANDOM_PW.replace("resource \"random_password\" \"p\" { length = 16 }", ""),
    )
    .unwrap();
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    assert!(state_addresses(dir.path()).is_empty());
    check(dir.path());
}

/// State and log files are created owner-only (0600, directories 0700) whatever the umask;
/// an existing file others can read is left as it is, with a warning.
#[cfg(unix)]
#[test]
fn state_and_log_files_are_owner_only() {
    use std::os::unix::fs::PermissionsExt;
    let dir = project("variable \"v\" { default = \"x\" }\n");
    let mode = |p: &str| {
        std::fs::metadata(dir.path().join(p))
            .unwrap()
            .permissions()
            .mode()
            & 0o777
    };
    ok(oxid(dir.path(), &["init", "--log-file", "logs/oxid.log"]));
    ok(oxid(dir.path(), &["plan", "--log-file", "logs/oxid.log"]));
    for (path, want) in [
        (".oxid", 0o700),
        (".oxid/providers", 0o700),
        (".oxid/oxid.db", 0o600),
        ("logs", 0o700),
        ("logs/oxid.log", 0o600),
    ] {
        assert_eq!(mode(path), want, "{path}");
    }
    for wal in [".oxid/oxid.db-wal", ".oxid/oxid.db-shm"] {
        if dir.path().join(wal).exists() {
            assert_eq!(mode(wal), 0o600, "{wal}");
        }
    }

    // A database others may read is a warning; the user's own log file is made 0600 (#171).
    for path in [".oxid/oxid.db", "logs/oxid.log"] {
        std::fs::set_permissions(
            dir.path().join(path),
            std::fs::Permissions::from_mode(0o644),
        )
        .unwrap();
    }
    let out = ok(oxid(dir.path(), &["plan", "--log-file", "logs/oxid.log"]));
    assert!(
        out.contains(".oxid/oxid.db is readable by other users"),
        "{out}"
    );
    assert_eq!(mode(".oxid/oxid.db"), 0o644, "the database left as it was");
    assert!(
        out.contains("was readable by other users (mode 644); it is now 0600"),
        "{out}"
    );
    assert_eq!(mode("logs/oxid.log"), 0o600, "{out}");
}

/// Global options work before or after the subcommand, `-name` spelling included.
#[test]
fn global_options_work_after_the_subcommand() {
    let dir = project("variable \"v\" { default = \"x\" }\n");
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_oxid"))
            .current_dir(dir.path())
            .args(args)
            .env("NO_COLOR", "1")
            .env_remove("OXID_DATABASE_URL")
            .stdin(Stdio::null())
            .output()
            .unwrap()
    };
    ok(run(&["init", "-w", ".state"]));
    assert!(dir.path().join(".state").exists());
    for args in [
        &["plan", "-parallelism=5", "-w", ".state"][..],
        &["plan", "-c", ".", "-w", ".state"],
        &[
            "plan",
            "--parallelism",
            "3",
            "--config",
            ".",
            "--working-dir",
            ".state",
        ],
        &["-p", "2", "plan", "-w", ".state"],
    ] {
        let out = ok(run(args));
        assert!(out.contains("No changes"), "{args:?}: {out}");
    }
}

/// An output's precondition is checked before its value is evaluated, so the custom error
/// shows rather than the value's own error.
#[test]
fn output_precondition_is_checked_before_its_value() {
    let dir = project(
        r#"
variable "l" { default = [] }
output "first" {
  value = var.l[0]
  precondition {
    condition     = length(var.l) > 0
    error_message = "l must not be empty."
  }
}
"#,
    );
    ok(oxid(dir.path(), &["init"]));
    let o = oxid(dir.path(), &["plan"]);
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(t.contains("l must not be empty."), "{t}");
}

/// `oxid providers` lists providers only implied by resource and data source types.
#[test]
fn providers_lists_implied_providers() {
    let dir = project(
        "resource \"null_resource\" \"n\" {}\ndata \"random_id\" \"r\" { byte_length = 2 }\n",
    );
    let out = ok(oxid(dir.path(), &["providers"]));
    assert!(!out.contains("No providers required"), "{out}");
    assert!(out.contains("hashicorp/null"), "{out}");
    assert!(out.contains("hashicorp/random"), "{out}");
}

/// `run_resources.action` holds words, as `resource_history.action` does.
#[test]
fn run_results_store_action_words() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"n\" {{}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    let rows = query(dir.path(), "SELECT action FROM run_resources");
    assert_eq!(rows, [serde_json::json!({"action": "create"})]);
}

/// Arguments after `--` are left as they are (not taken for `-flag` spellings).
#[test]
fn arguments_after_double_dash_are_not_rewritten() {
    let dir = project("");
    ok(oxid(dir.path(), &["init"]));
    let out = ok(oxid(dir.path(), &["history", "--", "-json"]));
    assert!(out.contains("No history found for -json."), "{out}");
}

/// Columns sharing a name are all shown, the later ones as `name_2`, `name_3`, in every
/// format.
#[test]
fn query_keeps_columns_sharing_a_name() {
    let dir = project("");
    ok(oxid(dir.path(), &["init"]));
    let sql = "SELECT 1 AS b, 2 AS a, 3 AS b, 4 AS b";
    let rows = query(dir.path(), sql);
    assert_eq!(
        rows,
        [serde_json::json!({"b": 1, "a": 2, "b_2": 3, "b_3": 4})]
    );
    let csv = ok(oxid(dir.path(), &["query", sql, "-f", "csv"]));
    assert!(csv.contains("b,a,b_2,b_3\n1,2,3,4"), "{csv}");
    let table = ok(oxid(dir.path(), &["query", sql]));
    assert!(table.contains("B | A | B_2 | B_3"), "{table}");
    assert!(table.contains("1 | 2 | 3   | 4"), "{table}");
}

/// `oxid sync` records a run, and its history rows carry the run id.
#[test]
fn sync_history_rows_have_a_run_id() {
    let dir = project("");
    ok(oxid(dir.path(), &["init"]));
    std::fs::write(
        dir.path().join("s.tfstate"),
        r#"{"version":4,"serial":1,"lineage":"x","outputs":{},"resources":[
  {"mode":"managed","type":"null_resource","name":"n",
   "provider":"provider[\"registry.terraform.io/hashicorp/null\"]",
   "instances":[{"schema_version":0,"attributes":{"id":"1","triggers":null}}]}]}"#,
    )
    .unwrap();
    ok(oxid(dir.path(), &["sync", "--state-file", "s.tfstate"]));
    let rows = query(
        dir.path(),
        "SELECT h.action AS action, r.operation AS op, r.status AS status
         FROM resource_history h JOIN runs r ON r.id = h.run_id",
    );
    assert_eq!(
        rows,
        [serde_json::json!({"action": "create", "op": "sync", "status": "succeeded"})]
    );
}

/// Secrets in state OpenTofu wrote stay masked once `init` imports it and `sync` updates it:
/// its `sensitive_attributes` are cty paths (`[[{"type":"get_attr","value":"result"}]]`),
/// saved as oxid's marks (`result`, `triggers["s"]`). Needs `tofu` (skipped without it).
#[test]
fn imported_and_synced_opentofu_secrets_stay_masked() {
    if common::require("tofu", "compares with what OpenTofu saves").is_none() {
        return;
    }
    let config = r#"
terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.2.4" }
    random = { source = "hashicorp/random", version = "3.7.2" }
  }
}
resource "random_password" "p" { length = 16 }
resource "null_resource" "n" {
  triggers = { s = random_password.p.result }
}
"#;
    let dir = project(config);
    let tofu = |args: &[&str]| {
        Command::new("tofu")
            .current_dir(dir.path())
            .args(args)
            .arg("-no-color")
            .stdin(Stdio::null())
            .output()
            .unwrap()
    };
    // Downloads providers: retried, as the network may drop a connection.
    let init = (0..3).map(|_| tofu(&["init"])).find(|o| o.status.success());
    assert!(init.is_some(), "tofu init failed");
    let tofu = |args: &[&str]| ok(tofu(args));
    tofu(&["apply", "-auto-approve"]);
    ok(oxid(dir.path(), &["init"]));
    let p = attributes(dir.path(), "random_password.p");
    let secrets = [
        p["result"].as_str().unwrap().to_string(),
        p["bcrypt_hash"].as_str().unwrap().to_string(),
    ];
    let check = |addresses: &[&str]| {
        for address in addresses {
            for args in [
                &["state", "show", address][..],
                &["history", address, "--json"],
                &["history", address],
                // Stored masked too, as apply stores it.
                &["query", "SELECT attributes_json FROM resource_history"],
            ] {
                let shown = ok(oxid(dir.path(), args));
                for s in &secrets {
                    assert!(!shown.contains(s.as_str()), "{args:?}: {shown}");
                }
            }
        }
    };
    check(&["random_password.p", "null_resource.n"]);
    let marks = || {
        query(
            dir.path(),
            "SELECT sensitive_attrs FROM resources ORDER BY address",
        )
    };
    let n = serde_json::json!({"sensitive_attrs": ["triggers[\"s\"]"]});
    let p = serde_json::json!({"sensitive_attrs": ["bcrypt_hash", "result"]});
    assert_eq!(marks(), [n.clone(), p.clone()]);

    // A resource OpenTofu adds later comes in with `sync`, its history masked; the marks
    // saved stay oxid's.
    std::fs::write(
        dir.path().join("main.tf"),
        format!("{config}resource \"null_resource\" \"m\" {{\n  triggers = {{ s = random_password.p.result }}\n}}\n"),
    )
    .unwrap();
    tofu(&["apply", "-auto-approve"]);
    ok(oxid(
        dir.path(),
        &["sync", "--state-file", "terraform.tfstate"],
    ));
    check(&["random_password.p", "null_resource.n", "null_resource.m"]);
    assert_eq!(marks(), [n.clone(), n.clone(), p.clone()]);

    // State written without `sensitive_attributes` (before Terraform 0.15): `sync` keeps the
    // marks saved; once imported, the next apply saves the marks the provider schema and the
    // configuration give, as OpenTofu does.
    let path = dir.path().join("terraform.tfstate");
    let mut state: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    for r in state["resources"].as_array_mut().unwrap() {
        for i in r["instances"].as_array_mut().unwrap() {
            i.as_object_mut().unwrap().remove("sensitive_attributes");
        }
    }
    std::fs::write(&path, state.to_string()).unwrap();
    ok(oxid(
        dir.path(),
        &["sync", "--state-file", "terraform.tfstate"],
    ));
    assert_eq!(marks(), [n.clone(), n.clone(), p.clone()]);
    for db in ["oxid.db", "oxid.db-wal", "oxid.db-shm"] {
        let _ = std::fs::remove_file(dir.path().join(".oxid").join(db));
    }
    ok(oxid(dir.path(), &["init"]));
    assert_eq!(marks(), vec![serde_json::json!({"sensitive_attrs": []}); 3]);
    let plan = ok(oxid(dir.path(), &["plan"]));
    for s in &secrets {
        assert!(!plan.contains(s.as_str()), "{plan}");
    }
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    assert_eq!(marks(), [n.clone(), n, p]);
    // History is shown masked by the marks now saved. (Its import rows are stored as
    // imported: no marks were known then.)
    for address in ["random_password.p", "null_resource.n", "null_resource.m"] {
        for args in [
            &["state", "show", address][..],
            &["history", address, "--json"],
        ] {
            let shown = ok(oxid(dir.path(), args));
            for s in &secrets {
                assert!(!shown.contains(s.as_str()), "{args:?}: {shown}");
            }
        }
    }
}

/// As in OpenTofu, `workspace new`, `select` and `delete` refuse names `url.PathEscape`
/// would change (whitespace, `/`, control characters, non-ASCII); oxid also refuses the
/// empty name (an empty `.workspace` selects `default`). A `.workspace` file is read as
/// written but for its trailing newline.
#[test]
fn workspace_names_must_be_url_safe() {
    let dir = project("variable \"v\" { default = 1 }\n");
    ok(oxid(dir.path(), &["init"]));
    for name in ["dev ", " dev", "a/b", "a\tb", "a\nb", "ü", "a%b", ""] {
        for cmd in ["new", "select", "delete"] {
            let o = oxid(dir.path(), &["workspace", cmd, name]);
            let t = text(&o);
            assert!(!o.status.success(), "{cmd} {name:?}: {t}");
            assert!(
                t.contains(&format!(
                    "The workspace name {name:?} is not allowed. The name must contain only URL safe\ncharacters, and no path separators."
                )),
                "{cmd} {name:?}: {t}"
            );
        }
    }
    let list = ok(oxid(dir.path(), &["workspace", "list"]));
    assert!(!list.contains("dev"), "{list}");

    // What OpenTofu allows: letters, digits and - _ . ~ $ & + : = @; oxid creates none with
    // `:` (#179: a drive or stream on Windows).
    let o = oxid(dir.path(), &["workspace", "new", "h:i"]);
    assert!(
        !o.status.success() && text(&o).contains("may not hold `:`"),
        "{}",
        text(&o)
    );
    let allowed = "a-b_c.d~e$f&g+h=j@k";
    ok(oxid(dir.path(), &["workspace", "new", allowed]));
    std::fs::write(dir.path().join(".oxid/.workspace"), format!("{allowed}\n")).unwrap();
    let list = ok(oxid(dir.path(), &["workspace", "list"]));
    assert!(list.contains(&format!("* {allowed}")), "{list}");

    // A `.workspace` naming a workspace not allowed fails rather than acting on another one.
    ok(oxid(dir.path(), &["workspace", "new", "dev"]));
    std::fs::write(dir.path().join(".oxid/.workspace"), "dev \n").unwrap();
    let o = oxid(dir.path(), &["plan"]);
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(
        t.contains("The workspace name \"dev \" is not allowed"),
        "{t}"
    );
    // Selecting a workspace fixes it.
    ok(oxid(dir.path(), &["workspace", "select", "dev"]));
    ok(oxid(dir.path(), &["plan"]));
}

#[track_caller]
fn fails(o: Output, expect: &str) -> String {
    let t = text(&o);
    assert!(!o.status.success(), "command succeeded:\n{t}");
    assert!(t.contains(expect), "expected {expect:?} in:\n{t}");
    t
}

/// Init imports the state of the configured backend or fails: an unreadable S3 state, an
/// unsupported backend and encrypted state each fail init (they imported 0 resources and
/// exited 0, and the next plan created everything again). Until state is imported, plan and
/// apply refuse an empty workspace whose configuration has state, unless --allow-empty-state.
#[test]
fn init_fails_when_existing_state_cannot_be_imported() {
    let s3 = project(
        r#"terraform {
  backend "s3" {
    bucket   = "b"
    key      = "k.tfstate"
    region   = "us-east-1"
    endpoint = "http://127.0.0.1:1"
  }
}
output "o" { value = 1 }
"#,
    );
    let aws = [
        ("AWS_ACCESS_KEY_ID", "x"),
        ("AWS_SECRET_ACCESS_KEY", "y"),
        ("AWS_EC2_METADATA_DISABLED", "true"),
        ("AWS_MAX_ATTEMPTS", "1"),
    ];
    // A failed read creates nothing: no database, so plan and apply say to
    // run init, which imports once the backend can be read.
    fails(oxid_env(s3.path(), &["init"], &aws), "s3://b/k.tfstate");
    assert!(!s3.path().join(".oxid/oxid.db").exists());
    fails(oxid(s3.path(), &["plan"]), "oxid init");
    fails(oxid(s3.path(), &["apply", "--auto-approve"]), "oxid init");

    let gcs = project("terraform {\n  backend \"gcs\" {\n    bucket = \"b\"\n  }\n}\n");
    fails(oxid(gcs.path(), &["init"]), "gcs");
    fails(oxid(gcs.path(), &["plan"]), "oxid init");

    // OpenTofu's encrypted state: JSON with `encrypted_data` instead of `resources`.
    let enc = project("output \"o\" { value = 1 }\n");
    std::fs::write(
        enc.path().join("terraform.tfstate"),
        r#"{"serial":1,"lineage":"l","meta":{"key_provider.pbkdf2.k":"e30="},"encrypted_data":"ysWT","encryption_version":"v0"}"#,
    )
    .unwrap();
    fails(oxid(enc.path(), &["init"]), "encrypted");
    fails(oxid(enc.path(), &["plan"]), "oxid init");
    fails(
        oxid(enc.path(), &["import", "tfstate", "terraform.tfstate"]),
        "encrypted",
    );

    // `backend "local"` with a path: its file is imported, and plan then runs.
    let local = project(&format!(
        "{NULL_ONLY}\nterraform {{\n  backend \"local\" {{\n    path = \"s/t.tfstate\"\n  }}\n}}\n"
    ));
    std::fs::create_dir(local.path().join("s")).unwrap();
    std::fs::write(
        local.path().join("s/t.tfstate"),
        opentofu_state("registry.opentofu.org"),
    )
    .unwrap();
    let init = ok(oxid(local.path(), &["init"]));
    assert!(init.contains("Imported 1 resource(s)"), "{init}");
    assert_eq!(state_addresses(local.path()), ["null_resource.a"]);

    // A new configuration whose backend holds no state yet plans after init.
    let fresh = project("terraform {\n  backend \"local\" {}\n}\noutput \"o\" { value = 1 }\n");
    ok(oxid(fresh.path(), &["init"]));
    ok(oxid(fresh.path(), &["plan"]));
}

/// `plan --destroy --target X` previews exactly what `destroy --target X` removes: the targets
/// and everything depending on them (it listed the targets' dependencies instead: 1 of 13).
#[test]
fn destroy_preview_matches_targeted_destroy() {
    let dir = project(&format!(
        r#"{NULL_ONLY}
resource "null_resource" "a" {{}}
resource "null_resource" "b" {{ triggers = {{ a = null_resource.a.id }} }}
resource "null_resource" "c" {{ triggers = {{ b = null_resource.b.id }} }}
resource "null_resource" "d" {{}}
resource "null_resource" "e" {{
  count    = 2
  triggers = {{ d = null_resource.d.id }}
}}
resource "null_resource" "f" {{ triggers = {{ a = null_resource.a.id, d = null_resource.d.id }} }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let all = state_addresses(dir.path());
    assert_eq!(all.len(), 7);

    for (target, expected) in [
        (
            "null_resource.a",
            &[
                "null_resource.a",
                "null_resource.b",
                "null_resource.c",
                "null_resource.f",
            ][..],
        ),
        ("null_resource.e[1]", &["null_resource.e[1]"][..]),
        (
            "null_resource.e",
            &["null_resource.e[0]", "null_resource.e[1]"][..],
        ),
    ] {
        let plan = stdout_json(&oxid(
            dir.path(),
            &["plan", "--destroy", "--target", target, "--json"],
        ));
        let mut preview: Vec<String> = plan["resource_changes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|c| c["change"]["actions"] == serde_json::json!(["delete"]))
            .map(|c| c["address"].as_str().unwrap().to_string())
            .collect();
        preview.sort();
        assert_eq!(preview, expected, "{target}");

        // What destroy removes is the preview, in a fresh copy of the state.
        let copy = tempfile::tempdir().unwrap();
        for f in ["main.tf", ".terraform.lock.hcl"] {
            std::fs::copy(dir.path().join(f), copy.path().join(f)).unwrap();
        }
        let status = Command::new("cp")
            .args(["-R"])
            .arg(dir.path().join(".oxid"))
            .arg(copy.path())
            .status()
            .unwrap();
        assert!(status.success());
        ok(oxid(
            copy.path(),
            &["destroy", "--target", target, "--auto-approve"],
        ));
        let left = state_addresses(copy.path());
        let mut removed: Vec<String> = all.iter().filter(|a| !left.contains(a)).cloned().collect();
        removed.sort();
        assert_eq!(removed, preview, "{target}");
    }
}

/// An apply waiting at its prompt must not go on once another run has replaced a resource that
/// its changes read: the dependency is not changed by this run, but its new id would be
/// applied instead of the approved one (and apply exited 0).
#[test]
fn apply_is_refused_after_a_concurrent_replace_of_a_dependency() {
    use std::io::{BufRead, BufReader, Read, Write};
    let dir = project(&format!(
        r#"{NULL_ONLY}
variable "v" {{
  type    = string
  default = "one"
}}
variable "w" {{
  type    = string
  default = "x"
}}
resource "null_resource" "a" {{
  triggers = {{ v = var.v }}
}}
resource "null_resource" "b" {{
  triggers = {{ a = null_resource.a.id, w = var.w }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let b_before = attributes(dir.path(), "null_resource.b");

    let mut r1 = Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir.path())
        .args(["-c", ".", "-w", ".oxid", "apply"])
        .env("NO_COLOR", "1")
        .env("TF_VAR_w", "y")
        .env_remove("OXID_DATABASE_URL")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let stdout = r1.stdout.take().unwrap();
    let reader = std::thread::spawn(move || {
        let mut all = String::new();
        for line in BufReader::new(stdout).lines() {
            let line = line.unwrap();
            if line.contains("Do you want to perform these actions") {
                tx.send(()).unwrap();
            }
            all.push_str(&line);
            all.push('\n');
        }
        all
    });
    rx.recv_timeout(std::time::Duration::from_secs(120))
        .expect("first apply never prompted");

    // R2 replaces only the dependency while R1 waits at its prompt.
    ok(oxid_env(
        dir.path(),
        &["apply", "--auto-approve", "--target", "null_resource.a"],
        &[("TF_VAR_v", "two")],
    ));

    r1.stdin.take().unwrap().write_all(b"yes\n").unwrap();
    let status = r1.wait().unwrap();
    let mut err = String::new();
    r1.stderr.take().unwrap().read_to_string(&mut err).unwrap();
    let out = reader.join().unwrap() + &err;
    assert!(!status.success(), "the stale plan was applied:\n{out}");
    assert!(
        out.contains("null_resource.a (read by null_resource.b) changed in state"),
        "{out}"
    );
    assert_eq!(attributes(dir.path(), "null_resource.b"), b_before);
}

/// Apply applies the values the approved plan showed: a data source read during plan is not
/// read again (null_data_source's `random` differs on every read), as in OpenTofu.
#[test]
fn apply_uses_the_data_source_values_of_the_approved_plan() {
    let dir = project(&format!(
        r#"{NULL_ONLY}
data "null_data_source" "d" {{
  inputs = {{ k = "v" }}
}}
resource "null_resource" "b" {{
  triggers = {{ r = data.null_data_source.d.random }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let out = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let applied = attributes(dir.path(), "null_resource.b")["triggers"]["r"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(
        out.contains(&format!("\"r\" = \"{applied}\"")),
        "{applied}:\n{out}"
    );
}

/// The comparison of an apply-time plan with the approved one ignores what was unknown.
#[test]
fn known_values_match_ignores_values_unknown_at_plan_time() {
    use oxid::executor::unknown::{known_values_match, unknown};
    use serde_json::json;
    let approved = json!({"id": unknown(), "a": "x", "l": [unknown()], "m": {"k": unknown()}});
    assert!(known_values_match(
        &approved,
        &json!({"id": "1", "a": "x", "l": [1, 2], "m": {"k": 3}})
    ));
    assert!(!known_values_match(
        &approved,
        &json!({"id": "1", "a": "y", "l": [1], "m": {"k": 3}})
    ));
    assert!(!known_values_match(
        &json!({"a": "x"}),
        &json!({"a": unknown()})
    ));
    assert!(!known_values_match(&json!([1, 2]), &json!([1])));
}

/// Guided by the schema, an unknown in one list element (attribute or nested block) does not
/// let the other elements change; sets match both ways; a null list block is not compared.
#[test]
fn known_attr_matches_compares_lists_element_by_element() {
    use oxid::executor::unknown::{known_attr_matches, unknown};
    use serde_json::json;
    let elem = json!(["object", {"cidr": "string", "sg": "string"}]);
    let block = json!({
        "attributes": [
            {"name": "ingress", "type": ["list", elem]},
            {"name": "set_ingress", "type": ["set", elem]},
            {"name": "tags", "type": ["map", ["list", "string"]]},
        ],
        "block_types": [{"type_name": "rule", "nesting": 2, "block": {
            "attributes": [{"name": "cidr", "type": "string"}, {"name": "sg", "type": "string"}]
        }}],
    });
    let approved = json!([{"cidr": "10.0.0.0/8", "sg": unknown()}]);
    let same = json!([{"cidr": "10.0.0.0/8", "sg": "sg-1"}]);
    let widened = json!([{"cidr": "0.0.0.0/0", "sg": "sg-1"}]);
    for name in ["ingress", "rule"] {
        assert!(known_attr_matches(&block, name, &approved, &same), "{name}");
        assert!(
            !known_attr_matches(&block, name, &approved, &widened),
            "{name}"
        );
        assert!(
            !known_attr_matches(&block, name, &approved, &json!([])),
            "{name}"
        );
    }
    // Sets: every element must match one on the other side, in any order; unknown elements
    // may merge once known.
    assert!(!known_attr_matches(
        &block,
        "set_ingress",
        &approved,
        &widened
    ));
    let set = json!([{"cidr": "a", "sg": unknown()}, {"cidr": "b", "sg": "x"}]);
    let reordered = json!([{"cidr": "b", "sg": "x"}, {"cidr": "a", "sg": "y"}]);
    assert!(known_attr_matches(&block, "set_ingress", &set, &reordered));
    let merged = json!([{"cidr": "a", "sg": unknown()}, {"cidr": "a", "sg": unknown()}]);
    let one = json!([{"cidr": "a", "sg": "y"}]);
    assert!(known_attr_matches(&block, "set_ingress", &merged, &one));
    // A list holding an unknown is no wildcard for null; a null list block is skipped.
    assert!(!known_attr_matches(
        &block,
        "ingress",
        &approved,
        &json!(null)
    ));
    assert!(known_attr_matches(&block, "rule", &approved, &json!(null)));
    let tags = json!({"k": ["a", unknown()]});
    assert!(known_attr_matches(
        &block,
        "tags",
        &tags,
        &json!({"k": ["a", "b"]})
    ));
    assert!(!known_attr_matches(
        &block,
        "tags",
        &tags,
        &json!({"k": ["z", "b"]})
    ));
}

/// Evaluation errors quote the value they fail on; a sensitive one (a variable's, or a stored
/// sensitive attribute's) shows as "(sensitive value)".
#[test]
fn evaluation_errors_mask_sensitive_values() {
    const PW: &str = "SuperSecret-pw-123";
    let dir = project(
        r#"
terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.2.4" }
    random = { source = "hashicorp/random", version = "3.7.2" }
  }
}
variable "db_pw" {
  type      = string
  sensitive = true
}
resource "random_password" "p" {
  length  = 20
  special = false
}
"#,
    );
    let pw = [("TF_VAR_db_pw", PW)];
    ok(oxid_env(dir.path(), &["init"], &pw));
    ok(oxid_env(dir.path(), &["apply", "--auto-approve"], &pw));
    let password = attributes(dir.path(), "random_password.p")["result"]
        .as_str()
        .unwrap()
        .to_string();

    let main = std::fs::read_to_string(dir.path().join("main.tf")).unwrap();
    for (extra, secret) in [
        (
            r#"resource "null_resource" "a" { triggers = { n = tonumber(var.db_pw) } }"#,
            PW,
        ),
        (
            r#"resource "null_resource" "a" { count = tonumber(var.db_pw) }"#,
            PW,
        ),
        (r#"resource "null_resource" "a" { count = var.db_pw }"#, PW),
        (r#"locals { n = tonumber(var.db_pw) }"#, PW),
        (
            r#"resource "null_resource" "a" { triggers = { n = tonumber(random_password.p.result) } }"#,
            password.as_str(),
        ),
    ] {
        std::fs::write(dir.path().join("main.tf"), format!("{main}\n{extra}\n")).unwrap();
        let o = oxid_env(dir.path(), &["plan"], &pw);
        let t = text(&o);
        assert!(!o.status.success(), "{extra}:\n{t}");
        assert!(!t.contains(secret), "{extra}: secret shown:\n{t}");
        // The value is masked, or (count) not quoted at all.
        assert!(
            t.contains("(sensitive value)") || t.contains("a number is required"),
            "{extra}:\n{t}"
        );
    }

    // A sensitive variable's value that does not convert to its type.
    std::fs::write(
        dir.path().join("main.tf"),
        main.replace("type      = string", "type      = number"),
    )
    .unwrap();
    let o = oxid_env(dir.path(), &["plan"], &pw);
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(!t.contains(PW), "secret shown:\n{t}");
}

/// Secrets made during the run (a provider-sensitive attribute the apply creates) or known only
/// to it (an untyped sensitive variable, a `sensitive("...")` literal) are not shown by the
/// errors that fail on them: oxid's, the provider's, or its log lines.
#[test]
fn errors_mask_secrets_made_or_marked_during_the_run() {
    const PROVIDERS: &str = r#"
terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.2.4" }
    random = { source = "hashicorp/random", version = "3.7.2" }
  }
}
resource "random_password" "p" {
  length  = 20
  special = false
}
"#;
    for extra in [
        "output \"o\" {\n  value = tonumber(random_password.p.result)\n  sensitive = true\n}",
        "locals { p = random_password.p.result }\n\
         resource \"null_resource\" \"a\" { triggers = { n = tonumber(local.p) } }",
    ] {
        let dir = project(&format!("{PROVIDERS}\n{extra}\n"));
        ok(oxid(dir.path(), &["init"]));
        let o = oxid(dir.path(), &["apply", "--auto-approve"]);
        let t = text(&o);
        assert!(!o.status.success(), "{extra}:\n{t}");
        let password = attributes(dir.path(), "random_password.p")["result"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(!t.contains(&password), "{extra}: secret shown:\n{t}");
    }
    for (extra, secret) in [
        (
            "variable \"n\" {\n  sensitive = true\n  default = \"hunter2len\"\n}\n\
             resource \"random_password\" \"q\" { length = var.n }",
            "hunter2len",
        ),
        (
            "locals { x = sensitive(\"hunter2lit\") }\n\
             resource \"random_password\" \"q\" { length = local.x }",
            "hunter2lit",
        ),
    ] {
        let dir = project(&format!("{PROVIDERS}\n{extra}\n"));
        ok(oxid(dir.path(), &["init"]));
        let o = oxid(dir.path(), &["plan"]);
        let t = text(&o);
        assert!(!o.status.success(), "{extra}:\n{t}");
        assert!(!t.contains(secret), "{extra}: secret shown:\n{t}");
    }
}

/// A value made from a provider-sensitive one (`upper(...)` of a sensitive data source's content,
/// or of a password the apply creates or replaces) and stored in another resource is sensitive
/// too: an error reading it shows it nowhere, nor does the log file.
#[test]
fn errors_mask_secrets_derived_through_resources() {
    const PROVIDERS: &str = r#"
terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.2.4" }
    random = { source = "hashicorp/random", version = "3.7.2" }
    local  = { source = "hashicorp/local", version = "2.5.2" }
  }
}
"#;
    let shown = |dir: &Path, o: &std::process::Output, secret: &str| {
        let log = std::fs::read_to_string(dir.join("oxid.log")).unwrap_or_default();
        let t = text(o);
        assert!(!o.status.success(), "{t}");
        assert!(!log.is_empty(), "no log file written");
        assert!(
            !t.to_lowercase().contains(&secret.to_lowercase())
                && !log.to_lowercase().contains(&secret.to_lowercase()),
            "secret shown:\n{t}\n{log}"
        );
    };
    // A: at plan, through a sensitive data source.
    for read in [
        "tonumber(null_resource.y2.triggers.a)",
        "{a = 1}[null_resource.y2.triggers.a]",
        "file(null_resource.y2.triggers.a)",
    ] {
        let dir = project(&format!(
            "{PROVIDERS}\ndata \"local_sensitive_file\" \"st\" {{ filename = \"${{path.module}}/static.txt\" }}\n\
             resource \"null_resource\" \"y2\" {{ triggers = {{ a = upper(data.local_sensitive_file.st.content) }} }}\n\
             resource \"null_resource\" \"w\" {{ triggers = {{ a = {read} }} }}\n"
        ));
        std::fs::write(dir.path().join("static.txt"), "staticDsSecret").unwrap();
        ok(oxid(dir.path(), &["init"]));
        let o = oxid(dir.path(), &["plan", "--log-file", "oxid.log"]);
        shown(dir.path(), &o, "staticDsSecret");
    }
    // B: at apply, through a password created, then replaced.
    let config = |length: u32| {
        format!(
            "{PROVIDERS}\nresource \"random_password\" \"p\" {{\n  length = {length}\n  special = false\n}}\n\
             resource \"null_resource\" \"y\" {{ triggers = {{ a = upper(random_password.p.result) }} }}\n\
             resource \"null_resource\" \"w\" {{ triggers = {{ a = tonumber(null_resource.y.triggers.a) }} }}\n"
        )
    };
    let dir = project(&config(16));
    ok(oxid(dir.path(), &["init"]));
    for length in [16, 20] {
        std::fs::write(dir.path().join("main.tf"), config(length)).unwrap();
        let _ = std::fs::remove_file(dir.path().join("oxid.log"));
        let o = oxid(
            dir.path(),
            &["apply", "--auto-approve", "--log-file", "oxid.log"],
        );
        let password = attributes(dir.path(), "random_password.p")["result"]
            .as_str()
            .unwrap()
            .to_string();
        shown(dir.path(), &o, &password);
    }
}

/// A value `ignore_changes` keeps from the prior object keeps its stored marks, as in
/// OpenTofu: no update is planned to drop them, dependents and outputs are marked, and the marks
/// stay saved, so no command shows it.
#[test]
fn ignore_changes_keeps_the_stored_marks() {
    const PROVIDERS: &str = r#"
terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.2.4" }
    random = { source = "hashicorp/random", version = "3.7.2" }
  }
}
variable "s" {
  sensitive = true
  default   = "icSecretXYZ"
}
resource "random_password" "p" {
  length  = 16
  special = false
}
"#;
    let hides = |o: std::process::Output, secret: &str| {
        let t = text(&o);
        assert!(
            !t.to_lowercase().contains(&secret.to_lowercase()),
            "secret shown:\n{t}"
        );
        t
    };
    let check_state = |dir: &Path, secret: &str| {
        for args in [
            vec!["state", "show", "null_resource.a"],
            vec!["state", "show", "null_resource.b"],
            vec!["output"],
            vec!["query", "SELECT * FROM resources"],
        ] {
            hides(oxid(dir, &args), secret);
        }
    };
    let ignored = "resource \"null_resource\" \"a\" {\n  triggers = { v = \"plainA\" }\n  \
                   lifecycle {\n    ignore_changes = [triggers]\n  }\n}\n";
    let b = "resource \"null_resource\" \"b\" { triggers = { w = null_resource.a.triggers.v } }\n";

    // IC2: the value came from a sensitive variable.
    let dir = project(&format!(
        "{PROVIDERS}resource \"null_resource\" \"a\" {{ triggers = {{ v = var.s }} }}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let write = |extra: &str| {
        std::fs::write(dir.path().join("main.tf"), format!("{PROVIDERS}{extra}")).unwrap()
    };
    write(ignored);
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes"), "{plan}");
    write(&format!(
        "{ignored}{b}output \"o\" {{ value = null_resource.a.triggers }}\n"
    ));
    let o = oxid(dir.path(), &["plan"]);
    assert!(!o.status.success(), "{}", text(&o));
    let t = hides(o, "icSecretXYZ");
    assert!(t.contains("Output refers to sensitive values"), "{t}");
    write(&format!(
        "{ignored}{b}output \"o\" {{\n  value = null_resource.a.triggers\n  sensitive = true\n}}\n"
    ));
    let o = oxid(dir.path(), &["plan"]);
    let t = hides(o, "icSecretXYZ");
    assert!(t.contains("(sensitive value)"), "{t}");
    let o = oxid(dir.path(), &["apply", "--auto-approve"]);
    assert!(o.status.success(), "{}", text(&o));
    hides(o, "icSecretXYZ");
    check_state(dir.path(), "icSecretXYZ");

    // IC3: `ignore_changes = all`, the value made from a password.
    let dir = project(&format!(
        "{PROVIDERS}resource \"null_resource\" \"a\" {{ triggers = {{ v = upper(random_password.p.result) }} }}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let password = attributes(dir.path(), "random_password.p")["result"]
        .as_str()
        .unwrap()
        .to_string();
    std::fs::write(
        dir.path().join("main.tf"),
        format!(
            "{PROVIDERS}resource \"null_resource\" \"a\" {{\n  triggers = {{ v = \"changed\" }}\n  \
             lifecycle {{\n    ignore_changes = all\n  }}\n}}\n\
             resource \"null_resource\" \"b\" {{ triggers = {{ w = lower(null_resource.a.triggers.v) }} }}\n"
        ),
    )
    .unwrap();
    hides(oxid(dir.path(), &["plan"]), &password);
    let o = oxid(dir.path(), &["apply", "--auto-approve"]);
    assert!(o.status.success(), "{}", text(&o));
    hides(o, &password);
    check_state(dir.path(), &password);
}

/// A splat over a resource without `count`/`for_each` is a one-element tuple of the instance:
/// its marks are the instance's, so an output of a marked value through it must be sensitive.
#[test]
fn splat_over_a_single_resource_keeps_its_marks() {
    const BASE: &str = r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
  }
}
variable "pw" {
  type      = string
  sensitive = true
  default   = "hunter2secretXYZ"
}
resource "null_resource" "a" { triggers = { v = var.pw } }
resource "null_resource" "c" {
  count    = 2
  triggers = { v = var.pw }
}
"#;
    let refused = |dir: &Path, value: &str| {
        std::fs::write(
            dir.join("main.tf"),
            format!("{BASE}output \"x\" {{ value = {value} }}\n"),
        )
        .unwrap();
        let o = oxid(dir, &["plan"]);
        let t = text(&o);
        assert!(!o.status.success(), "{value}:\n{t}");
        assert!(
            t.contains("Output refers to sensitive values"),
            "{value}:\n{t}"
        );
        assert!(
            !t.contains("hunter2secretXYZ"),
            "{value}: secret shown:\n{t}"
        );
    };
    let dir = project(BASE);
    ok(oxid(dir.path(), &["init"]));
    for value in [
        "null_resource.a[*].triggers.v",
        "null_resource.a[*].triggers",
        "null_resource.a.*.triggers.v",
        "one(null_resource.a[*].triggers.v)",
        "[for r in null_resource.a[*] : r.triggers.v]",
        "null_resource.a[*].triggers[\"v\"]",
        "null_resource.c[*].triggers.v",
    ] {
        refused(dir.path(), value);
    }
    // A value `ignore_changes` keeps, through a splat.
    std::fs::write(dir.path().join("main.tf"), BASE).unwrap();
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let kept = BASE.replace(
        "resource \"null_resource\" \"a\" { triggers = { v = var.pw } }",
        "resource \"null_resource\" \"a\" {\n  triggers = { v = \"plain\" }\n  \
         lifecycle {\n    ignore_changes = [triggers]\n  }\n}",
    );
    std::fs::write(
        dir.path().join("main.tf"),
        format!("{kept}output \"x\" {{ value = null_resource.a[*].triggers.v }}\n"),
    )
    .unwrap();
    let o = oxid(dir.path(), &["plan"]);
    let t = text(&o);
    assert!(
        !o.status.success() && t.contains("Output refers to sensitive values"),
        "{t}"
    );
    assert!(!t.contains("hunter2secretXYZ"), "secret shown:\n{t}");
}

/// A splat over a map whose keys are not known (built by `for`, with a computed key, or a
/// `for_each` resource's instances) is the map as one element, as in OpenTofu: the next step is a
/// key lookup into its values, which keeps their marks. A counted splat stays precise.
#[test]
fn splat_over_a_map_keeps_the_marks_of_its_values() {
    const BASE: &str = r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
  }
}
variable "pw" {
  type      = string
  sensitive = true
  default   = "hunter2secretXYZ"
}
resource "null_resource" "fe" {
  for_each = toset(["k1"])
  triggers = { v = var.pw }
}
resource "null_resource" "cn" {
  count    = 2
  triggers = { p = "plain", v = var.pw }
}
locals {
  dm  = { for k, v in { foo = { s = var.pw } } : k => v }
  lm  = { "${"foo"}" = { s = var.pw } }
  sm  = { for k in ["foo"] : k => { s = sensitive("hunter2secretXYZ") } }
  fes = null_resource.fe
  ffe = { for k, r in null_resource.fe : k => r.triggers }
  rm  = { for k, r in null_resource.fe : k => r }
}
"#;
    const FORMS: [&str; 8] = [
        "local.dm[*].foo.s",
        "local.dm[*].foo",
        "local.dm.*.foo.s",
        "local.lm[*].foo",
        "local.sm[*].foo.s",
        "local.fes[*].k1.triggers.v",
        "local.ffe[*].k1.v",
        "local.rm[*].k1.triggers",
    ];
    const SECRET: &str = "hunter2secretXYZ";
    let dir = project(BASE);
    ok(oxid(dir.path(), &["init"]));
    let write =
        |extra: &str| std::fs::write(dir.path().join("main.tf"), format!("{BASE}{extra}")).unwrap();
    for form in FORMS {
        write(&format!("output \"x\" {{ value = {form} }}\n"));
        let o = oxid(dir.path(), &["plan"]);
        let t = text(&o);
        assert!(
            !o.status.success() && t.contains("Output refers to sensitive values"),
            "{form}:\n{t}"
        );
        assert!(!t.contains(SECRET), "{form}: secret shown:\n{t}");
    }
    // Precise for a counted splat: an unmarked attribute is not refused.
    write("output \"x\" { value = null_resource.cn[*].triggers.p }\n");
    ok(oxid(dir.path(), &["plan"]));

    // Stored in resources: masked at plan and apply, and in state, query and export.
    let resources: String = FORMS
        .iter()
        .enumerate()
        .map(|(i, f)| {
            format!(
                "resource \"null_resource\" \"b{i}\" {{ triggers = {{ w = jsonencode({f}) }} }}\n"
            )
        })
        .collect();
    write(&resources);
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(!plan.contains(SECRET), "secret shown:\n{plan}");
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(!apply.contains(SECRET), "secret shown:\n{apply}");
    ok(oxid(dir.path(), &["state", "export", "-out=x.tfstate"]));
    let exported = std::fs::read_to_string(dir.path().join("x.tfstate")).unwrap();
    let state: serde_json::Value = serde_json::from_str(&exported).unwrap();
    for i in 0..FORMS.len() {
        let shown = ok(oxid(
            dir.path(),
            &["state", "show", &format!("null_resource.b{i}")],
        ));
        assert!(!shown.contains(SECRET), "b{i}: secret shown:\n{shown}");
        let r = state["resources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["name"] == format!("b{i}"))
            .unwrap();
        let marks = &r["instances"][0]["sensitive_attributes"];
        assert!(
            marks.to_string().contains("triggers"),
            "b{i}: not marked in the export: {marks}"
        );
    }
    let rows = ok(oxid(dir.path(), &["query", "SELECT * FROM resources"]));
    assert!(!rows.contains(SECRET), "secret shown:\n{rows}");
}

/// Values whose shape is a list in one case and an object or map in another (an index by a
/// variable into a mixed tuple, `element`, `try`, `for` over a mixed tuple), and maps `zipmap`
/// makes, keep their marks through a splat: an output of them is refused, and a resource
/// storing them shows them nowhere.
#[test]
fn mixed_shapes_and_zipmap_keep_their_marks() {
    const BASE: &str = r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
  }
}
variable "pw" {
  type      = string
  sensitive = true
  default   = "hunter2secretXYZ"
}
variable "i" { default = 1 }
variable "k2" { default = "b" }
resource "null_resource" "fe" {
  for_each = { k1 = "x", k2 = "y" }
  triggers = { v = var.pw, p = each.value }
}
resource "null_resource" "cn" {
  count    = 2
  triggers = { v = var.pw, p = "c${count.index}" }
}
locals {
  om   = { foo = { s = var.pw }, bar = "plain" }
  lf   = [for x in [1] : { s = var.pw }]
  ks   = [for x in ["foo"] : x]
  het  = [for x in [[{ s = var.pw }], { foo = { s = var.pw } }] : x]
  dmt  = { for k, v in { foo = { t = var.pw } } : k => v }
  l1   = [{ foo = { s = var.pw } }]
  z1   = zipmap(["foo"], local.lf)
  z2   = zipmap(local.ks, [{ s = var.pw }])
  t1   = try([for x in [{ s = var.pw }] : x if local.om.nope], local.om)
  t2   = try(local.l1, local.dmt)
  het2 = [[{ s = var.pw }], { foo = { s = var.pw } }]
  e1   = element(local.het2, var.i)
  e2   = local.het2[var.i]
  e3   = { a = [{ s = var.pw }], b = { foo = { s = var.pw } } }[var.k2]
  z    = zipmap(["a", "b"], values(null_resource.fe))
  plain = [for x in [["a"], { foo = { s = "b" } }] : x]
}
"#;
    const SECRET: &str = "hunter2secretXYZ";
    let dir = project(BASE);
    ok(oxid(dir.path(), &["init"]));
    let write =
        |extra: &str| std::fs::write(dir.path().join("main.tf"), format!("{BASE}{extra}")).unwrap();
    for form in [
        "local.e3[*].foo.s",
        "local.e2[*].foo.s",
        "local.e1[*].foo.s",
        "local.het[1][*].foo.s",
        "local.t1[*].foo.s",
        "local.t2[*].foo.s",
        "local.t2[*].foo.t",
        "local.z1[*].foo.s",
        "local.z2[*].foo.s",
        "local.z[*].a.triggers.v",
    ] {
        write(&format!("output \"x\" {{ value = {form} }}\n"));
        let o = oxid(dir.path(), &["plan"]);
        let t = text(&o);
        // `local.t2` is `local.l1`, whose `foo` has no `t`: the value fails to evaluate (as in
        // OpenTofu), with its text hidden, since marks are read from values (design 0003, step
        // 5); before, the output was refused before it was evaluated.
        let refused = match form {
            "local.t2[*].foo.t" => "evaluation failed on a (sensitive value)",
            _ => "Output refers to sensitive values",
        };
        assert!(!o.status.success() && t.contains(refused), "{form}:\n{t}");
        assert!(!t.contains(SECRET), "{form}: secret shown:\n{t}");
    }
    // Unmarked values are not refused, and evaluate as before.
    write(
        "output \"p\" { value = null_resource.cn[*].triggers.p }\n\
         output \"q\" { value = local.plain[1][*].foo.s }\n",
    );
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("\"b\""), "{plan}");

    // R2: through functions into a resource, and its stored state.
    write(
        "resource \"null_resource\" \"r\" {\n  triggers = {\n    \
         z1  = upper(one(local.z1[*].foo.s))\n    \
         het = base64encode(one(local.het[1][*].foo.s))\n    \
         t2  = substr(one(local.t2[*].foo.s), 0, 7)\n  }\n}\n",
    );
    let derived = ["HUNTER2SECRETXYZ", "aHVudGVyMnNlY3JldFhZWg==", "hunter2"];
    let shows = |t: &str| derived.iter().any(|d| t.contains(d)) || t.contains(SECRET);
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(!shows(&plan), "secret shown:\n{plan}");
    let apply = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(!shows(&apply), "secret shown:\n{apply}");
    let shown = ok(oxid(dir.path(), &["state", "show", "null_resource.r"]));
    assert!(!shows(&shown), "secret shown:\n{shown}");
    let rows = ok(oxid(dir.path(), &["query", "SELECT * FROM resources"]));
    assert!(!shows(&rows), "secret shown:\n{rows}");
}

/// A grouping `for` (`k => v...`) makes a list per key, and positions count only in a list the
/// configuration shows (a list shape from saved marks is no longer than its last mark): values
/// read through them keep their marks.
#[test]
fn grouping_for_and_saved_list_marks_keep_their_marks() {
    const BASE: &str = r#"
terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.2.4" }
    random = { source = "hashicorp/random", version = "3.7.2" }
  }
}
variable "pw" {
  type      = string
  sensitive = true
  default   = "hunter2secretXYZ"
}
locals {
  g  = { for k in ["a", "b"] : "g" => ["x", var.pw]... }
  go = { for k in ["a"] : "g" => { "0" = var.pw, "1" = "x" }... }
}
"#;
    const SECRET: &str = "hunter2secretXYZ";
    let refused = |dir: &Path, config: &str, form: &str| {
        std::fs::write(
            dir.join("main.tf"),
            format!("{config}output \"x\" {{ value = {form} }}\n"),
        )
        .unwrap();
        let o = oxid(dir, &["plan"]);
        let t = text(&o);
        assert!(
            !o.status.success() && t.contains("Output refers to sensitive values"),
            "{form}:\n{t}"
        );
        assert!(!t.contains(SECRET), "{form}: secret shown:\n{t}");
    };
    let dir = project(BASE);
    ok(oxid(dir.path(), &["init"]));
    for form in [
        "local.g[\"g\"][0]",
        "local.go[\"g\"][0]",
        "[for k, v in local.g : v[0]]",
        "values(local.g)[0][0]",
    ] {
        refused(dir.path(), BASE, form);
    }
    std::fs::write(
        dir.path().join("main.tf"),
        format!(
            "{BASE}resource \"null_resource\" \"j\" {{ triggers = {{ j = join(\",\", local.g[\"g\"][0]) }} }}\n"
        ),
    )
    .unwrap();
    for args in [vec!["plan"], vec!["apply", "--auto-approve"]] {
        let out = ok(oxid(dir.path(), &args));
        assert!(!out.contains(SECRET), "secret shown:\n{out}");
    }
    let shown = ok(oxid(dir.path(), &["state", "show", "null_resource.j"]));
    assert!(!shown.contains(SECRET), "secret shown:\n{shown}");

    // A list `ignore_changes` keeps, marked at `input[1]` when saved: `element` wraps by its
    // real length, and `reverse` moves its positions.
    for form in [
        "element(random_shuffle.s.input, 4)",
        "reverse(random_shuffle.s.input)[1]",
    ] {
        let dir = project(&format!(
            "{BASE}resource \"random_shuffle\" \"s\" {{ input = [\"p\", var.pw, \"r\"] }}\n"
        ));
        ok(oxid(dir.path(), &["init"]));
        ok(oxid(dir.path(), &["apply", "--auto-approve"]));
        let kept = format!(
            "{BASE}resource \"random_shuffle\" \"s\" {{\n  input = [\"p\", \"q\", \"r\"]\n  \
             lifecycle {{ ignore_changes = [input] }}\n}}\n"
        );
        refused(dir.path(), &kept, form);
    }
}

/// A `for` condition on the key leaves an entry out only where the configuration shows every
/// key: elsewhere the value may have keys it does not show, for which the condition holds. A
/// value `ignore_changes` keeps stays marked under `nonsensitive` (its inner marks are in state),
/// and a `for` variable named `var` is the variable, not `var.*`.
#[test]
fn for_conditions_kept_values_and_shadowing_keep_marks() {
    const BASE: &str = r#"
terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.2.4" }
    random = { source = "hashicorp/random", version = "3.7.2" }
  }
}
variable "pw" {
  type      = string
  sensitive = true
  default   = "hunter2secretXYZ"
}
variable "extra" { default = { z = "1" } }
variable "c" { default = false }
variable "l" { default = ["a", "b", "c"] }
resource "null_resource" "r" {}
resource "null_resource" "q" { triggers = sensitive({ a = var.pw, b = "pub" }) }
resource "random_shuffle" "s" { input = ["a"] }
"#;
    const SECRET: &str = "hunter2secretXYZ";
    let dir = project(BASE);
    ok(oxid(dir.path(), &["init"]));
    let plan_with = |dir: &Path, config: &str, extra: &str| {
        std::fs::write(dir.join("main.tf"), format!("{config}{extra}")).unwrap();
        let o = oxid(dir, &["plan"]);
        let t = text(&o);
        assert!(!t.contains(SECRET), "{extra}: secret shown:\n{t}");
        (o.status.success(), t)
    };
    for form in [
        "[for k, v in merge({ a = var.pw }, var.extra) : var.pw if k == \"z\"]",
        "[for k, v in (var.c ? { a = var.pw } : var.extra) : var.pw if k == \"z\"]",
        "[for i, v in (var.c ? [var.pw] : var.l) : var.pw if i == 2]",
        "{ for k, v in merge({ a = var.pw }, var.extra) : var.pw => v if k == \"z\" }",
        "[for k, v in null_resource.r : var.pw if k == \"id\"]",
        "[for k, v in random_shuffle.s : var.pw if k == \"result_count\"]",
        "[for var in [sensitive([\"a\", var.pw])] : nonsensitive(var)]",
        // A `for` variable does not shadow the roots of another resource's configuration.
        "[for var in [{ pw = \"x\" }] : nonsensitive(null_resource.q.triggers)]",
        "[for var in [{ pw = \"x\" }] : nonsensitive(null_resource.q.triggers)[\"a\"]]",
    ] {
        let (ok_, t) = plan_with(
            dir.path(),
            BASE,
            &format!("output \"x\" {{ value = {form} }}\n"),
        );
        assert!(
            !ok_ && t.contains("Output refers to sensitive values"),
            "{form}:\n{t}"
        );
    }
    // `try` picks `{ a = var.pw }`, which has no key "z": the value is an empty tuple, which
    // OpenTofu does not mark (`issensitive(...)` is false in `tofu console`). Refused before
    // step 5 of design 0003, which reads marks from values; the secret shows nowhere either way.
    let (ok_, t) = plan_with(
        dir.path(),
        BASE,
        "output \"x\" { value = [for k, v in try({ a = var.pw }, var.extra) : var.pw if k == \"z\"] }\n",
    );
    assert!(ok_ && t.contains("x = []"), "{t}");
    // A sensitive `for_each` key is refused before it becomes an address.
    let (ok_, t) = plan_with(
        dir.path(),
        BASE,
        "resource \"null_resource\" \"fe\" {\n  for_each = { for k, v in merge({ a = var.pw }, \
         var.extra) : var.pw => v if k == \"z\" }\n}\n",
    );
    assert!(!ok_ && t.contains("Invalid for_each argument"), "{t}");
    // A literal's keys are all shown: the condition still leaves entries out.
    let (ok_, t) = plan_with(
        dir.path(),
        BASE,
        "output \"x\" { value = [for k, v in { a = var.pw, b = \"p\" } : v if k == \"b\"] }\n\
         output \"y\" { value = [for var in [[\"a\", \"b\"]] : var[1]] }\n",
    );
    assert!(ok_ && t.contains("\"p\"") && t.contains("\"b\""), "{t}");

    // NS: `nonsensitive` of a value `ignore_changes` keeps.
    let ns = BASE.replace(
        "resource \"random_shuffle\" \"s\" { input = [\"a\"] }",
        "resource \"random_shuffle\" \"s\" { input = sensitive([\"p\", var.pw]) }",
    );
    std::fs::write(dir.path().join("main.tf"), &ns).unwrap();
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let kept = BASE.replace(
        "resource \"random_shuffle\" \"s\" { input = [\"a\"] }",
        "resource \"random_shuffle\" \"s\" {\n  input = [\"p\", \"q\"]\n  \
         lifecycle { ignore_changes = [input] }\n}",
    );
    let (ok_, t) = plan_with(
        dir.path(),
        &kept,
        "output \"x\" { value = nonsensitive(random_shuffle.s.input) }\n",
    );
    assert!(
        !ok_ && t.contains("Output refers to sensitive values"),
        "{t}"
    );
}

/// `state export` writes every stored mark (a value `ignore_changes` kept has its marks only
/// there), plus what the configuration marks.
#[test]
fn state_export_keeps_the_stored_marks() {
    const BASE: &str = r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
  }
}
variable "pw" {
  type      = string
  sensitive = true
  default   = "hunter2secretXYZ"
}
"#;
    let dir = project(&format!(
        "{BASE}resource \"null_resource\" \"a\" {{ triggers = {{ v = var.pw }} }}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    std::fs::write(
        dir.path().join("main.tf"),
        format!(
            "{BASE}resource \"null_resource\" \"a\" {{\n  triggers = {{ v = \"plain\" }}\n  \
             lifecycle {{\n    ignore_changes = [triggers]\n  }}\n}}\n"
        ),
    )
    .unwrap();
    ok(oxid(dir.path(), &["state", "export", "-out=x.tfstate"]));
    let state: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(dir.path().join("x.tfstate")).unwrap())
            .unwrap();
    let marks = &state["resources"][0]["instances"][0]["sensitive_attributes"];
    assert!(
        marks.to_string().contains("triggers"),
        "marks not exported: {marks}"
    );
}

/// `count` errors are OpenTofu's, for each kind of unsuitable value.
#[test]
fn count_errors_match_opentofu() {
    for (count, message) in [
        (
            "1.5",
            "value must be a whole number, between -9223372036854775808 and 9223372036854775807.",
        ),
        ("\"7.25\"", "value must be a whole number, between"),
        ("1e300", "value must be a whole number, between"),
        ("-7", "must be greater than or equal to zero."),
        ("\"-3\"", "must be greater than or equal to zero."),
        ("\"abc\"", "Invalid expression value: a number is required."),
        (
            "null",
            "The given \"count\" argument value is null. An integer is required.",
        ),
        ("true", "number required, but have bool."),
        ("[1]", "number required, but have tuple."),
    ] {
        let dir = project(&format!(
            "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{ count = {count} }}\n"
        ));
        ok(oxid(dir.path(), &["init"]));
        let o = oxid(dir.path(), &["plan"]);
        let t = text(&o);
        assert!(
            !o.status.success() && t.contains(message),
            "count = {count}:\n{t}"
        );
    }
}

/// Whether a Docker daemon for Linux containers answers (the tests use Linux networks;
/// Windows runners have a Windows-containers daemon, whose networks the provider reads
/// differently).
fn docker_up() -> bool {
    use std::io::Read;
    // `docker info` hangs while the daemon is down: give it 10s.
    Command::new("docker")
        .args(["info", "--format", "{{.OSType}}"])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .is_ok_and(|mut c| {
            for _ in 0..100 {
                if let Ok(Some(s)) = c.try_wait() {
                    let mut os = String::new();
                    let _ = c.stdout.take().map(|mut o| o.read_to_string(&mut os));
                    return s.success() && os.trim() == "linux";
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            let _ = c.kill();
            let _ = c.wait();
            false
        })
}

/// A dependency that drifted (refresh returns other values than state) but is unchanged: apply
/// passes on the refreshed values its dependents were planned with, instead of the stored ones,
/// which made every apply refuse ("differs from the approved plan"). Needs Docker: its provider
/// refreshes from the live object.
#[test]
fn apply_uses_refreshed_values_of_unchanged_dependencies() {
    if !docker_up() {
        common::skip_without_linux_containers("no Docker daemon for Linux containers");
        return;
    }
    struct Network(String);
    impl Drop for Network {
        fn drop(&mut self) {
            let _ = Command::new("docker")
                .args(["network", "rm", &self.0])
                .output();
        }
    }
    let net = Network(format!(
        "oxid-test-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    ));
    let dir = project(&format!(
        r#"
terraform {{
  required_providers {{
    docker = {{ source = "kreuzwerker/docker", version = "3.6.2" }}
    null   = {{ source = "hashicorp/null", version = "3.2.4" }}
  }}
}}
variable "w" {{
  type    = string
  default = "x"
}}
resource "docker_network" "n" {{ name = "{}" }}
resource "null_resource" "b" {{
  triggers = {{ d = docker_network.n.driver, w = var.w }}
}}
"#,
        net.0
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    // Drift: state says another driver than the live network has.
    let conn = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
    conn.execute(
        "UPDATE resources SET attributes_json = json_set(attributes_json, '$.driver', 'drifted')
         WHERE address = 'docker_network.n'",
        [],
    )
    .unwrap();
    ok(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("TF_VAR_w", "y")],
    ));
    assert_eq!(
        attributes(dir.path(), "null_resource.b")["triggers"]["d"],
        "bridge"
    );
}

/// The never-imported-state guard is for `default`, where init imports: a new workspace starts
/// empty, as in Terraform, and plans.
#[test]
fn empty_state_guard_leaves_other_workspaces_alone() {
    let dir = project(&format!(
        "{NULL_ONLY}\nterraform {{\n  backend \"local\" {{\n    path = \"s/t.tfstate\"\n  }}\n}}\nresource \"null_resource\" \"a\" {{}}\n"
    ));
    std::fs::create_dir(dir.path().join("s")).unwrap();
    std::fs::write(
        dir.path().join("s/t.tfstate"),
        opentofu_state("registry.opentofu.org"),
    )
    .unwrap();
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["workspace", "new", "dev"]));
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("1 to add"), "{plan}");
}

/// Init does not import again into a workspace that was used, even if it is empty now (all
/// destroyed), and so does not fail when the backend cannot be reached any more.
#[test]
fn init_does_not_import_into_a_used_workspace() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    ok(oxid(dir.path(), &["destroy", "--auto-approve"]));
    assert!(state_addresses(dir.path()).is_empty());
    // A backend added (or unreachable now): the used workspace reads nothing, no network.
    let main = std::fs::read_to_string(dir.path().join("main.tf")).unwrap();
    std::fs::write(
        dir.path().join("main.tf"),
        format!(
            "{main}terraform {{\n  backend \"s3\" {{\n    bucket   = \"b\"\n    key      = \"k.tfstate\"\n    region   = \"us-east-1\"\n    endpoint = \"http://127.0.0.1:1\"\n  }}\n}}\n"
        ),
    )
    .unwrap();
    let aws = [
        ("AWS_ACCESS_KEY_ID", "x"),
        ("AWS_SECRET_ACCESS_KEY", "y"),
        ("AWS_EC2_METADATA_DISABLED", "true"),
        ("AWS_MAX_ATTEMPTS", "1"),
    ];
    ok(oxid_env(dir.path(), &["init"], &aws));
}

/// A replacement approved because a force-new value was unknown at plan stays a replacement at
/// apply even when that value turns out unchanged, as in OpenTofu (which plans the new object
/// as a create and keeps the approved action); it was refused as "now NoOp".
#[test]
fn approved_replacement_with_unknown_trigger_is_applied() {
    let dir = project(&format!(
        r#"{NULL_ONLY}
variable "v" {{
  type    = string
  default = "one"
}}
resource "null_resource" "a" {{
  triggers = {{ v = var.v }}
}}
data "null_data_source" "d" {{
  inputs     = {{ k = "same" }}
  depends_on = [null_resource.a]
}}
resource "null_resource" "b" {{
  triggers = {{ k = data.null_data_source.d.outputs["k"] }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let before = attributes(dir.path(), "null_resource.b")["id"].clone();
    let out = ok(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("TF_VAR_v", "two")],
    ));
    assert!(out.contains("2 added"), "{out}");
    assert_ne!(attributes(dir.path(), "null_resource.b")["id"], before);
}

/// Values of a data source's sensitive attributes are masked in evaluation errors too.
#[test]
fn evaluation_errors_mask_sensitive_data_source_values() {
    const SECRET: &str = "TopSecret-file-456";
    let dir = project(
        r#"
terraform {
  required_providers {
    null  = { source = "hashicorp/null", version = "3.2.4" }
    local = { source = "hashicorp/local", version = "2.5.3" }
  }
}
data "local_sensitive_file" "f" {
  filename = "${path.module}/secret.txt"
}
resource "null_resource" "a" {
  triggers = { n = tonumber(data.local_sensitive_file.f.content) }
}
"#,
    );
    std::fs::write(dir.path().join("secret.txt"), SECRET).unwrap();
    ok(oxid(dir.path(), &["init"]));
    for args in [&["plan"][..], &["apply", "--auto-approve"][..]] {
        let o = oxid(dir.path(), args);
        let t = text(&o);
        assert!(!o.status.success(), "{t}");
        assert!(!t.contains(SECRET), "{args:?}: secret shown:\n{t}");
    }
}

const TWO_LOCAL_FILES: &str = r#"
terraform {
  required_providers {
    local = { source = "hashicorp/local", version = "2.5.3" }
  }
}
resource "local_file" "f" {
  content  = "x"
  filename = "${path.module}/f.txt"
}
resource "local_file" "g" {
  content  = "y"
  filename = "${path.module}/g.txt"
}
"#;

/// The deletes `plan --destroy` previews (JSON), sorted.
fn destroy_preview(dir: &Path, extra: &[&str]) -> Vec<String> {
    let args = [&["plan", "--destroy", "--json"][..], extra].concat();
    let plan = stdout_json(&oxid(dir, &args));
    let mut deletes: Vec<String> = plan["resource_changes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["change"]["actions"] == serde_json::json!(["delete"]))
        .map(|c| c["address"].as_str().unwrap().to_string())
        .collect();
    deletes.sort();
    deletes
}

/// Destroy refreshes every object first (ReadResource), as Terraform and OpenTofu do: one
/// deleted outside oxid is not destroyed and not in the preview; its row is removed and
/// reported. The preview lists exactly what destroy deletes.
#[test]
fn destroy_refreshes_and_forgets_objects_gone_outside_oxid() {
    let dir = project(TWO_LOCAL_FILES);
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    std::fs::remove_file(dir.path().join("f.txt")).unwrap();

    assert_eq!(destroy_preview(dir.path(), &[]), ["local_file.g"]);
    let out = ok(oxid(dir.path(), &["destroy", "--auto-approve"]));
    assert!(out.contains("local_file.f: Refreshing state..."), "{out}");
    assert!(out.contains("local_file.g: Refreshing state..."), "{out}");
    assert!(
        out.contains("local_file.f: No longer exists (deleted outside oxid)"),
        "{out}"
    );
    assert!(out.contains("- local_file.g"), "{out}");
    assert!(!out.contains("- local_file.f"), "{out}");
    assert!(out.contains("Resources: 1 destroyed"), "{out}");
    assert!(state_addresses(dir.path()).is_empty());
    assert!(!dir.path().join("g.txt").exists());
    let forgot = query(
        dir.path(),
        "SELECT address FROM resource_history WHERE action = 'forget'",
    );
    assert_eq!(forgot, [serde_json::json!({"address": "local_file.f"})]);
}

/// A refresh that fails stops the destroy before anything is deleted. (Not as root: root
/// reads a mode-000 file.)
#[cfg(unix)]
#[test]
fn destroy_refresh_failure_deletes_nothing() {
    use std::os::unix::fs::PermissionsExt;
    let dir = project(TWO_LOCAL_FILES);
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    // local_file cannot read it back: ReadResource fails
    let f = dir.path().join("f.txt");
    std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o000)).unwrap();

    let o = oxid(dir.path(), &["destroy", "--auto-approve"]);
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(t.contains("local_file.f: refreshing state failed"), "{t}");
    assert!(dir.path().join("g.txt").exists(), "{t}");
    assert_eq!(
        state_addresses(dir.path()),
        ["local_file.f", "local_file.g"]
    );
    std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o644)).unwrap();
}

/// The addresses destroy's own preview lists for deletion, sorted.
fn destroy_listed(out: &str) -> Vec<String> {
    let mut listed: Vec<String> = out
        .lines()
        .filter_map(|l| l.strip_prefix("  - "))
        .map(str::to_string)
        .collect();
    listed.sort();
    listed
}

/// Destroy sees state at the addresses plan moves it to when `count` is added or removed
/// (`x` <-> `x[0]`): a `prevent_destroy` resource that gained `count` is still protected.
#[test]
fn destroy_keeps_prevent_destroy_after_count_is_added() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"x\" {{\n  lifecycle {{ prevent_destroy = true }}\n}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    std::fs::write(
        dir.path().join("main.tf"),
        format!(
            "{NULL_ONLY}\nresource \"null_resource\" \"x\" {{\n  count = 1\n  lifecycle {{ prevent_destroy = true }}\n}}\n"
        ),
    )
    .unwrap();
    for refresh in ["-refresh=true", "-refresh=false"] {
        let o = oxid(dir.path(), &["destroy", refresh, "--auto-approve"]);
        let t = text(&o);
        assert!(!o.status.success(), "{refresh}: destroyed:\n{t}");
        assert!(t.contains("prevent_destroy"), "{refresh}: {t}");
        assert_eq!(state_addresses(dir.path()), ["null_resource.x"]);
    }
}

/// After `count` is added to one resource and removed from another, `plan --destroy` and
/// destroy's preview list the same (moved) addresses, and destroy removes every row.
#[test]
fn destroy_preview_matches_after_count_changes() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"x\" {{}}\nresource \"null_resource\" \"y\" {{ count = 1 }}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    std::fs::write(
        dir.path().join("main.tf"),
        format!(
            "{NULL_ONLY}\nresource \"null_resource\" \"x\" {{ count = 1 }}\nresource \"null_resource\" \"y\" {{}}\n"
        ),
    )
    .unwrap();
    let expected = ["null_resource.x[0]", "null_resource.y"];
    assert_eq!(destroy_preview(dir.path(), &[]), expected);
    assert_eq!(destroy_preview(dir.path(), &["-refresh=false"]), expected);
    let out = ok(oxid(dir.path(), &["destroy", "--auto-approve"]));
    assert_eq!(destroy_listed(&out), expected, "{out}");
    assert!(out.contains("Resources: 2 destroyed"), "{out}");
    assert!(state_addresses(dir.path()).is_empty());
}

/// When everything destroy would delete is already gone, there is nothing to approve: destroy
/// says so and only removes the rows, without a prompt (Terraform: "No changes").
#[test]
fn destroy_with_everything_gone_only_forgets_rows() {
    let dir = project(TWO_LOCAL_FILES);
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    std::fs::remove_file(dir.path().join("f.txt")).unwrap();
    std::fs::remove_file(dir.path().join("g.txt")).unwrap();
    let out = ok(oxid(dir.path(), &["destroy"]));
    assert!(
        out.contains("Nothing left to delete: 2 resource(s) already deleted outside oxid"),
        "{out}"
    );
    assert!(!out.contains("Do you really want"), "{out}");
    assert!(state_addresses(dir.path()).is_empty());
}

/// `-target` with an object gone outside oxid: it is forgotten, its dependents destroyed.
#[test]
fn targeted_destroy_forgets_a_gone_target() {
    let dir = project(
        r#"
terraform {
  required_providers {
    local = { source = "hashicorp/local", version = "2.5.3" }
  }
}
resource "local_file" "f" {
  content  = "x"
  filename = "${path.module}/f.txt"
}
resource "local_file" "g" {
  content  = "${local_file.f.content}-y"
  filename = "${path.module}/g.txt"
}
resource "local_file" "h" {
  content  = "z"
  filename = "${path.module}/h.txt"
}
"#,
    );
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    std::fs::remove_file(dir.path().join("f.txt")).unwrap();
    let target = ["--target", "local_file.f"];
    assert_eq!(destroy_preview(dir.path(), &target), ["local_file.g"]);
    let out = ok(oxid(
        dir.path(),
        &["destroy", "--target", "local_file.f", "--auto-approve"],
    ));
    assert_eq!(destroy_listed(&out), ["local_file.g"], "{out}");
    assert!(out.contains("Resources: 1 destroyed"), "{out}");
    assert_eq!(state_addresses(dir.path()), ["local_file.h"]);
    assert!(dir.path().join("h.txt").exists());
}

/// An object gone outside oxid whose resource is no longer configured is refreshed through
/// its stored provider and forgotten, not destroyed.
#[test]
fn destroy_forgets_a_gone_object_no_longer_configured() {
    let dir = project(TWO_LOCAL_FILES);
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    std::fs::remove_file(dir.path().join("f.txt")).unwrap();
    // Configuration without local_file.f
    let config = TWO_LOCAL_FILES.replace(
        "resource \"local_file\" \"f\" {\n  content  = \"x\"\n  filename = \"${path.module}/f.txt\"\n}\n",
        "",
    );
    assert!(!config.contains("\"f\""));
    std::fs::write(dir.path().join("main.tf"), config).unwrap();
    assert_eq!(destroy_preview(dir.path(), &[]), ["local_file.g"]);
    let out = ok(oxid(dir.path(), &["destroy", "--auto-approve"]));
    assert!(
        out.contains("local_file.f: No longer exists (deleted outside oxid)"),
        "{out}"
    );
    assert_eq!(destroy_listed(&out), ["local_file.g"], "{out}");
    assert!(out.contains("Resources: 1 destroyed"), "{out}");
    assert!(state_addresses(dir.path()).is_empty());
}

/// A destroy waiting at its prompt is refused once another run changed what it would
/// destroy: the versions it refreshed and showed are checked again under the locks.
#[test]
fn destroy_is_refused_after_state_changes_at_its_prompt() {
    use std::io::{BufRead, BufReader, Read, Write};
    let dir = project(&format!(
        r#"{NULL_ONLY}
variable "v" {{
  type    = string
  default = "one"
}}
resource "null_resource" "a" {{
  triggers = {{ v = var.v }}
}}
resource "null_resource" "b" {{}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));

    let mut d = Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir.path())
        .args(["-c", ".", "-w", ".oxid", "destroy"])
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let stdout = d.stdout.take().unwrap();
    let reader = std::thread::spawn(move || {
        let mut all = String::new();
        for line in BufReader::new(stdout).lines() {
            let line = line.unwrap();
            if line.contains("Do you really want to destroy") {
                tx.send(()).unwrap();
            }
            all.push_str(&line);
            all.push('\n');
        }
        all
    });
    rx.recv_timeout(std::time::Duration::from_secs(120))
        .expect("destroy never prompted");

    // Another run replaces null_resource.a while destroy waits.
    ok(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("TF_VAR_v", "two")],
    ));

    d.stdin.take().unwrap().write_all(b"yes\n").unwrap();
    let status = d.wait().unwrap();
    let mut err = String::new();
    d.stderr.take().unwrap().read_to_string(&mut err).unwrap();
    let out = reader.join().unwrap() + &err;
    assert!(!status.success(), "the stale destroy ran:\n{out}");
    assert!(
        out.contains("State changed after this destroy plan was made"),
        "{out}"
    );
    assert_eq!(
        state_addresses(dir.path()),
        ["null_resource.a", "null_resource.b"]
    );
    let run = query(
        dir.path(),
        "SELECT status, error_code FROM runs WHERE operation = 'destroy'",
    );
    assert_eq!(run.len(), 1, "{run:?}");
    assert_eq!(run[0]["status"], "refused", "{run:?}");
    assert_eq!(run[0]["error_code"], "plan_stale", "{run:?}");
}

/// `-refresh=false` destroys from stored state without reading anything: the object deleted
/// outside oxid is previewed and destroyed (its delete is a no-op) like the others.
#[test]
fn destroy_refresh_false_skips_the_refresh() {
    let dir = project(TWO_LOCAL_FILES);
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    std::fs::remove_file(dir.path().join("f.txt")).unwrap();

    assert_eq!(
        destroy_preview(dir.path(), &["-refresh=false"]),
        ["local_file.f", "local_file.g"]
    );
    let out = ok(oxid(
        dir.path(),
        &["destroy", "-refresh=false", "--auto-approve"],
    ));
    assert!(!out.contains("Refreshing state"), "{out}");
    assert!(out.contains("- local_file.f"), "{out}");
    assert!(out.contains("Resources: 2 destroyed"), "{out}");
    assert!(state_addresses(dir.path()).is_empty());
}

/// An unchanged resource a change reads is not locked by apply: if another run replaces it
/// while the apply runs, the change is refused when it starts instead of using stale values.
#[test]
fn apply_refuses_a_dependency_replaced_while_it_runs() {
    use std::io::{BufRead, BufReader, Read};
    let dir = project(
        r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
    time = { source = "hashicorp/time", version = "0.13.1" }
  }
}
variable "v" {
  type    = string
  default = "one"
}
variable "on" {
  type    = bool
  default = false
}
resource "null_resource" "d" {
  triggers = { v = var.v }
}
resource "time_sleep" "s" {
  count           = var.on ? 1 : 0
  create_duration = "4s"
}
resource "null_resource" "b" {
  count    = var.on ? 1 : 0
  triggers = { d = null_resource.d.id, s = time_sleep.s[0].id }
}
"#,
    );
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));

    let mut r1 = Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir.path())
        .args(["-c", ".", "-w", ".oxid", "apply", "--auto-approve"])
        .env("NO_COLOR", "1")
        .env("TF_VAR_on", "true")
        .env_remove("OXID_DATABASE_URL")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let stdout = r1.stdout.take().unwrap();
    let reader = std::thread::spawn(move || {
        let mut all = String::new();
        for line in BufReader::new(stdout).lines() {
            let line = line.unwrap();
            if line.contains("time_sleep.s[0]: Creating") {
                tx.send(()).unwrap();
            }
            all.push_str(&line);
            all.push('\n');
        }
        all
    });
    rx.recv_timeout(std::time::Duration::from_secs(60))
        .expect("apply never started time_sleep.s[0]");
    // R2 replaces the dependency while R1 waits for the sleep.
    ok(oxid_env(
        dir.path(),
        &["apply", "--auto-approve", "--target", "null_resource.d"],
        &[("TF_VAR_v", "two")],
    ));
    let status = r1.wait().unwrap();
    let mut err = String::new();
    r1.stderr.take().unwrap().read_to_string(&mut err).unwrap();
    let out = reader.join().unwrap() + &err;
    assert!(!status.success(), "applied with a stale dependency:\n{out}");
    assert!(
        out.contains("null_resource.d (read by null_resource.b[0]) changed in state while"),
        "{out}"
    );
    assert!(!state_addresses(dir.path()).contains(&"null_resource.b[0]".to_string()));
}

/// A reader that goes away (`oxid graph | head -1`) ends oxid quietly, with no panic message,
/// although SIGPIPE stays ignored so a closed provider socket cannot kill a run.
#[test]
fn closed_stdout_exits_quietly() {
    let body: String = (0..300)
        .map(|i| format!("resource \"null_resource\" \"r{i}\" {{}}\n"))
        .collect();
    let dir = project(&format!("{NULL_ONLY}\n{body}"));
    let mut child = Command::new(env!("CARGO_BIN_EXE_oxid"))
        .arg("graph")
        .current_dir(dir.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    drop(child.stdout.take());
    let out = child.wait_with_output().unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(!err.contains("panicked"), "{err}");
    assert!(
        !out.status.success(),
        "graph should stop on the closed pipe"
    );
}

/// SIGPIPE does not kill a run. On Linux a write to a provider's unix socket that the
/// provider already closed raises it, and with the default disposition oxid died mid-run with
/// no message (CI saw `signal: 13 (SIGPIPE)`).
#[cfg(unix)]
#[test]
fn sigpipe_does_not_kill_a_run() {
    let dir = project(
        r#"
terraform {
  required_providers {
    time = { source = "hashicorp/time", version = "0.13.1" }
  }
}
resource "time_sleep" "s" { create_duration = "3s" }
"#,
    );
    ok(oxid(dir.path(), &["init"]));
    let child = Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir.path())
        .args(["-c", ".", "-w", ".oxid", "apply", "--auto-approve"])
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(1500));
    // SAFETY: signals the child we just started.
    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGPIPE) };
    ok(child.wait_with_output().unwrap());
}

/// `terraform.workspace` is the selected workspace's name (issue #5, PR #9).
#[test]
fn terraform_workspace_is_the_selected_name() {
    let dir = project("output \"ws\" { value = terraform.workspace }\n");
    ok(oxid(dir.path(), &["init"]));
    let out = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(out.contains("ws = \"default\""), "{out}");
    ok(oxid(dir.path(), &["workspace", "new", "dev"]));
    let out = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(out.contains("ws = \"dev\""), "{out}");
}

/// `oxid validate` refuses what `plan` refuses without values: unknown functions and
/// undeclared names.
#[test]
fn validate_refuses_unknown_functions() {
    let dir = project("output \"o\" { value = nosuchfn(1) }\n");
    let o = oxid(dir.path(), &["validate"]);
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(t.contains("unknown function `nosuchfn()`"), "{t}");
    let dir = project("output \"o\" { value = var.missing }\n");
    let o = oxid(dir.path(), &["validate"]);
    assert!(!o.status.success(), "{}", text(&o));
}

/// `-var` and `-var-file` override .tfvars files, and a later one overrides an earlier one, as in
/// Terraform; list-typed variables take an HCL value; an undeclared name is an error.
#[test]
fn var_and_var_file_apply_in_command_line_order() {
    let dir = project(
        "variable \"name\" { default = \"def\" }\n\
         variable \"ids\" {\n  type    = list(string)\n  default = []\n}\n\
         output \"name\" { value = var.name }\n\
         output \"ids\" { value = length(var.ids) }\n",
    );
    std::fs::write(dir.path().join("terraform.tfvars"), "name = \"tfvars\"\n").unwrap();
    std::fs::write(dir.path().join("a.tfvars"), "name = \"file\"\n").unwrap();
    ok(oxid(dir.path(), &["init"]));
    let out = ok(oxid(
        dir.path(),
        &[
            "plan",
            "-var-file=a.tfvars",
            "-var",
            "name=cli",
            "-var",
            "ids=[\"x\",\"y\"]",
        ],
    ));
    assert!(out.contains("name = \"cli\""), "{out}");
    assert!(out.contains("ids  = 2"), "{out}");
    let out = ok(oxid(
        dir.path(),
        &["plan", "-var", "name=cli", "--var-file", "a.tfvars"],
    ));
    assert!(out.contains("name = \"file\""), "{out}");
    let o = oxid(dir.path(), &["plan", "-var", "nope=1"]);
    assert!(!o.status.success(), "{}", text(&o));
    assert!(
        text(&o).contains("no variable \"nope\" is declared"),
        "{}",
        text(&o)
    );
}

#[track_caller]
fn refused(dir: &Path, args: &[&str], env: &[(&str, &str)], needle: &str) -> String {
    let o = oxid_env(dir, args, env);
    let t = text(&o);
    assert!(!o.status.success(), "{args:?} should fail:\n{t}");
    assert!(t.contains(needle), "{args:?}: expected `{needle}` in:\n{t}");
    t
}

/// A second declaration of a name is refused at load time (Terraform: "Duplicate resource
/// ... configuration"), in another file or the same one, instead of creating the object twice.
#[test]
fn duplicate_declarations_are_refused() {
    // Across files: plan, apply and validate all refuse, and nothing is created.
    let dir = project(&format!(
        "{NULL_ONLY}resource \"null_resource\" \"a\" {{}}\n"
    ));
    std::fs::write(
        dir.path().join("z.tf"),
        "\nresource \"null_resource\" \"a\" {}\n",
    )
    .unwrap();
    for args in [&["validate"][..], &["plan"], &["apply", "--auto-approve"]] {
        let t = refused(
            dir.path(),
            args,
            &[],
            "Duplicate resource \"null_resource\" configuration: A null_resource resource named \"a\" was already declared at ",
        );
        assert!(t.contains("z.tf:2") && t.contains("main.tf:7"), "{t}");
    }

    // Within one file, for each kind of name.
    for (body, needle) in [
        (
            "resource \"null_resource\" \"a\" {}\nresource \"null_resource\" \"a\" {}",
            "Duplicate resource \"null_resource\" configuration",
        ),
        (
            "data \"null_data_source\" \"d\" {}\ndata \"null_data_source\" \"d\" {}",
            "Duplicate data \"null_data_source\" configuration",
        ),
        (
            "variable \"v\" {}\nvariable \"v\" {}",
            "Duplicate variable declaration: A variable named \"v\"",
        ),
        (
            "output \"o\" { value = 1 }\noutput \"o\" { value = 2 }",
            "Duplicate output definition: An output named \"o\"",
        ),
        (
            "locals { n = \"prod\" }\nlocals { n = \"test\" }",
            "Duplicate local value definition: A local value named \"n\"",
        ),
        (
            "provider \"null\" {}\nprovider \"null\" {}",
            "Duplicate provider configuration: A default (non-aliased) provider configuration for \"null\"",
        ),
        (
            "provider \"null\" { alias = \"x\" }\nprovider \"null\" { alias = \"x\" }",
            "with alias \"x\" was already given",
        ),
    ] {
        let dir = project(&format!("{NULL_ONLY}{body}\n"));
        refused(dir.path(), &["validate"], &[], needle);
    }
    // Distinct aliases are fine.
    let dir = project(&format!(
        "{NULL_ONLY}provider \"null\" {{}}\nprovider \"null\" {{ alias = \"x\" }}\n"
    ));
    ok(oxid(dir.path(), &["validate"]));
}

/// Override files are merged into the blocks they override, as in Terraform, not loaded as
/// ordinary files (which would declare their blocks twice). The merge rules are in
/// tests/override_files_test.rs.
#[test]
fn override_files_are_merged() {
    for name in ["override.tf", "a_override.tf", "a_override.tf.json"] {
        let dir = project(&format!(
            "{NULL_ONLY}resource \"null_resource\" \"a\" {{}}\n"
        ));
        let content = match name.ends_with(".json") {
            true => "{\"resource\": {\"null_resource\": {\"a\": {}}}}",
            false => "resource \"null_resource\" \"a\" {}\n",
        };
        std::fs::write(dir.path().join(name), content).unwrap();
        let t = ok(oxid(dir.path(), &["validate"]));
        assert!(t.contains("1 resource(s)"), "{t}");
    }
}

/// `for_each` over a list or tuple is refused as in Terraform (duplicates would create the
/// same address twice); `toset(...)` and a `set(string)` variable deduplicate.
#[test]
fn for_each_over_a_list_is_refused() {
    for (decl, each, ty) in [
        ("", "[\"x\", \"x\"]", "tuple"),
        (
            "variable \"l\" { default = [\"p\", \"p\"] }",
            "concat(var.l, [\"q\"])",
            "tuple",
        ),
        (
            "variable \"l\" {\n  type    = list(string)\n  default = [\"p\"]\n}",
            "var.l",
            "list of string",
        ),
    ] {
        let dir = project(&format!(
            "{NULL_ONLY}{decl}\nresource \"null_resource\" \"a\" {{ for_each = {each} }}\n"
        ));
        ok(oxid(dir.path(), &["init"]));
        refused(
            dir.path(),
            &["plan"],
            &[],
            &format!(
                "must be a map, or set of strings, and you have provided a value of type {ty}"
            ),
        );
    }
    let dir = project(&format!(
        r#"{NULL_ONLY}
variable "s" {{
  type    = set(string)
  default = ["b", "b"]
}}
locals {{ l = toset(["x", "x"]) }}
resource "null_resource" "a" {{ for_each = local.l }}
resource "null_resource" "b" {{ for_each = var.s }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let out = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(out.contains("2 added"), "{out}");
    assert_eq!(
        state_addresses(dir.path()),
        ["null_resource.a[\"x\"]", "null_resource.b[\"b\"]"]
    );

    // A conditional, `try` or `coalesce` with a set branch is a set (branch types unify, as
    // in Terraform): the on/off pattern plans, and a list branch's duplicates collapse.
    let dir = project(&format!(
        r#"{NULL_ONLY}
variable "on" {{ default = true }}
variable "l" {{
  type    = list(string)
  default = ["p", "q"]
}}
resource "null_resource" "a" {{ for_each = var.on ? toset(var.l) : [] }}
resource "null_resource" "b" {{ for_each = try(toset(var.l), []) }}
resource "null_resource" "c" {{ for_each = coalesce(toset(var.l), []) }}
resource "null_resource" "d" {{ for_each = var.on ? ["x", "x"] : toset([]) }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("7 to add"), "{plan}");
    let plan = ok(oxid_env(dir.path(), &["plan"], &[("TF_VAR_on", "false")]));
    assert!(plan.contains("4 to add"), "{plan}");
}

/// `prevent_destroy` protects instances removed by lowering `count` or shrinking `for_each`
/// while the resource block is still configured (Terraform: "Instance cannot be destroyed"),
/// in plan, apply and destroy.
#[test]
fn prevent_destroy_blocks_shrinking_count_and_for_each() {
    let dir = project(&format!(
        r#"{NULL_ONLY}
variable "n" {{ default = 2 }}
variable "keys" {{
  type    = set(string)
  default = ["a", "b"]
}}
resource "null_resource" "c" {{
  count = var.n
  lifecycle {{ prevent_destroy = true }}
}}
resource "null_resource" "e" {{
  for_each = var.keys
  lifecycle {{ prevent_destroy = true }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let all = state_addresses(dir.path());
    assert_eq!(all.len(), 4);
    let needle = "Instance cannot be destroyed: Resource null_resource.c[";
    for n in ["1", "0"] {
        refused(dir.path(), &["plan"], &[("TF_VAR_n", n)], needle);
        refused(
            dir.path(),
            &["apply", "--auto-approve"],
            &[("TF_VAR_n", n)],
            needle,
        );
    }
    refused(
        dir.path(),
        &["plan"],
        &[("TF_VAR_keys", "[\"a\"]")],
        "Resource null_resource.e[\"b\"] has lifecycle.prevent_destroy set",
    );
    // No instance configured: only the orphan check can refuse the destroy.
    refused(
        dir.path(),
        &["destroy", "--auto-approve"],
        &[("TF_VAR_n", "0"), ("TF_VAR_keys", "[]")],
        "has lifecycle.prevent_destroy set",
    );
    assert_eq!(state_addresses(dir.path()), all);
}

/// Rows written by the previous version (main at 29e33e4, before typed values: sets, lists,
/// maps and objects as plain JSON, numbers past f64, a sensitive value) plan no changes with
/// this version, with and without refresh, and apply then changes nothing. Needs that binary:
/// `OXID_PREV_BIN=<path to oxid built at 29e33e4>`; skipped without it. (A dynamic attribute,
/// whose stored form did change, is covered by `determine_action_cases` in eval_test.rs: no
/// provider these tests download has one.)
#[test]
fn rows_of_the_previous_version_plan_no_changes() {
    let Ok(prev) = std::env::var("OXID_PREV_BIN") else {
        eprintln!("skipped: OXID_PREV_BIN unset (an oxid binary older than typed values)");
        return;
    };
    let dir = project(
        r#"
terraform {
  required_providers {
    tfcoremock = { source = "hashicorp/tfcoremock", version = "0.3.0" }
    random     = { source = "hashicorp/random", version = "3.7.2" }
    null       = { source = "hashicorp/null", version = "3.2.4" }
  }
}
variable "pw" {
  default   = "s3cret-pw"
  sensitive = true
}
resource "tfcoremock_complex_resource" "c" {
  number  = 0.1
  float   = 1.5
  integer = 9007199254740993
  string  = var.pw
  set     = [{ string = "b" }, { string = "a" }]
  list    = [{ number = 1 }, { number = 2.25 }]
  map     = { k = { bool = true }, j = { string = "x" } }
  object  = { string = "o", number = 3 }
}
resource "random_password" "p" {
  length = 12
}
resource "null_resource" "n" {
  triggers = {
    a = random_password.p.result
    b = tostring(tfcoremock_complex_resource.c.number)
    c = join(",", [for s in tfcoremock_complex_resource.c.set : s.string])
  }
}
"#,
    );
    let old = |args: &[&str]| {
        let o = Command::new(&prev)
            .current_dir(dir.path())
            .args(["-c", ".", "-w", ".oxid"])
            .args(args)
            .env("NO_COLOR", "1")
            .env_remove("OXID_DATABASE_URL")
            .stdin(Stdio::null())
            .output()
            .unwrap();
        ok(o)
    };
    old(&["init"]);
    old(&["apply", "--auto-approve"]);
    for args in [&["plan"][..], &["plan", "--refresh=false"][..]] {
        let out = ok(oxid(dir.path(), args));
        assert!(out.contains("No changes."), "{args:?}:\n{out}");
    }
    let out = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(
        out.contains("No changes") || out.contains("0 added, 0 changed, 0 destroyed"),
        "{out}"
    );
}

/// A targeted plan that replaces a resource names the dependents it leaves out (they keep
/// values from the old object); with none left out, the warning is one line.
#[test]
fn targeted_replace_lists_the_dependents_it_leaves_out() {
    let dir = project(&format!(
        r#"{NULL_ONLY}
variable "v" {{
  default = "one"
}}
resource "null_resource" "a" {{
  triggers = {{ v = var.v }}
}}
resource "null_resource" "b" {{
  triggers = {{ a = null_resource.a.id }}
}}
resource "null_resource" "c" {{
  depends_on = [null_resource.a]
}}
output "a_id" {{
  value = null_resource.a.id
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    let env = [("TF_VAR_v", "two")];
    for args in [
        &["plan", "-target=null_resource.a"][..],
        &["apply", "-auto-approve", "-target=null_resource.a"],
    ] {
        let out = ok(oxid_env(dir.path(), args, &env));
        assert!(
            out.contains("leaves out resources that read") && out.contains("  - null_resource.b"),
            "{out}"
        );
        // `c` only waits for `a` (depends_on): it reads nothing of it. The output is planned
        // with its target.
        assert!(
            !out.contains("  - null_resource.c") && !out.contains("  - a_id"),
            "{out}"
        );
    }
    let out = ok(oxid_env(
        dir.path(),
        &["plan", "-target=null_resource.b"],
        &env,
    ));
    assert!(
        out.contains("Resource targeting is in effect: only the targeted"),
        "{out}"
    );
    assert!(!out.contains("leaves out"), "{out}");
    let out = ok(oxid(
        dir.path(),
        &["plan", "-destroy", "-target=null_resource.a"],
    ));
    assert!(out.contains("and those that depend on them"), "{out}");
}

/// An apply whose stdout is closed (`oxid apply | head -1`) still finishes and records its run.
#[test]
fn apply_with_closed_stdout_finishes_its_run() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{}}\nresource \"null_resource\" \"b\" {{}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    let mut child = Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir.path())
        .args(["-c", ".", "-w", ".oxid", "apply", "-auto-approve"])
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    drop(child.stdout.take());
    assert!(child.wait().unwrap().success());
    let runs = query(dir.path(), "SELECT status FROM runs");
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0]["status"], "succeeded");
    assert_eq!(
        state_addresses(dir.path()),
        ["null_resource.a", "null_resource.b"]
    );
}

/// Before a command takes locks, a closed stdout still ends it quietly with status 141.
#[test]
fn closed_stdout_before_any_run_exits_141() {
    let dir = project(&format!("{NULL_ONLY}\n"));
    let mut child = Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir.path())
        .arg("version")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    drop(child.stdout.take());
    let o = child.wait_with_output().unwrap();
    assert_eq!(
        o.status.code(),
        Some(141),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
    assert!(
        o.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&o.stderr)
    );
}

/// A destroy refused by a held lock is recorded as a `refused` run, as an apply is.
#[test]
fn refused_destroy_is_recorded() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    let db = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
    db.execute(
        "INSERT INTO resource_locks (resource_address, workspace_id, locked_at, locked_by, \
         lock_id, operation, expires_at) SELECT 'null_resource.a', id, '2026-01-01T00:00:00Z', \
         'them@elsewhere pid=1 host=other id=x', 'l1', 'apply', '2999-01-01T00:00:00Z' \
         FROM workspaces",
        [],
    )
    .unwrap();
    let o = oxid(dir.path(), &["destroy", "-auto-approve"]);
    assert!(!o.status.success(), "{}", text(&o));
    let runs = query(
        dir.path(),
        "SELECT status, error_code FROM runs WHERE operation = 'destroy'",
    );
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0]["status"], "refused");
    assert_eq!(runs[0]["error_code"], "lock_held");
    assert_eq!(state_addresses(dir.path()), ["null_resource.a"]);
}

/// An apply refused by a held lock prints only the refusal (no plan), and is recorded as a
/// `refused` run with its code and agent. Runs record `OXID_AGENT_ID` outside agent mode too.
#[test]
fn refused_apply_prints_no_plan_and_is_recorded() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    let db = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
    db.execute(
        "INSERT INTO resource_locks (resource_address, workspace_id, locked_at, locked_by, \
         lock_id, operation, expires_at) SELECT 'null_resource.a', id, '2026-01-01T00:00:00Z', \
         'them@elsewhere pid=1 host=other id=x agent=agent-a', 'l1', 'apply', \
         '2999-01-01T00:00:00Z' FROM workspaces",
        [],
    )
    .unwrap();
    let agent = [("OXID_AGENT_ID", "agent-b")];
    let o = oxid_env(dir.path(), &["apply", "-auto-approve"], &agent);
    let out = text(&o);
    assert!(!o.status.success() && out.contains("is locked by"), "{out}");
    assert!(!out.contains("execution plan"), "{out}");
    let runs = query(
        dir.path(),
        "SELECT status, error_code, agent_id, completed_at FROM runs",
    );
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0]["status"], "refused");
    assert_eq!(runs[0]["error_code"], "lock_held");
    assert_eq!(runs[0]["agent_id"], "agent-b");

    db.execute("DELETE FROM resource_locks", []).unwrap();
    ok(oxid_env(dir.path(), &["apply", "-auto-approve"], &agent));
    let runs = query(
        dir.path(),
        "SELECT agent_id, error_code FROM runs WHERE status = 'succeeded'",
    );
    assert_eq!(runs[0]["agent_id"], "agent-b");
    assert!(runs[0]["error_code"].is_null());
}

/// `query --schema` lists the tables and columns; an unknown column names the real ones, and
/// `sqlite_master` lists every table.
#[test]
fn query_schema_and_column_hints() {
    let dir = project(NULL_ONLY);
    ok(oxid(dir.path(), &["init"]));
    let out = ok(oxid(dir.path(), &["query", "--schema"]));
    assert!(out.contains("runs: id, workspace_id"), "{out}");
    let o = oxid(dir.path(), &["query", "--schema", "-f", "json"]);
    let schema: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert!(schema["resource_history"].as_array().unwrap().len() > 3);
    let o = oxid(dir.path(), &["query", "SELECT agent_name FROM runs"]);
    let out = text(&o);
    assert!(!o.status.success() && out.contains("agent_id"), "{out}");
    let tables = query(
        dir.path(),
        "SELECT name FROM sqlite_master WHERE type = 'table'",
    );
    assert!(
        tables.iter().any(|t| t["name"] == "pending_ops"),
        "{tables:?}"
    );
}

/// `validate` accepts `terraform_data` and `terraform_remote_state` (the built-in provider runs
/// them) and refuses what plan refuses: other types of the built-in provider.
#[test]
fn validate_takes_terraform_data_and_remote_state() {
    let dir = project("resource \"terraform_data\" \"x\" {\n  input = \"hi\"\n}\n");
    ok(oxid(dir.path(), &["validate"]));
    std::fs::write(
        dir.path().join("remote.tf"),
        "data \"terraform_remote_state\" \"r\" {\n  backend = \"local\"\n}\n",
    )
    .unwrap();
    ok(oxid(dir.path(), &["validate"]));
    std::fs::write(
        dir.path().join("other.tf"),
        "resource \"terraform_remote_state\" \"r\" {\n  backend = \"local\"\n}\n",
    )
    .unwrap();
    let o = oxid(dir.path(), &["validate"]);
    let out = text(&o);
    assert!(
        !o.status.success()
            && out.contains("terraform.io/builtin/terraform does not support resource type \"terraform_remote_state\""),
        "{out}"
    );
}

/// In a git repository that does not ignore the working directory, `init` says to ignore it
/// (it writes no .gitignore itself); once ignored, it says nothing.
#[test]
fn init_hints_at_gitignore_in_a_repository() {
    let dir = project(NULL_ONLY);
    let out = ok(oxid(dir.path(), &["init"]));
    if !dir.path().ancestors().any(|a| a.join(".git").exists()) {
        assert!(!out.contains(".gitignore"), "not a repository: {out}");
    }
    let git = Command::new("git")
        .args(["init", "-q"])
        .current_dir(dir.path())
        .status();
    if !git.is_ok_and(|s| s.success()) {
        common::skip("`git init` failed (no git?)");
        return;
    }
    let out = ok(oxid(dir.path(), &["init"]));
    assert!(
        out.contains("add `.oxid/`, `tfplan` and `*.tfplan` to .gitignore"),
        "{out}"
    );
    assert!(!dir.path().join(".gitignore").exists());
    std::fs::write(dir.path().join(".gitignore"), ".oxid/\n").unwrap();
    let out = ok(oxid(dir.path(), &["init"]));
    assert!(!out.contains(".gitignore"), "{out}");
}

/// The gitignore hint's git runs no command the repository's config names (`core.fsmonitor`).
#[cfg(unix)]
#[test]
fn gitignore_hint_does_not_run_the_repositorys_fsmonitor() {
    use std::os::unix::fs::PermissionsExt;
    let dir = project(NULL_ONLY);
    let marker = dir.path().join("fsmonitor-ran");
    let hook = dir.path().join("hook.sh");
    std::fs::write(
        &hook,
        format!("#!/bin/sh\ntouch '{}'\nexit 1\n", marker.display()),
    )
    .unwrap();
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755)).unwrap();
    let git = |args: &[&str]| {
        Command::new("git")
            .args(args)
            .current_dir(dir.path())
            .status()
            .is_ok_and(|s| s.success())
    };
    if !git(&["init", "-q"]) {
        common::skip("`git init` failed (no git?)");
        return;
    }
    assert!(git(&["config", "core.fsmonitor", hook.to_str().unwrap()]));
    assert!(git(&["add", "main.tf"]));
    let _ = std::fs::remove_file(&marker);
    let out = ok(oxid(dir.path(), &["init"]));
    assert!(out.contains("to .gitignore"), "{out}");
    assert!(!marker.exists(), "the repository's fsmonitor ran");
}

/// Refused runs are not runs where oxid asks whether a workspace has run: with one recorded,
/// an empty workspace beside Terraform state is still refused by `plan`, and `init` still
/// imports that state.
#[test]
fn refused_runs_leave_the_empty_state_checks_alone() {
    let dir = project(&format!(
        "{NULL_ONLY}\nresource \"null_resource\" \"a\" {{}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    let db = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
    db.execute(
        "INSERT INTO runs (id, workspace_id, started_at, completed_at, status, operation, \
         resources_planned, error_code) SELECT 'r1', id, 't', 't', 'refused', 'apply', 0, \
         'lock_held' FROM workspaces",
        [],
    )
    .unwrap();
    std::fs::write(
        dir.path().join("terraform.tfstate"),
        opentofu_state("registry.terraform.io"),
    )
    .unwrap();
    let o = oxid(dir.path(), &["plan"]);
    let out = text(&o);
    assert!(
        !o.status.success() && out.contains("has Terraform state"),
        "{out}"
    );
    ok(oxid(dir.path(), &["init"]));
    assert_eq!(state_addresses(dir.path()), ["null_resource.a"]);
}

/// Marks of values `ignore_changes` keeps are each instance's own (design 0003, step 5): a mark
/// stored for `a["s"]` does not mark `a["p"]`, and a `sensitive()` added to the configuration under
/// `ignore_changes` marks nothing (OpenTofu keeps the prior value with its marks), so neither
/// plans a marks-only update. Before, both did.
#[test]
fn ignore_changes_keeps_the_marks_of_each_instance() {
    const BASE: &str = r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
  }
}
variable "pw" {
  sensitive = true
  default   = "perInstanceSecret"
}
"#;
    let each = "for_each = { s = var.pw, p = \"plain\" }";
    let dir = project(&format!(
        "{BASE}resource \"null_resource\" \"a\" {{\n  {each}\n  \
         triggers = {{ v = each.value }}\n}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let (secret, plain) = (r#"null_resource.a["s"]"#, r#"null_resource.a["p"]"#);
    assert_eq!(saved_marks(dir.path(), secret), [r#"triggers["v"]"#]);
    assert!(saved_marks(dir.path(), plain).is_empty());
    for v in ["\"changed\"", "sensitive(\"changed\")"] {
        std::fs::write(
            dir.path().join("main.tf"),
            format!(
                "{BASE}resource \"null_resource\" \"a\" {{\n  {each}\n  \
                 triggers = {{ v = {v} }}\n  lifecycle {{ ignore_changes = [triggers] }}\n}}\n\
                 output \"plain\" {{ value = null_resource.a[\"p\"].triggers.v }}\n"
            ),
        )
        .unwrap();
        let plan = ok(oxid(dir.path(), &["plan"]));
        assert!(!plan.contains("update"), "{v}:\n{plan}");
        assert!(!plan.contains("perInstanceSecret"), "{v}:\n{plan}");
        // The plain instance's value is not sensitive: its output is not refused.
        assert!(plan.contains("plain"), "{v}:\n{plan}");
    }
    assert_eq!(saved_marks(dir.path(), secret), [r#"triggers["v"]"#]);
    assert!(saved_marks(dir.path(), plain).is_empty());
}

/// A conversion function of a marked value unknown at plan (`tostring(random_password.p.result)`)
/// is unknown and unmarked at plan, as in OpenTofu; apply saves the marks of the values it
/// applies and refuses the output then, so neither the row nor the output shows the secret.
#[test]
fn marks_lost_on_unknowns_at_plan_are_saved_at_apply() {
    let config = |output: &str| {
        format!(
            r#"
terraform {{
  required_providers {{
    null   = {{ source = "hashicorp/null", version = "3.2.4" }}
    random = {{ source = "hashicorp/random", version = "3.7.2" }}
  }}
}}
resource "random_password" "p" {{
  length  = 20
  special = false
}}
resource "null_resource" "a" {{ triggers = {{ n = tostring(random_password.p.result) }} }}
{output}
"#
        )
    };
    let dir = project(&config(""));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let password = attributes(dir.path(), "random_password.p")["result"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        saved_marks(dir.path(), "null_resource.a"),
        [r#"triggers["n"]"#]
    );
    let shown = ok(oxid(dir.path(), &["state", "show", "null_resource.a"]));
    assert!(!shown.contains(&password), "{shown}");

    // A new password: unknown at plan, so the output is not refused until apply.
    let dir = project(&config(
        "output \"o\" { value = tostring(random_password.p.result) }",
    ));
    ok(oxid(dir.path(), &["init"]));
    let o = oxid(dir.path(), &["apply", "--auto-approve"]);
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(t.contains("Output refers to sensitive values"), "{t}");
    let password = attributes(dir.path(), "random_password.p")["result"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(!t.contains(&password), "{t}");
    let outputs = ok(oxid(dir.path(), &["output"]));
    assert!(!outputs.contains(&password), "{outputs}");

    // Likewise through a data source read at apply: its configuration's marks are known then.
    let dir = project(&config(
        "data \"null_data_source\" \"d\" { inputs = { v = tostring(random_password.p.result) } }\n\
         output \"o\" { value = data.null_data_source.d.inputs.v }",
    ));
    ok(oxid(dir.path(), &["init"]));
    let o = oxid(dir.path(), &["apply", "--auto-approve"]);
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(t.contains("Output refers to sensitive values"), "{t}");
    let password = attributes(dir.path(), "random_password.p")["result"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(!t.contains(&password), "{t}");
}

/// A provider's validation message quoting a configuration value derived from a secret
/// (`upper(var.pw)`) is masked: the marked values of a configuration are run secrets before
/// the provider sees it (design 0003, step 5). Before, only the planned states' were, so a
/// message from validating or planning a new object showed it.
#[test]
fn provider_messages_mask_derived_secrets_of_the_configuration() {
    let dir = project(
        r#"
terraform {
  required_providers {
    local = { source = "hashicorp/local", version = "2.5.3" }
  }
}
variable "pw" {
  sensitive = true
  default   = "derivedsecretxyz"
}
resource "local_file" "f" {
  content         = "x"
  filename        = "${path.module}/f.txt"
  file_permission = upper(var.pw)
}
"#,
    );
    ok(oxid(dir.path(), &["init"]));
    let o = oxid(dir.path(), &["plan", "--log-file", "oxid.log"]);
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(!t.contains("DERIVEDSECRETXYZ"), "{t}");
    let log = std::fs::read_to_string(dir.path().join("oxid.log")).unwrap_or_default();
    assert!(!log.contains("DERIVEDSECRETXYZ"), "{log}");
}

/// A value `ignore_changes` keeps from a row saved before step 5 of design 0003, whose inner
/// marks were folded into the whole attribute's (`["triggers"]`), keeps its parts marked under
/// `nonsensitive`, also for an output known only at apply, and the row is saved with them.
#[test]
fn kept_values_of_older_rows_keep_their_parts_marked() {
    const BASE: &str = r#"
terraform {
  required_providers {
    null   = { source = "hashicorp/null", version = "3.2.4" }
    random = { source = "hashicorp/random", version = "3.7.2" }
  }
}
variable "pw" {
  sensitive = true
  default   = "zebrapassXYZ"
}
"#;
    let dir = project(&format!(
        "{BASE}resource \"null_resource\" \"n\" {{\n  \
         triggers = sensitive({{ p = \"plain\", s = var.pw }})\n  \
         lifecycle {{ ignore_changes = [triggers] }}\n}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    // As an earlier version saved it.
    let conn = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
    conn.execute(
        "UPDATE resources SET sensitive_attrs = '[\"triggers\"]' WHERE address = 'null_resource.n'",
        [],
    )
    .unwrap();
    drop(conn);
    std::fs::write(
        dir.path().join("main.tf"),
        format!(
            "{BASE}resource \"null_resource\" \"n\" {{\n  triggers = {{ p = \"q\" }}\n  \
             lifecycle {{ ignore_changes = [triggers] }}\n}}\n\
             resource \"random_pet\" \"u\" {{}}\n\
             output \"o\" {{\n  value = tostring(random_pet.u.id == \"\" ? \"\" : \
             nonsensitive(null_resource.n.triggers)[\"s\"])\n}}\n"
        ),
    )
    .unwrap();
    let o = oxid(dir.path(), &["apply", "--auto-approve"]);
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(t.contains("Output refers to sensitive values"), "{t}");
    assert!(!t.contains("zebrapassXYZ"), "{t}");
    let outputs = text(&oxid(dir.path(), &["output"]));
    assert!(!outputs.contains("zebrapassXYZ"), "{outputs}");
    // The parts are marked when read, not saved: the row keeps its form.
    assert_eq!(saved_marks(dir.path(), "null_resource.n"), ["triggers"]);
}

/// Found by the second cold review of design 0003's step 5: a value `ignore_changes` keeps
/// marked whole plans no update (OpenTofu saves `[[triggers]]` alone too); a data source read
/// at apply keeps its configuration's known values and marks them by path, so an output of a
/// plain one is not refused; `drift` expands `for_each` as plan does, refusing a list made from
/// a secret instead of showing it as a key.
#[test]
fn marks_from_values_add_no_changes_or_refusals_opentofu_has_not() {
    const BASE: &str = r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
  }
}
variable "m" {
  type      = map(string)
  sensitive = true
  default   = { p = "mapSecretXYZ" }
}
variable "pw" {
  sensitive = true
  default   = "hunter2secretXYZ"
}
"#;
    let dir = project(&format!(
        "{BASE}resource \"null_resource\" \"a\" {{\n  triggers = var.m\n  \
         lifecycle {{ ignore_changes = [triggers] }}\n}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(plan.contains("No changes"), "{plan}");
    assert_eq!(saved_marks(dir.path(), "null_resource.a"), ["triggers"]);

    let dir = project(&format!(
        "{BASE}resource \"null_resource\" \"u\" {{}}\n\
         data \"null_data_source\" \"d\" {{\n  \
         inputs = {{ p = var.pw, q = \"plain\", dep = null_resource.u.id }}\n}}\n\
         output \"q\" {{ value = data.null_data_source.d.inputs.q }}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(
        plan.contains("plain") && !plan.contains("hunter2secretXYZ"),
        "{plan}"
    );

    let dir = project(&format!(
        "{BASE}resource \"null_resource\" \"e\" {{ for_each = [var.pw] }}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    let o = oxid(dir.path(), &["drift"]);
    let t = text(&o);
    assert!(
        !o.status.success() && !t.contains("hunter2secretXYZ"),
        "{t}"
    );
}

/// Rows written by the version before design 0003's step 5 (`OXID_STEP4_BIN=<oxid built at
/// 4cbbbbb>`, a commit no release carries, so not `OXID_PREV_BIN`; skipped without it) hold marks in a less precise form: a mark folded into the
/// whole value, or a whole attribute where only part is sensitive. This version plans "No
/// changes" for them (exit 0 with `--detailed-exitcode`), and apply re-saves the precise marks
/// with no provider call.
#[test]
fn rows_of_the_step_4_version_resave_their_marks_quietly() {
    let Ok(prev) = std::env::var("OXID_STEP4_BIN") else {
        eprintln!("skipped: OXID_STEP4_BIN unset (an oxid binary built at 4cbbbbb)");
        return;
    };
    let dir = project(
        r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
  }
}
variable "pw" {
  default   = "s3cret-pw"
  sensitive = true
}
resource "null_resource" "folded" {
  triggers = sensitive({ p = "plain", s = var.pw })
}
resource "null_resource" "wide" {
  triggers = { for k, v in { a = var.pw, b = "z" } : k => v }
}
"#,
    );
    let old = |args: &[&str]| {
        let o = Command::new(&prev)
            .current_dir(dir.path())
            .args(["-c", ".", "-w", ".oxid"])
            .args(args)
            .env("NO_COLOR", "1")
            .env_remove("OXID_DATABASE_URL")
            .stdin(Stdio::null())
            .output()
            .unwrap();
        ok(o)
    };
    old(&["init"]);
    old(&["apply", "--auto-approve"]);
    let before = |a: &str| saved_marks(dir.path(), a);
    assert_eq!(before("null_resource.folded"), ["triggers"]);
    assert_eq!(before("null_resource.wide"), ["triggers"]);

    for args in [&["plan"][..], &["plan", "--refresh=false"][..]] {
        let out = ok(oxid(dir.path(), args));
        assert!(out.contains("No changes."), "{args:?}:\n{out}");
        assert!(
            out.contains("saved sensitivity records"),
            "{args:?}:\n{out}"
        );
        assert!(!out.contains("s3cret-pw"), "{args:?}:\n{out}");
    }
    let o = oxid(dir.path(), &["plan", "--detailed-exitcode"]);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));

    // Nothing to change: no provider call, the marks saved quietly.
    let out = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(out.contains("No changes"), "{out}");
    assert!(!out.contains("s3cret-pw"), "{out}");
    assert!(
        !out.contains("s3cret-pw") && !out.contains("changed,") || out.contains("0 changed"),
        "{out}"
    );
    assert_eq!(
        saved_marks(dir.path(), "null_resource.folded"),
        ["triggers", r#"triggers["s"]"#]
    );
    assert_eq!(
        saved_marks(dir.path(), "null_resource.wide"),
        [r#"triggers["a"]"#]
    );
    // Saved once: the next plan has nothing to refresh.
    let out = ok(oxid(dir.path(), &["plan"]));
    assert!(
        out.contains("No changes.") && !out.contains("saved sensitivity records"),
        "{out}"
    );
    let shown = ok(oxid(dir.path(), &["state", "show", "null_resource.wide"]));
    assert!(!shown.contains("s3cret-pw"), "{shown}");
}

/// `plan --json` writes a variable's declared default under `configuration`, as Terraform does,
/// never a value set from input: a sensitive variable set by `-var` or `TF_VAR_` leaked there.
#[test]
fn json_plan_configuration_has_declared_defaults_only() {
    let dir = project(&format!(
        r#"{NULL_ONLY}
variable "pw" {{
  type      = string
  sensitive = true
}}
variable "d" {{
  type      = string
  default   = "declared"
  sensitive = true
}}
resource "null_resource" "n" {{ triggers = {{ pw = var.pw, d = var.d }} }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    for (args, env) in [
        (
            &[
                "plan",
                "--json",
                "-var",
                "pw=Leak3dByVar",
                "-var",
                "d=Overr1dden",
            ][..],
            &[][..],
        ),
        (
            &["plan", "--json"][..],
            &[("TF_VAR_pw", "Leak3dByVar"), ("TF_VAR_d", "Overr1dden")][..],
        ),
    ] {
        let o = oxid_env(dir.path(), args, env);
        let stdout = String::from_utf8_lossy(&o.stdout).to_string();
        ok(o);
        let plan: serde_json::Value =
            serde_json::from_str(&stdout[stdout.find('{').unwrap()..]).unwrap();
        let config = plan["configuration"].to_string();
        assert!(!config.contains("Leak3dByVar"), "{config}");
        assert!(!config.contains("Overr1dden"), "{config}");
        let vars = &plan["configuration"]["root_module"]["variables"];
        assert_eq!(
            vars["pw"],
            serde_json::json!({"type": "string", "required": true, "sensitive": true}),
            "{config}"
        );
        assert_eq!(
            vars["d"],
            serde_json::json!({"type": "string", "default": "declared", "sensitive": true}),
            "{config}"
        );
        // The values given, as in Terraform's plan JSON.
        assert_eq!(plan["variables"]["pw"]["value"], "Leak3dByVar");
    }
}

/// Apply saves the refreshed state of a resource it leaves unchanged, as Terraform does, so
/// what the refresh found is not reported as drift ever after. Needs Docker: its provider
/// refreshes from the live object.
#[test]
fn apply_saves_refreshed_state_of_unchanged_resources() {
    if !docker_up() {
        common::skip_without_linux_containers("no Docker daemon for Linux containers");
        return;
    }
    let name = format!(
        "oxid-test-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    );
    let dir = project(&format!(
        r#"
terraform {{
  required_providers {{
    docker = {{ source = "kreuzwerker/docker", version = "3.6.2" }}
  }}
}}
resource "docker_network" "n" {{ name = "{name}" }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    // State that differs from the live network, in a computed attribute: no change planned.
    let conn = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
    conn.execute(
        "UPDATE resources SET attributes_json = json_set(attributes_json, '$.scope', 'drifted')
         WHERE address = 'docker_network.n'",
        [],
    )
    .unwrap();
    let o = oxid(dir.path(), &["drift"]);
    let drift = text(&o);
    let applied = oxid(dir.path(), &["apply", "--auto-approve"]);
    let after = oxid(dir.path(), &["drift"]);
    let scope = attributes(dir.path(), "docker_network.n")["scope"].clone();
    let _ = oxid(dir.path(), &["destroy", "--auto-approve"]);
    let _ = Command::new("docker")
        .args(["network", "rm", &name])
        .output();
    assert_eq!(o.status.code(), Some(2), "{drift}");
    let t = ok(applied);
    assert!(t.contains("No changes"), "{t}");
    assert!(
        t.contains("Resources: 0 added, 0 changed, 0 destroyed."),
        "{t}"
    );
    assert_eq!(scope, "local");
    assert_eq!(after.status.code(), Some(0), "{}", text(&after));
}

/// A resource a change reads, saved by another apply with the values this plan refreshed (a
/// new version, the same object), does not make the plan stale; other values still do.
#[test]
fn read_dependency_saved_with_refreshed_values_is_not_stale() {
    let dir = project(&format!(
        r#"{NULL_ONLY}
variable "v" {{ type = string }}
resource "null_resource" "x" {{}}
resource "null_resource" "y" {{ triggers = {{ x = null_resource.x.id, v = var.v }} }}
"#
    ));
    let v = |s| [("TF_VAR_v", s)];
    ok(oxid(dir.path(), &["init"]));
    ok(oxid_env(dir.path(), &["apply", "--auto-approve"], &v("1")));
    let db = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
    let bump = |sql: &str| db.execute(sql, []).unwrap();
    ok(oxid_env(dir.path(), &["plan", "-out", "p"], &v("2")));
    bump("UPDATE resources SET version = version + 1 WHERE address = 'null_resource.x'");
    ok(oxid_env(dir.path(), &["apply", "p"], &v("2")));
    ok(oxid_env(dir.path(), &["plan", "-out", "p"], &v("3")));
    bump(
        "UPDATE resources SET version = version + 1,
         attributes_json = json_set(attributes_json, '$.triggers', json('{\"z\":\"1\"}'))
         WHERE address = 'null_resource.x'",
    );
    let t = text(&oxid_env(dir.path(), &["apply", "p"], &v("3")));
    assert!(t.contains("changed in state after this plan"), "{t}");
}

/// `oxid version -json` prints `tofu version -json`'s fields; the providers come from the lock
/// file.
#[test]
fn version_json_lists_locked_providers() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join(".terraform.lock.hcl"),
        "provider \"registry.opentofu.org/hashicorp/null\" {\n  version = \"3.2.4\"\n  hashes = [\"h1:x\"]\n}\n",
    )
    .unwrap();
    let o = oxid(dir.path(), &["version", "-json"]);
    let out: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    // tofu's fields in tofu's order, oxid's own version right after `terraform_version`.
    let raw = String::from_utf8_lossy(&o.stdout).to_string();
    let at = |k: &str| raw.find(&format!("\"{k}\"")).unwrap();
    assert!(
        at("terraform_version") < at("oxid_version")
            && at("oxid_version") < at("platform")
            && at("platform") < at("provider_selections"),
        "{raw}"
    );
    ok(o);
    // The OpenTofu language version oxid follows, for wrappers checking a minimum version.
    assert_eq!(out["terraform_version"], "1.11.5");
    assert_eq!(out["oxid_version"], env!("CARGO_PKG_VERSION"));
    assert!(out["platform"].as_str().unwrap().contains('_'), "{out}");
    assert_eq!(
        out["provider_selections"],
        serde_json::json!({"registry.opentofu.org/hashicorp/null": "3.2.4"})
    );
    let text = ok(oxid(dir.path(), &["version"]));
    assert!(
        text.starts_with(&format!(
            "oxid v{}\ncompatible with OpenTofu v1.11.5\non ",
            env!("CARGO_PKG_VERSION")
        )) && text.contains("+ provider registry.opentofu.org/hashicorp/null v3.2.4"),
        "{text}"
    );
}

/// `data "terraform_remote_state"` reads another configuration's local state: its outputs
/// with their types, `defaults` under them, in .tf.json too; a sensitive one stays sensitive.
#[test]
fn terraform_remote_state_reads_local_state_outputs() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("other.tfstate"),
        r#"{"version":4,"serial":1,"lineage":"x","outputs":{
"m":{"value":{"k":"v"},"type":["map","string"]},
"secret":{"value":"hunter2","type":"string","sensitive":true}},"resources":[]}"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("main.tf.json"),
        r#"{"data":{"terraform_remote_state":{"p":{"backend":"local",
"config":{"path":"other.tfstate"},"defaults":{"d":"dflt"}}}},
"output":{"k":{"value":"${data.terraform_remote_state.p.outputs.m[\"k\"]}"},
"d":{"value":"${data.terraform_remote_state.p.outputs.d}"},
"keys":{"value":"${keys(data.terraform_remote_state.p.outputs.m)}"},
"s":{"value":"${data.terraform_remote_state.p.outputs.secret}","sensitive":true}}}"#,
    )
    .unwrap();
    ok(oxid(dir.path(), &["init"]));
    let applied = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(!applied.contains("hunter2"), "{applied}");
    let o = oxid(dir.path(), &["output", "-json"]);
    let out: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(out["k"]["value"], "v");
    assert_eq!(out["d"]["value"], "dflt");
    assert_eq!(out["keys"]["value"], serde_json::json!(["k"]));
    assert_eq!(out["s"]["sensitive"], true);

    // As OpenTofu: the remote state's sensitive output is read unmarked, so a plain output
    // may show it.
    std::fs::write(
        dir.path().join("main.tf.json"),
        r#"{"data":{"terraform_remote_state":{"p":{"backend":"local","config":{"path":"other.tfstate"}}}},
"output":{"s":{"value":"${data.terraform_remote_state.p.outputs.secret}"}}}"#,
    )
    .unwrap();
    let o = oxid(dir.path(), &["plan"]);
    let t = text(&o);
    assert!(
        o.status.success() && !t.contains("Output refers to sensitive values"),
        "{t}"
    );
}

/// `skip_destroy` of each stored instance, by address.
fn skip_destroy(dir: &Path) -> Vec<(String, bool)> {
    query(
        dir,
        "SELECT address, skip_destroy FROM resources ORDER BY address",
    )
    .iter()
    .map(|r| {
        let skip = &r["skip_destroy"];
        (
            r["address"].as_str().unwrap().to_string(),
            skip == true || skip == 1,
        )
    })
    .collect()
}

/// `lifecycle { destroy = false }` (OpenTofu 1.12), in .tf.json as the issue's CDK output
/// writes it: a replacement forgets the old object (`./+`), a `count` shrink and a removed
/// block forget instead of destroying (the last from the flag kept in state), and a destroy
/// forgets it and fails unless `-suppress-forget-errors`; `prevent_destroy` has no effect.
#[test]
fn lifecycle_destroy_false_forgets_instead_of_destroying() {
    let dir = tempfile::tempdir().unwrap();
    let write = |json: &str| std::fs::write(dir.path().join("main.tf.json"), json).unwrap();
    write(
        r#"{"resource":{"terraform_data":{
"a":{"input":"x","triggers_replace":"1","lifecycle":{"destroy":false,"prevent_destroy":true}},
"n":{"count":2,"input":"${count.index}","lifecycle":{"destroy":false}},
"p":{"input":"p"}}}}"#,
    );
    ok(oxid(dir.path(), &["validate"]));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let all = |skip| {
        [
            "terraform_data.a",
            "terraform_data.n[0]",
            "terraform_data.n[1]",
        ]
        .iter()
        .map(|a| (a.to_string(), skip))
        .chain([("terraform_data.p".to_string(), false)])
        .collect::<Vec<_>>()
    };
    assert_eq!(skip_destroy(dir.path()), all(true));
    let first_id = query(
        dir.path(),
        "SELECT json_extract(attributes_json, '$.id') AS id FROM resources WHERE address = 'terraform_data.a'",
    )[0]["id"]
        .clone();

    // Replaced: the old object is forgotten, a new one created.
    write(
        r#"{"resource":{"terraform_data":{
"a":{"input":"x","triggers_replace":"2","lifecycle":{"destroy":false,"prevent_destroy":true}},
"n":{"count":1,"input":"${count.index}","lifecycle":{"destroy":false}},
"p":{"input":"p"}}}}"#,
    );
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(
        plan.contains("./+ forget and then create replacement")
            && plan.contains("# terraform_data.a must be replaced - older instance will not be destroyed (lifecycle.destroy = false)")
            && plan.contains("# terraform_data.n[1] will be removed from the state but will not be destroyed")
            && plan.contains("# (because lifecycle.destroy = false is set in the configuration)")
            && plan.contains("Plan: 1 to add, 0 to change, 0 to destroy, 2 to forget."),
        "{plan}"
    );
    let o = oxid(dir.path(), &["plan", "-out=p.bin"]);
    ok(o);
    let show = ok(oxid(dir.path(), &["show", "-json", "p.bin"]));
    let json: serde_json::Value = serde_json::from_str(&show[show.find('{').unwrap()..]).unwrap();
    let actions = |address: &str| {
        let changes = json["resource_changes"].as_array().unwrap();
        let c = changes.iter().find(|c| c["address"] == address).unwrap();
        (c["change"]["actions"].clone(), c["action_reason"].clone())
    };
    assert_eq!(
        actions("terraform_data.a").0,
        serde_json::json!(["forget", "create"])
    );
    assert_eq!(
        actions("terraform_data.n[1]"),
        (
            serde_json::json!(["forget"]),
            serde_json::json!("forgot_because_lifecycle_destroy_in_config")
        )
    );
    let applied = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(
        applied.contains("Resources: 1 added, 0 changed, 0 destroyed, 2 forgotten."),
        "{applied}"
    );
    let history = query(
        dir.path(),
        "SELECT action FROM resource_history WHERE address = 'terraform_data.a' ORDER BY rowid",
    );
    let history: Vec<&str> = history
        .iter()
        .map(|h| h["action"].as_str().unwrap())
        .collect();
    assert_eq!(history, ["create", "forget", "replace-create"]);
    let id = query(
        dir.path(),
        "SELECT json_extract(attributes_json, '$.id') AS id FROM resources WHERE address = 'terraform_data.a'",
    )[0]["id"]
        .clone();
    assert_ne!(id, first_id);

    // Gone from the configuration: forgotten by the flag in state. `a` without the flag is
    // saved so without a change, and destroyed later.
    write(
        r#"{"resource":{"terraform_data":{"a":{"input":"x","triggers_replace":"2"},"p":{"input":"p"}}}}"#,
    );
    let plan = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(
        plan.contains("# (because lifecycle.destroy = false was configured before this resource was removed from the configuration)")
            && plan.contains("0 destroyed, 1 forgotten."),
        "{plan}"
    );
    assert_eq!(
        skip_destroy(dir.path()),
        [
            ("terraform_data.a".to_string(), false),
            ("terraform_data.p".to_string(), false)
        ]
    );

    // A destroy forgets what says `destroy = false` and fails, as OpenTofu 1.12.
    write(
        r#"{"resource":{"terraform_data":{"a":{"input":"x","triggers_replace":"2","lifecycle":{"destroy":false}},"p":{"input":"p"}}}}"#,
    );
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let o = oxid(dir.path(), &["destroy", "--auto-approve"]);
    let t = text(&o);
    assert_eq!(o.status.code(), Some(1), "{t}");
    assert!(
        t.contains("Resources: 1 destroyed, 1 forgotten.")
            && t.contains("Destroy was successful but left behind forgotten instances"),
        "{t}"
    );
    assert!(state_addresses(dir.path()).is_empty());
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let t = ok(oxid(
        dir.path(),
        &["destroy", "--auto-approve", "-suppress-forget-errors"],
    ));
    assert!(t.contains("1 destroyed, 1 forgotten."), "{t}");
}

/// `lifecycle { destroy = ... }` takes only a literal boolean, as OpenTofu.
#[test]
fn lifecycle_destroy_must_be_a_literal_bool() {
    let dir = project(
        "variable \"d\" { default = false }\nresource \"terraform_data\" \"a\" {\n  lifecycle { destroy = var.d }\n}\n",
    );
    let o = oxid(dir.path(), &["validate"]);
    let t = text(&o);
    assert!(
        !o.status.success() && t.contains("lifecycle.destroy must be a literal true or false"),
        "{t}"
    );
    std::fs::write(
        dir.path().join("main.tf"),
        "data \"terraform_remote_state\" \"r\" {\n  backend = \"local\"\n  lifecycle { destroy = false }\n}\n",
    )
    .unwrap();
    let o = oxid(dir.path(), &["validate"]);
    let t = text(&o);
    assert!(
        !o.status.success() && t.contains("An argument named \"destroy\" is not expected here"),
        "{t}"
    );
}

/// `skip_destroy` goes out with `state export` and back in with `import tfstate`, as OpenTofu
/// 1.12 writes it.
#[test]
fn skip_destroy_round_trips_through_tfstate() {
    let dir = project(
        "resource \"terraform_data\" \"a\" {\n  lifecycle { destroy = false }\n}\nresource \"terraform_data\" \"b\" {}\n",
    );
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    ok(oxid(dir.path(), &["state", "export", "-out=x.tfstate"]));
    let state: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("x.tfstate")).unwrap()).unwrap();
    let skip = |name: &str| {
        let r = state["resources"].as_array().unwrap();
        let r = r.iter().find(|r| r["name"] == name).unwrap();
        r["instances"][0].get("skip_destroy").cloned()
    };
    assert_eq!(skip("a"), Some(serde_json::json!(true)));
    assert_eq!(skip("b"), None);

    let other = project("");
    std::fs::copy(dir.path().join("x.tfstate"), other.path().join("x.tfstate")).unwrap();
    ok(oxid(other.path(), &["init"]));
    ok(oxid(other.path(), &["import", "tfstate", "x.tfstate"]));
    assert_eq!(
        skip_destroy(other.path()),
        [
            ("terraform_data.a".to_string(), true),
            ("terraform_data.b".to_string(), false)
        ]
    );
}

/// Adding `lifecycle { destroy = false }` together with a move (a `moved` block, or `count`
/// added) saves the flag at the new address in the same apply.
#[test]
fn lifecycle_destroy_false_is_saved_on_a_moved_instance() {
    let dir =
        project("resource \"terraform_data\" \"a\" {}\nresource \"terraform_data\" \"c\" {}\n");
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    std::fs::write(
        dir.path().join("main.tf"),
        "moved {\n  from = terraform_data.a\n  to   = terraform_data.b\n}\n\
         resource \"terraform_data\" \"b\" {\n  lifecycle { destroy = false }\n}\n\
         resource \"terraform_data\" \"c\" {\n  count = 1\n  lifecycle { destroy = false }\n}\n",
    )
    .unwrap();
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert_eq!(
        skip_destroy(dir.path()),
        [
            ("terraform_data.b".to_string(), true),
            ("terraform_data.c[0]".to_string(), true)
        ]
    );
    std::fs::write(dir.path().join("main.tf"), "").unwrap();
    let t = ok(oxid(dir.path(), &["plan"]));
    assert!(t.contains("0 to destroy, 2 to forget."), "{t}");
}

/// A `removed` block naming a resource in a module matches it in every instance of the module
/// (`module.m["x"]`), as OpenTofu's: `destroy = false` forgets them, and `destroy = true`
/// overrides `lifecycle { destroy = false }` kept in state.
#[test]
fn removed_blocks_match_every_module_instance() {
    let dir =
        project("module \"m\" {\n  source   = \"./m\"\n  for_each = toset([\"x\", \"y\"])\n}\n");
    std::fs::create_dir(dir.path().join("m")).unwrap();
    let module = |body: &str| std::fs::write(dir.path().join("m/main.tf"), body).unwrap();
    module(
        "resource \"terraform_data\" \"q\" {}\nresource \"terraform_data\" \"k\" {\n  lifecycle { destroy = false }\n}\n",
    );
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    module(
        "removed {\n  from = terraform_data.q\n  lifecycle { destroy = false }\n}\n\
         removed {\n  from = terraform_data.k\n  lifecycle { destroy = true }\n}\n",
    );
    let t = ok(oxid(dir.path(), &["plan"]));
    assert!(
        t.contains("# module.m[\"x\"].terraform_data.q will be removed from the state")
            && t.contains("# module.m[\"y\"].terraform_data.k will be destroyed")
            && t.contains("Plan: 0 to add, 0 to change, 2 to destroy, 2 to forget."),
        "{t}"
    );
}

// ─── Provider-defined functions ─────────────────────────────────────────────

/// `provider::<name>::<function>` calls the provider (hashicorp/time, used only for its
/// functions: installed and locked by init, started unconfigured) in locals, `for_each`,
/// resource arguments, outputs and a module with its own local name, with OpenTofu's values
/// and errors.
#[test]
fn test_provider_functions_evaluate_like_opentofu() {
    let dir = project(
        r#"
terraform {
  required_providers {
    time = { source = "hashicorp/time", version = "0.13.1" }
  }
}
locals {
  parsed = provider::time::rfc3339_parse("2023-07-25T23:43:16Z")
}
resource "terraform_data" "x" {
  for_each = toset([local.parsed.month_name, local.parsed.weekday_name])
  input    = provider::time::duration_parse("${local.parsed.minute}m").seconds
}
module "m" {
  source = "./m"
}
output "year" {
  value = local.parsed.year
}
output "later" {
  value = provider::time::unix_timestamp_parse(terraform_data.x["July"].output).rfc3339
}
output "alias_form" {
  value = provider::time::other::rfc3339_parse("2024-01-01T00:00:00Z").year_day
}
output "caught" {
  value = try(provider::time::rfc3339_parse("bad"), "fallback")
}
output "mod" {
  value = module.m.out
}
"#,
    );
    let m = dir.path().join("m");
    std::fs::create_dir(&m).unwrap();
    std::fs::write(
        m.join("main.tf"),
        r#"
terraform {
  required_providers {
    t = { source = "hashicorp/time" }
  }
}
output "out" {
  value = provider::t::duration_parse("1h").minutes
}
"#,
    )
    .unwrap();
    ok(oxid(dir.path(), &["init"]));
    let lock = std::fs::read_to_string(dir.path().join(".terraform.lock.hcl")).unwrap();
    assert!(
        lock.contains("registry.terraform.io/hashicorp/time"),
        "{lock}"
    );

    let t = ok(oxid(dir.path(), &["plan"]));
    assert!(
        t.contains(r#"terraform_data.x["July"] will be created"#),
        "{t}"
    );
    assert!(
        t.contains(r#"terraform_data.x["Tuesday"] will be created"#),
        "{t}"
    );
    assert!(t.contains("+ input  = 2580"), "{t}");
    // An unknown argument: the function is not called, its result is unknown.
    assert!(t.contains("+ later      = (known after apply)"), "{t}");
    for line in [
        "+ year       = 2023",
        "+ alias_form = 1",
        "+ caught     = \"fallback\"",
        "+ mod        = 60",
    ] {
        assert!(t.contains(line), "{line}:\n{t}");
    }
    // The provider's own log of the error `try` caught is not shown.
    assert!(!t.contains("RFC3339"), "{t}");

    let t = ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    assert!(t.contains(r#"later      = "1970-01-01T00:43:00Z""#), "{t}");
    let t = ok(oxid(dir.path(), &["plan"]));
    assert!(t.contains("No changes."), "{t}");

    let error = |expr: &str| {
        std::fs::write(
            dir.path().join("case.tf"),
            format!("output \"case\" {{\n  value = {expr}\n}}\n"),
        )
        .unwrap();
        let o = oxid(dir.path(), &["plan"]);
        assert!(!o.status.success(), "{expr}: {}", text(&o));
        text(&o)
    };
    for (expr, want) in [
        (
            r#"provider::time::rfc3339_parse("bad")"#,
            r#"Invalid value for "timestamp" parameter: Error parsing RFC3339 timestamp: "bad" is not a valid RFC3339 timestamp."#,
        ),
        (
            r#"provider::time::rfc3339_parse(null)"#,
            r#"Invalid value for "timestamp" parameter: argument must not be null."#,
        ),
        (
            r#"provider::time::unix_timestamp_parse("abc")"#,
            r#"Invalid value for "unix_timestamp" parameter: a number is required."#,
        ),
        (
            r#"provider::time::rfc3339_parse()"#,
            r#"Not enough function arguments: function "provider::time::rfc3339_parse" expects 1 argument(s). Missing value for "timestamp"."#,
        ),
        (
            r#"provider::time::nope(1)"#,
            r#"Function not found in provider: Function "provider::time::nope" was not registered by provider"#,
        ),
        // A configuration error, not the function's: `try` passes it on, as in OpenTofu.
        (
            r#"try(provider::time::nope(1), "caught")"#,
            r#"Function not found in provider: Function "provider::time::nope" was not registered by provider"#,
        ),
    ] {
        let t = error(expr);
        assert!(t.contains(want), "{expr}:\n{t}");
    }
}

/// A function's provider must be in the calling module's `required_providers` (OpenTofu's
/// graph builder refuses it otherwise), which validate checks without starting providers.
#[test]
fn test_provider_function_needs_required_provider() {
    for (expr, want) in [
        (
            "provider::nope::f()",
            r#"Unknown function provider: Provider "nope" does not exist within the required_providers of this module"#,
        ),
        (
            "provider::a::b::c::d()",
            r#"invalid provider function "provider::a::b::c::d": expected provider::<name>::<function> or provider::<name>::<alias>::<function>"#,
        ),
    ] {
        let dir = project(&format!("output \"o\" {{\n  value = {expr}\n}}\n"));
        let o = oxid(dir.path(), &["validate"]);
        let t = text(&o);
        assert!(!o.status.success() && t.contains(want), "{expr}:\n{t}");
    }
}

/// `drift` shortens a long drifted string on a character boundary: cut by byte, a multibyte
/// character (CJK, emoji) at the cut panicked. Needs Docker: its provider reads the network's
/// name from the live object, so a stored name that differs is drift.
#[test]
fn drift_shortens_multibyte_strings_on_a_character_boundary() {
    if !docker_up() {
        common::skip_without_linux_containers("no Docker daemon for Linux containers");
        return;
    }
    struct Network(String);
    impl Drop for Network {
        fn drop(&mut self) {
            let _ = Command::new("docker")
                .args(["network", "rm", &self.0])
                .output();
        }
    }
    let net = Network(format!(
        "oxid-test-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    ));
    let dir = project(&format!(
        r#"
terraform {{
  required_providers {{
    docker = {{ source = "kreuzwerker/docker", version = "3.6.2" }}
  }}
}}
resource "docker_network" "n" {{ name = "{}" }}
"#,
        net.0
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    // 1 byte, then 3-byte characters: byte 77 falls inside one.
    let long = format!("a{}", "\u{6f22}".repeat(100));
    let conn = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
    conn.execute(
        "UPDATE resources SET attributes_json = json_set(attributes_json, '$.name', ?1)",
        [&long],
    )
    .unwrap();
    let o = oxid(dir.path(), &["drift"]);
    let t = text(&o);
    assert_eq!(o.status.code(), Some(2), "{t}");
    let shown: String = long.chars().take(77).collect();
    assert!(t.contains(&format!("\"{shown}...\"")), "{t}");
}

/// `state export` with a configuration that does not parse still writes the export, and its
/// warning says first that the configuration was skipped, naming the file and line.
#[test]
fn export_warns_plainly_when_the_configuration_does_not_parse() {
    let dir = project("resource \"terraform_data\" \"a\" {}\n");
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    std::fs::write(
        dir.path().join("main.tf"),
        "resource \"terraform_data\" \"a\" {\n  input = \n}\n",
    )
    .unwrap();
    let o = oxid(
        dir.path(),
        &["state", "export", "-unencrypted", "-out=x.tfstate"],
    );
    let t = ok(o);
    let first = t
        .lines()
        .find(|l| l.starts_with("warning:"))
        .unwrap_or_default();
    assert!(
        first.contains("the configuration in . could not be loaded (")
            && first.contains("main.tf:2")
            && first.ends_with("the export uses stored sensitive marks only."),
        "{t}"
    );
    assert!(!t.contains("Terraform"), "{t}");
    assert!(dir.path().join("x.tfstate").is_file());
}

/// A state database that never answers the run's first record stops the run at the client
/// deadline (the pool's wait plus 30 s) instead of hanging it.
#[test]
fn a_silent_database_does_not_hang_the_start_of_a_run() {
    let dir = project("resource \"terraform_data\" \"a\" {}\n");
    ok(oxid(dir.path(), &["init"]));
    let start = std::time::Instant::now();
    let o = oxid_env(
        dir.path(),
        &["apply", "-auto-approve"],
        &[
            ("OXID_TEST_FAULT", "hang-start-run:run"),
            ("OXID_PG_ACQUIRE_TIMEOUT_SECS", "1"),
        ],
    );
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(
        t.contains("the state database did not answer within 31s"),
        "{t}"
    );
    assert!(start.elapsed() < std::time::Duration::from_secs(90), "{t}");
}
