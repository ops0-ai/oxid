//! `check` blocks (design 0007, 4.3) through the CLI: assertions at plan (plan JSON's
//! `checks`) and after apply (OpenTofu's warnings), never failing a run; a scoped data source
//! read at plan and again at apply, its error a warning. `terraform_data` is built in; the
//! scoped data source is hashicorp/local's `local_file` (downloaded on first use). Compared with
//! `tofu plan` and `tofu apply` 1.11.5 on the same configurations.

#![cfg(unix)]

#[path = "support/plan_modes.rs"]
mod support;

use serde_json::json;
use support::{fails, ok, text, Db, Project};

const CHECKS: &str = r#"
variable "one" { default = 1 }
resource "terraform_data" "t" { input = "x" }
check "pass" {
  assert {
    condition     = var.one == 1
    error_message = "one is one"
  }
}
check "fails" {
  assert {
    condition     = var.one == 2
    error_message = "one is not two"
  }
}
check "unknown" {
  assert {
    condition     = terraform_data.t.output == "x"
    error_message = "t is not x"
  }
}
"#;

/// Pass, fail and unknown at plan; known after apply, where a failure is only a warning.
fn plan_and_apply(db: &Db) {
    let p = Project::new(db, CHECKS);
    let json = p.plan_json(&[]);
    let status = |name: &str| {
        let checks = json["checks"].as_array().unwrap();
        let c = checks
            .iter()
            .find(|c| c["address"]["name"] == name)
            .unwrap_or_else(|| panic!("no check {name}: {json:#}"));
        c["status"].clone()
    };
    assert_eq!(status("pass"), "pass");
    assert_eq!(status("fails"), "fail");
    assert_eq!(status("unknown"), "unknown");

    let t = p.apply();
    // Once: the apply's result, not also the plan's.
    assert_eq!(
        t.matches("Warning: Check block assertion failed").count(),
        1,
        "{t}"
    );
    assert!(t.contains("one is not two"), "{t}");
    // Known after apply: `t.output` is "x".
    assert!(!t.contains("t is not x"), "{t}");
    assert!(
        !t.contains("Check block assertion known after apply"),
        "{t}"
    );
    assert!(t.contains("Apply complete! Resources: 1 added"), "{t}");

    // A failing check changes nothing: no changes, exit 0.
    let (t, code) = p.plan_code(&[]);
    assert_eq!(code, 0, "{t}");
}
both!(
    plan_and_apply,
    plan_and_apply_sqlite,
    plan_and_apply_postgres
);

/// Assertions only, nothing to change: "No changes.", exit 0, even when one fails.
#[test]
fn asserts_only_plan_no_changes() {
    let p = Project::new(
        &Db::Sqlite,
        "variable \"v\" { default = 1 }\ncheck \"c\" {\n  assert {\n    condition     = var.v == 2\n    error_message = \"v is not 2\"\n  }\n}\n",
    );
    let (t, code) = p.plan_code(&[]);
    assert_eq!(code, 0, "{t}");
    assert!(t.contains("No changes."), "{t}");
    let t = p.apply();
    assert!(t.contains("No changes."), "{t}");
}

/// A check in a child module is `module.m.check.c`.
#[test]
fn check_in_a_child_module() {
    let module = "variable \"v\" { default = 1 }\ncheck \"c\" {\n  assert {\n    condition     = var.v == 2\n    error_message = \"bad\"\n  }\n}\n";
    let p = Project::with_files(
        &Db::Sqlite,
        &[
            ("main.tf", "module \"m\" { source = \"./m\" }\n"),
            ("m/main.tf", module),
        ],
    );
    let json = p.plan_json(&[]);
    assert_eq!(
        json["checks"][0]["instances"][0],
        json!({"address": {"module": "module.m", "to_display": "module.m.check.c"},
               "status": "fail", "problems": [{"message": "bad"}]}),
        "{json:#}"
    );
}

/// In .tf.json too; an assertion that refers to nothing is refused, as OpenTofu refuses it.
#[test]
fn tf_json_and_constant_assertion() {
    let p = Project::new(&Db::Sqlite, "variable \"v\" { default = 1 }\n");
    p.write_file(
        "check.tf.json",
        r#"{"check": {"c": {"assert": [{"condition": "${var.v == 1}", "error_message": "x"}]}}}"#,
    );
    let json = p.plan_json(&[]);
    assert_eq!(json["checks"][0]["status"], "pass", "{json:#}");

    p.write_file(
        "check.tf.json",
        r#"{"check": {"c": {"assert": [{"condition": "${true}", "error_message": "x"}]}}}"#,
    );
    let t = fails(p.run(&["validate"]));
    assert!(t.contains("Invalid assert expression"), "{t}");
}

/// An `error_message` that refers to an ephemeral or a sensitive value is not shown: OpenTofu's
/// warning about it, and the failure says so.
#[test]
fn hidden_error_messages() {
    let p = Project::new(
        &Db::Sqlite,
        r#"
variable "e" {
  ephemeral = true
  default   = "eph-value"
}
variable "s" {
  sensitive = true
  default   = "sec-value"
}
check "eph" {
  assert {
    condition     = var.e == "no"
    error_message = "bad ${var.e}"
  }
}
check "sens" {
  assert {
    condition     = var.s == "no"
    error_message = "bad ${var.s}"
  }
}
"#,
    );
    let t = ok(p.run(&["plan"]));
    assert!(
        t.contains("Warning: Error message refers to ephemeral values"),
        "{t}"
    );
    assert!(
        t.contains("Warning: Error message refers to sensitive values"),
        "{t}"
    );
    assert!(!t.contains("eph-value") && !t.contains("sec-value"), "{t}");
    let json = p.plan_json(&[]);
    let problem = &json["checks"][0]["instances"][0]["problems"][0]["message"];
    assert!(
        problem
            .as_str()
            .unwrap()
            .starts_with("This check failed, but has an invalid error message"),
        "{json:#}"
    );
}

const LOCAL: &str = r#"
terraform {
  required_providers {
    local = { source = "hashicorp/local", version = "2.5.3" }
  }
}
"#;

/// A scoped data source: read at plan (its assertion known), planned as a read at apply with
/// OpenTofu's reason, so `-detailed-exitcode` gives 2 with nothing else to change; read again at
/// apply. Its read error is a warning: the check is not evaluated and nothing fails. A reference
/// to it from outside its check is refused. (Each apply also changes `t`.)
fn scoped_data(db: &Db) {
    let config = |file: &str, v: &str| {
        format!(
            r#"{LOCAL}
resource "terraform_data" "t" {{ input = "{v}" }}
check "scoped" {{
  data "local_file" "f" {{ filename = "${{path.module}}/{file}" }}
  assert {{
    condition     = data.local_file.f.content == "hi"
    error_message = "content is not hi"
  }}
}}
"#
        )
    };
    let p = Project::new(db, &config("f.txt", "1"));
    p.write_file("f.txt", "hi");
    p.apply();
    let (t, code) = p.plan_code(&[]);
    assert_eq!(code, 2, "{t}");
    assert!(
        t.contains("# data.local_file.f will be read during apply"),
        "{t}"
    );
    assert!(
        t.contains("# (config will be reloaded to verify a check block)"),
        "{t}"
    );
    let json = p.plan_json(&[]);
    let read = &json["resource_changes"][0];
    assert_eq!(
        read["action_reason"], "read_because_check_nested",
        "{json:#}"
    );
    assert_eq!(read["change"]["actions"], json!(["read"]));
    assert_eq!(json["checks"][0]["status"], "pass", "{json:#}");

    // Read again at apply: the file changed since the plan.
    p.write(&config("f.txt", "2"));
    ok(p.run(&["plan", "-out", "p.bin"]));
    p.write_file("f.txt", "bye");
    let t = ok(p.run(&["apply", "p.bin"]));
    assert!(t.contains("content is not hi"), "{t}");

    // A read that fails: a warning, exit 0 (2 with -detailed-exitcode: the read is planned).
    p.write(&config("missing.txt", "3"));
    let o = p.run(&["plan"]);
    let t = text(&o);
    assert!(o.status.success(), "{t}");
    assert!(t.contains("Read local file data source error"), "{t}");
    assert!(!t.contains("content is not hi"), "{t}");
    let (t, code) = p.plan_code(&[]);
    assert_eq!(code, 2, "{t}");
    let t = p.apply();
    assert!(t.contains("Read local file data source error"), "{t}");
    assert!(!t.contains("Check block assertion"), "{t}");

    // Referenced from outside its check.
    p.write(&format!(
        "{}\noutput \"o\" {{ value = data.local_file.f.content }}\n",
        config("f.txt", "3")
    ));
    let t = fails(p.run(&["plan"]));
    assert!(t.contains("Reference to scoped resource"), "{t}");
}
both!(scoped_data, scoped_data_sqlite, scoped_data_postgres);

/// An apply whose only change is a check's scoped read succeeds and runs the check again (as
/// `tofu apply`): the read is planned, so the apply is not "No changes.".
fn check_read_only_apply(db: &Db) {
    let config = format!(
        r#"{LOCAL}
check "scoped" {{
  data "local_file" "f" {{ filename = "${{path.module}}/f.txt" }}
  assert {{
    condition     = data.local_file.f.content == "hi"
    error_message = "content is not hi"
  }}
}}
"#
    );
    let p = Project::new(db, &config);
    p.write_file("f.txt", "hi");
    let t = p.apply();
    assert!(!t.contains("content is not hi"), "{t}");
    p.write_file("f.txt", "bye");
    let t = p.apply();
    assert_eq!(
        t.matches("Warning: Check block assertion failed").count(),
        1,
        "{t}"
    );
    assert!(t.contains("content is not hi"), "{t}");
    assert!(t.contains("Apply complete!"), "{t}");
    assert!(p.addresses().is_empty(), "{:?}", p.addresses());
}
both!(
    check_read_only_apply,
    check_read_only_apply_sqlite,
    check_read_only_apply_postgres
);

/// `init` installs the provider of a check's scoped data source that nothing else names.
#[test]
fn init_installs_scoped_data_provider() {
    let p = Project::new(
        &Db::Sqlite,
        "check \"c\" {\n  data \"local_file\" \"f\" { filename = \"${path.module}/f.txt\" }\n  assert {\n    condition     = data.local_file.f.content == \"hi\"\n    error_message = \"no\"\n  }\n}\n",
    );
    let lock = std::fs::read_to_string(p.path().join(".terraform.lock.hcl")).unwrap();
    assert!(
        lock.contains("registry.terraform.io/hashicorp/local"),
        "{lock}"
    );
    p.write_file("f.txt", "hi");
    let (t, code) = p.plan_code(&[]);
    assert_eq!(code, 2, "{t}");
}
