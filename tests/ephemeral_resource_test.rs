//! Ephemeral resources (design 0008, 3.6) through the CLI with real providers that need no
//! cloud: hashicorp/random 3.7.2 (`ephemeral "random_password"`) and hashicorp/tls 4.1.0
//! (`ephemeral "tls_private_key"`, and a `proxy` block a provider configuration can read one
//! from). Opened during plan and again during apply, closed when each ends, never stored.
//! Compared with `tofu plan` and `tofu apply` 1.11.5 on the same configurations.
//!
//! What a run opens is random, so a `local-exec` provisioner (where ephemeral values are
//! allowed) writes the apply's values to a file; the state, the log file and the output are
//! then searched for them.

#![cfg(unix)]

#[path = "support/plan_modes.rs"]
mod support;

use support::{ok, text, Db, Project};

const PROVIDERS: &str = r#"
terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "3.7.2" }
    tls    = { source = "hashicorp/tls", version = "4.1.0" }
  }
}
"#;

const LIFECYCLE: &str = r#"
ephemeral "random_password" "p" {
  length  = 24
  special = false
}
ephemeral "random_password" "many" {
  count   = 2
  length  = 20
  special = false
}
ephemeral "random_password" "none" {
  count  = 0
  length = 20
}
ephemeral "tls_private_key" "k" {
  for_each  = toset(["a", "b"])
  algorithm = "ED25519"
}
locals {
  # Ephemeral through a local, a `for` and an index.
  keys = join(",", [for k in ephemeral.tls_private_key.k : k.private_key_openssh])
}
resource "terraform_data" "w" {
  depends_on = [ephemeral.random_password.p]
  provisioner "local-exec" {
    command = "printf '%s\n%s\n%s' \"$P\" \"$M\" \"$K\" > secrets.txt"
    environment = {
      P = ephemeral.random_password.p.result
      M = ephemeral.random_password.many[1].result
      K = local.keys
    }
  }
}
output "id" {
  value = terraform_data.w.id
}
"#;

/// The lines a run prints for the instance `address`: opened, then closed.
#[track_caller]
fn opened_and_closed(t: &str, address: &str) {
    for line in [
        "Opening...",
        "Open complete after",
        "Closing...",
        "Close complete after",
    ] {
        let want = format!("{address}: {line}");
        assert!(t.contains(&want), "no `{want}` in:\n{t}");
    }
    let opened = t.find(&format!("{address}: Open complete")).unwrap();
    let closed = t.find(&format!("{address}: Closing...")).unwrap();
    assert!(opened < closed, "{t}");
}

/// The secrets the apply's provisioner wrote, each long enough to search for.
fn secrets(p: &Project) -> Vec<String> {
    let all = std::fs::read_to_string(p.path().join("secrets.txt")).unwrap();
    let mut out: Vec<String> = all.lines().map(String::from).collect();
    // Each private key's body line by line, as JSON would escape the key's newlines.
    out.extend(
        (all.lines())
            .filter(|l| l.len() > 40 && !l.starts_with("-----"))
            .map(String::from),
    );
    out.retain(|s| s.len() >= 16);
    assert!(out.len() >= 3, "{all}");
    out
}

#[track_caller]
fn absent(what: &str, bytes: &[u8], secrets: &[String]) {
    for s in secrets {
        let found = bytes.windows(s.len()).any(|w| w == s.as_bytes());
        assert!(!found, "an ephemeral value is in {what}");
    }
}

/// Plan, a saved plan applied (opened again), `count`, `for_each`, `depends_on`, a local: each
/// instance opened and closed in each run, nothing of them in the plan file, the state, the
/// log file or the output.
fn lifecycle(db: &Db) {
    let p = Project::new(db, &format!("{PROVIDERS}{LIFECYCLE}"));
    let plan = ok(p.run(&["plan", "-out", "p.bin"]));
    for a in [
        "ephemeral.random_password.p",
        "ephemeral.random_password.many[0]",
        "ephemeral.random_password.many[1]",
        "ephemeral.tls_private_key.k[\"a\"]",
        "ephemeral.tls_private_key.k[\"b\"]",
    ] {
        opened_and_closed(&plan, a);
    }
    assert!(!plan.contains("ephemeral.random_password.none"), "{plan}");
    assert!(
        plan.contains("Plan: 1 to add, 0 to change, 0 to destroy."),
        "{plan}"
    );
    let plan_file = std::fs::read(p.path().join("p.bin")).unwrap();
    // It holds the configuration (which names them), but no instance of them.
    let plan_text = String::from_utf8_lossy(&plan_file);
    for instance in ["tls_private_key.k[\"a\"]", "tls_private_key.k[\\\"a\\\"]"] {
        assert!(
            !plan_text.contains(instance),
            "the plan file has {instance}"
        );
    }

    let log = p.path().join("oxid.log");
    let log_file = format!("--log-file={}", log.display());
    let applied = ok(p.run(&["apply", &log_file, "p.bin"]));
    opened_and_closed(&applied, "ephemeral.random_password.p");
    opened_and_closed(&applied, "ephemeral.tls_private_key.k[\"b\"]");
    assert!(
        applied.contains("Apply complete! Resources: 1 added"),
        "{applied}"
    );
    // Closed after what read it was applied.
    let created = applied.find("terraform_data.w: Creation complete").unwrap();
    let closed = applied
        .find("ephemeral.random_password.p: Closing...")
        .unwrap();
    assert!(created < closed, "{applied}");

    let secrets = secrets(&p);
    let state = p.query("SELECT attributes_json FROM resources").concat()
        + &p.query(
            "SELECT attributes_json FROM resource_history WHERE attributes_json IS NOT NULL",
        )
        .concat();
    absent("the state", state.as_bytes(), &secrets);
    absent("the log file", &std::fs::read(&log).unwrap(), &secrets);
    absent(
        "the output",
        format!("{plan}{applied}").as_bytes(),
        &secrets,
    );
    assert_eq!(p.addresses(), ["terraform_data.w"]);

    // Planned again: nothing changes, the ephemeral instances are opened and closed again.
    let (t, code) = p.plan_code(&[]);
    assert_eq!(code, 0, "{t}");
    opened_and_closed(&t, "ephemeral.random_password.p");
}
both!(lifecycle, lifecycle_sqlite, lifecycle_postgres);

/// Where OpenTofu allows no ephemeral value, its error: a managed resource's argument that is
/// not write-only, a root output, `for_each`.
#[test]
fn refused_where_opentofu_refuses() {
    let cases = [
        (
            r#"resource "terraform_data" "x" { input = ephemeral.random_password.p.result }"#,
            "Ephemeral value used in non-ephemeral context: Attribute \".input\" is referencing \
             an ephemeral value",
        ),
        (
            r#"output "o" { value = ephemeral.random_password.p.result }"#,
            "Output does not allow ephemeral value",
        ),
        (
            r#"resource "terraform_data" "x" {
  for_each = toset([ephemeral.random_password.p.result])
}"#,
            "Ephemeral values, or values derived from ephemeral values, cannot be used as \
             for_each arguments",
        ),
    ];
    for (extra, error) in cases {
        let config = format!(
            "{PROVIDERS}\nephemeral \"random_password\" \"p\" {{\n  length = 16\n}}\n{extra}\n"
        );
        let p = Project::new(&Db::Sqlite, &config);
        let o = p.run(&["plan"]);
        let t = text(&o);
        assert!(!o.status.success(), "{t}");
        assert!(t.contains(error), "no `{error}` in:\n{t}");
    }
}

/// A provider configured from an ephemeral value (tls's proxy password): the instance is
/// opened before the provider is configured and stays open until the providers stop (the one
/// open instance serves the plan and apply walks too); its value is stored nowhere.
fn provider_configuration(db: &Db) {
    let config = format!(
        r#"{PROVIDERS}
ephemeral "random_password" "p" {{
  length  = 24
  special = false
}}
provider "tls" {{
  proxy {{
    url      = "http://proxy.invalid:3128"
    username = "u"
    password = ephemeral.random_password.p.result
  }}
}}
resource "tls_private_key" "k" {{
  algorithm = "ED25519"
}}
resource "terraform_data" "w" {{
  provisioner "local-exec" {{
    command     = "printf '%s\n%s\n%s' \"$P\" \"$P\" \"$P\" > secrets.txt"
    environment = {{ P = ephemeral.random_password.p.result }}
  }}
}}
"#
    );
    let p = Project::new(db, &config);
    let t = p.apply();
    assert!(t.contains("Apply complete! Resources: 2 added"), "{t}");
    // Opened once for the run, closed at its end.
    assert_eq!(
        t.matches("ephemeral.random_password.p: Opening...").count(),
        1,
        "{t}"
    );
    opened_and_closed(&t, "ephemeral.random_password.p");
    let state = p.query("SELECT attributes_json FROM resources").concat();
    absent("the state", state.as_bytes(), &secrets(&p));
}
both!(
    provider_configuration,
    provider_configuration_sqlite,
    provider_configuration_postgres
);

/// A plan that fails after an instance opened still closes it.
#[test]
fn closed_when_the_plan_fails() {
    let config = format!(
        r#"{PROVIDERS}
ephemeral "random_password" "p" {{
  length = 16
}}
resource "terraform_data" "x" {{
  depends_on = [ephemeral.random_password.p]
  lifecycle {{
    precondition {{
      condition     = false
      error_message = "stop here"
    }}
  }}
}}
"#
    );
    let p = Project::new(&Db::Sqlite, &config);
    let o = p.run(&["plan"]);
    let t = text(&o);
    assert!(!o.status.success(), "{t}");
    assert!(t.contains("stop here"), "{t}");
    opened_and_closed(&t, "ephemeral.random_password.p");
}

/// Debug builds: `OXID_TEST_FAULT=ephemeral-renew:<address>` makes the open answer renew at
/// once. The renew RPC is called; random's ephemeral resources cannot be renewed, so the
/// renew fails, and that fails the plan when the instance closes.
#[test]
fn renewed_at_renew_at() {
    let config =
        format!("{PROVIDERS}\nephemeral \"random_password\" \"p\" {{\n  length = 16\n}}\n");
    let p = Project::new(&Db::Sqlite, &config);
    let o = (p.cmd(&["plan"]))
        .env(
            "OXID_TEST_FAULT",
            "ephemeral-renew:ephemeral.random_password.p",
        )
        .output()
        .unwrap();
    let t = text(&o);
    assert!(
        t.contains("ephemeral.random_password.p: Renewing..."),
        "{t}"
    );
    assert!(
        t.contains("ephemeral.random_password.p: Close complete"),
        "{t}"
    );
    assert!(!o.status.success(), "{t}");
    assert!(t.contains("renewing the ephemeral resource failed"), "{t}");
}
