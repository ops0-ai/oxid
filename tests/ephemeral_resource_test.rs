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
    // Its JSON lists each instance as OpenTofu does: opened, without a value; configured
    // (references to one name the instance, as to a data source).
    let o = p.run(&["show", "--json", "p.bin"]);
    assert!(o.status.success(), "{}", text(&o));
    let shown = String::from_utf8_lossy(&o.stdout).to_string();
    let json: serde_json::Value = serde_json::from_str(&shown).unwrap();
    let opened: Vec<&str> = (json["resource_changes"].as_array().unwrap().iter())
        .filter(|c| c["mode"] == "ephemeral")
        .inspect(|c| assert_eq!(c["change"]["actions"], serde_json::json!(["open"]), "{c}"))
        .inspect(|c| assert!(c["change"]["after"].is_null(), "{c}"))
        .map(|c| c["address"].as_str().unwrap())
        .collect();
    assert_eq!(
        opened,
        [
            "ephemeral.random_password.many[0]",
            "ephemeral.random_password.many[1]",
            "ephemeral.random_password.p",
            "ephemeral.tls_private_key.k[\"a\"]",
            "ephemeral.tls_private_key.k[\"b\"]",
        ],
        "{json:#}"
    );
    let planned = &json["planned_values"]["root_module"]["resources"];
    let many = (planned.as_array().unwrap().iter())
        .find(|r| r["address"] == "ephemeral.random_password.many[1]")
        .unwrap();
    assert_eq!(many["index"], 1, "{many}");
    assert_eq!(many["sensitive_values"], false, "{many}");
    assert!(many.get("values").is_none(), "{many}");
    let configured = &json["configuration"]["root_module"]["resources"];
    let modes: Vec<(&str, &str)> = (configured.as_array().unwrap().iter())
        .map(|r| (r["mode"].as_str().unwrap(), r["address"].as_str().unwrap()))
        .collect();
    assert_eq!(
        modes,
        [
            ("managed", "terraform_data.w"),
            ("ephemeral", "ephemeral.random_password.many"),
            ("ephemeral", "ephemeral.random_password.none"),
            ("ephemeral", "ephemeral.random_password.p"),
            ("ephemeral", "ephemeral.tls_private_key.k"),
        ]
    );
    let refs = &configured[0]["provisioners"][0]["expressions"]["environment"]["references"];
    assert!(
        refs.as_array()
            .unwrap()
            .contains(&"ephemeral.random_password.p".into()),
        "{refs}"
    );
    assert!(!shown.contains("\"ephemeral.random_password\""), "{shown}");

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
/// opened before the provider is configured and stays open until the providers stop, opened
/// again for the apply (the one open instance serves each walk too); stored nowhere.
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
    // Opened for the plan and again for the apply (the provider configured again, as
    // OpenTofu does), each closed.
    for line in ["Opening...", "Close complete"] {
        let line = format!("ephemeral.random_password.p: {line}");
        assert_eq!(t.matches(&line).count(), 2, "{t}");
    }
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

/// An ephemeral result's strings that are no secret (a public key, as an id or an ARN would
/// be) may be in state: here the apply's public key reaches `b` through a file. Only the
/// sensitive and write-only parts are scanned for; `plan -out` and its apply succeed.
fn non_secret_strings_may_be_stored(db: &Db) {
    let config = format!(
        r#"{PROVIDERS}
ephemeral "tls_private_key" "k" {{
  algorithm = "ED25519"
}}
resource "terraform_data" "a" {{
  provisioner "local-exec" {{
    command     = "printf '%s' \"$PUB\" > pub.txt"
    environment = {{ PUB = ephemeral.tls_private_key.k.public_key_openssh }}
  }}
}}
resource "terraform_data" "b" {{
  input = terraform_data.a.id != "" ? file("${{path.module}}/pub.txt") : ""
}}
"#
    );
    let p = Project::new(db, &config);
    ok(p.run(&["plan", "-out", "p.bin"]));
    let t = ok(p.run(&["apply", "p.bin"]));
    assert!(t.contains("Apply complete! Resources: 2 added"), "{t}");
    let key = std::fs::read_to_string(p.path().join("pub.txt")).unwrap();
    assert!(key.starts_with("ssh-ed25519 "), "{key}");
    // Stored (a dynamic value, with its type).
    let stored = p.attr("terraform_data.b", "input").to_string();
    assert!(stored.contains(key.trim_end()), "{stored}");
}
both!(
    non_secret_strings_may_be_stored,
    non_secret_strings_may_be_stored_sqlite,
    non_secret_strings_may_be_stored_postgres
);

const HELD: &str = r#"
ephemeral "random_password" "p" {
  length  = 24
  special = false
}
provider "tls" {
  proxy {
    url      = "http://proxy.invalid:3128"
    password = ephemeral.random_password.p.result
  }
}
"#;

/// What a provider configuration read is closed when the plan fails too (no `shutdown` on
/// that path: the engine closes it when dropped).
#[test]
fn held_instances_closed_when_the_plan_fails() {
    let config = format!(
        r#"{PROVIDERS}{HELD}
resource "terraform_data" "x" {{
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
    for args in [&["plan"][..], &["apply", "-auto-approve"]] {
        let o = p.run(args);
        let t = text(&o);
        assert!(!o.status.success(), "{t}");
        assert!(t.contains("stop here"), "{t}");
        opened_and_closed(&t, "ephemeral.random_password.p");
    }
}

/// Ctrl-C at the apply prompt (before the run holds its locks) closes what is open, here what
/// the provider configuration read, and exits 130. With `close_stdin`, stdin is closed right
/// after the signal, as a cancelled CI job's is: the prompt reads EOF while the interrupt
/// handler closes, and the interrupt still wins (exit 130, each object closed once). Before,
/// the prompt took the EOF as "not yes" and cancelled (exit 1), closing a second time.
/// Without it, stdin stays open until oxid exits (`Child::wait` would close it first, which
/// made the plain test race the same way on slow runners).
fn interrupt_at_the_prompt(close_stdin: bool) {
    use std::io::Read;
    let config = format!("{PROVIDERS}{HELD}\nresource \"terraform_data\" \"x\" {{}}\n");
    let p = Project::new(&Db::Sqlite, &config);
    let mut child = (p.cmd(&["apply"]))
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take();
    let mut stdout = child.stdout.take().unwrap();
    let seen = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
    let reader = {
        let seen = std::sync::Arc::clone(&seen);
        std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            while let Ok(n) = stdout.read(&mut buf) {
                if n == 0 {
                    break;
                }
                seen.lock()
                    .unwrap()
                    .push_str(&String::from_utf8_lossy(&buf[..n]));
            }
        })
    };
    let start = std::time::Instant::now();
    while !seen.lock().unwrap().contains("Enter a value:") {
        assert!(start.elapsed().as_secs() < 120, "{}", seen.lock().unwrap());
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    // SAFETY: kill(2) on our own child.
    unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGINT) };
    if close_stdin {
        drop(stdin.take());
    }
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        assert!(start.elapsed().as_secs() < 240, "still running");
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    drop(stdin);
    reader.join().unwrap();
    let t = seen.lock().unwrap().clone();
    assert_eq!(status.code(), Some(130), "{t}");
    // Opened again for this run's provider configuration, closed by the interrupt, once.
    let address = "ephemeral.random_password.p";
    let opened = t.matches(&format!("{address}: Open complete")).count();
    let closed = t.matches(&format!("{address}: Close complete")).count();
    assert!(closed >= 1 && closed == opened, "{t}");
}

#[test]
fn interrupt_at_the_prompt_closes() {
    interrupt_at_the_prompt(false);
}

#[test]
fn interrupt_at_the_prompt_then_stdin_closed() {
    interrupt_at_the_prompt(true);
}

/// Provider configurations that read ephemeral resources: a provider reading one of its own
/// is a cycle; one whose ephemeral resource reads a managed resource is refused clearly (it
/// would configure the provider with an unknown value).
#[test]
fn provider_configuration_refusals() {
    let cases = [
        (
            r#"ephemeral "tls_private_key" "k" {
  algorithm = "ED25519"
}
provider "tls" {
  proxy {
    url      = "http://proxy.invalid:3128"
    password = ephemeral.tls_private_key.k.private_key_openssh
  }
}"#,
            "Cycle: provider[\"tls\"]",
        ),
        (
            r#"resource "terraform_data" "t" {
  input = "x"
}
ephemeral "random_password" "p" {
  length  = 24
  special = terraform_data.t.output == "x"
}
provider "tls" {
  proxy {
    url      = "http://proxy.invalid:3128"
    password = ephemeral.random_password.p.result
  }
}"#,
            "ephemeral.random_password.p: a provider's configuration reads it",
        ),
    ];
    for (extra, error) in cases {
        let p = Project::new(&Db::Sqlite, &format!("{PROVIDERS}\n{extra}\n"));
        let o = p.run(&["plan"]);
        let t = text(&o);
        assert!(!o.status.success(), "{t}");
        assert!(t.contains(error), "no `{error}` in:\n{t}");
    }
}

/// As OpenTofu: an ephemeral resource whose dependency has a change pending is not opened
/// during plan (it is unknown), only during apply.
#[test]
fn deferred_while_a_dependency_changes() {
    let config = format!(
        r#"{PROVIDERS}
resource "terraform_data" "t" {{
  input = "x"
}}
ephemeral "random_password" "p" {{
  length     = 16
  depends_on = [terraform_data.t]
}}
"#
    );
    let p = Project::new(&Db::Sqlite, &config);
    let (t, code) = p.plan_code(&[]);
    assert_eq!(code, 2, "{t}");
    assert!(
        !t.contains("ephemeral.random_password.p: Opening..."),
        "{t}"
    );
    let t = p.apply();
    // Once: during apply only.
    let opened = t.matches("ephemeral.random_password.p: Opening...").count();
    assert_eq!(opened, 1, "{t}");
    // Nothing pending now: opened during plan.
    let (t, code) = p.plan_code(&[]);
    assert_eq!(code, 0, "{t}");
    opened_and_closed(&t, "ephemeral.random_password.p");
}

/// A secret an ephemeral resource returns (schema-sensitive, as an account id read from a
/// parameter store) may be part of ordinary values state holds (every ARN of that account):
/// its marks keep it out of state, its bytes are not scanned for, as in OpenTofu. Here it also
/// configures a provider. `plan -out` and its apply succeed, and the ARN is saved.
fn sensitive_result_inside_ordinary_values(db: &Db) {
    let config = format!(
        r#"{PROVIDERS}
ephemeral "random_password" "acct" {{
  length           = 12
  upper            = false
  lower            = false
  numeric          = false
  special          = true
  override_special = "7"
}}
provider "tls" {{
  proxy {{
    url      = "http://proxy.invalid:3128"
    password = ephemeral.random_password.acct.result
  }}
}}
resource "tls_private_key" "k" {{
  algorithm = "ED25519"
}}
resource "terraform_data" "arn" {{
  input = "arn:aws:ssm:eu-central-1:777777777777:parameter/x"
}}
"#
    );
    let p = Project::new(db, &config);
    ok(p.run(&["plan", "-out", "p.bin"]));
    let t = ok(p.run(&["apply", "p.bin"]));
    assert!(t.contains("Apply complete! Resources: 2 added"), "{t}");
    let stored = p.attr("terraform_data.arn", "input").to_string();
    assert!(stored.contains(":777777777777:"), "{stored}");
    let (t, code) = p.plan_code(&[]);
    assert_eq!(code, 0, "{t}");
}
both!(
    sensitive_result_inside_ordinary_values,
    sensitive_result_inside_ordinary_values_sqlite,
    sensitive_result_inside_ordinary_values_postgres
);

/// The ephemeral messages of a `-json` stream (#38): those about an `ephemeral.` instance,
/// without `@timestamp` and `@module` (`tofu.ui` / `oxid.ui`).
fn ephemeral_messages(stream: &str) -> Vec<serde_json::Value> {
    (stream.lines())
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .filter(|m| {
            let addr = m["hook"]["resource"]["addr"].as_str();
            let addr = addr.or(m["change"]["resource"]["addr"].as_str());
            addr.is_some_and(|a| a.starts_with("ephemeral."))
        })
        .map(|mut m| {
            let o = m.as_object_mut().unwrap();
            o.remove("@timestamp");
            o.remove("@module");
            m
        })
        .collect()
}

/// `args` with `-json` on `config` gives the ephemeral messages OpenTofu 1.11.5 wrote for it
/// (`tests/fixtures/ephemeral_json/<fixture>`): open, close, `Plan to open`, and no message
/// after a failed open (OpenTofu has no errored type).
#[track_caller]
fn json_matches_tofu(config: &str, args: &[&str], fixture: &str, succeeds: bool) {
    let p = Project::new(&Db::Sqlite, &format!("{PROVIDERS}\n{config}"));
    let o = p.run(args);
    assert_eq!(o.status.success(), succeeds, "{}", text(&o));
    let ours = ephemeral_messages(&String::from_utf8_lossy(&o.stdout));
    let path = format!(
        "{}/tests/fixtures/ephemeral_json/{fixture}",
        env!("CARGO_MANIFEST_DIR")
    );
    let theirs = ephemeral_messages(&std::fs::read_to_string(path).unwrap());
    assert!(!theirs.is_empty());
    assert_eq!(ours, theirs);
}

#[test]
fn json_ephemeral_messages_match_tofu() {
    let config = r#"
ephemeral "random_password" "p" {
  length  = 12
  special = false
}
resource "terraform_data" "w" {
  provisioner "local-exec" {
    command     = "true"
    environment = { P = ephemeral.random_password.p.result }
  }
}
"#;
    json_matches_tofu(
        config,
        &["apply", "-json", "-auto-approve"],
        "apply-random.jsonl",
        true,
    );
    let config =
        "ephemeral \"tls_private_key\" \"k\" {\n  algorithm = \"RSA\"\n  rsa_bits  = 16\n}\n";
    json_matches_tofu(
        config,
        &["plan", "-json"],
        "plan-open-error-tls.jsonl",
        false,
    );
}

/// A renew (forced by the fault point) is `Renewing...` started; random's fails, so no
/// `Renew complete` follows, as for a failed open.
#[test]
fn json_renew_is_reported() {
    let config =
        format!("{PROVIDERS}\nephemeral \"random_password\" \"p\" {{\n  length = 16\n}}\n");
    let p = Project::new(&Db::Sqlite, &config);
    let o = (p.cmd(&["plan", "-json"]))
        .env(
            "OXID_TEST_FAULT",
            "ephemeral-renew:ephemeral.random_password.p",
        )
        .output()
        .unwrap();
    let msgs: Vec<String> = ephemeral_messages(&String::from_utf8_lossy(&o.stdout))
        .iter()
        .map(|m| format!("{} {}", m["type"].as_str().unwrap(), m["hook"]["Msg"]))
        .collect();
    assert!(
        msgs.contains(&"ephemeral_action_started \"Renewing...\"".to_string()),
        "{msgs:?}"
    );
    assert!(
        !msgs.iter().any(|m| m.contains("Renew complete")),
        "{msgs:?}"
    );
}
