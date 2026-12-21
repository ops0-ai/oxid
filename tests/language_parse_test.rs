//! The 0.10 language constructs (design 0007, sections 4 and 5.9) parsed into the section 6.1
//! types, OpenTofu's refusals at parse and load, and the lazy-refusal guarantee: a construct
//! the engine does not run yet never lets a plan or apply start.

use std::path::Path;
use std::process::{Command, Stdio};

use oxid::config::types::*;
use oxid::hcl::json_parser::parse_tf_json;
use oxid::hcl::parser::parse_hcl;

fn hcl(src: &str) -> anyhow::Result<WorkspaceConfig> {
    parse_hcl(src, Path::new("main.tf"))
}

fn json(src: &str) -> anyhow::Result<WorkspaceConfig> {
    parse_tf_json(src, Path::new("main.tf.json"))
}

fn err_of(r: anyhow::Result<impl std::fmt::Debug>) -> String {
    format!("{:#}", r.expect_err("expected an error"))
}

/// A directory holding `files` (path, content).
fn dir_with(files: &[(&str, &str)]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for (path, content) in files {
        let path = dir.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    dir
}

/// `src` as `main.tf` of a directory, loaded as every command loads it.
fn load(src: &str) -> anyhow::Result<WorkspaceConfig> {
    let dir = dir_with(&[("main.tf", src)]);
    oxid::config::loader::load_workspace(dir.path())
}

/// `oxid` run in `dir`: whether it succeeded, and its output.
fn oxid_cli(dir: &Path, args: &[&str]) -> (bool, String) {
    let o = Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let t = format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    (o.status.success(), t)
}

fn reference(s: &str) -> Expression {
    oxid::hcl::parser::parse_expression_str(s).unwrap()
}

fn lit(s: &str) -> Expression {
    Expression::Literal(Value::String(s.to_string()))
}

// ─── Provisioners and connection (4.2) ───────────────────────────────────────

const PROVISIONERS: &str = r#"resource "terraform_data" "a" {
  connection {
    host = "h"
  }

  provisioner "local-exec" {
    command     = "echo ${self.id}"
    interpreter = ["/bin/bash", "-c"]
    quiet       = true
  }

  provisioner "remote-exec" {
    inline     = ["x"]
    when       = destroy
    on_failure = continue
    connection {
      type = "ssh"
      host = self.input
    }
  }

  provisioner "file" {
    source      = "a"
    destination = "b"
    when        = "create"
    on_failure  = fail
  }
}
"#;

#[test]
fn provisioners_are_parsed_in_order() {
    let ws = hcl(PROVISIONERS).unwrap();
    let r = &ws.resources[0];
    assert_eq!(r.connection.as_ref().unwrap()["host"], lit("h"));
    let p = &r.provisioners;
    let types: Vec<&str> = p.iter().map(|p| p.provisioner_type.as_str()).collect();
    assert_eq!(types, ["local-exec", "remote-exec", "file"]);
    assert_eq!(
        (p[0].when, p[0].on_failure),
        (ProvisionerWhen::Create, OnFailure::Fail)
    );
    assert!(p[0].config.contains_key("command") && p[0].config.contains_key("quiet"));
    assert!(p[0].connection.is_none());
    assert_eq!(
        (p[1].when, p[1].on_failure),
        (ProvisionerWhen::Destroy, OnFailure::Continue)
    );
    let conn = p[1].connection.as_ref().unwrap();
    assert_eq!(conn["host"], reference("self.input"));
    assert!(!p[1].config.contains_key("when") && !p[1].config.contains_key("connection"));
    assert_eq!(
        (p[2].when, p[2].on_failure),
        (ProvisionerWhen::Create, OnFailure::Fail)
    );
    // Each provisioner's own line, and the resource's.
    let lines: Vec<usize> = p
        .iter()
        .map(|p| p.location.as_ref().unwrap().line)
        .collect();
    assert_eq!(lines, [6, 12, 22]);
    assert_eq!(p[0].location.as_ref().unwrap().file, "main.tf");
    assert_eq!(r.source_location.as_ref().unwrap().line, 1);

    // The same in tf.json.
    let ws = json(
        r#"{"resource": {"terraform_data": {"a": {
  "connection": {"host": "h"},
  "provisioner": [
    {"local-exec": {"command": "echo ${self.id}"}},
    {"remote-exec": {"inline": ["x"], "when": "destroy", "on_failure": "continue",
                     "connection": {"host": "${self.input}"}}}
  ]}}}}"#,
    )
    .unwrap();
    let r = &ws.resources[0];
    assert_eq!(r.connection.as_ref().unwrap()["host"], lit("h"));
    let p = &r.provisioners;
    assert_eq!(p.len(), 2);
    assert_eq!(p[0].provisioner_type, "local-exec");
    assert_eq!(
        (p[1].provisioner_type.as_str(), p[1].when, p[1].on_failure),
        ("remote-exec", ProvisionerWhen::Destroy, OnFailure::Continue)
    );
    assert_eq!(
        p[1].connection.as_ref().unwrap()["host"],
        reference("self.input")
    );
}

#[test]
fn removed_blocks_take_destroy_provisioners() {
    let src = r#"removed {
  from = terraform_data.a
  provisioner "local-exec" {
    when    = destroy
    command = "echo bye"
  }
}"#;
    let ws = hcl(src).unwrap();
    let p = &ws.removed[0].provisioners;
    assert_eq!(p.len(), 1);
    assert_eq!(p[0].when, ProvisionerWhen::Destroy);
    assert_eq!(p[0].location.as_ref().unwrap().line, 3);
    let ws = json(
        r#"{"removed": [{"from": "terraform_data.a",
  "provisioner": {"local-exec": {"when": "destroy", "command": "x"}}}]}"#,
    )
    .unwrap();
    assert_eq!(ws.removed[0].provisioners.len(), 1);
}

#[test]
fn provisioner_refusals_are_opentofus() {
    for (src, want) in [
        (
            "resource \"a_b\" \"x\" {\n  provisioner \"chef\" {}\n}",
            "The \"chef\" provisioner has been removed",
        ),
        (
            "resource \"a_b\" \"x\" {\n  provisioner \"salt-masterless\" {}\n}",
            "The \"salt-masterless\" provisioner has been removed",
        ),
        (
            "resource \"a_b\" \"x\" {\n  provisioner \"foo\" {}\n}",
            "Missing required provisioner plugin",
        ),
        (
            "resource \"a_b\" \"x\" {\n  provisioner \"local-exec\" { when = bogus }\n}",
            "Invalid \"when\" keyword",
        ),
        (
            "resource \"a_b\" \"x\" {\n  provisioner \"local-exec\" { on_failure = bogus }\n}",
            "Invalid \"on_failure\" keyword",
        ),
        (
            "resource \"a_b\" \"x\" {\n  connection {}\n  connection {}\n}",
            "This resource already has a connection block.",
        ),
        (
            "resource \"a_b\" \"x\" {\n  provisioner \"local-exec\" {\n    connection {}\n    connection {}\n  }\n}",
            "This provisioner already has a connection block.",
        ),
        (
            "resource \"a_b\" \"x\" {\n  provisioner \"local-exec\" {\n    lifecycle {}\n  }\n}",
            "Reserved block type name in provisioner block",
        ),
        (
            "data \"a_b\" \"x\" {\n  provisioner \"local-exec\" {}\n}",
            "Blocks of type \"provisioner\" are not expected here.",
        ),
        (
            "data \"a_b\" \"x\" {\n  connection {}\n}",
            "Blocks of type \"connection\" are not expected here.",
        ),
        (
            "ephemeral \"a_b\" \"x\" {\n  provisioner \"local-exec\" {}\n}",
            "cannot be used in ephemeral resources",
        ),
        (
            "removed {\n  from = a_b.x\n  provisioner \"local-exec\" { when = create }\n}",
            "\"removed\" blocks can only contain destroy provisioners",
        ),
    ] {
        let e = err_of(hcl(src));
        assert!(e.contains(want), "{src}\n{e}");
    }
}

// ─── check and import blocks (4.3, 4.4) ──────────────────────────────────────

#[test]
fn check_blocks_are_parsed() {
    let src = r#"resource "terraform_data" "a" {}

check "health" {
  data "http" "h" {
    url = "https://example.com"
  }

  assert {
    condition     = data.http.h.status_code == 200
    error_message = "down"
  }
  assert {
    condition     = terraform_data.a.id != ""
    error_message = "no id"
  }
}
"#;
    let ws = hcl(src).unwrap();
    let c = &ws.checks[0];
    assert_eq!(c.name, "health");
    let data = c.data.as_ref().unwrap();
    assert_eq!(
        (data.resource_type.as_str(), data.name.as_str()),
        ("http", "h")
    );
    assert_eq!(data.attributes["url"], lit("https://example.com"));
    assert_eq!(c.asserts.len(), 2);
    assert_eq!(c.asserts[1].error_message, lit("no id"));
    assert_eq!(c.location.as_ref().unwrap().line, 3);
    // The scoped data source is the check's, not the module's.
    assert!(ws.data_sources.is_empty());

    let ws = json(
        r#"{"check": {"health": {
  "data": {"http": {"h": {"url": "https://example.com"}}},
  "assert": [{"condition": "${data.http.h.status_code == 200}", "error_message": "down"}]}}}"#,
    )
    .unwrap();
    let c = &ws.checks[0];
    assert_eq!(c.data.as_ref().unwrap().resource_type, "http");
    assert_eq!(c.asserts.len(), 1);
    // A check with assertions only.
    let ws = hcl(
        "check \"c\" {\n  assert {\n    condition = var.x\n    error_message = \"m\"\n  }\n}\n",
    )
    .unwrap();
    assert!(ws.checks[0].data.is_none());

    for (src, want) in [
        ("check \"c\" {\n}\n", "Zero assert blocks"),
        (
            "check \"c\" {\n  assert {\n    condition = var.x\n  }\n}\n",
            "The argument \"error_message\" is required",
        ),
        (
            "check \"c\" {\n  data \"a\" \"x\" {}\n  data \"a\" \"y\" {}\n  assert {\n    condition = var.x\n    error_message = \"m\"\n  }\n}\n",
            "Multiple data resource blocks",
        ),
        (
            "check \"c\" {\n  resource \"a\" \"x\" {}\n  assert {\n    condition = var.x\n    error_message = \"m\"\n  }\n}\n",
            "Blocks of type \"resource\" are not expected here.",
        ),
    ] {
        let e = err_of(hcl(src));
        assert!(e.contains(want), "{src}\n{e}");
    }
}

#[test]
fn import_blocks_are_parsed() {
    let src = r#"import {
  for_each = var.ids
  to       = random_pet.p[each.key]
  id       = each.value
  provider = random.alt
}
"#;
    let ws = hcl(src).unwrap();
    let i = &ws.imports[0];
    assert_eq!(i.to, reference("random_pet.p[each.key]"));
    assert_eq!(i.id, reference("each.value"));
    assert_eq!(i.for_each, Some(reference("var.ids")));
    assert_eq!(i.provider.as_deref(), Some("random.alt"));
    assert_eq!(i.location.as_ref().unwrap().line, 1);

    let ws = json(r#"{"import": [{"to": "random_pet.p", "id": "${var.id}"}]}"#).unwrap();
    assert_eq!(ws.imports[0].to, reference("random_pet.p"));
    assert_eq!(ws.imports[0].id, reference("var.id"));

    for (src, want) in [
        (
            "import {\n  id = \"x\"\n}\n",
            "The argument \"to\" is required",
        ),
        (
            "import {\n  to = a_b.x\n}\n",
            "The argument \"id\" is required",
        ),
        (
            "import {\n  to = a_b.x\n  identity = { id = \"x\" }\n}\n",
            "An argument named \"identity\" is not expected here.",
        ),
    ] {
        let e = err_of(hcl(src));
        assert!(e.contains(want), "{src}\n{e}");
    }
}

// ─── Ephemeral values and resources, `enabled`, `deprecated` (4.1, 4.5, 4.6, 4.10) ───

#[test]
fn ephemeral_enabled_and_deprecated_are_parsed() {
    let src = r#"variable "pw" {
  type       = string
  ephemeral  = true
  deprecated = "use pw2"
}
output "o" {
  value      = var.pw
  ephemeral  = true
  deprecated = <<EOT
gone
EOT
}
resource "terraform_data" "a" {
  lifecycle {
    enabled = var.on
  }
}
data "terraform_remote_state" "s" {
  backend = "local"
  lifecycle { enabled = false }
}
module "m" {
  source = "./m"
  lifecycle { enabled = true }
}
ephemeral "random_password" "p" {
  length = 16
  count  = 0
}
"#;
    let ws = hcl(src).unwrap();
    let v = &ws.variables[0];
    assert!(v.ephemeral);
    assert_eq!(v.deprecated.as_deref(), Some("use pw2"));
    let o = &ws.outputs[0];
    assert!(o.ephemeral);
    assert_eq!(o.deprecated.as_deref(), Some("gone\n"));
    assert_eq!(ws.resources[0].lifecycle.enabled, Some(reference("var.on")));
    assert_eq!(
        ws.data_sources[0].lifecycle.enabled,
        Some(Expression::Literal(Value::Bool(false)))
    );
    assert_eq!(
        ws.modules[0].enabled,
        Some(Expression::Literal(Value::Bool(true)))
    );
    let e = &ws.ephemerals[0];
    assert_eq!(
        (e.resource_type.as_str(), e.name.as_str()),
        ("random_password", "p")
    );
    assert_eq!(e.count, Some(Expression::Literal(Value::Int(0))));
    assert!(ws.resources.len() == 1 && ws.data_sources.len() == 1);

    // Not set: the defaults.
    let ws = hcl("variable \"v\" {}\noutput \"o\" { value = 1 }\n").unwrap();
    assert!(!ws.variables[0].ephemeral && ws.variables[0].deprecated.is_none());
    assert!(!ws.outputs[0].ephemeral && ws.outputs[0].deprecated.is_none());

    let ws = json(
        r#"{"variable": {"pw": {"ephemeral": true, "deprecated": "use ${pw2}"}},
  "output": {"o": {"value": "${var.pw}", "ephemeral": true}},
  "resource": {"terraform_data": {"a": {"lifecycle": {"enabled": "${var.on}"}}}},
  "module": {"m": {"source": "./m", "lifecycle": {"enabled": false}}},
  "ephemeral": {"random_password": {"p": {"length": 16}}}}"#,
    )
    .unwrap();
    assert!(ws.variables[0].ephemeral);
    // A literal string in tf.json, not a template.
    assert_eq!(ws.variables[0].deprecated.as_deref(), Some("use ${pw2}"));
    assert!(ws.outputs[0].ephemeral);
    assert_eq!(ws.resources[0].lifecycle.enabled, Some(reference("var.on")));
    assert_eq!(
        ws.modules[0].enabled,
        Some(Expression::Literal(Value::Bool(false)))
    );
    assert_eq!(ws.ephemerals[0].resource_type, "random_password");

    for (src, want) in [
        (
            "variable \"v\" {\n  ephemeral = \"yes\"\n}\n",
            "`ephemeral`: Unsuitable value type: a bool is required",
        ),
        (
            "output \"o\" {\n  value = 1\n  ephemeral = var.x\n}\n",
            "Variables not allowed",
        ),
        (
            "variable \"v\" {\n  deprecated = var.x\n}\n",
            "Variables not allowed",
        ),
    ] {
        let e = err_of(hcl(src));
        assert!(e.contains(want), "{src}\n{e}");
    }
}

#[test]
fn duplicate_checks_and_ephemeral_resources_are_refused() {
    for (src, want) in [
        (
            "check \"c\" {\n  assert {\n    condition = var.x\n    error_message = \"m\"\n  }\n}\ncheck \"c\" {\n  assert {\n    condition = var.x\n    error_message = \"m\"\n  }\n}\n",
            "Duplicate check \"c\" configuration",
        ),
        (
            "ephemeral \"a_b\" \"p\" {}\nephemeral \"a_b\" \"p\" {}\n",
            "Duplicate ephemeral resource \"a_b\" configuration",
        ),
    ] {
        let dir = dir_with(&[("main.tf", src)]);
        let e = err_of(oxid::hcl::parse_module_dir(dir.path()));
        assert!(e.contains(want), "{src}\n{e}");
    }
}

// ─── encryption (5.9) and backend arguments (4.9) ────────────────────────────

const ENCRYPTION: &str = r#"terraform {
  encryption {
    key_provider "pbkdf2" "k" {
      passphrase = var.passphrase
    }
    method "aes_gcm" "m" {
      keys = key_provider.pbkdf2.k
    }
    method "unencrypted" "u" {}
    state {
      method = method.aes_gcm.m
      fallback {
        method = method.unencrypted.u
      }
    }
    plan {
      method   = method.aes_gcm.m
      enforced = false
    }
    remote_state_data_sources {
      default {
        method = method.aes_gcm.m
      }
      remote_state_data_source "terraform_remote_state.r" {
        method = method.unencrypted.u
      }
    }
  }
}
"#;

#[test]
fn encryption_is_parsed() {
    let check = |enc: &EncryptionConfig| {
        let kp = &enc.key_providers[0];
        assert_eq!((kp.kind.as_str(), kp.name.as_str()), ("pbkdf2", "k"));
        assert_eq!(kp.config["passphrase"], reference("var.passphrase"));
        let kinds: Vec<(&str, &str)> = (enc.methods.iter())
            .map(|m| (m.kind.as_str(), m.name.as_str()))
            .collect();
        assert_eq!(kinds, [("aes_gcm", "m"), ("unencrypted", "u")]);
        assert_eq!(
            enc.methods[0].config["keys"],
            reference("key_provider.pbkdf2.k")
        );
        let state = enc.state.as_ref().unwrap();
        assert_eq!(state.method, Some(reference("method.aes_gcm.m")));
        assert!(!state.enforced);
        let fallback = state.fallback.as_ref().unwrap();
        assert_eq!(fallback.method, Some(reference("method.unencrypted.u")));
        assert!(!enc.plan.as_ref().unwrap().enforced);
        assert!(enc.remote_state_default.is_some());
        let (addr, t) = &enc.remote_state_data_sources[0];
        assert_eq!(addr, "terraform_remote_state.r");
        assert_eq!(t.method, Some(reference("method.unencrypted.u")));
    };
    let ws = hcl(ENCRYPTION).unwrap();
    check(
        ws.terraform_settings
            .as_ref()
            .unwrap()
            .encryption
            .as_ref()
            .unwrap(),
    );

    let ws = json(
        r#"{"terraform": {"encryption": {
  "key_provider": {"pbkdf2": {"k": {"passphrase": "${var.passphrase}"}}},
  "method": {"aes_gcm": {"m": {"keys": "${key_provider.pbkdf2.k}"}}, "unencrypted": {"u": {}}},
  "state": {"method": "${method.aes_gcm.m}", "fallback": {"method": "${method.unencrypted.u}"}},
  "plan": {"method": "${method.aes_gcm.m}", "enforced": false},
  "remote_state_data_sources": {
    "default": {"method": "${method.aes_gcm.m}"},
    "remote_state_data_source": {"terraform_remote_state.r": {"method": "${method.unencrypted.u}"}}
  }}}}"#,
    )
    .unwrap();
    check(
        ws.terraform_settings
            .as_ref()
            .unwrap()
            .encryption
            .as_ref()
            .unwrap(),
    );

    // Loaded, with one warning that it does not apply to oxid's own files.
    let dir = dir_with(&[("main.tf", ENCRYPTION)]);
    oxid::config::loader::load_workspace(dir.path()).unwrap();
    let t = oxid_cli(dir.path(), &["validate"]).1;
    assert_eq!(t.matches("warning: terraform.encryption").count(), 1, "{t}");
    let enforced = ENCRYPTION.replace("enforced = false", "enforced = true");
    let ws = hcl(&enforced).unwrap();
    let enc = ws.terraform_settings.unwrap().encryption.unwrap();
    assert!(enc.plan.unwrap().enforced);
}

#[test]
fn non_literal_backend_arguments_are_recorded() {
    let ws = hcl(r#"terraform {
  backend "s3" {
    bucket = var.bucket
    key    = "state/${local.env}.tfstate"
    region = "eu-central-1"
    assume_role = {
      role_arn = local.role
    }
    encrypt = true
  }
}"#)
    .unwrap();
    let Some(BackendConfig::S3 {
        bucket,
        non_literal,
        region,
        ..
    }) = ws.terraform_settings.unwrap().backend
    else {
        panic!("not s3");
    };
    assert_eq!(non_literal, ["bucket", "key", "role_arn"]);
    assert_eq!(region.as_deref(), Some("eu-central-1"));
    // The text is kept as before; readers refuse it by the list.
    assert_eq!(bucket, "var.bucket");

    let ws = hcl("terraform {\n  backend \"local\" {\n    path = local.p\n  }\n}\n").unwrap();
    let Some(BackendConfig::Local { non_literal, .. }) = ws.terraform_settings.unwrap().backend
    else {
        panic!("not local");
    };
    assert_eq!(non_literal, ["path"]);

    // Literals, in HCL (a heredoc too) and tf.json.
    let ws = hcl("terraform {\n  backend \"local\" {\n    path = <<EOT\na.tfstate\nEOT\n  }\n}\n")
        .unwrap();
    let Some(BackendConfig::Local { non_literal, .. }) = ws.terraform_settings.unwrap().backend
    else {
        panic!("not local");
    };
    assert!(non_literal.is_empty());
    let ws =
        json(r#"{"terraform": {"backend": {"s3": {"bucket": "b", "key": "${var.k}"}}}}"#).unwrap();
    let Some(BackendConfig::S3 { non_literal, .. }) = ws.terraform_settings.unwrap().backend else {
        panic!("not s3");
    };
    assert_eq!(non_literal, ["key"]);
}

// ─── OpenTofu's refusals at load ─────────────────────────────────────────────

#[test]
fn opentofu_load_refusals() {
    for (src, want) in [
        (
            "output \"o\" {\n  value = 1\n  ephemeral = true\n}\n",
            "Root modules are not allowed to have outputs defined as ephemeral",
        ),
        (
            "resource \"terraform_data\" \"a\" {\n  count = 1\n  lifecycle { enabled = true }\n}\n",
            "Invalid combination of \"count\" and \"enabled\"",
        ),
        (
            "data \"terraform_remote_state\" \"a\" {\n  for_each = {}\n  lifecycle { enabled = true }\n}\n",
            "Invalid combination of \"enabled\" and \"for_each\"",
        ),
        (
            "ephemeral \"random_password\" \"p\" {\n  count = 1\n  lifecycle { enabled = true }\n}\n",
            "the number of ephemeral resources to be created",
        ),
    ] {
        hcl(src).unwrap();
        let e = err_of(load(src));
        assert!(e.contains(want), "{src}\n{e}");
    }
    // In a module call; and an import block in a child module.
    for (root, child, want) in [
        (
            "module \"m\" {\n  source = \"./m\"\n  count = 1\n  lifecycle { enabled = true }\n}\n",
            "",
            "Only one should be used to be explicit about the number of module instances",
        ),
        (
            "module \"m\" {\n  source = \"./m\"\n}\n",
            "resource \"terraform_data\" \"a\" {}\nimport {\n  to = terraform_data.a\n  id = \"x\"\n}\n",
            "An import block was detected in \"module.m\". Import blocks are only allowed in the root module.",
        ),
    ] {
        let dir = dir_with(&[("main.tf", root), ("m/main.tf", child)]);
        let e = err_of(oxid::config::loader::load_workspace(dir.path()));
        assert!(e.contains(want), "{root}\n{e}");
    }
    // An ephemeral output in a child module is not this refusal.
    let dir = dir_with(&[
        ("main.tf", "module \"m\" {\n  source = \"./m\"\n}\n"),
        (
            "m/main.tf",
            "output \"o\" {\n  value = 1\n  ephemeral = true\n}\n",
        ),
    ]);
    let e = err_of(oxid::config::loader::load_workspace(dir.path()));
    assert!(!e.contains("Root modules"), "{e}");
    assert!(
        e.contains("module.m: output \"o\": `ephemeral` is not supported yet"),
        "{e}"
    );
}

// ─── Lazy refusal: nothing the engine cannot run reaches a plan ─────────────

/// Each construct parsed but not run yet (design 0007, section 3), in a configuration that is
/// otherwise valid. The interface's `refuse_unsupported` seams in the engine refuse nothing
/// yet, so each is refused when the configuration is loaded, before any command can plan.
const UNBUILT: &[(&str, &str)] = &[
    (
        "local-exec",
        "resource \"terraform_data\" \"a\" {\n  provisioner \"local-exec\" {\n    command = \"touch ran\"\n  }\n}\n",
    ),
    (
        "remote-exec",
        "resource \"terraform_data\" \"a\" {\n  provisioner \"remote-exec\" {\n    inline = [\"x\"]\n    connection {\n      host = \"h\"\n    }\n  }\n}\n",
    ),
    (
        "destroy-time file",
        "resource \"terraform_data\" \"a\" {\n  provisioner \"file\" {\n    when        = destroy\n    source      = \"a\"\n    destination = \"b\"\n  }\n}\n",
    ),
    (
        "removed provisioner",
        "removed {\n  from = terraform_data.gone\n  provisioner \"local-exec\" {\n    when    = destroy\n    command = \"touch ran\"\n  }\n}\n",
    ),
    (
        "ephemeral variable",
        "variable \"pw\" {\n  type      = string\n  default   = \"secret-value\"\n  ephemeral = true\n}\nresource \"terraform_data\" \"a\" {}\n",
    ),
    (
        "enabled",
        "resource \"terraform_data\" \"a\" {\n  lifecycle {\n    enabled = false\n  }\n}\n",
    ),
    (
        "check",
        "resource \"terraform_data\" \"a\" {}\ncheck \"c\" {\n  assert {\n    condition     = terraform_data.a.id != \"\"\n    error_message = \"m\"\n  }\n}\n",
    ),
    (
        "import",
        "resource \"terraform_data\" \"a\" {}\nimport {\n  to = terraform_data.a\n  id = \"x\"\n}\n",
    ),
    (
        "ephemeral resource",
        "ephemeral \"random_password\" \"p\" {\n  count  = 0\n  length = 8\n}\nresource \"terraform_data\" \"a\" {}\n",
    ),
    (
        "enforced encryption",
        "terraform {\n  encryption {\n    method \"unencrypted\" \"u\" {}\n    state {\n      method   = method.unencrypted.u\n      enforced = true\n    }\n  }\n}\nresource \"terraform_data\" \"a\" {}\n",
    ),
];

#[test]
fn unbuilt_constructs_parse_and_are_refused_before_a_plan() {
    for (what, src) in UNBUILT {
        hcl(src).unwrap_or_else(|e| panic!("{what}: {e:#}"));
        let e = err_of(load(src));
        assert!(e.contains("not supported yet"), "{what}: {e}");
    }
    // A child module's construct too.
    let dir = dir_with(&[
        ("main.tf", "module \"m\" {\n  source = \"./m\"\n}\n"),
        ("m/main.tf", UNBUILT[0].1),
    ]);
    let e = err_of(oxid::config::loader::load_workspace(dir.path()));
    assert!(
        e.contains("module.m: ") && e.contains("not supported yet"),
        "{e}"
    );
    // Without the construct the same configuration loads, so the refusal is the construct's.
    load("resource \"terraform_data\" \"a\" {}\n").unwrap();
    // A `connection` without provisioners does nothing, as in OpenTofu: accepted.
    load("resource \"terraform_data\" \"a\" {\n  connection {\n    host = \"h\"\n  }\n}\n")
        .unwrap();
}

/// Through the CLI: `plan`, `apply` and `destroy` refuse when the configuration is loaded,
/// before they open state or call the engine (no refusal comes from anywhere later).
#[test]
fn unbuilt_constructs_stop_plan_apply_and_destroy() {
    for (what, src) in UNBUILT {
        let dir = dir_with(&[("main.tf", src)]);
        let commands: [&[&str]; 3] = [
            &["plan"],
            &["apply", "--auto-approve"],
            &["destroy", "--auto-approve"],
        ];
        for args in commands {
            let (ok, t) = oxid_cli(dir.path(), args);
            assert!(!ok, "{what} {args:?}:\n{t}");
            assert!(t.contains("not supported yet"), "{what} {args:?}:\n{t}");
            assert!(!t.contains("Apply complete"), "{what} {args:?}:\n{t}");
            assert!(
                !dir.path().join("ran").exists(),
                "{what} {args:?}: a provisioner ran"
            );
        }
    }
}

/// Findings of the first cold review: what OpenTofu refuses, refused; nothing dropped.
#[test]
fn review_refusals_and_merges() {
    for (src, want) in [
        ("ephemeral \"random_password\" {}\n", "needs two labels"),
        ("resource \"a_b\" {}\n", "needs two labels"),
        (
            "check \"c\" {\n  data \"a\" \"x\" {\n    count = 1\n  }\n  assert {\n    condition = var.x\n    error_message = \"m\"\n  }\n}\n",
            "not supported within nested data blocks",
        ),
        (
            "check \"c\" {\n  data \"a\" \"x\" {\n    lifecycle {}\n  }\n  assert {\n    condition = var.x\n    error_message = \"m\"\n  }\n}\n",
            "Nested data blocks do not support",
        ),
        (
            "ephemeral \"a_b\" \"p\" {\n  lifecycle {\n    create_before_destroy = true\n  }\n}\n",
            "cannot be used in ephemeral resources",
        ),
        (
            "import {\n  to = \"a_b.x\"\n  id = \"i\"\n}\n",
            "Invalid import address expression",
        ),
        (
            "resource \"a_b\" \"x\" {\n  provisioner \"local-exec\" {\n    foo {}\n  }\n}\n",
            "Blocks of type \"foo\" are not expected here.",
        ),
        (
            "removed {\n  from = module.m\n  provisioner \"local-exec\" {\n    when = destroy\n  }\n}\n",
            "can only target resources",
        ),
        (
            "terraform {\n  encryption {\n    state {\n      fallback {\n        enforced = true\n      }\n    }\n  }\n}\n",
            "An argument named \"enforced\" is not expected here.",
        ),
        (
            "variable \"v\" {\n  deprecated = \"\"\n}\n",
            "must not be empty",
        ),
    ] {
        let e = err_of(hcl(src));
        assert!(e.contains(want), "{src}\n{e}");
    }

    // A resource in a module may be removed with its destroy-time provisioners.
    let ws = hcl(
        "removed {\n  from = module.m.terraform_data.a\n  provisioner \"local-exec\" {\n    when    = destroy\n    command = \"x\"\n  }\n}\n",
    )
    .unwrap();
    assert_eq!(ws.removed[0].provisioners.len(), 1);
    // `enforced` is a constant expression, as OpenTofu reads it.
    let ws =
        hcl("terraform {\n  encryption {\n    plan {\n      enforced = !false\n    }\n  }\n}\n")
            .unwrap();
    assert!(
        ws.terraform_settings
            .unwrap()
            .encryption
            .unwrap()
            .plan
            .unwrap()
            .enforced
    );
    // tf.json may write a method reference as a plain string.
    let ws =
        json(r#"{"terraform": {"encryption": {"state": {"method": "method.unencrypted.u"}}}}"#)
            .unwrap();
    let state = ws
        .terraform_settings
        .unwrap()
        .encryption
        .unwrap()
        .state
        .unwrap();
    assert_eq!(state.method, Some(reference("method.unencrypted.u")));
    // A negative number is a literal backend argument.
    let ws = hcl("terraform {\n  backend \"s3\" {\n    max_retries = -1\n  }\n}\n").unwrap();
    let Some(BackendConfig::S3 { non_literal, .. }) = ws.terraform_settings.unwrap().backend else {
        panic!("not s3");
    };
    assert!(non_literal.is_empty(), "{non_literal:?}");

    // Several terraform blocks in one file merge: an enforced encryption is not lost.
    let enforced = "terraform {\n  encryption {\n    method \"unencrypted\" \"u\" {}\n    state {\n      method   = method.unencrypted.u\n      enforced = true\n    }\n  }\n}\n";
    let src = format!("{enforced}terraform {{\n  required_version = \">= 1.0\"\n}}\n");
    let ws = hcl(&src).unwrap();
    let tf = ws.terraform_settings.unwrap();
    assert!(tf.encryption.is_some() && tf.required_version.is_some());
    assert!(err_of(load(&src)).contains("not supported yet"));
    // A second encryption block, in the same file or another, is OpenTofu's error.
    let e = err_of(hcl(&format!("{enforced}{enforced}")));
    assert!(e.contains("Duplicate encryption configuration"), "{e}");
    let dir = dir_with(&[("a.tf", enforced), ("b.tf", enforced)]);
    let e = err_of(oxid::hcl::parse_module_dir(dir.path()));
    assert!(e.contains("Duplicate encryption configuration"), "{e}");

    // A check's data source shares the module's data source names.
    let dir = dir_with(&[(
        "main.tf",
        "data \"a\" \"x\" {}\ncheck \"c\" {\n  data \"a\" \"x\" {}\n  assert {\n    condition = var.x\n    error_message = \"m\"\n  }\n}\n",
    )]);
    let e = err_of(oxid::hcl::parse_module_dir(dir.path()));
    assert!(e.contains("Duplicate data \"a\" configuration"), "{e}");

    // tf.json's single-type list form keeps its order.
    let ws = json(
        r#"{"resource": {"a_b": {"x": {"provisioner": {"local-exec": [{"command": "1"}, {"command": "2"}]}}}}}"#,
    )
    .unwrap();
    let cmds: Vec<&Expression> = (ws.resources[0].provisioners.iter())
        .map(|p| &p.config["command"])
        .collect();
    assert_eq!(cmds, [&lit("1"), &lit("2")]);

    // `enabled` on a data source and on a module call is refused at load like a resource's.
    for root in [
        "data \"terraform_remote_state\" \"s\" {\n  backend = \"local\"\n  lifecycle { enabled = false }\n}\n",
        "module \"m\" {\n  source = \"./m\"\n  lifecycle { enabled = false }\n}\n",
    ] {
        let dir = dir_with(&[("main.tf", root), ("m/main.tf", "")]);
        let e = err_of(oxid::config::loader::load_workspace(dir.path()));
        assert!(e.contains("`lifecycle { enabled }` is not supported yet"), "{root}\n{e}");
    }
}
