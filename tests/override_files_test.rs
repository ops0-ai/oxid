//! Override files (`override.tf`, `*_override.tf` and their `.tf.json` and `.tofu` forms) merged
//! into the module's other files as OpenTofu 1.11.5 merges them (its "Override Files" language
//! page and `internal/configs/module_merge.go`), in the root module and in child modules, and
//! OpenTofu's refusals. The plan of `tests/fixtures/override/plan` is compared with the values
//! `tofu plan` 1.11.5 planned for the same directory.

#[allow(dead_code)]
mod common;
#[path = "support/plan_modes.rs"]
mod support;

use oxid::config::loader::load_workspace;
use oxid::config::types::*;
use serde_json::json;
use support::{Db, Project};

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

fn load(files: &[(&str, &str)]) -> WorkspaceConfig {
    let dir = dir_with(files);
    load_workspace(dir.path()).unwrap_or_else(|e| panic!("{e:#}"))
}

fn load_err(files: &[(&str, &str)]) -> String {
    let dir = dir_with(files);
    format!(
        "{:#}",
        load_workspace(dir.path()).expect_err("expected an error")
    )
}

fn resource<'a>(ws: &'a WorkspaceConfig, name: &str) -> &'a ResourceConfig {
    ws.resources.iter().find(|r| r.name == name).unwrap()
}

fn s(v: &str) -> Expression {
    Expression::Literal(Value::String(v.into()))
}

/// Arguments replace arguments; `lifecycle` merges `create_before_destroy`, `prevent_destroy`
/// and `ignore_changes` one by one and nothing else; `provisioner` blocks replace them all.
#[test]
fn resource_arguments_lifecycle_and_provisioners() {
    let ws = load(&[
        (
            "main.tf",
            r#"
resource "terraform_data" "o" {}
resource "terraform_data" "r" {
  input            = "base"
  triggers_replace = ["base"]
  lifecycle {
    ignore_changes       = [triggers_replace]
    replace_triggered_by = [terraform_data.o]
  }
  provisioner "local-exec" { command = "echo one" }
  provisioner "local-exec" { command = "echo two" }
}
"#,
        ),
        (
            "override.tf",
            r#"
resource "terraform_data" "r" {
  input = "over"
  count = 2
  lifecycle {
    create_before_destroy = true
    ignore_changes        = []
    replace_triggered_by  = []
  }
  provisioner "local-exec" { command = "echo over" }
}
"#,
        ),
    ]);
    let r = resource(&ws, "r");
    assert_eq!(r.attributes["input"], s("over"));
    assert!(r.attributes.contains_key("triggers_replace"));
    assert!(r.count.is_some());
    assert!(r.lifecycle.create_before_destroy);
    assert_eq!(r.lifecycle.ignore_changes, ["triggers_replace"]);
    assert_eq!(r.lifecycle.replace_triggered_by.len(), 1);
    assert_eq!(r.provisioners.len(), 1);
    assert_eq!(r.provisioners[0].config["command"], s("echo over"));

    // `ignore_changes = all` stays all; a list replaces a list.
    let base = r#"resource "terraform_data" "r" {
  lifecycle { ignore_changes = all }
}
resource "terraform_data" "l" {
  lifecycle { ignore_changes = [input] }
}
"#;
    let over = r#"resource "terraform_data" "r" {
  lifecycle { ignore_changes = [input] }
}
resource "terraform_data" "l" {
  lifecycle { ignore_changes = [triggers_replace] }
}
"#;
    let ws = load(&[("main.tf", base), ("override.tf", over)]);
    assert_eq!(resource(&ws, "r").lifecycle.ignore_changes, ["all"]);
    assert_eq!(
        resource(&ws, "l").lifecycle.ignore_changes,
        ["triggers_replace"]
    );
}

/// Nested blocks replace every block of their type, a `dynamic` block counting as the type it
/// generates.
#[test]
fn nested_and_dynamic_blocks() {
    let ws = load(&[
        (
            "main.tf",
            r#"resource "terraform_data" "r" {
  ebs { a = 1 }
  ebs { a = 2 }
  dynamic "tag" {
    for_each = [1]
    content { k = "base" }
  }
  keep { b = 1 }
}
"#,
        ),
        (
            "override.tf",
            r#"resource "terraform_data" "r" {
  dynamic "ebs" {
    for_each = [3]
    content { a = ebs.value }
  }
  tag { k = "over" }
}
"#,
        ),
    ]);
    let want = load(&[(
        "main.tf",
        r#"resource "terraform_data" "r" {
  keep { b = 1 }
  dynamic "ebs" {
    for_each = [3]
    content { a = ebs.value }
  }
  tag { k = "over" }
}
"#,
    )]);
    assert_eq!(
        resource(&ws, "r").attributes,
        resource(&want, "r").attributes
    );
}

/// Variables, outputs and locals (one by one, whichever `locals` block holds them), module
/// calls, and later files over earlier ones by file name, `.tf.json` and `.tf` together.
#[test]
fn named_values_modules_and_file_order() {
    let ws = load(&[
        (
            "main.tf",
            r#"
variable "v" {
  type    = string
  default = "base"
}
locals { a = "a" }
locals {
  b = "b"
  c = "c"
}
output "o" {
  value       = "base"
  description = "kept"
}
module "m" {
  source = "./m"
  x      = "base"
  y      = "kept"
}
"#,
        ),
        ("m/main.tf", "variable \"x\" {}\nvariable \"y\" {}\n"),
        (
            "m/x_override.tf",
            "variable \"x\" { default = \"child\" }\n",
        ),
        (
            "a_override.tf.json",
            r#"{"locals": {"b": "json"}, "output": {"o": {"value": "json"}}}"#,
        ),
        (
            "b_override.tf",
            r#"
variable "v" { default = "over" }
locals { c = "over" }
output "o" { value = "b" }
module "m" {
  x = "over"
}
"#,
        ),
    ]);
    let v = ws.variables.iter().find(|v| v.name == "v").unwrap();
    assert_eq!(v.default, Some(s("over")));
    assert_eq!(v.var_type.as_deref(), Some("string"));
    assert_eq!(ws.locals["a"], s("a"));
    assert_eq!(ws.locals["b"], s("json"));
    assert_eq!(ws.locals["c"], s("over"));
    let o = &ws.outputs[0];
    assert_eq!(o.value, s("b"));
    assert_eq!(o.description.as_deref(), Some("kept"));
    let m = &ws.modules[0];
    assert_eq!(m.variables["x"], s("over"));
    assert_eq!(m.variables["y"], s("kept"));
    let child = m.child.as_ref().unwrap();
    let x = child.variables.iter().find(|v| v.name == "x").unwrap();
    assert_eq!(x.default, Some(s("child")));
}

/// Provider configurations by name and alias: an absent default configuration may be
/// overridden (it is empty), an aliased one must exist.
#[test]
fn providers() {
    let ws = load(&[
        (
            "main.tf",
            "provider \"null\" {\n  alias = \"x\"\n}\nresource \"terraform_data\" \"r\" {}\n",
        ),
        (
            "override.tf",
            "provider \"null\" {\n  alias = \"x\"\n  a = 1\n}\nprovider \"local\" {}\n",
        ),
    ]);
    let x = ws.providers.iter().find(|p| p.name == "null").unwrap();
    assert_eq!(x.alias.as_deref(), Some("x"));
    assert!(x.config.contains_key("a"), "{x:?}");
    assert!(ws.providers.iter().any(|p| p.name == "local"));
}

/// `required_version` and the backend replace the base's (`backend` and `cloud` replace each
/// other); each `required_providers` entry replaces the entry of its name, or is added.
#[test]
fn terraform_settings() {
    let ws = load(&[
        (
            "main.tf",
            r#"
terraform {
  required_version = ">= 1.0"
  required_providers {
    random = { source = "hashicorp/random", version = "3.0.0" }
    local  = { source = "hashicorp/local" }
  }
  cloud {
    organization = "o"
  }
}
terraform {
  backend "local" {}
}
"#,
        ),
        (
            "override.tf",
            r#"
terraform {
  required_version = ">= 1.6"
  required_providers {
    random = { version = "3.9.1" }
    null   = { source = "hashicorp/null" }
  }
  backend "local" {
    path = "over.tfstate"
  }
}
"#,
        ),
    ]);
    let tf = ws.terraform_settings.unwrap();
    assert_eq!(tf.required_version.as_deref(), Some(">= 1.6"));
    let random = &tf.required_providers["random"];
    assert_eq!(random.version.as_deref(), Some("3.9.1"));
    // The entry is replaced, not merged: its source is the default one.
    assert_eq!(random.source, "hashicorp/random");
    assert_eq!(tf.required_providers["local"].source, "hashicorp/local");
    assert_eq!(tf.required_providers["null"].source, "hashicorp/null");
    assert!(tf.cloud.is_none());
    let backend = tf.backend.unwrap();
    assert!(
        matches!(&backend, BackendConfig::Local { path: Some(p), .. } if p == "over.tfstate"),
        "{backend:?}"
    );

    // No base `terraform` block: the override's settings are the module's.
    let ws = load(&[
        ("main.tf", "resource \"terraform_data\" \"r\" {}\n"),
        (
            "override.tf",
            "terraform {\n  required_version = \">= 1.6\"\n  required_providers {\n    \
             null = { source = \"hashicorp/null\" }\n  }\n}\n",
        ),
    ]);
    let tf = ws.terraform_settings.unwrap();
    assert_eq!(tf.required_version.as_deref(), Some(">= 1.6"));
    assert_eq!(tf.required_providers["null"].source, "hashicorp/null");
}

/// What OpenTofu refuses in an override file, with its summary and detail.
#[test]
fn refusals() {
    let cases: &[(&str, &str, &str)] = &[
        (
            "resource \"terraform_data\" \"a\" {}\nresource \"terraform_data\" \"b\" {}\n",
            "resource \"terraform_data\" \"b\" {\n  depends_on = [terraform_data.a]\n}\n",
            "Unsupported override: The depends_on argument may not be overridden.",
        ),
        (
            "output \"o\" { value = 1 }\n",
            "output \"o\" {\n  depends_on = [var.x]\n}\n",
            "Unsupported override: The depends_on argument may not be overridden.",
        ),
        (
            "resource \"terraform_data\" \"a\" {}\n",
            "resource \"terraform_data\" \"nope\" {}\n",
            "Missing resource to override: There is no terraform_data resource named \"nope\".",
        ),
        (
            "variable \"a\" {}\n",
            "variable \"b\" {}\n",
            "Missing base variable declaration to override: There is no variable named \"b\".",
        ),
        (
            "locals { a = 1 }\n",
            "locals { b = 2 }\n",
            "Missing base local value definition to override: There is no local value named \"b\".",
        ),
        (
            "output \"a\" { value = 1 }\n",
            "output \"b\" { value = 2 }\n",
            "Missing base output definition to override",
        ),
        (
            "variable \"a\" {}\n",
            "module \"m\" { source = \"./m\" }\n",
            "Missing module call to override",
        ),
        (
            "provider \"null\" {}\n",
            "provider \"null\" {\n  alias = \"x\"\n}\n",
            "Missing base provider configuration for override: There is no null provider \
             configuration with the alias \"x\".",
        ),
        (
            "resource \"terraform_data\" \"a\" {}\n",
            "moved {\n  from = terraform_data.b\n  to   = terraform_data.a\n}\n",
            "Cannot override 'moved' blocks",
        ),
        (
            "resource \"terraform_data\" \"a\" {}\n",
            "import {\n  to = terraform_data.a\n  id = \"x\"\n}\n",
            "Cannot override 'import' blocks",
        ),
        (
            "resource \"terraform_data\" \"a\" {}\n",
            "check \"c\" {\n  assert {\n    condition     = true\n    error_message = \"x\"\n  }\n}\n",
            "Can't override check blocks",
        ),
        (
            "resource \"terraform_data\" \"a\" {}\n",
            "resource \"terraform_data\" \"a\" {\n  lifecycle {\n    precondition {\n      \
             condition     = true\n      error_message = \"x\"\n    }\n  }\n}\n",
            "Can't override precondition blocks",
        ),
        (
            "variable \"a\" { default = 1 }\n",
            "variable \"a\" {\n  validation {\n    condition     = true\n    error_message = \
             \"x\"\n  }\n}\n",
            "Can't override validation blocks",
        ),
        (
            "terraform {}\n",
            "terraform {\n  backend \"local\" {}\n}\nterraform {\n  backend \"local\" {}\n}\n",
            "Duplicate backend configuration",
        ),
        (
            "terraform {}\n",
            "terraform {\n  cloud {}\n}\n\nterraform {\n  cloud {}\n}\n",
            "override.tf:5: Duplicate cloud configurations: A module may have only one 'cloud' \
             block configuring a cloud backend. A cloud backend was previously configured at ",
        ),
        (
            "resource \"terraform_data\" \"a\" {}\n",
            "resource \"terraform_data\" \"a\" {\n  lifecycle {\n    bogus = true\n  }\n}\n",
            "override.tf:1: Unsupported argument: An argument named \"bogus\" is not expected here.",
        ),
        (
            "resource \"terraform_data\" \"a\" {}\n",
            "resource \"terraform_data\" \"a\" {\n  lifecycle {}\n  lifecycle {}\n}\n",
            "Duplicate lifecycle block",
        ),
        (
            "data \"terraform_remote_state\" \"a\" {}\n",
            "data \"terraform_remote_state\" \"a\" {\n  lifecycle {\n    \
             create_before_destroy = true\n  }\n}\n",
            "Invalid data resource lifecycle argument",
        ),
        (
            "output \"o\" { value = 1 }\n",
            "output \"o\" {\n  postcondition {\n    condition     = true\n    error_message = \
             \"x\"\n  }\n}\n",
            "Postconditions are not allowed: Output values can only have preconditions, not \
             postconditions.",
        ),
        (
            "resource \"terraform_data\" \"a\" {}\n",
            "\nresource \"terraform_data\" {}\n",
            "override.tf:2: Missing name for resource: All resource blocks must have 2 labels \
             (type, name).",
        ),
        // OpenTofu keeps the old type's defaults with the new type (it then plans
        // `{a = "base", b = null}` here): refused rather than planned differently.
        (
            "variable \"v\" {\n  type = object({ a = optional(string, \"base\") })\n}\n",
            "variable \"v\" {\n  type = object({ a = optional(string), b = optional(string) })\n}\n",
            "overriding a `type` that has or gets `optional()` defaults is not supported yet",
        ),
        (
            "variable \"v\" {\n  type = object({ a = optional(string) })\n}\n",
            "variable \"v\" {\n  type = object({ a = optional(string, \"over\") })\n}\n",
            "overriding a `type` that has or gets `optional()` defaults is not supported yet",
        ),
    ];
    for (main, over, want) in cases {
        let e = load_err(&[("main.tf", main), ("override.tf", over)]);
        assert!(e.contains(want) && e.contains("override.tf"), "{over}: {e}");
    }

    // The merged block is checked as any other: here by the variable's own rules.
    let e = load_err(&[
        ("main.tf", "variable \"a\" { default = null }\n"),
        ("override.tf", "variable \"a\" { nullable = false }\n"),
    ]);
    assert!(
        e.contains("A null default value is not valid when nullable=false."),
        "{e}"
    );

    // An empty `depends_on` sets nothing, as in OpenTofu.
    let ws = load(&[
        ("main.tf", "output \"o\" {\n  value = 1\n}\n"),
        ("override.tf", "output \"o\" {\n  depends_on = []\n}\n"),
    ]);
    assert_eq!(ws.outputs.len(), 1);
}

/// What OpenTofu 1.11.5 does with the merges the review checked against it: `count` from an
/// override beats a base `lifecycle { enabled }` (`a[0]`, `a[1]`), a base `enabled` beats an
/// override's `for_each` on a resource (one instance) but not on a module call (two), the
/// file's cloud block beats its backend, every `required_version` of the file applies, and an
/// empty output `description` sets nothing.
#[test]
fn merges_checked_against_tofu() {
    let ws = load(&[
        (
            "main.tf",
            r#"
resource "terraform_data" "c" {
  lifecycle { enabled = true }
}
resource "terraform_data" "f" {
  lifecycle { enabled = false }
}
module "m" {
  source = "./m"
  lifecycle { enabled = true }
}
output "o" {
  value       = 1
  description = "base"
}
terraform {
  required_version = ">= 0.1"
  backend "local" {}
}
"#,
        ),
        ("m/main.tf", "resource \"terraform_data\" \"r\" {}\n"),
        (
            "override.tf",
            r#"
resource "terraform_data" "c" {
  count = 2
}
resource "terraform_data" "f" {
  for_each = toset(["x", "y"])
}
module "m" {
  for_each = toset(["x", "y"])
}
output "o" {
  description = ""
}
terraform {
  cloud {
    organization = "o"
  }
  required_version = ">= 1.0"
}
terraform {
  backend "local" {}
  required_version = "< 2.0"
}
"#,
        ),
    ]);
    let c = resource(&ws, "c");
    assert!(c.count.is_some() && c.lifecycle.enabled.is_none(), "{c:?}");
    let f = resource(&ws, "f");
    assert!(
        f.for_each.is_none() && f.lifecycle.enabled.is_some(),
        "{f:?}"
    );
    let m = &ws.modules[0];
    assert!(m.for_each.is_some() && m.enabled.is_none(), "{m:?}");
    assert_eq!(ws.outputs[0].description.as_deref(), Some("base"));
    let tf = ws.terraform_settings.unwrap();
    // oxid reads a `cloud` block as its backend too.
    let cloud = matches!(&tf.backend, Some(BackendConfig::Other { backend_type, .. }) if backend_type == "cloud");
    assert!(tf.cloud.is_some() && cloud, "{tf:?}");
    assert_eq!(tf.required_version.as_deref(), Some(">= 1.0, < 2.0"));
}

/// A `.tf.json` override of a native-syntax file, and `x_override.tofu` loaded instead of
/// `x_override.tf`.
#[test]
fn json_and_tofu_overrides() {
    let ws = load(&[
        (
            "main.tf",
            "resource \"terraform_data\" \"r\" {\n  input = \"base\"\n}\n",
        ),
        (
            "x_override.tf.json",
            r#"{"resource": {"terraform_data": {"r": {"input": "json", "count": 2}}}}"#,
        ),
        (
            "y_override.tf",
            "resource \"terraform_data\" \"r\" {\n  input = \"tf\"\n}\n",
        ),
        (
            "y_override.tofu",
            "resource \"terraform_data\" \"r\" {\n  triggers_replace = \"tofu\"\n}\n",
        ),
    ]);
    let r = resource(&ws, "r");
    assert_eq!(r.attributes["input"], s("json"));
    assert_eq!(r.attributes["triggers_replace"], s("tofu"));
    assert!(r.count.is_some());
}

/// `oxid plan` of `tests/fixtures/override/plan` plans what `tofu plan` 1.11.5 planned
/// (`tofu show -json`, the `after` values but `id` and `output`, and the outputs).
fn plan_matches_tofu(db: &Db) {
    let fixture =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/override/plan");
    let files: Vec<(String, String)> = [
        "main.tf",
        "override.tf",
        "z_override.tf.json",
        "mod/main.tf",
        "mod/a_override.tf",
    ]
    .iter()
    .map(|f| {
        (
            f.to_string(),
            std::fs::read_to_string(fixture.join(f)).unwrap(),
        )
    })
    .collect();
    let files: Vec<(&str, &str)> = files
        .iter()
        .map(|(a, b)| (a.as_str(), b.as_str()))
        .collect();
    let p = Project::with_files(db, &files);
    let plan = p.plan_json(&[]);
    let mut got: Vec<(String, serde_json::Value)> = plan["resource_changes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|rc| {
            let mut after = rc["change"]["after"].clone();
            let after = after.as_object_mut().unwrap();
            after.remove("id");
            after.remove("output");
            (rc["address"].as_str().unwrap().to_string(), json!(after))
        })
        .collect();
    got.sort_by(|a, b| a.0.cmp(&b.0));
    let none = serde_json::Value::Null;
    let want = vec![
        (
            "module.m.terraform_data.c",
            json!({"input": "over-x", "triggers_replace": none}),
        ),
        (
            "terraform_data.counted[0]",
            json!({"input": "over-local-a-local-b-over-local-c-over", "triggers_replace": none}),
        ),
        (
            "terraform_data.counted[1]",
            json!({"input": "over-local-a-local-b-over-local-c-over", "triggers_replace": none}),
        ),
        (
            "terraform_data.j",
            json!({"input": {"k": "json"}, "triggers_replace": none}),
        ),
        (
            "terraform_data.r",
            json!({"input": "over-input", "triggers_replace": ["base"]}),
        ),
    ];
    let want: Vec<(String, serde_json::Value)> =
        want.into_iter().map(|(a, v)| (a.to_string(), v)).collect();
    assert_eq!(got, want, "{plan:#}");
    let outputs: serde_json::Map<String, serde_json::Value> = plan["output_changes"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.clone(), v["after"].clone()))
        .collect();
    assert_eq!(
        json!(outputs),
        json!({"m": "child-over-over-x", "n": 2, "o": "json-output"})
    );
}
both!(
    plan_matches_tofu,
    plan_matches_tofu_sqlite,
    plan_matches_tofu_postgres
);

/// A `dynamic` block generating a meta-argument block in an override file is refused naming the
/// override file and the `dynamic` block's line, not the file it merges into.
#[test]
fn dynamic_meta_argument_in_an_override_names_the_override() {
    let e = load_err(&[
        ("main.tf", "resource \"terraform_data\" \"a\" {\n  input = 1\n}\n"),
        (
            "override.tf",
            "\n\nresource \"terraform_data\" \"a\" {\n  dynamic \"provisioner\" {\n    for_each = []\n    content {}\n  }\n}\n",
        ),
    ]);
    assert!(
        e.contains("override.tf:4: dynamic blocks cannot generate meta-argument blocks"),
        "{e}"
    );
    assert!(!e.contains("main.tf"), "{e}");
}

fn refs(path: &str) -> Option<Expression> {
    Some(Expression::Reference(
        path.split('.').map(String::from).collect(),
    ))
}

/// An `encryption` block in an override file merges into the module's (#37): a key provider of
/// the same type and name takes the override's arguments, a new one is added, and the `state`
/// target takes the override's `method` and `fallback`, staying enforced.
#[test]
fn encryption_override_merges() {
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/override/encryption"
    );
    let read = |f: &str| std::fs::read_to_string(format!("{fixture}/{f}")).unwrap();
    let (main, over) = (read("main.tf"), read("override.tf"));
    let ws = load(&[("main.tf", &main), ("override.tf", &over)]);
    let enc = ws.terraform_settings.unwrap().encryption.unwrap();
    let blocks = |b: &[EncryptionBlock]| -> Vec<(String, String, Option<Expression>)> {
        b.iter()
            .map(|b| {
                let arg = b.config.get("passphrase").or(b.config.get("keys"));
                (b.kind.clone(), b.name.clone(), arg.cloned())
            })
            .collect()
    };
    let kp = |n: &str, p: &str| ("pbkdf2".to_string(), n.to_string(), Some(s(p)));
    assert_eq!(
        blocks(&enc.key_providers),
        [
            kp("k", "override-passphrase-0123456789"),
            kp("k2", "second-passphrase-0123456789")
        ]
    );
    let m = |n: &str, k: &str| ("aes_gcm".to_string(), n.to_string(), refs(k));
    assert_eq!(
        blocks(&enc.methods),
        [
            m("m", "key_provider.pbkdf2.k"),
            m("m2", "key_provider.pbkdf2.k2")
        ]
    );
    let state = enc.state.unwrap();
    assert_eq!(state.method, refs("method.aes_gcm.m2"));
    assert!(state.enforced);
    assert_eq!(state.fallback.unwrap().method, refs("method.aes_gcm.m"));
}

/// The fixture's state is what `tofu apply` 1.11.5 wrote with its `main.tf` and `override.tf`
/// (encrypted with `method.aes_gcm.m2`, which only the override defines): oxid imports it with
/// the merged configuration and plans no changes; so does `tofu plan`, when on PATH. Without the
/// override oxid cannot decrypt it.
#[test]
fn encryption_override_reads_tofu_state() {
    let fixture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/override/encryption"
    );
    let read = |f: &str| std::fs::read_to_string(format!("{fixture}/{f}")).unwrap();
    let files = ["main.tf", "override.tf", "terraform.tfstate"].map(|f| (f, read(f)));
    let files: Vec<(&str, &str)> = files.iter().map(|(f, c)| (*f, c.as_str())).collect();
    let p = Project::with_files(&Db::Sqlite, &files);
    let (t, code) = p.plan_code(&[]);
    assert_eq!(code, 0, "{t}");
    assert_eq!(p.addresses(), ["terraform_data.r"]);

    let dir = dir_with(&[files[0], files[2]]);
    let o = std::process::Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir.path())
        .args(["-c", ".", "-w", ".oxid", "init"])
        .env_remove("OXID_DATABASE_URL")
        .output()
        .unwrap();
    assert!(!o.status.success());

    if let Some(tofu) = common::require("tofu", "plans the fixture with `tofu plan`") {
        let dir = dir_with(&files);
        let run = |args: &[&str]| {
            std::process::Command::new(&tofu)
                .current_dir(dir.path())
                .args(args)
                .args(["-input=false", "-no-color"])
                .env("CHECKPOINT_DISABLE", "1")
                .output()
                .unwrap()
        };
        assert!(run(&["init"]).status.success());
        let o = run(&["plan", "-detailed-exitcode"]);
        assert_eq!(o.status.code(), Some(0), "{}", support::text(&o));
    }
}
