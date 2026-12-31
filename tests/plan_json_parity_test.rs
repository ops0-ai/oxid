//! Plan JSON against OpenTofu 1.11.5 where the module corpus (tests/e2e/corpus.sh) found oxid
//! apart: a data source read during apply, null planned outputs, provider configuration keys
//! across modules, `ephemeral` / `deprecated` in `configuration`, and a `for_each` whose keys
//! come from an object key expression. Each expected value is what `tofu show -json` gave for
//! the same configuration. The `terraform_data` / `terraform_remote_state` tests are offline;
//! the others download hashicorp/null, cloudinit or http on first use (nothing is read or
//! applied).

use serde_json::{json, Value};
use std::path::Path;
use std::process::{Command, Output, Stdio};

fn oxid(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

#[track_caller]
fn ok(o: Output) -> String {
    let t = format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    assert!(o.status.success(), "command failed ({}):\n{t}", o.status);
    String::from_utf8_lossy(&o.stdout).into_owned()
}

/// A project of `files` (path, content).
fn project(files: &[(&str, &str)]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for (path, content) in files {
        let p = dir.path().join(path);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, content).unwrap();
    }
    dir
}

/// `oxid init`, `plan --out`, then the saved plan as `show --json` writes it.
fn plan_json(dir: &Path) -> Value {
    ok(oxid(dir, &["init"]));
    ok(oxid(dir, &["plan", "--out", "p"]));
    serde_json::from_str(&ok(oxid(dir, &["show", "--json", "p"]))).unwrap()
}

fn data_change<'a>(plan: &'a Value, address: &str) -> &'a Value {
    let changes = plan["resource_changes"].as_array().unwrap();
    let c = changes.iter().find(|c| c["address"] == address);
    &c.unwrap_or_else(|| panic!("no change for {address}"))["change"]
}

/// A data source read during apply is unknown only where its schema computes a value the
/// configuration leaves null: `defaults` and `workspace` (optional, not computed) are null, not
/// "known after apply". A new output whose value is null is a no-op, whose planned value has
/// type `dynamic` whatever the type of the null (OpenTofu keeps only a no-op's "before").
#[test]
fn test_data_read_during_apply_and_null_outputs_match_tofu() {
    let dir = project(&[(
        "main.tf",
        r#"
resource "terraform_data" "x" {
  input = "a"
}
data "terraform_remote_state" "s" {
  backend = "local"
  config = {
    path = "${terraform_data.x.id}.tfstate"
  }
}
output "o" {
  value = data.terraform_remote_state.s.workspace
}
output "s" {
  value = tostring(null)
}
output "t" {
  value = "y"
}
"#,
    )]);
    let plan = plan_json(dir.path());
    let change = data_change(&plan, "data.terraform_remote_state.s");
    assert_eq!(
        change["after"],
        json!({"backend": "local", "config": {}, "defaults": null, "workspace": null})
    );
    assert_eq!(
        change["after_unknown"],
        json!({"config": {"path": true}, "outputs": true})
    );
    assert_eq!(
        plan["planned_values"]["outputs"],
        json!({
            "o": {"sensitive": false, "type": "dynamic", "value": null},
            "s": {"sensitive": false, "type": "dynamic", "value": null},
            "t": {"sensitive": false, "type": "string", "value": "y"},
        })
    );
}

/// A deprecated null output is a create (no stored output is deprecated), so its planned value
/// keeps its type; like a no-op null one, the plan does not show it.
#[test]
fn test_deprecated_null_output_is_created_with_its_type() {
    let dir = project(&[(
        "main.tf",
        r#"
output "d" {
  value      = tostring(null)
  deprecated = "gone"
}
output "n" {
  value = tostring(null)
}
"#,
    )]);
    ok(oxid(dir.path(), &["init"]));
    let text = ok(oxid(dir.path(), &["plan", "--out", "p"]));
    assert!(!text.contains("d = null"), "{text}");
    let plan: Value =
        serde_json::from_str(&ok(oxid(dir.path(), &["show", "--json", "p"]))).unwrap();
    assert_eq!(
        plan["planned_values"]["outputs"],
        json!({
            "d": {"sensitive": false, "type": "string", "value": null},
            "n": {"sensitive": false, "type": "dynamic", "value": null},
        })
    );
    assert_eq!(plan["output_changes"]["d"]["actions"], json!(["create"]));
    assert_eq!(plan["output_changes"]["n"]["actions"], json!(["no-op"]));
}

/// The blocks of a data source read during apply: a computed attribute a list block's element
/// leaves null is unknown (`content_type` of the first `part`), any other is null.
#[test]
fn test_data_read_during_apply_plans_nested_blocks_as_tofu() {
    let dir = project(&[(
        "main.tf",
        r#"
terraform {
  required_providers {
    cloudinit = { source = "hashicorp/cloudinit" }
  }
}
resource "terraform_data" "x" {
  input = "a"
}
data "cloudinit_config" "c" {
  part {
    content = terraform_data.x.output
  }
  part {
    content_type = "text/x-shellscript"
    content      = "echo hi"
  }
}
data "cloudinit_config" "one" {
  part {
    content = terraform_data.x.output
  }
}
"#,
    )]);
    let plan = plan_json(dir.path());
    let change = data_change(&plan, "data.cloudinit_config.c");
    assert_eq!(
        change["after"],
        json!({"part": [
            {"filename": null, "merge_type": null},
            {"content": "echo hi", "content_type": "text/x-shellscript", "filename": null,
             "merge_type": null},
        ]})
    );
    assert_eq!(
        change["after_unknown"],
        json!({"base64_encode": true, "boundary": true, "gzip": true, "id": true,
               "part": [{"content": true, "content_type": true}, {}], "rendered": true})
    );
    // A list block written once is a list of one.
    let change = data_change(&plan, "data.cloudinit_config.one");
    assert_eq!(
        change["after"],
        json!({"part": [{"filename": null, "merge_type": null}]})
    );
    assert_eq!(
        change["after_unknown"],
        json!({"base64_encode": true, "boundary": true, "gzip": true, "id": true,
               "part": [{"content": true, "content_type": true}], "rendered": true})
    );
}

/// A single block written with `dynamic` (a tuple of one, or of none) of a data source read
/// during apply is that block, or null.
#[test]
fn test_data_read_during_apply_plans_a_dynamic_single_block_as_tofu() {
    let dir = project(&[(
        "main.tf",
        r#"
terraform {
  required_providers {
    http = { source = "hashicorp/http" }
  }
}
resource "terraform_data" "x" {
  input = "a"
}
data "http" "h" {
  url = "https://example.com/${terraform_data.x.output}"
  dynamic "retry" {
    for_each = [1]
    content {
      attempts = 2
    }
  }
}
data "http" "none" {
  url = "https://example.com/${terraform_data.x.output}"
  dynamic "retry" {
    for_each = []
    content {
      attempts = 2
    }
  }
}
"#,
    )]);
    let plan = plan_json(dir.path());
    let nulls = json!({"ca_cert_pem": null, "client_cert_pem": null, "client_key_pem": null,
        "insecure": null, "method": null, "request_body": null, "request_headers": null,
        "request_timeout_ms": null});
    let with = |retry: Value| {
        let mut v = nulls.clone();
        v["retry"] = retry;
        v
    };
    let unknown = json!({"body": true, "id": true, "response_body": true,
        "response_body_base64": true, "response_headers": true, "status_code": true,
        "url": true});
    let change = data_change(&plan, "data.http.h");
    assert_eq!(
        change["after"],
        with(json!({"attempts": 2, "max_delay_ms": null, "min_delay_ms": null}))
    );
    let mut expected = unknown.clone();
    expected["retry"] = json!({});
    assert_eq!(change["after_unknown"], expected);
    let change = data_change(&plan, "data.http.none");
    assert_eq!(change["after"], with(Value::Null));
    assert_eq!(change["after_unknown"], unknown);
}

const LEAF: &str = r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = ">= 3.2" }
  }
}
variable "e" {
  type       = string
  default    = "v"
  ephemeral  = true
  deprecated = "use f"
}
resource "null_resource" "r" {}
output "o" {
  value      = "x"
  deprecated = "gone soon"
}
"#;

const WRAP: &str = r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = ">= 3.1" }
  }
}
module "leaf" {
  source = "../leaf"
}
"#;

/// `configuration.provider_config` and each resource's `provider_config_key`, by module path.
fn provider_keys(plan: &Value) -> (Vec<String>, Vec<(String, String)>) {
    fn walk(m: &Value, path: &str, out: &mut Vec<(String, String)>) {
        for r in m["resources"].as_array().into_iter().flatten() {
            let address = format!("{path}{}", r["address"].as_str().unwrap());
            out.push((address, r["provider_config_key"].as_str().unwrap().into()));
        }
        for (name, call) in m["module_calls"].as_object().into_iter().flatten() {
            walk(&call["module"], &format!("{path}module.{name}."), out);
        }
    }
    let config = &plan["configuration"];
    let keys = config["provider_config"]
        .as_object()
        .unwrap()
        .keys()
        .cloned();
    let mut resources = Vec::new();
    walk(&config["root_module"], "", &mut resources);
    resources.sort();
    (keys.collect(), resources)
}

/// Provider configurations as OpenTofu keys them: a module's own (from `required_providers`)
/// is listed unless its caller has one of the same provider, which its resources then name; a
/// configuration passed in (`providers = { null = null.x }`) is the caller's.
#[test]
fn test_provider_config_keys_across_modules_match_tofu() {
    let root = r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = ">= 3.0" }
  }
}
provider "null" {
  alias = "x"
}
module "wrap" {
  source = "./wrap"
}
module "passed" {
  source    = "./leaf"
  providers = { null = null.x }
}
"#;
    let dir = project(&[
        ("main.tf", root),
        ("wrap/main.tf", WRAP),
        ("leaf/main.tf", LEAF),
    ]);
    let plan = plan_json(dir.path());
    let s = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let (keys, resources) = provider_keys(&plan);
    assert_eq!(keys, s(&["null", "null.x"]));
    assert_eq!(
        resources,
        vec![
            ("module.passed.null_resource.r".into(), "null.x".into()),
            (
                "module.wrap.module.leaf.null_resource.r".into(),
                "null".into()
            ),
        ]
    );
    // `ephemeral` and `deprecated` of variables and outputs, in every module.
    let leaf = &plan["configuration"]["root_module"]["module_calls"]["passed"]["module"];
    assert_eq!(
        leaf["variables"]["e"],
        json!({"default": "v", "deprecated": "use f", "ephemeral": true, "type": "string"})
    );
    assert_eq!(leaf["outputs"]["o"]["deprecated"], "gone soon");

    // Without a configuration in the root, the first module that requires the provider
    // holds it, for its descendants too.
    let dir = project(&[
        ("main.tf", "module \"wrap\" {\n  source = \"./wrap\"\n}\n"),
        ("wrap/main.tf", WRAP),
        ("leaf/main.tf", LEAF),
    ]);
    let plan = plan_json(dir.path());
    let (keys, resources) = provider_keys(&plan);
    assert_eq!(keys, s(&["module.wrap:null"]));
    assert_eq!(
        resources,
        vec![(
            "module.wrap.module.leaf.null_resource.r".into(),
            "module.wrap:null".into()
        )]
    );
    let entry = &plan["configuration"]["provider_config"]["module.wrap:null"];
    assert_eq!(entry["module_address"], "module.wrap");
    assert_eq!(entry["version_constraint"], ">= 3.1.0");
}

/// A `for_each` over a map whose key is an expression (`(data.x.y.z) = ...`) reading a data
/// source known at plan expands to that key, as in OpenTofu, rather than being refused as
/// unknown.
#[test]
fn test_for_each_keys_from_an_object_key_expression_are_known() {
    let dir = project(&[
        (
            "s.tfstate",
            r#"{"version":4,"terraform_version":"1.11.5","serial":1,"lineage":"l","outputs":{"k":{"value":"key1","type":"string"}},"resources":[]}"#,
        ),
        (
            "main.tf",
            r#"
data "terraform_remote_state" "s" {
  backend = "local"
  config = {
    path = "s.tfstate"
  }
}
locals {
  m = { (data.terraform_remote_state.s.outputs.k) = 1 }
}
resource "terraform_data" "r" {
  for_each = local.m
  input    = each.value
}
"#,
        ),
    ]);
    ok(oxid(dir.path(), &["init"]));
    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(
        plan.contains(r#"# terraform_data.r["key1"] will be created"#),
        "{plan}"
    );
}

/// A reference to `self` lists `self` last, its subject (OpenTofu's `addrs.Self`).
#[test]
fn test_self_references_end_with_self() {
    let dir = project(&[(
        "main.tf",
        r#"
resource "terraform_data" "r" {
  input = { a = "x" }
  provisioner "local-exec" {
    command = "echo ${self.input.a}"
  }
}
"#,
    )]);
    let plan = plan_json(dir.path());
    assert_eq!(
        plan["configuration"]["root_module"]["resources"][0]["provisioners"],
        json!([{"type": "local-exec", "expressions": {"command": {
            "references": ["self.input.a", "self.input", "self"]}}}])
    );
}

/// An expression's references end with the provider functions it calls.
#[test]
fn test_references_list_provider_functions_last() {
    let dir = project(&[(
        "main.tf",
        r#"
terraform {
  required_providers {
    terraform = { source = "terraform.io/builtin/terraform" }
  }
}
variable "v" {
  default = "a"
}
output "x" {
  value = provider::terraform::encode_expr(var.v)
}
output "y" {
  value = provider::terraform::encode_expr("k")
}
"#,
    )]);
    let plan = plan_json(dir.path());
    let outputs = &plan["configuration"]["root_module"]["outputs"];
    let f = "provider::terraform::encode_expr";
    assert_eq!(
        outputs["x"]["expression"],
        json!({"references": ["var.v", f]})
    );
    assert_eq!(outputs["y"]["expression"], json!({"references": [f]}));
}

/// Plan JSON's `variables`: a value given (`.tfvars`, `-var`) as it was given, before conversion
/// to the variable's type (OpenTofu keeps the raw input values); a default converted.
#[test]
fn test_plan_variables_keep_given_values_unconverted() {
    let dir = project(&[
        (
            "main.tf",
            r#"
variable "env" {
  type = list(object({ name = string, value = string }))
}
variable "n" {
  type    = number
  default = "4"
}
variable "c" {
  type = number
}
"#,
        ),
        (
            "terraform.tfvars",
            "env = [{ name = \"a\", value = true }]\nc = \"5\"\n",
        ),
    ]);
    let plan = plan_json(dir.path());
    assert_eq!(
        plan["variables"],
        json!({"c": {"value": "5"}, "env": {"value": [{"name": "a", "value": true}]},
               "n": {"value": 4}})
    );
    ok(oxid(dir.path(), &["plan", "--out", "p2", "-var", "c=7"]));
    let plan: Value =
        serde_json::from_str(&ok(oxid(dir.path(), &["show", "--json", "p2"]))).unwrap();
    assert_eq!(plan["variables"]["c"], json!({"value": "7"}));
}

#[allow(dead_code)]
mod common;

/// A local state whose output `v` is `value`.
fn producer(value: &str) -> String {
    format!(
        r#"{{"version": 4, "terraform_version": "1.11.5", "serial": 1, "lineage": "aaaaaaaa-1111-2222-3333-444444444444", "outputs": {{"v": {{"value": "{value}", "type": "string"}}}}, "resources": []}}"#
    )
}

const REFRESH_OFF: &str = r#"
data "terraform_remote_state" "s" {
  backend = "local"
  config = {
    path = "${path.module}/producer.tfstate"
  }
}
resource "terraform_data" "use" {
  input = data.terraform_remote_state.s.outputs.v
}
"#;

/// #199 with `run` (an engine: args to exit code and text): apply, then `plan -refresh=false`
/// plans nothing while the remote state is unchanged, and the update when it changed (the data
/// source is read; only managed resources skip refresh).
fn refresh_off_reads_data(dir: &Path, run: &dyn Fn(&[&str]) -> (i32, String)) -> Vec<i32> {
    std::fs::write(dir.join("main.tf"), REFRESH_OFF).unwrap();
    std::fs::write(dir.join("producer.tfstate"), producer("one")).unwrap();
    assert_eq!(run(&["init"]).0, 0);
    let (code, t) = run(&["apply", "-auto-approve"]);
    assert_eq!(code, 0, "{t}");
    let plan = ["plan", "-refresh=false", "-detailed-exitcode"];
    let (same, t) = run(&plan);
    assert_eq!(same, 0, "{t}");
    std::fs::write(dir.join("producer.tfstate"), producer("two")).unwrap();
    let (changed, t) = run(&plan);
    assert!(t.contains(r#""one" -> "two""#), "{t}");
    vec![same, changed]
}

#[test]
fn test_refresh_off_reads_data_sources_as_tofu() {
    let output = |o: Output| {
        let t = format!(
            "{}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        );
        (o.status.code().unwrap_or(-1), t)
    };
    let dir = tempfile::tempdir().unwrap();
    let ours = refresh_off_reads_data(dir.path(), &|args| output(oxid(dir.path(), args)));
    // What `tofu plan -refresh=false -detailed-exitcode` 1.11.5 exits with on these steps (the
    // run below, recorded on darwin_arm64): 0 while the remote output is unchanged, 2 after.
    assert_eq!(ours, [0, 2]);
    let Some(tofu) = common::require("tofu", "compares #199 with `tofu plan`") else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let theirs = refresh_off_reads_data(dir.path(), &|args| {
        let mut cmd = Command::new(&tofu);
        cmd.current_dir(dir.path())
            .args(args)
            .args(["-input=false", "-no-color"])
            .env("TF_IN_AUTOMATION", "1")
            .env("CHECKPOINT_DISABLE", "1")
            .stdin(Stdio::null());
        output(cmd.output().unwrap())
    });
    assert_eq!(ours, theirs);
}

/// A destroy plan with `-refresh=false` reads no data source (OpenTofu's SkipRefresh walk):
/// with the remote state made unreadable (a directory) after the apply, a normal plan fails
/// reading it (exit 1) and the destroy plan plans the destroy (exit 2).
fn destroy_refresh_off(dir: &Path, run: &dyn Fn(&[&str]) -> (i32, String)) -> Vec<i32> {
    std::fs::write(dir.join("main.tf"), REFRESH_OFF).unwrap();
    std::fs::write(dir.join("producer.tfstate"), producer("one")).unwrap();
    assert_eq!(run(&["init"]).0, 0);
    let (code, t) = run(&["apply", "-auto-approve"]);
    assert_eq!(code, 0, "{t}");
    std::fs::remove_file(dir.join("producer.tfstate")).unwrap();
    std::fs::create_dir(dir.join("producer.tfstate")).unwrap();
    let (read, _) = run(&["plan", "-refresh=false", "-detailed-exitcode"]);
    let destroy = ["plan", "-destroy", "-refresh=false", "-detailed-exitcode"];
    let (destroyed, t) = run(&destroy);
    assert!(t.contains("1 to destroy"), "{t}");
    vec![read, destroyed]
}

#[test]
fn test_destroy_refresh_off_reads_no_data_source() {
    let output = |o: Output| {
        let t = format!(
            "{}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        );
        (o.status.code().unwrap_or(-1), t)
    };
    let dir = tempfile::tempdir().unwrap();
    let ours = destroy_refresh_off(dir.path(), &|args| output(oxid(dir.path(), args)));
    // What `tofu` 1.11.5 exits with on these steps (the run below, recorded on darwin_arm64).
    assert_eq!(ours, [1, 2]);
    let Some(tofu) = common::require("tofu", "compares a refresh-off destroy plan with tofu")
    else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let theirs = destroy_refresh_off(dir.path(), &|args| {
        let mut cmd = Command::new(&tofu);
        cmd.current_dir(dir.path())
            .args(args)
            .args(["-input=false", "-no-color"])
            .env("TF_IN_AUTOMATION", "1")
            .env("CHECKPOINT_DISABLE", "1")
            .stdin(Stdio::null());
        output(cmd.output().unwrap())
    });
    assert_eq!(ours, theirs);
}

const DRIFT: &str = r#"
terraform {
  required_providers {
    local = { source = "hashicorp/local", version = "2.5.2" }
  }
}
resource "local_file" "f" {
  filename = "${path.module}/out.txt"
  content  = "hi"
}
resource "terraform_data" "t" {
  triggers_replace = [var.v]
}
variable "v" {
  default = "a"
}
"#;

/// The parts of a saved plan's JSON compared: `resource_drift`, and each change's actions and
/// reason; OpenTofu's registry host written as oxid's.
fn drift_and_reasons(plan_json: &str) -> Value {
    let plan: Value =
        serde_json::from_str(&plan_json.replace("registry.opentofu.org", "registry.terraform.io"))
            .unwrap();
    let reasons: Vec<Value> = (plan["resource_changes"].as_array().unwrap().iter())
        .map(|c| {
            json!({"address": c["address"], "actions": c["change"]["actions"],
                   "action_reason": c["action_reason"]})
        })
        .collect();
    json!({"resource_drift": plan["resource_drift"], "reasons": reasons})
}

/// An object a plan's refresh finds deleted outside (the file removed by hand) is planned anew
/// and listed in `resource_drift` as a delete of the stored object; a `terraform_data` replaced
/// by `triggers_replace` gives OpenTofu 1.11.5's reason, `replace_because_cannot_update`
/// (1.12 names it `replace_by_triggers`; 1.11.5 is the baseline). Expected: what `tofu show
/// -json` 1.11.5 gave (`tests/fixtures/plan_json/drift-gone-tofu-1.11.5.json`), and live tofu.
#[test]
fn test_drift_of_a_deleted_object_and_trigger_reason_match_tofu() {
    let steps = |dir: &Path, run: &dyn Fn(&[&str]) -> String| {
        std::fs::write(dir.join("main.tf"), DRIFT).unwrap();
        run(&["init"]);
        run(&["apply", "-auto-approve"]);
        std::fs::remove_file(dir.join("out.txt")).unwrap();
        run(&["plan", "-var", "v=b", "-out", "p"]);
        drift_and_reasons(&run(&["show", "-json", "p"]))
    };
    let dir = tempfile::tempdir().unwrap();
    let ours = steps(dir.path(), &|args| ok(oxid(dir.path(), args)));
    let recorded = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/plan_json/drift-gone-tofu-1.11.5.json"
    );
    let recorded = std::fs::read_to_string(recorded).unwrap();
    let recorded = recorded.replace("registry.opentofu.org", "registry.terraform.io");
    assert_eq!(ours, serde_json::from_str::<Value>(&recorded).unwrap());
    let Some(tofu) = common::require("tofu", "compares plan JSON drift with `tofu show -json`")
    else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let theirs = steps(dir.path(), &|args| {
        let o = Command::new(&tofu)
            .current_dir(dir.path())
            .args(args)
            .args(["-input=false"].iter().filter(|_| args[0] != "show"))
            .env("CHECKPOINT_DISABLE", "1")
            .stdin(Stdio::null())
            .output()
            .unwrap();
        ok(o)
    });
    assert_eq!(ours, theirs);
}
