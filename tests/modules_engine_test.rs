//! The engine over a module tree (design 0002, track T6), through the CLI against the real
//! hashicorp/null, random, time and local providers (downloaded on first use, so these tests need network
//! access).
//!
//! Expected addresses and plans were taken from `tofu apply` / `tofu plan` (OpenTofu 1.11.5)
//! on the same configurations.

use std::path::Path;
use std::process::{Command, Output, Stdio};

const NESTED: &str = "tests/fixtures/modules/engine/nested";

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

fn copy_dir(from: &Path, to: &Path) {
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let t = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            std::fs::create_dir_all(&t).unwrap();
            copy_dir(&e.path(), &t);
        } else {
            std::fs::copy(e.path(), t).unwrap();
        }
    }
}

/// A project directory holding `files`, initialized.
fn project(files: &[(&str, &str)]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), files);
    ok(oxid(dir.path(), &["init"]));
    dir
}

fn write(dir: &Path, files: &[(&str, &str)]) {
    for (name, src) in files {
        let p = dir.join(name);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, src).unwrap();
    }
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

/// Addresses in state, sorted.
fn addresses(dir: &Path) -> Vec<String> {
    let mut a: Vec<String> = query(dir, "SELECT address FROM resources")
        .into_iter()
        .map(|r| r["address"].as_str().unwrap().to_string())
        .collect();
    a.sort();
    a
}

/// The `# <address> will be ...` headers of a plan, sorted.
fn planned(out: &str) -> Vec<String> {
    let mut v: Vec<String> = out
        .lines()
        .filter_map(|l| l.trim().strip_prefix("# "))
        .filter(|l| l.contains(" will be ") || l.contains(" must be "))
        .map(str::to_string)
        .collect();
    v.sort();
    v
}

#[track_caller]
fn no_changes(dir: &Path) {
    let out = ok(oxid(dir, &["plan"]));
    assert!(out.contains("No changes."), "{out}");
}

/// Nested modules with `count` and `for_each`, a module calling a module, and outputs read
/// across them: applied, planned again with no changes, and destroyed, with the addresses
/// `tofu apply` gives the same configuration.
#[test]
fn test_nested_modules_apply_replan_destroy() {
    let dir = tempfile::tempdir().unwrap();
    copy_dir(Path::new(NESTED), dir.path());
    ok(oxid(dir.path(), &["init"]));
    let out = ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    assert!(out.contains("10 added"), "{out}");
    assert!(out.contains("\"x\" = \"x:ok\""), "{out}");
    // tofu state list
    assert_eq!(
        addresses(dir.path()),
        [
            "module.app[\"x\"].module.leaf.null_resource.l",
            "module.app[\"x\"].module.leaf.time_static.t",
            "module.app[\"x\"].null_resource.a",
            "module.app[\"y\"].module.leaf.null_resource.l",
            "module.app[\"y\"].module.leaf.time_static.t",
            "module.app[\"y\"].null_resource.a",
            "module.net[0].local_file.f",
            "module.net[0].random_id.id",
            "module.net[1].local_file.f",
            "module.net[1].random_id.id",
        ]
    );
    assert!(dir.path().join("modules/net/out-n1.txt").exists());
    let rows = query(
        dir.path(),
        "SELECT module_path FROM resources WHERE address LIKE '%leaf%' ORDER BY address",
    );
    assert_eq!(rows[0]["module_path"], "module.app[\"x\"].module.leaf");
    no_changes(dir.path());

    // One instance fewer: only its objects (and the module it calls) are destroyed.
    let main = std::fs::read_to_string(dir.path().join("main.tf")).unwrap();
    std::fs::write(
        dir.path().join("main.tf"),
        main.replace("[\"x\", \"y\"]", "[\"x\"]"),
    )
    .unwrap();
    let out = ok(oxid(dir.path(), &["plan", "-refresh=false"]));
    assert_eq!(
        planned(&out),
        [
            "module.app[\"y\"].module.leaf.null_resource.l will be destroyed",
            "module.app[\"y\"].module.leaf.time_static.t will be destroyed",
            "module.app[\"y\"].null_resource.a will be destroyed",
        ],
        "{out}"
    );

    ok(oxid(dir.path(), &["destroy", "-auto-approve"]));
    assert!(addresses(dir.path()).is_empty());
    assert!(!dir.path().join("modules/net/out-n1.txt").exists());
}

/// `-target` with module addresses selects as `tofu plan -target` does (OpenTofu's
/// `TargetContains`): a module call without a key every instance, a module instance only
/// itself, and a resource only in exactly the module instance written, so a resource in a
/// call written without its key selects nothing.
#[test]
fn test_target_module_addresses() {
    let dir = tempfile::tempdir().unwrap();
    copy_dir(Path::new(NESTED), dir.path());
    ok(oxid(dir.path(), &["init"]));
    let targeted = |t: &str| {
        let out = ok(oxid(dir.path(), &["plan", &format!("-target={t}")]));
        planned(&out)
    };
    assert_eq!(
        targeted("module.net"),
        [
            "module.net[0].local_file.f will be created",
            "module.net[0].random_id.id will be created",
            "module.net[1].local_file.f will be created",
            "module.net[1].random_id.id will be created"
        ]
    );
    assert_eq!(
        targeted("module.net[1]"),
        [
            "module.net[1].local_file.f will be created",
            "module.net[1].random_id.id will be created"
        ]
    );
    // With what it depends on: both `net` instances.
    let leaf_x = [
        "module.app[\"x\"].module.leaf.null_resource.l will be created",
        "module.app[\"x\"].module.leaf.time_static.t will be created",
        "module.app[\"x\"].null_resource.a will be created",
        "module.net[0].random_id.id will be created",
        "module.net[1].random_id.id will be created",
    ];
    assert_eq!(targeted("module.app[\"x\"].module.leaf"), leaf_x);
    // tofu plan: "No changes" for each of these.
    for t in [
        "module.app.module.leaf.null_resource.l",
        "module.app.null_resource.a",
        "module.net.random_id.id",
        "module.app.module.leaf",
    ] {
        assert!(targeted(t).is_empty(), "{t}");
    }
    assert_eq!(
        targeted("module.app[\"x\"].module.leaf.null_resource.l"),
        leaf_x
            .iter()
            .filter(|a| !a.contains("time_static"))
            .copied()
            .collect::<Vec<_>>()
    );
}

/// A module `for_each` over a data source's value: plan reads the data source first and
/// expands the calls by what it read (design 0002, 4.3), apply expands the same instances
/// (from a saved plan too), and planning again shows no changes. Addresses from `tofu apply`.
#[test]
fn test_expansion_waiting_for_a_data_source() {
    let files = [
        (
            "main.tf",
            r#"
data "null_data_source" "d" {
  inputs = { a = "x", b = "y" }
}
module "m" {
  source   = "./mod"
  for_each = data.null_data_source.d.outputs
  in       = each.value
}
resource "null_resource" "c" {
  count    = length(data.null_data_source.d.outputs)
  triggers = { i = count.index }
}
output "ins" { value = { for k, m in module.m : k => m.in } }
"#,
        ),
        (
            "mod/main.tf",
            r#"
variable "in" {}
resource "null_resource" "r" {
  triggers = { in = var.in }
}
output "in" { value = var.in }
"#,
        ),
    ];
    let dir = project(&files);
    let out = ok(oxid(dir.path(), &["plan", "-out=p.plan"]));
    assert!(out.contains("Plan: 4 to add"), "{out}");
    let out = ok(oxid(dir.path(), &["apply", "p.plan"]));
    assert!(out.contains("\"a\" = \"x\""), "{out}");
    assert_eq!(
        addresses(dir.path()),
        [
            "module.m[\"a\"].null_resource.r",
            "module.m[\"b\"].null_resource.r",
            "null_resource.c[0]",
            "null_resource.c[1]",
        ]
    );
    no_changes(dir.path());
}

/// Rows under a module call whose `for_each` cannot be expanded (it waits for a data source
/// read only at apply, as it reads a managed resource being replaced) are never planned for
/// deletion: the plan fails with the expansion's error and state is untouched. With no change
/// pending, the data source is read at plan and the call expands (design 0005), as in OpenTofu.
#[test]
fn test_unexpanded_module_rows_are_not_orphans() {
    let main = |for_each: &str, src: &str| {
        format!(
            r#"
resource "null_resource" "src" {{ {src} }}
data "null_data_source" "d" {{
  inputs = {{ a = "x", id = null_resource.src.id }}
}}
module "m" {{
  source   = "./mod"
  for_each = {for_each}
}}
"#
        )
    };
    let dir = project(&[
        ("main.tf", &main("{ a = 1 }", "")),
        ("mod/main.tf", "resource \"null_resource\" \"r\" {}\n"),
    ]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    let before = addresses(dir.path());
    assert!(before.contains(&"module.m[\"a\"].null_resource.r".to_string()));
    let for_each = "{ for k, v in data.null_data_source.d.outputs : k => v if k == \"a\" }";
    write(dir.path(), &[("main.tf", &main(for_each, ""))]);
    let out = ok(oxid(dir.path(), &["plan"]));
    assert!(out.contains("No changes."), "{out}");
    let replaced = r#"triggers = { v = "2" }"#;
    write(dir.path(), &[("main.tf", &main(for_each, replaced))]);
    for args in [&["plan"][..], &["apply", "-auto-approve"]] {
        let out = fails(oxid(dir.path(), args));
        assert!(
            out.contains("module.m: Invalid count or for_each argument"),
            "{out}"
        );
        assert!(!out.contains("will be destroyed"), "{out}");
    }
    assert_eq!(addresses(dir.path()), before);
}

/// A child module's own `provider` block runs as its own instance, recorded in state as
/// tfstate writes it, and the exported state plans no changes in OpenTofu.
#[test]
fn test_child_configured_provider() {
    let files = [
        (
            "main.tf",
            "module \"own\" {\n  source = \"./own\"\n}\nresource \"random_id\" \"root\" {\n  byte_length = 2\n}\n",
        ),
        (
            "own/main.tf",
            "provider \"random\" {}\nresource \"random_id\" \"x\" {\n  byte_length = 2\n}\n",
        ),
    ];
    let dir = project(&files);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    let rows = query(
        dir.path(),
        "SELECT address, provider_source FROM resources ORDER BY address",
    );
    assert_eq!(
        rows[0]["provider_source"],
        "module.own.provider[\"registry.terraform.io/hashicorp/random\"]"
    );
    assert_eq!(rows[1]["provider_source"], "hashicorp/random");
    no_changes(dir.path());
    let out = ok(oxid(dir.path(), &["state", "export"]));
    let state: serde_json::Value =
        serde_json::Deserializer::from_str(&out[out.find('{').unwrap()..])
            .into_iter()
            .next()
            .unwrap()
            .unwrap();
    let providers: Vec<&str> = state["resources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["provider"].as_str().unwrap())
        .collect();
    assert!(
        providers.contains(&"module.own.provider[\"registry.terraform.io/hashicorp/random\"]"),
        "{providers:?}"
    );
}

/// A destroy takes a module `for_each` that became sensitive, as the graph builder does, also
/// where a resource reads the module's outputs.
#[test]
fn test_destroy_takes_a_sensitive_module_for_each() {
    let main = |sensitive: bool| {
        format!(
            r#"
variable "keys" {{
  default   = {{ a = "1" }}
  sensitive = {sensitive}
}}
module "c" {{
  source   = "./mod"
  for_each = var.keys
}}
resource "null_resource" "r" {{
  triggers = {{ o = module.c["a"].o }}
}}
"#
        )
    };
    let dir = project(&[
        ("main.tf", &main(false)),
        (
            "mod/main.tf",
            "resource \"null_resource\" \"x\" {}\noutput \"o\" { value = null_resource.x.id }\n",
        ),
    ]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    write(dir.path(), &[("main.tf", &main(true))]);
    let out = fails(oxid(dir.path(), &["plan"]));
    assert!(out.contains("Invalid for_each argument"), "{out}");
    ok(oxid(dir.path(), &["destroy", "-auto-approve"]));
    assert!(addresses(dir.path()).is_empty());
}

// ─── lifecycle and terraform_data (root-level features T6 runs) ─────────────

const CONDITIONS: &str = r#"
variable "n" { default = 1 }
resource "null_resource" "a" {
  triggers = { n = var.n }
  lifecycle {
    precondition {
      condition     = var.n < 5
      error_message = "n too big: ${var.n}"
    }
    postcondition {
      condition     = self.triggers.n != "3"
      error_message = "post failed"
    }
  }
}
resource "terraform_data" "t" {
  input            = var.n
  triggers_replace = [var.n]
}
resource "null_resource" "b" {
  lifecycle { replace_triggered_by = [terraform_data.t] }
}
resource "null_resource" "c" {
  lifecycle { replace_triggered_by = [null_resource.a.id] }
}
output "t" { value = terraform_data.t.output }
"#;

/// Pre- and postconditions fail the plan with OpenTofu's summaries and messages;
/// `replace_triggered_by` replaces what names a replaced `terraform_data` or a changed
/// attribute, as `tofu plan` plans the same configuration.
#[test]
fn test_conditions_and_replace_triggered_by_match_tofu() {
    let dir = project(&[("main.tf", CONDITIONS)]);
    let out = ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    assert!(out.contains("t = 1"), "{out}");
    no_changes(dir.path());
    let out = fails(oxid(dir.path(), &["plan", "-var", "n=7"]));
    assert!(
        out.contains("null_resource.a: Resource precondition failed: n too big: 7"),
        "{out}"
    );
    let out = fails(oxid(dir.path(), &["plan", "-var", "n=3"]));
    assert!(
        out.contains("null_resource.a: Resource postcondition failed: post failed"),
        "{out}"
    );
    // tofu plan -var n=2: a (triggers), t (triggers_replace), b and c (triggered) replaced.
    let out = ok(oxid(dir.path(), &["plan", "-var", "n=2"]));
    assert!(
        out.contains("Plan: 4 to add, 0 to change, 4 to destroy."),
        "{out}"
    );
    for a in [
        "null_resource.a must be replaced",
        "null_resource.b will be replaced due to changes in replace_triggered_by",
        "null_resource.c will be replaced due to changes in replace_triggered_by",
        "terraform_data.t must be replaced",
    ] {
        assert!(out.contains(&format!("# {a}")), "{a}: {out}");
    }
    let out = ok(oxid(dir.path(), &["apply", "-auto-approve", "-var", "n=2"]));
    assert!(out.contains("t = \"2\""), "{out}");
    let out = ok(oxid(dir.path(), &["plan", "-var", "n=2"]));
    assert!(out.contains("No changes."), "{out}");
}

/// A postcondition not known at plan is checked after apply, where the object is saved
/// first; `ignore_changes` with a path keeps that part of the stored value. Both as
/// `tofu apply` / `tofu plan` do.
#[test]
fn test_postcondition_at_apply_and_ignore_changes_paths() {
    let dir = project(&[(
        "main.tf",
        r#"
variable "a" { default = "1" }
variable "b" { default = "1" }
resource "null_resource" "x" {
  triggers = { a = var.a, b = var.b }
  lifecycle { ignore_changes = [triggers["a"]] }
}
resource "terraform_data" "d" {
  input = { v = var.a }
  lifecycle {
    postcondition {
      condition     = self.id == "nope"
      error_message = "id is ${self.id}"
    }
  }
}
"#,
    )]);
    let out = fails(oxid(dir.path(), &["apply", "-auto-approve"]));
    assert!(
        out.contains("terraform_data.d: Resource postcondition failed: id is "),
        "{out}"
    );
    assert_eq!(
        addresses(dir.path()),
        ["null_resource.x", "terraform_data.d"]
    );
    let out = fails(oxid(dir.path(), &["plan"]));
    assert!(out.contains("Resource postcondition failed"), "{out}");

    std::fs::write(
        dir.path().join("main.tf"),
        std::fs::read_to_string(dir.path().join("main.tf"))
            .unwrap()
            .replace("self.id == \"nope\"", "self.id != \"\""),
    )
    .unwrap();
    let out = ok(oxid(dir.path(), &["plan", "-var", "a=2"]));
    assert_eq!(
        planned(&out),
        ["terraform_data.d will be updated in-place"],
        "{out}"
    );
    let out = ok(oxid(dir.path(), &["plan", "-var", "b=2"]));
    assert_eq!(planned(&out), ["null_resource.x must be replaced"], "{out}");
    ok(oxid(
        dir.path(),
        &["apply", "-auto-approve", "-var", "a=2", "-var", "b=2"],
    ));
    let rows = query(
        dir.path(),
        "SELECT attributes_json FROM resources WHERE address = 'null_resource.x'",
    );
    // `a` kept from the stored object, `b` applied.
    assert_eq!(
        rows[0]["attributes_json"]["triggers"],
        serde_json::json!({"a": "1", "b": "2"})
    );

    // An orphaned `terraform_data` is destroyed by the built-in provider.
    let main = std::fs::read_to_string(dir.path().join("main.tf")).unwrap();
    let kept = &main[..main.find("resource \"terraform_data\"").unwrap()];
    std::fs::write(dir.path().join("main.tf"), kept).unwrap();
    let out = ok(oxid(
        dir.path(),
        &["apply", "-auto-approve", "-var", "a=2", "-var", "b=2"],
    ));
    assert!(out.contains("1 destroyed"), "{out}");
    assert_eq!(addresses(dir.path()), ["null_resource.x"]);
}

// ─── moved and removed blocks ───────────────────────────────────────────────

/// `moved` blocks as `tofu plan` / `tofu apply` take them: a resource into a module, a module
/// call to its instance `[0]`, and a chained move inside the child (relative to it).
#[test]
fn test_moved_blocks_match_tofu() {
    let dir = project(&[
        (
            "main.tf",
            "resource \"null_resource\" \"r\" {}\nmodule \"gcr\" {\n  source = \"./mod\"\n}\n",
        ),
        ("mod/main.tf", "resource \"null_resource\" \"x\" {}\n"),
        ("mod2/main.tf", "resource \"null_resource\" \"r\" {}\n"),
    ]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    write(
        dir.path(),
        &[
            (
                "main.tf",
                r#"
module "gcr" {
  source = "./mod"
  count  = 1
}
module "s3" {
  source = "./mod2"
}
moved {
  from = module.gcr
  to   = module.gcr[0]
}
moved {
  from = null_resource.r
  to   = module.s3.null_resource.r
}
"#,
            ),
            (
                "mod/main.tf",
                "resource \"null_resource\" \"y\" {}\nmoved {\n  from = null_resource.x\n  to   = null_resource.y\n}\n",
            ),
        ],
    );
    let out = ok(oxid(dir.path(), &["plan"]));
    // tofu plan
    for line in [
        "# module.gcr.null_resource.x has moved to module.gcr[0].null_resource.y",
        "# null_resource.r has moved to module.s3.null_resource.r",
        "Plan: 0 to add, 0 to change, 0 to destroy.",
    ] {
        assert!(out.contains(line), "{line}: {out}");
    }
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    assert_eq!(
        addresses(dir.path()),
        ["module.gcr[0].null_resource.y", "module.s3.null_resource.r"]
    );
    no_changes(dir.path());
}

/// Invalid `moved` blocks fail with OpenTofu's summaries; a move into an address already in
/// state is skipped with a warning, and the object left behind is destroyed, as in
/// OpenTofu.
#[test]
fn test_moved_conflicts_match_tofu() {
    let dir = project(&[(
        "main.tf",
        "resource \"null_resource\" \"a\" {}\nresource \"null_resource\" \"b\" {}\nresource \"null_resource\" \"c\" {}\n",
    )]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    for (src, want) in [
        (
            "resource \"null_resource\" \"c\" {}\nmoved {\n  from = null_resource.c\n  to   = null_resource.z\n}\n",
            "Moved object still exists: This statement declares a move from null_resource.c",
        ),
        (
            "resource \"null_resource\" \"a2\" {}\nmoved {\n  from = null_resource.a\n  to   = null_resource.a2\n}\nmoved {\n  from = null_resource.b\n  to   = null_resource.a2\n}\n",
            "Ambiguous move statements",
        ),
    ] {
        write(dir.path(), &[("main.tf", src)]);
        let out = fails(oxid(dir.path(), &["plan"]));
        assert!(out.contains(want), "{out}");
    }
    write(
        dir.path(),
        &[(
            "main.tf",
            "resource \"null_resource\" \"b\" {}\nresource \"null_resource\" \"c\" {}\nmoved {\n  from = null_resource.a\n  to   = null_resource.b\n}\n",
        )],
    );
    let out = ok(oxid(dir.path(), &["plan"]));
    assert!(
        out.contains("null_resource.a could not move to null_resource.b"),
        "{out}"
    );
    assert_eq!(
        planned(&out),
        ["null_resource.a will be destroyed"],
        "{out}"
    );
}

/// `moved { from = x  to = x[0] }` when `count` is added (Azure verified modules): with a keyed
/// `to` both ends are instances, so `from` is the instance without a key, which no longer
/// exists. As in `tofu plan`: with `count = 0` the moved object is destroyed, with `count = 1`
/// it only moves (and a move-only plan has no symbols legend); without `count` the instance
/// is still declared.
#[test]
fn test_moved_into_an_instance_of_the_same_resource() {
    let dir = project(&[("main.tf", "resource \"terraform_data\" \"x\" {}\n")]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    let moved = "moved {\n  from = terraform_data.x\n  to   = terraform_data.x[0]\n}\n";
    let with_count =
        |n: u8| format!("resource \"terraform_data\" \"x\" {{\n  count = {n}\n}}\n{moved}");
    write(dir.path(), &[("main.tf", &with_count(0))]);
    let out = ok(oxid(dir.path(), &["plan"]));
    for line in [
        "# terraform_data.x[0] will be destroyed\n  # (because index [0] is out of range for count)\n  # (moved from terraform_data.x)",
        "Plan: 0 to add, 0 to change, 1 to destroy.",
    ] {
        assert!(out.contains(line), "{line}: {out}");
    }
    let output = "output \"o\" { value = \"v\" }\n";
    write(
        dir.path(),
        &[("main.tf", &format!("{}{output}", with_count(1)))],
    );
    let out = ok(oxid(dir.path(), &["plan"]));
    for line in [
        "# terraform_data.x has moved to terraform_data.x[0]",
        "Plan: 0 to add, 0 to change, 0 to destroy.",
        "You can apply this plan to save these new output values",
    ] {
        assert!(out.contains(line), "{line}: {out}");
    }
    assert!(!out.contains("Resource actions are indicated"), "{out}");
    assert!(!out.contains("\n\n\nOxid will perform"), "{out}");
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    assert_eq!(addresses(dir.path()), ["terraform_data.x[0]"]);
    no_changes(dir.path());
    write(
        dir.path(),
        &[(
            "main.tf",
            &format!("resource \"terraform_data\" \"x\" {{}}\n{moved}"),
        )],
    );
    let out = fails(oxid(dir.path(), &["plan"]));
    assert!(
        out.contains(
            "Moved object still exists: This statement declares a move from terraform_data.x, \
             but that resource instance is still declared. Change your configuration so that \
             this instance will be declared as terraform_data.x[0] instead."
        ),
        "{out}"
    );
}

/// A move to another resource type goes through the destination provider's
/// MoveResourceState: the built-in provider takes hashicorp/null's `null_resource` into
/// `terraform_data` (its `triggers` becoming `triggers_replace`, as OpenTofu 1.11.5 stores
/// it); hashicorp/random does not implement it, with the provider's own error, as in
/// `tofu plan`.
#[test]
fn test_cross_type_moves() {
    let dir = project(&[(
        "main.tf",
        "resource \"null_resource\" \"a\" {\n  triggers = { x = \"1\" }\n}\nresource \"null_resource\" \"b\" {}\n",
    )]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    let id = query(
        dir.path(),
        "SELECT attributes_json FROM resources WHERE address = 'null_resource.a'",
    )[0]["attributes_json"]["id"]
        .clone();
    let moved = "resource \"terraform_data\" \"a\" {\n  triggers_replace = { x = \"1\" }\n}\nmoved {\n  from = null_resource.a\n  to   = terraform_data.a\n}\n";
    write(
        dir.path(),
        &[(
            "main.tf",
            &format!("{moved}resource \"random_id\" \"b\" {{\n  byte_length = 2\n}}\nmoved {{\n  from = null_resource.b\n  to   = random_id.b\n}}\n"),
        )],
    );
    ok(oxid(dir.path(), &["init"]));
    let out = fails(oxid(dir.path(), &["plan"]));
    assert!(out.contains("Unable to Move Resource State"), "{out}");

    write(dir.path(), &[("main.tf", moved)]);
    let out = ok(oxid(dir.path(), &["plan"]));
    assert!(
        out.contains("# null_resource.a has moved to terraform_data.a"),
        "{out}"
    );
    assert_eq!(
        planned(&out),
        ["null_resource.b will be destroyed"],
        "{out}"
    );
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    let rows = query(
        dir.path(),
        "SELECT address, resource_type, provider_source, attributes_json FROM resources",
    );
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["address"], "terraform_data.a");
    assert_eq!(rows[0]["provider_source"], "terraform.io/builtin/terraform");
    assert_eq!(
        rows[0]["attributes_json"],
        serde_json::json!({"id": id, "input": null, "output": null, "triggers_replace": {"x": "1"}})
    );
    // The `moved` block stays: its `from` is no longer in state, so it does nothing.
    no_changes(dir.path());
}

/// `removed` blocks as `tofu apply` takes them: forgotten from state, never destroyed (also
/// a whole module, and with OpenTofu's warning when there is no `lifecycle` block); with
/// `destroy = true` an ordinary delete; a `from` still configured fails. Their addresses add
/// no provider to install (the Azure module removes resources of providers it no longer
/// declares).
#[test]
fn test_removed_blocks_match_tofu() {
    let dir = project(&[
        (
            "main.tf",
            "resource \"null_resource\" \"a\" {}\nresource \"null_resource\" \"b\" {}\nresource \"null_resource\" \"c\" {}\nmodule \"m\" {\n  source = \"./mod\"\n}\n",
        ),
        ("mod/main.tf", "resource \"null_resource\" \"x\" {}\n"),
    ]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    write(
        dir.path(),
        &[(
            "main.tf",
            r#"
resource "null_resource" "b" {}
removed {
  from = null_resource.a
  lifecycle { destroy = false }
}
removed {
  from = module.m
}
removed {
  from = null_resource.c
  lifecycle { destroy = true }
}
removed {
  from = modtm_telemetry.t
  lifecycle { destroy = false }
}
"#,
        )],
    );
    ok(oxid(dir.path(), &["init"]));
    let out = ok(oxid(dir.path(), &["plan"]));
    assert!(
        out.contains("Missing lifecycle from the removed block"),
        "{out}"
    );
    assert_eq!(
        planned(&out),
        [
            "module.m.null_resource.x will be removed from the state but will not be destroyed",
            "null_resource.a will be removed from the state but will not be destroyed",
            "null_resource.c will be destroyed",
        ],
        "{out}"
    );
    assert!(
        out.contains("Plan: 0 to add, 0 to change, 1 to destroy, 2 to forget."),
        "{out}"
    );
    let out = ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    assert!(
        out.contains("Resources: 0 added, 0 changed, 1 destroyed, 2 forgotten."),
        "{out}"
    );
    assert_eq!(addresses(dir.path()), ["null_resource.b"]);
    let history = query(
        dir.path(),
        "SELECT action FROM resource_history WHERE address = 'null_resource.a' ORDER BY captured_at DESC",
    );
    assert_eq!(history[0]["action"], "forget");

    write(
        dir.path(),
        &[(
            "main.tf",
            "resource \"null_resource\" \"b\" {}\nremoved {\n  from = null_resource.b\n  lifecycle { destroy = false }\n}\n",
        )],
    );
    let out = fails(oxid(dir.path(), &["plan"]));
    assert!(out.contains("Removed resource block still exists"), "{out}");
}

/// A resource moved into a module without a `moved` block plans a destroy and a create, with
/// a warning naming the move (design 0002, section 7); a root row imported at the address an
/// earlier oxid collapsed a module's resource to is not deleted.
#[test]
fn test_unmarked_moves_warn_and_collapsed_rows_are_kept() {
    let dir = project(&[("main.tf", "resource \"null_resource\" \"r\" {}\n")]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    write(
        dir.path(),
        &[
            ("main.tf", "module \"s3\" {\n  source = \"./m\"\n}\n"),
            ("m/main.tf", "resource \"null_resource\" \"r\" {}\n"),
        ],
    );
    let out = ok(oxid(dir.path(), &["plan"]));
    assert!(
        out.contains(
            "possible move: null_resource.r is destroyed and module.s3.null_resource.r created"
        ),
        "{out}"
    );
    assert!(
        out.contains("oxid state mv null_resource.r module.s3.null_resource.r"),
        "{out}"
    );

    // The same root row, imported (as v0.5.1 imported module resources): refused.
    let dir = project(&[
        ("main.tf", "module \"s3\" {\n  source = \"./m\"\n}\n"),
        ("m/main.tf", "resource \"null_resource\" \"r\" {}\n"),
    ]);
    let tfstate = serde_json::json!({
        "version": 4, "terraform_version": "1.5.7", "serial": 1, "lineage": "l",
        "outputs": {},
        "resources": [{
            "mode": "managed", "type": "null_resource", "name": "r",
            "provider": "provider[\"registry.terraform.io/hashicorp/null\"]",
            "instances": [{"schema_version": 0, "attributes": {"id": "1", "triggers": null}}]
        }]
    });
    write(dir.path(), &[("old.tfstate", &tfstate.to_string())]);
    ok(oxid(dir.path(), &["import", "tfstate", "old.tfstate"]));
    let out = fails(oxid(dir.path(), &["plan"]));
    assert!(
        out.contains("null_resource.r was imported at a root address"),
        "{out}"
    );
    assert!(out.contains("-target='null_resource.r'"), "{out}");
    // Named by -target: deleted on purpose.
    let out = ok(oxid(dir.path(), &["plan", "-target=null_resource.r"]));
    assert!(out.contains("# null_resource.r will be destroyed"), "{out}");

    // An imported instance is kept by a target naming its whole resource; only its exact
    // address deletes it.
    let dir = project(&[
        ("main.tf", "module \"s3\" {\n  source = \"./m\"\n}\n"),
        ("m/main.tf", "resource \"null_resource\" \"r\" {}\n"),
    ]);
    let mut tfstate = tfstate;
    tfstate["resources"][0]["instances"][0]["index_key"] = 0.into();
    write(dir.path(), &[("old.tfstate", &tfstate.to_string())]);
    ok(oxid(dir.path(), &["import", "tfstate", "old.tfstate"]));
    let out = fails(oxid(dir.path(), &["plan", "-target=null_resource.r"]));
    assert!(out.contains("-target='null_resource.r[0]'"), "{out}");
    let out = ok(oxid(dir.path(), &["plan", "-target=null_resource.r[0]"]));
    assert!(
        out.contains("# null_resource.r[0] will be destroyed"),
        "{out}"
    );
}

// ─── Saved plans and plan JSON ──────────────────────────────────────────────

/// A saved plan is refused before anything changes when a child module's configuration, or a
/// file a function read during plan, changed since; `plantimestamp()` is the plan's at apply.
#[test]
fn test_saved_plans_check_module_files_and_function_reads() {
    let dir = project(&[
        ("main.tf", "module \"m\" {\n  source = \"./m\"\n}\n"),
        (
            "m/main.tf",
            "resource \"null_resource\" \"x\" {\n  triggers = {\n    f = file(\"${path.module}/data.txt\")\n    t = plantimestamp()\n  }\n}\n",
        ),
        ("m/data.txt", "a"),
    ]);
    let d = dir.path();
    ok(oxid(d, &["plan", "-out=p.plan"]));
    std::fs::write(d.join("m/extra.tf"), "# a comment\n").unwrap();
    let out = fails(oxid(d, &["apply", "p.plan"]));
    assert!(out.contains("configuration"), "{out}");
    assert!(addresses(d).is_empty());

    ok(oxid(d, &["plan", "-out=p.plan"]));
    std::fs::write(d.join("m/data.txt"), "b").unwrap();
    let out = fails(oxid(d, &["apply", "p.plan"]));
    assert!(
        out.contains("data.txt (read by a function during plan) changed"),
        "{out}"
    );
    assert!(addresses(d).is_empty());

    // Applied as planned: the planned `plantimestamp()` is the one applied.
    ok(oxid(d, &["plan", "-out=p.plan"]));
    ok(oxid(d, &["apply", "p.plan"]));
    assert_eq!(addresses(d), ["module.m.null_resource.x"]);
}

/// `configuration.root_module.module_calls` in plan JSON, as `tofu show -json` writes it for
/// the same configuration (source, arguments, `count` / `for_each`, the child module with its
/// resources, provider keys, variables and calls).
#[test]
fn test_plan_json_module_calls_match_tofu() {
    let dir = tempfile::tempdir().unwrap();
    copy_dir(Path::new(NESTED), dir.path());
    ok(oxid(dir.path(), &["init"]));
    let out = ok(oxid(dir.path(), &["plan", "--json"]));
    let plan: serde_json::Value =
        serde_json::Deserializer::from_str(&out[out.find('{').unwrap()..])
            .into_iter()
            .next()
            .unwrap()
            .unwrap();
    let calls = &plan["configuration"]["root_module"]["module_calls"];
    assert_eq!(calls["app"]["source"], "./modules/app");
    assert_eq!(
        calls["app"]["for_each_expression"],
        serde_json::json!({"references": ["var.names"]})
    );
    assert_eq!(
        calls["app"]["expressions"]["name"],
        serde_json::json!({"references": ["each.key"]})
    );
    assert_eq!(
        calls["net"]["count_expression"],
        serde_json::json!({"constant_value": 2})
    );
    let app = &calls["app"]["module"];
    assert_eq!(app["resources"][0]["address"], "null_resource.a");
    assert_eq!(
        app["resources"][0]["provider_config_key"],
        "module.app:null"
    );
    assert_eq!(
        app["variables"]["name"],
        serde_json::json!({"required": true})
    );
    let leaf = &app["module_calls"]["leaf"];
    assert_eq!(leaf["source"], "../leaf");
    // The caller's configuration of the same provider, as tofu keys it.
    assert_eq!(
        leaf["module"]["resources"][0]["provider_config_key"],
        "module.app:null"
    );
    let providers = &plan["configuration"]["provider_config"];
    assert_eq!(providers["module.app:null"]["module_address"], "module.app");
    assert_eq!(providers["module.net:random"]["name"], "random");
}

/// A module `for_each` whose keys are known at plan but whose values are not: each instance's
/// `each.value` is evaluated again at apply, once what it reads is applied (T5's scopes held
/// the value as known when the graph was built), as `tofu apply` applies it.
#[test]
fn test_module_each_value_known_only_at_apply() {
    let dir = project(&[
        (
            "main.tf",
            r#"
resource "random_pet" "p" {}
module "m" {
  source   = "./mod"
  for_each = { a = random_pet.p.id }
  v        = each.value
}
output "v" { value = module.m["a"].v }
"#,
        ),
        (
            "mod/main.tf",
            "variable \"v\" {}\nresource \"null_resource\" \"r\" {\n  triggers = { v = var.v }\n}\noutput \"v\" { value = null_resource.r.triggers.v }\n",
        ),
    ]);
    let out = ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    let pet = query(
        dir.path(),
        "SELECT attributes_json FROM resources WHERE address = 'random_pet.p'",
    )[0]["attributes_json"]["id"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(out.contains(&format!("v = \"{pet}\"")), "{out}");
    no_changes(dir.path());
}

/// An explicit move comes before the implied one: `a[0]` goes where the `moved` block says,
/// not to `a` (which loses its `count`), as `tofu plan` plans it.
#[test]
fn test_explicit_moves_before_implied_ones() {
    let dir = project(&[(
        "main.tf",
        "resource \"null_resource\" \"a\" {\n  count = 1\n}\n",
    )]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    write(
        dir.path(),
        &[(
            "main.tf",
            "resource \"null_resource\" \"a\" {}\nresource \"null_resource\" \"b\" {}\nmoved {\n  from = null_resource.a[0]\n  to   = null_resource.b\n}\n",
        )],
    );
    let out = ok(oxid(dir.path(), &["plan"]));
    assert!(
        out.contains("# null_resource.a[0] has moved to null_resource.b"),
        "{out}"
    );
    assert_eq!(planned(&out), ["null_resource.a will be created"], "{out}");
    assert!(
        out.contains("Plan: 1 to add, 0 to change, 0 to destroy."),
        "{out}"
    );
}

// ─── Found by review ────────────────────────────────────────────────────────

/// A saved plan whose `for_each` read a file that changed since is refused before anything
/// changes: what `count` / `for_each` read while the graph is built is recorded too, and
/// apply refuses a graph whose instances differ from the plan's.
#[test]
fn test_saved_plan_refused_when_an_expansion_input_changed() {
    let dir = project(&[
        (
            "main.tf",
            "resource \"null_resource\" \"r\" {\n  for_each = toset(split(\",\", trimspace(file(\"list.txt\"))))\n}\n",
        ),
        ("list.txt", "a,b"),
    ]);
    let d = dir.path();
    let out = ok(oxid(d, &["plan", "-out=p.plan"]));
    assert!(out.contains("Plan: 2 to add"), "{out}");
    std::fs::write(d.join("list.txt"), "c,d,e").unwrap();
    let out = fails(oxid(d, &["apply", "p.plan"]));
    assert!(
        out.contains("list.txt (read by a function during plan) changed"),
        "{out}"
    );
    assert!(addresses(d).is_empty());
}

/// A targeted plan of a configuration whose module `for_each` waits for a data source keeps
/// that read in the plan, so its apply expands the module as the plan did (OpenTofu applies
/// it).
#[test]
fn test_targeted_plan_with_a_data_driven_expansion_applies() {
    let dir = project(&[
        (
            "main.tf",
            "data \"null_data_source\" \"d\" {\n  inputs = { a = \"x\" }\n}\nmodule \"m\" {\n  source   = \"./mod\"\n  for_each = data.null_data_source.d.outputs\n}\nresource \"null_resource\" \"other\" {}\n",
        ),
        ("mod/main.tf", "resource \"null_resource\" \"r\" {}\n"),
    ]);
    ok(oxid(
        dir.path(),
        &["plan", "-target=null_resource.other", "-out=p.plan"],
    ));
    ok(oxid(dir.path(), &["apply", "p.plan"]));
    assert_eq!(addresses(dir.path()), ["null_resource.other"]);
}

/// A data source and a resource of one type and name, both with `for_each` whose keys are
/// known and values not: each evaluates its own `for_each` again (the cache keys them apart).
#[test]
fn test_same_named_data_source_and_resource_for_each() {
    let dir = project(&[(
        "main.tf",
        r#"
resource "random_pet" "p" {}
resource "local_file" "f" {
  for_each = { a = random_pet.p.id }
  filename = "${path.module}/f-${each.key}.txt"
  content  = each.value
}
data "local_file" "f" {
  for_each = local_file.f
  filename = each.value.filename
}
output "c" { value = data.local_file.f["a"].content }
"#,
    )]);
    let out = ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    assert!(out.contains("c = \""), "{out}");
}

/// `moved` and `removed` blocks naming a resource or module call still declared are refused
/// even when it has no instances (`count = 0`), as OpenTofu refuses them.
#[test]
fn test_moved_and_removed_from_still_declared_without_instances() {
    let dir = project(&[("main.tf", "resource \"null_resource\" \"a\" {}\n")]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    for (src, want) in [
        (
            "resource \"null_resource\" \"a\" {\n  count = 0\n}\nresource \"null_resource\" \"b\" {}\nmoved {\n  from = null_resource.a\n  to   = null_resource.b\n}\n",
            "Moved object still exists",
        ),
        (
            "resource \"null_resource\" \"a\" {\n  count = 0\n}\nremoved {\n  from = null_resource.a\n  lifecycle { destroy = false }\n}\n",
            "Removed resource block still exists",
        ),
    ] {
        write(dir.path(), &[("main.tf", src)]);
        let out = fails(oxid(dir.path(), &["plan"]));
        assert!(out.contains(want), "{out}");
    }
    assert_eq!(addresses(dir.path()), ["null_resource.a"]);
}

/// The built-in provider's `terraform_data` plans and applies as OpenTofu's
/// `resource_data.go`: a create makes `id` and `output` unknown, apply sets `output` to `input`
/// and a UUID `id`, a changed `input` makes `output` unknown, a changed `triggers_replace`
/// replaces it, and an unchanged object plans as it is.
#[test]
fn test_builtin_terraform_data_plan_and_apply() {
    use oxid::executor::builtin_provider::{apply, plan};
    use oxid::executor::unknown::is_unknown;
    use serde_json::json;
    let t = "terraform_data";
    let new = json!({"id": null, "input": 1, "output": null, "triggers_replace": null});
    let planned = plan(t, None, Some(&new)).unwrap().planned_state.unwrap();
    // `output` an unknown of `input`'s type (T9), written with it.
    let unknown_number = oxid::cty::json::to_oxid_json(
        &oxid::cty::Value::unknown(oxid::cty::Type::Number),
        &oxid::cty::Type::Dynamic,
    )
    .unwrap()
    .0;
    assert!(is_unknown(&planned["id"]));
    assert_eq!(planned["output"], unknown_number);
    let applied = apply(t, Some(&planned)).unwrap().new_state.unwrap();
    assert_eq!(applied["output"], json!(1));
    assert_eq!(applied["id"].as_str().unwrap().len(), 36);
    let input = json!({"id": applied["id"], "input": 2, "output": 1, "triggers_replace": null});
    let p = plan(t, Some(&applied), Some(&input)).unwrap();
    assert!(p.requires_replace.is_empty());
    assert_eq!(p.planned_state.unwrap()["output"], unknown_number);
    let triggers = json!({"id": applied["id"], "input": 1, "output": 1, "triggers_replace": [1]});
    let p = plan(t, Some(&applied), Some(&triggers)).unwrap();
    assert_eq!(p.requires_replace, ["triggers_replace"]);
    let same = plan(t, Some(&applied), Some(&applied))
        .unwrap()
        .planned_state
        .unwrap();
    assert_eq!(same, applied);
}

// ─── Found by the second review ─────────────────────────────────────────────

/// A resource moved into the instance `[0]` of its module call, which gained `count`, as
/// `tofu plan` moves it (the `from` names the instance without a key, no longer declared).
#[test]
fn test_moved_into_a_counted_module_instance() {
    let dir = project(&[
        ("main.tf", "module \"a\" {\n  source = \"./m\"\n}\n"),
        ("m/main.tf", "resource \"null_resource\" \"x\" {}\n"),
    ]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    write(
        dir.path(),
        &[(
            "main.tf",
            "module \"a\" {\n  source = \"./m\"\n  count  = 1\n}\nmoved {\n  from = module.a.null_resource.x\n  to   = module.a[0].null_resource.x\n}\n",
        )],
    );
    let out = ok(oxid(dir.path(), &["plan"]));
    assert!(
        out.contains("# module.a.null_resource.x has moved to module.a[0].null_resource.x"),
        "{out}"
    );
    assert!(
        out.contains("Plan: 0 to add, 0 to change, 0 to destroy."),
        "{out}"
    );
}

/// A targeted plan that leaves out an end of a move (explicit or implied) is refused with
/// OpenTofu's error and the targets to add; one covering it plans the move.
#[test]
fn test_targeted_plan_refused_when_a_move_is_left_out() {
    let dir = project(&[(
        "main.tf",
        "resource \"null_resource\" \"a\" {}\nresource \"null_resource\" \"b\" {}\nresource \"null_resource\" \"x\" {}\n",
    )]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    write(
        dir.path(),
        &[(
            "main.tf",
            "resource \"null_resource\" \"a\" {}\nresource \"null_resource\" \"c\" {}\nmoved {\n  from = null_resource.b\n  to   = null_resource.c\n}\nresource \"null_resource\" \"x\" {\n  count = 1\n}\n",
        )],
    );
    let out = fails(oxid(dir.path(), &["plan", "-target=null_resource.a"]));
    assert!(
        out.contains("Moved resource instances excluded by targeting"),
        "{out}"
    );
    for t in ["null_resource.b", "null_resource.c", "null_resource.x"] {
        assert!(out.contains(&format!("-target=\"{t}\"")), "{t}: {out}");
    }
    let out = ok(oxid(
        dir.path(),
        &[
            "plan",
            "-target=null_resource.b",
            "-target=null_resource.c",
            "-target=null_resource.x",
        ],
    ));
    assert!(
        out.contains("# null_resource.b has moved to null_resource.c"),
        "{out}"
    );
}

/// A destroy only forgets what a `removed` block without `destroy = true` names: the object
/// stays, its row goes, with a `forget` history row.
#[test]
fn test_destroy_forgets_what_removed_blocks_name() {
    let dir = project(&[(
        "main.tf",
        "resource \"null_resource\" \"a\" {}\nresource \"null_resource\" \"b\" {}\n",
    )]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    write(
        dir.path(),
        &[(
            "main.tf",
            "resource \"null_resource\" \"b\" {}\nremoved {\n  from = null_resource.a\n  lifecycle { destroy = false }\n}\n",
        )],
    );
    let out = ok(oxid(dir.path(), &["plan", "-destroy"]));
    assert!(
        out.contains("null_resource.a will be removed from the state but will not be destroyed"),
        "{out}"
    );
    let out = ok(oxid(dir.path(), &["destroy", "-auto-approve"]));
    assert!(out.contains("1 destroyed, 1 forgotten"), "{out}");
    assert!(addresses(dir.path()).is_empty());
    let history = query(
        dir.path(),
        "SELECT action FROM resource_history WHERE address = 'null_resource.a' ORDER BY captured_at DESC",
    );
    assert_eq!(history[0]["action"], "forget");
}

/// Two `moved` blocks in different modules moving to one address are ambiguous, as in
/// OpenTofu.
#[test]
fn test_moves_to_one_address_from_two_modules_are_ambiguous() {
    let dir = project(&[
        (
            "main.tf",
            "resource \"null_resource\" \"r\" {}\nmodule \"m\" {\n  source = \"./m\"\n}\n",
        ),
        ("m/main.tf", "resource \"null_resource\" \"x\" {}\n"),
    ]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    write(
        dir.path(),
        &[
            (
                "main.tf",
                "module \"m\" {\n  source = \"./m\"\n}\nmoved {\n  from = null_resource.r\n  to   = module.m.null_resource.y\n}\n",
            ),
            (
                "m/main.tf",
                "resource \"null_resource\" \"y\" {}\nmoved {\n  from = null_resource.x\n  to   = null_resource.y\n}\n",
            ),
        ],
    );
    let out = fails(oxid(dir.path(), &["plan"]));
    assert!(out.contains("Ambiguous move statements"), "{out}");
}
