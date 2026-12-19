//! `count` and `for_each` that read a managed resource's planned value (design 0005), through
//! the CLI against the real hashicorp/null, random and time providers and the built-in
//! `terraform_data` (downloaded on first use, so these tests need network access).
//!
//! Expected plans were taken from `tofu plan` / `tofu apply` (OpenTofu 1.11.5) on the same
//! configurations; their human plans and plan JSON matched oxid's.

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

/// A project directory holding `files`, initialized.
fn project(files: &[(&str, &str)]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for (name, src) in files {
        let p = dir.path().join(name);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, src).unwrap();
    }
    ok(oxid(dir.path(), &["init"]));
    dir
}

/// Addresses in state, sorted.
fn addresses(dir: &Path) -> Vec<String> {
    let o = oxid(
        dir,
        &["query", "SELECT address FROM resources", "-f", "json"],
    );
    let stdout = String::from_utf8_lossy(&o.stdout).to_string();
    ok(o);
    let rows: Vec<serde_json::Value> = match stdout.find('[') {
        Some(start) => serde_json::from_str(stdout[start..].trim()).unwrap(),
        None => Vec::new(),
    };
    let mut a: Vec<String> = rows
        .iter()
        .map(|r| r["address"].as_str().unwrap().to_string())
        .collect();
    a.sort();
    a
}

/// The `# <address> ...` headers of a plan, sorted.
fn planned(out: &str) -> Vec<String> {
    let mut v: Vec<String> = out
        .lines()
        .filter_map(|l| l.trim().strip_prefix("# "))
        .filter(|l| l.contains(" will be ") || l.contains(" must be ") || l.contains(" moved "))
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

const KNOWN: &str = r#"
resource "time_sleep" "s" {
  create_duration = "1s"
  triggers        = { n = "2" }
}
resource "null_resource" "c" {
  count    = tonumber(time_sleep.s.triggers["n"])
  triggers = { i = count.index }
}
resource "null_resource" "a" {
  triggers = { v = "x" }
}
resource "null_resource" "b" {
  count = null_resource.a.triggers["v"] == null ? 0 : 1
}
"#;

/// The root form of eks's node groups: planned, applied, planned again with no changes, and a
/// trigger change replanned to one more instance through a saved plan, as `tofu` does.
#[test]
fn test_count_over_a_planned_attribute() {
    let dir = project(&[("main.tf", KNOWN)]);
    let out = ok(oxid(dir.path(), &["plan"]));
    assert_eq!(
        planned(&out),
        [
            "null_resource.a will be created",
            "null_resource.b[0] will be created",
            "null_resource.c[0] will be created",
            "null_resource.c[1] will be created",
            "time_sleep.s will be created",
        ]
    );
    // Planned once, while expanding: the plan's walk reuses it.
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    let out = ok(oxid(dir.path(), &["plan"]));
    assert!(out.contains("No changes."), "{out}");
    assert_eq!(
        out.matches("time_sleep.s: Refreshing state").count(),
        1,
        "{out}"
    );

    let config = KNOWN.replace(r#"n = "2""#, r#"n = "3""#);
    std::fs::write(dir.path().join("main.tf"), config).unwrap();
    let out = ok(oxid(dir.path(), &["plan", "-out=p"]));
    assert_eq!(
        planned(&out),
        [
            "null_resource.c[2] will be created",
            "time_sleep.s must be replaced",
        ]
    );
    ok(oxid(dir.path(), &["apply", "p"]));
    assert_eq!(
        addresses(dir.path()),
        [
            "null_resource.a",
            "null_resource.b[0]",
            "null_resource.c[0]",
            "null_resource.c[1]",
            "null_resource.c[2]",
            "time_sleep.s",
        ]
    );
    no_changes(dir.path());

    // Moved: planned again from the moved object, expanding as before (`tofu plan`: only the
    // move).
    let config = KNOWN
        .replace(r#"n = "2""#, r#"n = "3""#)
        .replace(r#""time_sleep" "s""#, r#""time_sleep" "t""#)
        .replace("time_sleep.s.triggers", "time_sleep.t.triggers")
        + "moved {\n  from = time_sleep.s\n  to   = time_sleep.t\n}\n";
    std::fs::write(dir.path().join("main.tf"), config).unwrap();
    let out = ok(oxid(dir.path(), &["plan", "-out=p"]));
    assert_eq!(planned(&out), ["time_sleep.s has moved to time_sleep.t"]);
    ok(oxid(dir.path(), &["apply", "p"]));
    no_changes(dir.path());

    // Destroy expands from state.
    let out = ok(oxid(dir.path(), &["plan", "-destroy"]));
    assert!(out.contains("6 to destroy"), "{out}");
    ok(oxid(dir.path(), &["destroy", "-auto-approve"]));
    assert!(addresses(dir.path()).is_empty());
}

/// A targeted plan that leaves out the resource an expansion read: apply of the saved plan
/// expands from the value the plan stored, as the plan did (`tofu`: only `null_resource.a`).
#[test]
fn test_targeted_plan_leaving_out_the_resource_read() {
    let dir = project(&[("main.tf", KNOWN)]);
    let out = ok(oxid(
        dir.path(),
        &["plan", "-target=null_resource.a", "-out=p"],
    ));
    assert_eq!(planned(&out), ["null_resource.a will be created"]);
    ok(oxid(dir.path(), &["apply", "p"]));
    assert_eq!(addresses(dir.path()), ["null_resource.a"]);
    let out = ok(oxid(
        dir.path(),
        &["plan", "-target=null_resource.c[1]", "-out=p"],
    ));
    assert_eq!(
        planned(&out),
        [
            "null_resource.c[1] will be created",
            "time_sleep.s will be created",
        ]
    );
    ok(oxid(dir.path(), &["apply", "p"]));
    let out = ok(oxid(dir.path(), &["plan"]));
    assert_eq!(
        planned(&out),
        [
            "null_resource.b[0] will be created",
            "null_resource.c[0] will be created",
        ]
    );
}

/// A module call's `count`, a data source's `count` (eks's `data.aws_eks_cluster_versions`)
/// and a chain of two expansions, each over planned values, as `tofu plan` expands them.
#[test]
fn test_module_data_source_and_chained_expansions() {
    let dir = project(&[
        (
            "main.tf",
            r#"
resource "time_sleep" "this" {
  create_duration = "1s"
  triggers        = { kubernetes_version = "1.33" }
}
data "null_data_source" "v" {
  count  = time_sleep.this.triggers["kubernetes_version"] == null ? 1 : 0
  inputs = { a = "b" }
}
resource "random_pet" "p" {
  keepers = { size = "2" }
}
module "m" {
  source = "./m"
  count  = tonumber(random_pet.p.keepers["size"])
  v      = "x${count.index}"
}
resource "terraform_data" "a" {
  input = 2
}
resource "terraform_data" "b" {
  count = terraform_data.a.input
  input = count.index + 1
}
resource "null_resource" "c" {
  for_each = { for i in range(sum(terraform_data.b[*].input)) : "k${i}" => i + length(data.null_data_source.v) }
}
"#,
        ),
        (
            "m/main.tf",
            r#"variable "v" {}
resource "null_resource" "r" { triggers = { v = var.v } }
"#,
        ),
    ]);
    let out = ok(oxid(dir.path(), &["plan", "-out=p"]));
    assert_eq!(
        planned(&out),
        [
            "module.m[0].null_resource.r will be created",
            "module.m[1].null_resource.r will be created",
            "null_resource.c[\"k0\"] will be created",
            "null_resource.c[\"k1\"] will be created",
            "null_resource.c[\"k2\"] will be created",
            "random_pet.p will be created",
            "terraform_data.a will be created",
            "terraform_data.b[0] will be created",
            "terraform_data.b[1] will be created",
            "time_sleep.this will be created",
        ]
    );
    ok(oxid(dir.path(), &["apply", "p"]));
    no_changes(dir.path());
}

/// A data source over `for_each` elements holding an unknown value is read at plan when it
/// reads only their known parts, as `tofu plan` reads it.
#[test]
fn test_data_source_reading_known_parts_of_an_element_is_read_at_plan() {
    let dir = project(&[(
        "main.tf",
        r#"
resource "null_resource" "a" {}
locals { m = { x = { name = "known", other = null_resource.a.id } } }
data "null_data_source" "d" {
  for_each = local.m
  inputs   = { k = each.value.name }
}
"#,
    )]);
    let out = ok(oxid(dir.path(), &["plan"]));
    assert!(
        out.contains("data.null_data_source.d[\"x\"]: Read complete"),
        "{out}"
    );
    assert_eq!(planned(&out), ["null_resource.a will be created"], "{out}");
}

/// What reads an expansion still waiting is planned once it has expanded, not as empty: `a`
/// reads `p`, whose `count` waits for `q` (`tofu plan`: `a.input = 3`, 8 to add).
#[test]
fn test_what_reads_a_waiting_expansion_is_planned_after_it() {
    let dir = project(&[(
        "main.tf",
        r#"
resource "terraform_data" "q" {
  input = 3
}
resource "terraform_data" "p" {
  count = terraform_data.q.input
}
resource "terraform_data" "a" {
  input = length(terraform_data.p)
}
resource "terraform_data" "c" {
  count = terraform_data.a.input
}
"#,
    )]);
    let out = ok(oxid(dir.path(), &["plan"]));
    assert!(out.contains("Plan: 8 to add"), "{out}");
    assert!(out.contains("terraform_data.c[2] will be created"), "{out}");
}

/// A resource read to expand that a `moved` block renames is planned from the moved object,
/// and so is what reads it (`tofu plan`: the move, `b.input.o = 2`, `c[0..1]`, `e[0..1]`).
#[test]
fn test_expansion_over_a_moved_resource() {
    let dir = project(&[(
        "main.tf",
        "resource \"terraform_data\" \"old\" {\n  input = 2\n}\n",
    )]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    std::fs::write(
        dir.path().join("main.tf"),
        r#"
resource "terraform_data" "new" {
  input = 2
}
moved {
  from = terraform_data.old
  to   = terraform_data.new
}
resource "terraform_data" "b" {
  input = { n = 2, o = terraform_data.new.output }
}
resource "terraform_data" "c" {
  count = terraform_data.b.input.n
}
resource "terraform_data" "d" {
  input = terraform_data.new.output
}
resource "terraform_data" "e" {
  count = terraform_data.d.input
}
"#,
    )
    .unwrap();
    let out = ok(oxid(dir.path(), &["plan", "-out=p"]));
    assert_eq!(
        planned(&out),
        [
            "terraform_data.b will be created",
            "terraform_data.c[0] will be created",
            "terraform_data.c[1] will be created",
            "terraform_data.d will be created",
            "terraform_data.e[0] will be created",
            "terraform_data.e[1] will be created",
            "terraform_data.old has moved to terraform_data.new",
        ]
    );
    assert!(out.contains("+ o = 2"), "{out}");
    ok(oxid(dir.path(), &["apply", "p"]));
    no_changes(dir.path());
}

/// Moves to another type into what a `count` reads, and one into an instance of a `count`
/// still waiting next to a rename (`tofu plan`: the three moves, `c[0]` and `p[1]` created).
#[test]
fn test_expansion_over_resources_moved_across_types() {
    let dir = project(&[(
        "main.tf",
        "resource \"null_resource\" \"x\" {}\nresource \"null_resource\" \"n\" {}\n\
         resource \"terraform_data\" \"old\" {}\n",
    )]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    std::fs::write(
        dir.path().join("main.tf"),
        r#"
moved {
  from = null_resource.x
  to   = terraform_data.x
}
resource "terraform_data" "x" {}
resource "terraform_data" "c" {
  count = length(terraform_data.x.id) > 0 ? 1 : 0
}
moved {
  from = terraform_data.old
  to   = terraform_data.s
}
moved {
  from = null_resource.n
  to   = terraform_data.p[0]
}
resource "terraform_data" "s" {}
resource "terraform_data" "p" {
  count = length(terraform_data.s.id) > 0 ? 2 : 0
}
"#,
    )
    .unwrap();
    let out = ok(oxid(dir.path(), &["plan", "-out=p"]));
    assert_eq!(
        planned(&out),
        [
            "null_resource.n has moved to terraform_data.p[0]",
            "null_resource.x has moved to terraform_data.x",
            "terraform_data.c[0] will be created",
            "terraform_data.old has moved to terraform_data.s",
            "terraform_data.p[1] will be created",
        ]
    );
    ok(oxid(dir.path(), &["apply", "p"]));
    no_changes(dir.path());
}

/// A planned value not known until apply is still refused, with OpenTofu's summary.
#[test]
fn test_unknown_planned_values_are_refused() {
    let dir = project(&[(
        "main.tf",
        r#"
resource "random_id" "x" {
  byte_length = 2
}
resource "null_resource" "c" {
  count = length(random_id.x.hex)
}
"#,
    )]);
    let out = fails(oxid(dir.path(), &["plan"]));
    assert!(
        out.contains(
            "null_resource.c: Invalid count argument: the \"count\" value depends on resource \
             attributes that cannot be determined until apply"
        ),
        "{out}"
    );
    std::fs::write(
        dir.path().join("main.tf"),
        r#"
resource "random_id" "x" {
  byte_length = 2
}
resource "null_resource" "c" {
  for_each = toset([random_id.x.hex])
}
"#,
    )
    .unwrap();
    let out = fails(oxid(dir.path(), &["plan"]));
    assert!(
        out.contains(
            "null_resource.c: Invalid for_each argument: the \"for_each\" set includes values \
             derived from resource attributes that cannot be determined until apply"
        ),
        "{out}"
    );
}
