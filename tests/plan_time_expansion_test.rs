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

/// A string template with an unknown part is never null (hclsyntax refines it), so comparing
/// it with null is known: OpenTofu 1.11.5 plans `b[0]` and shows `is_null = false`.
#[test]
fn test_unknown_template_is_known_not_null() {
    let dir = project(&[(
        "main.tf",
        r#"
resource "terraform_data" "a" {}
locals { t = "projects/${terraform_data.a.id}" }
output "is_null" { value = local.t == null }
output "not_null" { value = null != local.t }
output "same" { value = local.t == "projects/x" }
resource "terraform_data" "b" {
  count = local.t == null ? 0 : 1
}
"#,
    )]);
    let out = ok(oxid(dir.path(), &["plan"]));
    assert_eq!(
        planned(&out),
        [
            "terraform_data.a will be created",
            "terraform_data.b[0] will be created"
        ]
    );
    assert!(out.contains("+ is_null  = false"), "{out}");
    assert!(out.contains("+ not_null = true"), "{out}");
    assert!(out.contains("+ same     = (known after apply)"), "{out}");
}

/// `depends_on` on a module call waits for everything OpenTofu's close node of that call
/// waits for: its instances, and what its arguments, `count`, `for_each` and `depends_on`
/// read, even with no instances (QA N1, avm-res-storage-storageaccount). `tofu plan` on this
/// configuration reads every data source during apply except `m_literal`'s.
#[test]
fn test_depends_on_a_module_waits_for_what_its_call_reads() {
    let b = r#"
variable "id" {}
resource "null_resource" "a" { triggers = { id = var.id } }
"#;
    let child = r#"
data "null_data_source" "d" { inputs = { k = "known" } }
output "k" { value = data.null_data_source.d.outputs["k"] }
"#;
    let outer = r#"
variable "id" {}
module "b" {
  source = "../b"
  count  = 0
  id     = var.id
}
"#;
    let root = r#"
resource "null_resource" "root" {}
locals { l = null_resource.root.id }
module "zero" {
  source = "./b"
  count  = 0
  id     = null_resource.root.id
}
module "none" {
  source   = "./b"
  for_each = {}
  id       = null_resource.root.id
}
module "unused" {
  source = "./unused"
  id     = null_resource.root.id
}
module "via_local" {
  source = "./b"
  count  = 0
  id     = local.l
}
module "outer" {
  source = "./outer"
  id     = null_resource.root.id
}
module "call_dep" {
  source     = "./unused"
  count      = 0
  id         = "x"
  depends_on = [null_resource.root]
}
module "literal" {
  source = "./b"
  count  = 0
  id     = "x"
}
module "m_zero" {
  source     = "./child"
  depends_on = [module.zero]
}
module "m_none" {
  source     = "./child"
  depends_on = [module.none]
}
module "m_unused" {
  source     = "./child"
  depends_on = [module.unused]
}
module "m_via_local" {
  source     = "./child"
  depends_on = [module.via_local]
}
module "m_outer" {
  source     = "./child"
  depends_on = [module.outer]
}
module "m_call_dep" {
  source     = "./child"
  depends_on = [module.call_dep]
}
module "m_literal" {
  source     = "./child"
  depends_on = [module.literal]
}
module "w" {
  source     = "./wrap"
  depends_on = [module.zero]
}
data "null_data_source" "own" {
  inputs     = { k = "known" }
  depends_on = [module.zero]
}
output "o" { value = module.m_zero.k }
"#;
    let dir = project(&[
        ("b/main.tf", b),
        ("child/main.tf", child),
        ("outer/main.tf", outer),
        (
            "unused/main.tf",
            "variable \"id\" {}\noutput \"x\" { value = \"y\" }\n",
        ),
        ("wrap/main.tf", "module \"m\" { source = \"../child\" }\n"),
        ("main.tf", root),
    ]);
    let out = ok(oxid(dir.path(), &["plan"]));
    let read = |a: &str| format!("{a} will be read during apply");
    assert_eq!(
        planned(&out),
        [
            read("data.null_data_source.own"),
            read("module.m_call_dep.data.null_data_source.d"),
            read("module.m_none.data.null_data_source.d"),
            read("module.m_outer.data.null_data_source.d"),
            read("module.m_unused.data.null_data_source.d"),
            read("module.m_via_local.data.null_data_source.d"),
            read("module.m_zero.data.null_data_source.d"),
            read("module.w.module.m.data.null_data_source.d"),
            "null_resource.root will be created".to_string(),
        ],
        "{out}"
    );
    assert!(
        out.contains("module.m_literal.data.null_data_source.d: Read complete"),
        "{out}"
    );
    assert!(out.contains("+ o = (known after apply)"), "{out}");
}

/// What a `depends_on` on a module call waits for is transitive, as OpenTofu's resource
/// ancestors of the call's close node: a call argument reaching the pending resource only
/// through a data source (one that names it, read at apply, or one through a local, read at
/// plan), and a call with no instances under a call whose `count` reads it. `tofu plan` on
/// this configuration reads every data source during apply but `via_local`.
#[test]
fn test_depends_on_a_module_waits_for_every_resource_before_it() {
    let b = r#"
variable "id" {}
resource "null_resource" "a" { triggers = { id = var.id } }
"#;
    let child = r#"
data "null_data_source" "d" { inputs = { k = "known" } }
output "k" { value = data.null_data_source.d.outputs["k"] }
"#;
    let p = r#"
module "b" {
  source = "../b"
  count  = 0
  id     = "x"
}
module "m" {
  source     = "../child"
  depends_on = [module.b]
}
"#;
    let root = r#"
resource "null_resource" "root" { triggers = { a = "1" } }
locals { l = null_resource.root.triggers["a"] }
data "null_data_source" "direct" { inputs = { v = null_resource.root.triggers["a"] } }
module "b_direct" {
  source = "./b"
  count  = 0
  id     = data.null_data_source.direct.outputs["v"]
}
module "m_direct" {
  source     = "./child"
  depends_on = [module.b_direct]
}
data "null_data_source" "via_local" { inputs = { v = local.l } }
module "b_via_local" {
  source = "./b"
  count  = 0
  id     = data.null_data_source.via_local.outputs["v"]
}
module "m_via_local" {
  source     = "./child"
  depends_on = [module.b_via_local]
}
module "p" {
  source = "./p"
  count  = length(null_resource.root.triggers)
}
"#;
    let dir = project(&[
        ("b/main.tf", b),
        ("child/main.tf", child),
        ("p/main.tf", p),
        ("main.tf", root),
    ]);
    let out = ok(oxid(dir.path(), &["plan"]));
    let read = |a: &str| format!("{a} will be read during apply");
    assert_eq!(
        planned(&out),
        [
            read("data.null_data_source.direct"),
            read("module.m_direct.data.null_data_source.d"),
            read("module.m_via_local.data.null_data_source.d"),
            read("module.p[0].module.m.data.null_data_source.d"),
            "null_resource.root will be created".to_string(),
        ],
        "{out}"
    );
    assert!(
        out.contains("data.null_data_source.via_local: Read complete"),
        "{out}"
    );
}

/// The kinds of `depends_on` entry, as OpenTofu defers a data source's read for them: a
/// resource counts with all its instances (`r[0]` exists, `r[1]` is new); a module call,
/// one of its outputs, a variable or a local counts every resource before it, a module's
/// variable and local also what its call's `count` reads; an instance of a module call
/// (`module.cr[0]`, `module.uk[0].o`) counts nothing. `tofu plan` on this configuration, with
/// `r[0]` and `keep` in state, gives the reads asserted.
#[test]
fn test_depends_on_kinds_defer_reads_as_opentofu() {
    let b = r#"
variable "id" {}
resource "null_resource" "a" { triggers = { id = var.id } }
"#;
    let child = r#"
data "null_data_source" "d" { inputs = { k = "known" } }
output "k" { value = data.null_data_source.d.outputs["k"] }
"#;
    let dep = r#"
variable "dep" {}
data "null_data_source" "d" {
  inputs     = { k = "known" }
  depends_on = [var.dep]
}
"#;
    let loc = r#"
locals { l = "const" }
data "null_data_source" "d" {
  inputs     = { k = "known" }
  depends_on = [local.l]
}
"#;
    let out_module = r#"
variable "id" {}
output "o" { value = var.id }
output "c" { value = "const" }
"#;
    let dir = project(&[(
        "main.tf",
        "resource \"null_resource\" \"r\" { count = 1 }\nresource \"null_resource\" \"keep\" {}\n",
    )]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    for (name, src) in [
        ("b/main.tf", b),
        ("child/main.tf", child),
        ("dep/main.tf", dep),
        ("loc/main.tf", loc),
        ("out/main.tf", out_module),
    ] {
        let p = dir.path().join(name);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, src).unwrap();
    }
    let root = r#"
resource "null_resource" "root" { triggers = { a = "1" } }
resource "null_resource" "r" { count = 2 }
resource "null_resource" "keep" {}
module "zero" {
  source = "./b"
  count  = 0
  id     = null_resource.root.id
}
locals { l_mod = module.zero }
data "null_data_source" "on_local_mod" {
  inputs     = { k = "known" }
  depends_on = [local.l_mod]
}
module "dep_cnt" {
  source = "./dep"
  count  = length(null_resource.root.triggers)
  dep    = "c"
}
module "loc_cnt" {
  source = "./loc"
  count  = length(null_resource.root.triggers)
}
module "loc_plain" { source = "./loc" }
module "b0" {
  source = "./b"
  count  = 0
  id     = null_resource.r[0].id
}
module "m_b0" {
  source     = "./child"
  depends_on = [module.b0]
}
data "null_data_source" "on_r0" {
  inputs     = { k = "known" }
  depends_on = [null_resource.r[0]]
}
data "null_data_source" "named_r0" { inputs = { k = null_resource.r[0].id } }
module "cr" {
  source = "./b"
  count  = 1
  id     = "x"
}
data "null_data_source" "on_cr0" {
  inputs     = { k = "known" }
  depends_on = [module.cr[0]]
}
data "null_data_source" "on_cr" {
  inputs     = { k = "known" }
  depends_on = [module.cr]
}
module "u" {
  source = "./out"
  id     = null_resource.root.id
}
data "null_data_source" "on_u_o" {
  inputs     = { k = "known" }
  depends_on = [module.u.o]
}
data "null_data_source" "on_u_c" {
  inputs     = { k = "known" }
  depends_on = [module.u.c]
}
module "uk" {
  source = "./out"
  count  = 1
  id     = null_resource.root.id
}
data "null_data_source" "on_uk0_o" {
  inputs     = { k = "known" }
  depends_on = [module.uk[0].o]
}
data "null_data_source" "on_keep" {
  inputs     = { k = "known" }
  depends_on = [null_resource.keep]
}
"#;
    std::fs::write(dir.path().join("main.tf"), root).unwrap();
    ok(oxid(dir.path(), &["init"]));
    let out = ok(oxid(dir.path(), &["plan"]));
    let read = |a: &str| format!("{a} will be read during apply");
    let created = |a: &str| format!("{a} will be created");
    assert_eq!(
        planned(&out),
        [
            read("data.null_data_source.named_r0"),
            read("data.null_data_source.on_cr"),
            read("data.null_data_source.on_local_mod"),
            read("data.null_data_source.on_r0"),
            read("data.null_data_source.on_u_o"),
            created("module.cr[0].null_resource.a"),
            read("module.dep_cnt[0].data.null_data_source.d"),
            read("module.loc_cnt[0].data.null_data_source.d"),
            read("module.m_b0.data.null_data_source.d"),
            created("null_resource.r[1]"),
            created("null_resource.root"),
        ],
        "{out}"
    );
    for at_plan in [
        "data.null_data_source.on_cr0",
        "data.null_data_source.on_keep",
        "data.null_data_source.on_u_c",
        "data.null_data_source.on_uk0_o",
        "module.loc_plain.data.null_data_source.d",
    ] {
        assert!(out.contains(&format!("{at_plan}: Read complete")), "{out}");
    }
}

/// A call's `depends_on` on one instance of another call (`module.y[0]`) counts when it is
/// reached through what is before the module (a variable's `depends_on`, a call's close),
/// not for a data source that only inherits it. `tofu plan` (OpenTofu 1.11.5) on this
/// configuration:
///
/// ```text
///   # data.null_data_source.on_x will be read during apply
///   # module.m.data.null_data_source.d will be read during apply
///   # module.p.module.m.data.null_data_source.d will be read during apply
///   # module.y[0].null_resource.a will be created
/// module.m.data.null_data_source.plain: Read complete after 0s [id=static]
/// module.x.data.null_data_source.d: Read complete after 0s [id=static]
/// ```
#[test]
fn test_depends_on_a_module_instance_counts_through_what_is_before_it() {
    let dep = r#"
variable "dep" {}
data "null_data_source" "d" {
  inputs     = { k = "known" }
  depends_on = [var.dep]
}
data "null_data_source" "plain" { inputs = { k = "known" } }
"#;
    let p = r#"
module "b" {
  source = "../b"
  count  = 0
}
module "m" {
  source     = "../child"
  depends_on = [module.b]
}
"#;
    let root = r#"
module "y" {
  source = "./b"
  count  = 1
}
module "m" {
  source     = "./dep"
  dep        = "c"
  depends_on = [module.y[0]]
}
module "x" {
  source     = "./child"
  depends_on = [module.y[0]]
}
data "null_data_source" "on_x" {
  inputs     = { k = "known" }
  depends_on = [module.x]
}
module "p" {
  source     = "./p"
  depends_on = [module.y[0]]
}
"#;
    let dir = project(&[
        ("b/main.tf", "resource \"null_resource\" \"a\" {}\n"),
        (
            "child/main.tf",
            "data \"null_data_source\" \"d\" { inputs = { k = \"known\" } }\n",
        ),
        ("dep/main.tf", dep),
        ("p/main.tf", p),
        ("main.tf", root),
    ]);
    let out = ok(oxid(dir.path(), &["plan"]));
    let read = |a: &str| format!("{a} will be read during apply");
    assert_eq!(
        planned(&out),
        [
            read("data.null_data_source.on_x"),
            read("module.m.data.null_data_source.d"),
            read("module.p.module.m.data.null_data_source.d"),
            "module.y[0].null_resource.a will be created".to_string(),
        ],
        "{out}"
    );
    for at_plan in [
        "module.m.data.null_data_source.plain",
        "module.x.data.null_data_source.d",
    ] {
        assert!(out.contains(&format!("{at_plan}: Read complete")), "{out}");
    }
}

/// A call's `depends_on` on one instance of a resource counts nothing, on the whole
/// resource it counts it; a data source's own `depends_on` on one instance counts the
/// resource (QA cold review 6). `tofu plan` (OpenTofu 1.11.5):
///
/// ```text
///   # data.null_data_source.own will be read during apply
///   # module.cr.data.null_data_source.plain will be read during apply
///   # null_resource.cnt[0] will be created
///   # null_resource.cnt[1] will be created
/// Plan: 2 to add, 0 to change, 0 to destroy.
/// module.ci.data.null_data_source.plain: Read complete after 0s [id=static]
/// ```
#[test]
fn test_call_depends_on_a_resource_instance_counts_nothing() {
    let dir = project(&[
        (
            "child/main.tf",
            "data \"null_data_source\" \"plain\" { inputs = { k = \"known\" } }\n",
        ),
        (
            "main.tf",
            r#"
resource "null_resource" "cnt" { count = 2 }
module "ci" {
  source     = "./child"
  depends_on = [null_resource.cnt[0]]
}
module "cr" {
  source     = "./child"
  depends_on = [null_resource.cnt]
}
data "null_data_source" "own" {
  inputs     = { k = "known" }
  depends_on = [null_resource.cnt[0]]
}
"#,
        ),
    ]);
    let out = ok(oxid(dir.path(), &["plan"]));
    assert_eq!(
        planned(&out),
        [
            "data.null_data_source.own will be read during apply",
            "module.cr.data.null_data_source.plain will be read during apply",
            "null_resource.cnt[0] will be created",
            "null_resource.cnt[1] will be created",
        ],
        "{out}"
    );
    assert!(
        out.contains("module.ci.data.null_data_source.plain: Read complete"),
        "{out}"
    );
}

/// A call's `depends_on` on a resource counts that resource and every resource before it
/// (OpenTofu's `parentModuleDependsOn`); a data source's own `depends_on` on it counts only
/// it. `x` is in state and unchanged, ordered after a new `p`. `tofu plan` (OpenTofu 1.11.5)
/// on this configuration, with `x` in state:
///
/// ```text
///   # module.q.data.null_data_source.d will be read during apply
///   # null_resource.p will be created
/// data.null_data_source.own_x: Read complete after 0s [id=static]
/// ```
#[test]
fn test_call_depends_on_a_resource_counts_what_is_before_it() {
    let dir = project(&[("main.tf", "resource \"null_resource\" \"x\" {}\n")]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    std::fs::create_dir_all(dir.path().join("child")).unwrap();
    std::fs::write(
        dir.path().join("child/main.tf"),
        "data \"null_data_source\" \"d\" { inputs = { k = \"known\" } }\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("main.tf"),
        r#"
resource "null_resource" "p" {}
resource "null_resource" "x" { depends_on = [null_resource.p] }
module "q" {
  source     = "./child"
  depends_on = [null_resource.x]
}
data "null_data_source" "own_x" {
  inputs     = { k = "known" }
  depends_on = [null_resource.x]
}
"#,
    )
    .unwrap();
    ok(oxid(dir.path(), &["init"]));
    let out = ok(oxid(dir.path(), &["plan"]));
    assert_eq!(
        planned(&out),
        [
            "module.q.data.null_data_source.d will be read during apply",
            "null_resource.p will be created",
        ],
        "{out}"
    );
    assert!(
        out.contains("data.null_data_source.own_x: Read complete"),
        "{out}"
    );
}

/// Data sources referencing resources and one another plan (QA cold review 5: an ordering
/// edge between data sources made this a cycle). `tofu plan` (OpenTofu 1.11.5):
///
/// ```text
///   # data.null_data_source.a1 will be read during apply
///   # data.null_data_source.b3 will be read during apply
///   # data.null_data_source.c5 will be read during apply
///   # data.null_data_source.d7 will be read during apply
///   # null_resource.a will be created
///   # null_resource.b will be created
/// Plan: 2 to add, 0 to change, 0 to destroy.
/// ```
#[test]
fn test_data_sources_referencing_one_another_plan() {
    let dir = project(&[(
        "main.tf",
        r#"
resource "null_resource" "a" {}
resource "null_resource" "b" {}
data "null_data_source" "a1" {
  inputs = { r = null_resource.a.id, x = data.null_data_source.d7.outputs["r"] }
}
data "null_data_source" "b3" {
  inputs = { r = null_resource.b.id, x = data.null_data_source.c5.outputs["r"] }
}
data "null_data_source" "c5" { inputs = { r = null_resource.a.id } }
data "null_data_source" "d7" { inputs = { r = null_resource.b.id } }
"#,
    )]);
    let out = ok(oxid(dir.path(), &["plan"]));
    let read = |a: &str| format!("data.null_data_source.{a} will be read during apply");
    assert_eq!(
        planned(&out),
        [
            read("a1"),
            read("b3"),
            read("c5"),
            read("d7"),
            "null_resource.a will be created".to_string(),
            "null_resource.b will be created".to_string(),
        ],
        "{out}"
    );
}

/// What a data source waits for does not reach other data sources: `-target` of a
/// resource reading `d5` (which names `a`) plans only `a`, `d5` and it, not `z`, which
/// another data source naming `a` reads (QA cold review 5). `tofu plan
/// -target=null_resource.consumer` (OpenTofu 1.11.5):
///
/// ```text
///   # data.null_data_source.d5 will be read during apply
///   # null_resource.a will be created
///   # null_resource.consumer will be created
/// Plan: 2 to add, 0 to change, 0 to destroy.
/// ```
#[test]
fn test_target_through_a_data_source_plans_only_what_it_reads() {
    let dir = project(&[("main.tf", CONSUMER)]);
    let out = ok(oxid(
        dir.path(),
        &["plan", "-target=null_resource.consumer"],
    ));
    assert_eq!(
        planned(&out),
        [
            "data.null_data_source.d5 will be read during apply",
            "null_resource.a will be created",
            "null_resource.consumer will be created",
        ],
        "{out}"
    );
}

/// A failure skips only what depends on it: `z` fails its postcondition at apply, which
/// skips `d0` and `d1` (they read it), not `d5` (it names `a`, as `d1` does) nor `consumer`
/// (QA cold review 5: an ordering edge from `d1` to `d5` skipped them). As in OpenTofu, `a`
/// and `consumer` are created.
#[test]
fn test_failure_skips_only_its_dependents() {
    let config = CONSUMER.replace(
        "resource \"null_resource\" \"z\" {}",
        r#"resource "null_resource" "z" {
  lifecycle {
    postcondition {
      condition     = self.id == "never"
      error_message = "z fails"
    }
  }
}"#,
    );
    let dir = project(&[("main.tf", &config)]);
    let out = fails(oxid(dir.path(), &["apply", "-auto-approve"]));
    assert!(out.contains("z fails"), "{out}");
    let state = addresses(dir.path());
    for created in ["null_resource.a", "null_resource.consumer"] {
        assert!(
            state.iter().any(|a| a == created),
            "{created}: {state:?}\n{out}"
        );
    }
}

const CONSUMER: &str = r#"
resource "null_resource" "a" {}
resource "null_resource" "z" {}
data "null_data_source" "d0" { inputs = { r = null_resource.z.id } }
data "null_data_source" "d1" {
  inputs = { r = null_resource.a.id, x = data.null_data_source.d0.outputs["r"] }
}
data "null_data_source" "d5" { inputs = { r = null_resource.a.id } }
resource "null_resource" "consumer" {
  triggers = { v = data.null_data_source.d5.outputs["r"] }
}
"#;

/// A `depends_on` on a local reading a data source counts what is before that data source,
/// not what other data sources naming the same resource read (QA cold review 5): `a` is in
/// state, `z` is new, and `e` is read at plan. `tofu plan` (OpenTofu 1.11.5), with `a` in
/// state:
///
/// ```text
///   # data.null_data_source.d0 will be read during apply
///   # data.null_data_source.d1 will be read during apply
///   # null_resource.z will be created
/// Plan: 1 to add, 0 to change, 0 to destroy.
/// data.null_data_source.d5: Read complete after 0s [id=static]
/// data.null_data_source.e: Read complete after 0s [id=static]
/// ```
#[test]
fn test_depends_on_a_local_counts_only_what_its_data_source_reads() {
    let dir = project(&[("main.tf", "resource \"null_resource\" \"a\" {}\n")]);
    ok(oxid(dir.path(), &["apply", "-auto-approve"]));
    std::fs::write(
        dir.path().join("main.tf"),
        r#"
resource "null_resource" "a" {}
resource "null_resource" "z" {}
data "null_data_source" "d0" { inputs = { r = null_resource.z.id } }
data "null_data_source" "d1" {
  inputs = { r = null_resource.a.id, x = data.null_data_source.d0.outputs["r"] }
}
data "null_data_source" "d5" { inputs = { r = null_resource.a.id } }
locals { l = data.null_data_source.d5.outputs["r"] }
data "null_data_source" "e" {
  inputs     = { k = "known" }
  depends_on = [local.l]
}
"#,
    )
    .unwrap();
    let out = ok(oxid(dir.path(), &["plan"]));
    assert_eq!(
        planned(&out),
        [
            "data.null_data_source.d0 will be read during apply",
            "data.null_data_source.d1 will be read during apply",
            "null_resource.z will be created",
        ],
        "{out}"
    );
    for at_plan in ["d5", "e"] {
        assert!(
            out.contains(&format!("data.null_data_source.{at_plan}: Read complete")),
            "{out}"
        );
    }
}
