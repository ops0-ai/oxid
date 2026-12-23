//! Provider `for_each` (OpenTofu 1.9+): one provider instance per key, selected by
//! `provider = random.by[each.key]` and passed to modules in `providers`, through the real
//! binary and the real hashicorp/random provider (downloaded on first use), on SQLite and on
//! PostgreSQL (`OXID_TEST_PG_URL`, own schema). The state oxid writes is what OpenTofu writes
//! (the provider on each instance), checked with `tofu` when it is installed.

mod common;
#[path = "common/project.rs"]
mod project;

use project::{text, Db, Project};

const MODULE: &str = r#"
terraform {
  required_providers {
    random = { source = "hashicorp/random" }
  }
}
resource "random_id" "x" { byte_length = 2 }
"#;

/// Instances by key, a fixed key, a module given one instance and a repeated module given an
/// instance per key. `pkeys` feeds the provider, `rkeys` the resource.
const CONFIG: &str = r#"
terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "= 3.9.1" }
  }
}
variable "pkeys" {
  type    = set(string)
  default = ["a", "b"]
}
variable "rkeys" {
  type    = set(string)
  default = ["a", "b"]
}
locals { keys = var.pkeys }
provider "random" {
  alias    = "by"
  for_each = local.keys
}
resource "random_id" "r" {
  for_each    = var.rkeys
  provider    = random.by[each.key]
  byte_length = 4
}
resource "random_id" "one" {
  provider    = random.by["a"]
  byte_length = 4
}
resource "random_id" "plain" { byte_length = 1 }
module "m" {
  source    = "./mod"
  providers = { random = random.by["b"] }
}
module "each" {
  source    = "./mod"
  for_each  = local.keys
  providers = { random = random.by[each.key] }
}
"#;

fn project(db: &Db, config: &str) -> Project {
    let p = Project::new(db, config);
    std::fs::create_dir_all(p.join("mod")).unwrap();
    p.write("mod/main.tf", MODULE);
    p
}

/// The stored provider of each row, by address.
fn providers(p: &Project) -> Vec<String> {
    let mut rows: Vec<String> = p
        .query("SELECT address || ' ' || provider_source FROM resources")
        .into_iter()
        .flatten()
        .collect();
    rows.sort();
    rows
}

fn applies_and_exports(db: &Db) {
    let p = project(db, CONFIG);
    p.ok(&["init"]);
    let applied = p.ok(&["apply", "-auto-approve"]);
    assert!(applied.contains("7 added"), "{applied}");
    assert!(
        applied.contains("Provider configuration for_each matches module"),
        "{applied}"
    );
    assert!(
        !applied.contains("Provider configuration for_each matches resource"),
        "{applied}"
    );
    let by = |k: &str| format!("hashicorp/random.by[\"{k}\"]");
    assert_eq!(
        providers(&p),
        vec![
            format!("module.each[\"a\"].random_id.x {}", by("a")),
            format!("module.each[\"b\"].random_id.x {}", by("b")),
            format!("module.m.random_id.x {}", by("b")),
            format!("random_id.one {}", by("a")),
            "random_id.plain hashicorp/random".to_string(),
            format!("random_id.r[\"a\"] {}", by("a")),
            format!("random_id.r[\"b\"] {}", by("b")),
        ]
    );
    let plan = p.run(&["plan", "-detailed-exitcode"], &[]);
    assert_eq!(plan.status.code(), Some(0), "{}", text(&plan));

    // As OpenTofu writes it: on each instance, none on the resource.
    let exported = p.stdout(&["state", "export"]);
    let state: serde_json::Value = serde_json::from_str(&exported).unwrap();
    let resource = |module: Option<&str>, name: &str| {
        state["resources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["name"] == name && r["module"].as_str() == module)
            .unwrap_or_else(|| panic!("{name} not in {state:#}"))
            .clone()
    };
    let at = |k: &str| format!("provider[\"registry.terraform.io/hashicorp/random\"].by[\"{k}\"]");
    let r = resource(None, "r");
    assert!(r.get("provider").is_none(), "{r:#}");
    let keyed: Vec<_> = (r["instances"].as_array().unwrap().iter())
        .map(|i| (i["index_key"].clone(), i["provider"].clone()))
        .collect();
    assert_eq!(
        keyed,
        vec![
            (serde_json::json!("a"), serde_json::json!(at("a"))),
            (serde_json::json!("b"), serde_json::json!(at("b"))),
        ]
    );
    assert_eq!(resource(None, "one")["instances"][0]["provider"], at("a"));
    assert_eq!(
        resource(Some("module.m"), "x")["instances"][0]["provider"],
        at("b")
    );
    let plain = resource(None, "plain");
    assert_eq!(
        plain["provider"],
        "provider[\"registry.terraform.io/hashicorp/random\"]"
    );
    assert!(plain["instances"][0].get("provider").is_none(), "{plain:#}");

    // Imported back, the same rows.
    let q = project(db, CONFIG);
    q.write("terraform.tfstate", &exported);
    q.ok(&["init"]);
    q.ok(&["import", "tfstate", "terraform.tfstate"]);
    let mut back = providers(&q);
    back.iter_mut().for_each(|r| {
        *r = r.replace(
            "provider[\"registry.terraform.io/hashicorp/random\"]",
            "hashicorp/random",
        )
    });
    assert_eq!(back, providers(&p));
    let plan = q.run(&["plan", "-detailed-exitcode"], &[]);
    assert_eq!(plan.status.code(), Some(0), "{}", text(&plan));

    // OpenTofu takes it over with no changes.
    if let Some(tofu) = project::tofu() {
        let t = project(&Db::Sqlite, CONFIG);
        t.write("terraform.tfstate", &exported);
        let init = project::run_tofu(&tofu, t.path(), &["init", "-input=false"]);
        assert!(init.status.success(), "{}", text(&init));
        let plan = project::run_tofu(&tofu, t.path(), &["plan", "-detailed-exitcode"]);
        assert_eq!(plan.status.code(), Some(0), "{}", text(&plan));
    }
}

#[test]
fn sqlite_applies_and_exports() {
    applies_and_exports(&Db::Sqlite);
}

#[test]
fn pg_applies_and_exports() {
    if let Some(db) = Db::pg() {
        applies_and_exports(&db);
    }
}

/// A key removed from the provider's `for_each` while instances use it is refused, whether
/// the resource still has the key or not (an orphan), as OpenTofu refuses it.
fn removed_key_is_refused(db: &Db) {
    let p = project(db, CONFIG);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let still = p.fails(&["plan", "-var", "pkeys=[\"a\"]"]);
    assert!(still.contains("Provider instance not present"), "{still}");
    assert!(
        still.contains(
            "To work with module.m.random_id.x its original provider instance at \
             provider[\"registry.terraform.io/hashicorp/random\"].by[\"b\"] is required"
        ) || still.contains("To work with random_id.r[\"b\"] its original provider instance"),
        "{still}"
    );
    // Without the module given that instance, and without the resource's instance: the row is
    // an orphan, which still needs it.
    let config = CONFIG
        .replace("random.by[\"b\"]", "random.by[\"a\"]")
        .replace("for_each  = local.keys", "for_each  = toset([\"a\"])");
    p.write("main.tf", &config);
    let orphan = p.fails(&["plan", "-var", "pkeys=[\"a\"]", "-var", "rkeys=[\"a\"]"]);
    assert!(
        orphan.contains("Provider instance not present: To work with random_id.r[\"b\"]")
            || orphan.contains("Provider instance not present: To work with module.each[\"b\"]"),
        "{orphan}"
    );
    // Kept in the provider's `for_each`, the orphan is destroyed.
    let plan = p.ok(&["plan", "-var", "rkeys=[\"a\"]"]);
    assert!(
        plan.contains("random_id.r[\"b\"] will be destroyed"),
        "{plan}"
    );
}

#[test]
fn sqlite_removed_key_is_refused() {
    removed_key_is_refused(&Db::Sqlite);
}

#[test]
fn pg_removed_key_is_refused() {
    if let Some(db) = Db::pg() {
        removed_key_is_refused(&db);
    }
}

/// What OpenTofu refuses before anything is planned.
#[test]
fn invalid_configurations_are_refused() {
    let head = r#"
terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "= 3.9.1" }
  }
}
"#;
    let cases = [
        (
            "provider \"random\" {\n  for_each = toset([\"a\"])\n}",
            "Alias required when using \"for_each\"",
        ),
        (
            "resource \"random_id\" \"src\" { byte_length = 1 }\n\
             locals { k = toset([random_id.src.id]) }\n\
             provider \"random\" {\n  alias = \"by\"\n  for_each = local.k\n}",
            "Dynamic value in static context: Unable to use random_id.src in static context, \
             which is required by provider.random.by.for_each",
        ),
        (
            "provider \"random\" {\n  alias = \"by\"\n  for_each = toset([\"a\"])\n}\n\
             resource \"random_id\" \"x\" {\n  provider = random.by\n  byte_length = 1\n}",
            "random_id.x: Invalid resource provider configuration: A reference to a provider \
             configuration which uses for_each requires an instance key. Passing a collection \
             of provider instances into a child module is not allowed.",
        ),
        (
            "provider \"random\" {\n  alias = \"plain\"\n}\n\
             resource \"random_id\" \"x\" {\n  provider = random.plain[\"a\"]\n  byte_length = 1\n}",
            "random_id.x: Invalid resource provider configuration: This module doesn't declare \
             a provider \"random\" block with alias = \"plain\", which is required for use with \
             for_each.",
        ),
        (
            "provider \"random\" {\n  alias = \"by\"\n  for_each = toset([\"a\"])\n}\n\
             module \"m\" {\n  source = \"./mod\"\n  providers = { random = random.by }\n}",
            "module.m: Invalid module provider configuration: A reference to a provider \
             configuration which uses for_each requires an instance key.",
        ),
        (
            "provider \"random\" {\n  alias = \"plain\"\n}\n\
             module \"m\" {\n  source = \"./mod\"\n  providers = { random = random.plain[\"a\"] }\n}",
            "module.m: Invalid module provider configuration: This module doesn't declare a \
             provider \"random\" block with alias = \"plain\"",
        ),
        (
            "resource \"random_id\" \"x\" {\n  provider = random[\"a\"]\n  byte_length = 1\n}",
            "Provider name must either stand alone or be followed by a period and then a \
             configuration alias.",
        ),
        (
            "provider \"random\" {\n  alias = \"by\"\n  for_each = toset([\"a\"])\n}\n\
             provider \"random\" {\n  alias = \"by\"\n}",
            "Duplicate provider configuration: A provider configuration for \"random\" with \
             alias \"by\" was already given at",
        ),
        (
            "variable \"k\" {\n  default = \"a\"\n  sensitive = true\n}\n\
             provider \"random\" {\n  alias = \"by\"\n  for_each = toset([\"a\"])\n}\n\
             resource \"random_id\" \"x\" {\n  provider = random.by[var.k]\n  byte_length = 1\n}",
            "A provider instance key must not be derived from a sensitive value.",
        ),
        (
            "provider \"random\" {\n  alias = \"by\"\n  for_each = toset([\"a\"])\n}\n\
             resource \"random_id\" \"x\" {\n  provider = random.by[\"zz\"]\n  byte_length = 1\n}",
            "Provider instance not present: To work with random_id.x its original provider \
             instance at provider[\"registry.terraform.io/hashicorp/random\"].by[\"zz\"] is \
             required",
        ),
    ];
    for (body, want) in cases {
        let p = project(&Db::Sqlite, &format!("{head}{body}"));
        let o = p.run(&["init"], &[]);
        let out = match o.status.success() {
            true => p.fails(&["plan"]),
            false => text(&o),
        };
        assert!(out.contains(want), "{body}\nwants {want:?} in:\n{out}");
    }
}

/// The resource uses the provider's `for_each`: OpenTofu's warning (a key removed from both
/// at once is refused, see above).
#[test]
fn same_for_each_warns() {
    let config = CONFIG.replace("for_each    = var.rkeys", "for_each    = local.keys");
    let p = project(&Db::Sqlite, &config);
    p.ok(&["init"]);
    let plan = p.ok(&["plan"]);
    assert!(
        plan.contains("Warning: Provider configuration for_each matches resource"),
        "{plan}"
    );
    assert!(plan.contains("-destroy -target=random_id.r"), "{plan}");
    assert!(plan.contains("-destroy -target=module.each"), "{plan}");
}

/// `count.index` keys (as strings), a key holding `"` (escaped as OpenTofu writes it), a
/// `for_each` reading `terraform.workspace` and `path.module`, an instance passed through a
/// module to a nested one, and a literal `for_each` shared with a resource (no warning).
/// Destroy uses the instances too.
fn keys_and_nesting(db: &Db) {
    let config = r#"
terraform {
  required_providers {
    random = { source = "hashicorp/random", version = "= 3.9.1" }
  }
}
provider "random" {
  alias    = "by"
  for_each = toset(["0", "1", "a\"q", "${terraform.workspace}-${basename(path.module)}"])
}
resource "random_id" "c" {
  count       = 2
  provider    = random.by[count.index]
  byte_length = 1
}
resource "random_id" "q" {
  for_each    = toset(["0", "1"])
  provider    = random.by["a\"q"]
  byte_length = 1
}
module "outer" {
  source    = "./outer"
  providers = { random = random.by["1"] }
}
"#;
    let p = project(db, config);
    std::fs::create_dir_all(p.join("outer")).unwrap();
    p.write(
        "outer/main.tf",
        "module \"inner\" {\n  source = \"../mod\"\n}\n",
    );
    p.ok(&["init"]);
    let applied = p.ok(&["apply", "-auto-approve"]);
    assert!(!applied.contains("matches resource"), "{applied}");
    let by = |k: &str| format!("hashicorp/random.by[{}]", serde_json::Value::from(k));
    assert_eq!(
        providers(&p),
        vec![
            format!("module.outer.module.inner.random_id.x {}", by("1")),
            format!("random_id.c[0] {}", by("0")),
            format!("random_id.c[1] {}", by("1")),
            format!("random_id.q[\"0\"] {}", by("a\"q")),
            format!("random_id.q[\"1\"] {}", by("a\"q")),
        ]
    );
    let exported: serde_json::Value =
        serde_json::from_str(&p.stdout(&["state", "export"])).unwrap();
    let q = (exported["resources"].as_array().unwrap().iter())
        .find(|r| r["name"] == "q")
        .unwrap();
    assert_eq!(
        q["instances"][0]["provider"],
        "provider[\"registry.terraform.io/hashicorp/random\"].by[\"a\\\"q\"]"
    );
    let destroyed = p.ok(&["destroy", "-auto-approve"]);
    assert!(destroyed.contains("5 destroyed"), "{destroyed}");
    assert!(providers(&p).is_empty(), "{:?}", providers(&p));
}

#[test]
fn sqlite_keys_and_nesting() {
    keys_and_nesting(&Db::Sqlite);
}

#[test]
fn pg_keys_and_nesting() {
    if let Some(db) = Db::pg() {
        keys_and_nesting(&db);
    }
}

/// `provider` changed from the default configuration to a `for_each` instance, applied with
/// no other change: every unchanged row records its new instance (as OpenTofu does), without a
/// provider call, so the export is one OpenTofu reads with no changes. A state whose rows still
/// mix two configurations (written before that) is refused by the export, which OpenTofu would
/// refuse to read ("Provider instance field conflict in state").
fn changed_provider_exports(db: &Db) {
    let v1 = CONFIG.replace("  provider    = random.by[each.key]\n", "");
    let p = project(db, &v1);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.write("main.tf", CONFIG);
    let plan = p.run(&["plan", "-detailed-exitcode"], &[]);
    assert_eq!(plan.status.code(), Some(0), "{}", text(&plan));
    p.ok(&["apply", "-auto-approve"]);
    let by = |k: &str| format!("hashicorp/random.by[\"{k}\"]");
    let rows = providers(&p);
    assert!(
        rows.contains(&format!("random_id.r[\"a\"] {}", by("a"))),
        "{rows:?}"
    );
    assert!(
        rows.contains(&format!("random_id.r[\"b\"] {}", by("b"))),
        "{rows:?}"
    );
    let exported = p.stdout(&["state", "export"]);
    if let Some(tofu) = project::tofu() {
        let t = project(&Db::Sqlite, CONFIG);
        t.write("terraform.tfstate", &exported);
        let init = project::run_tofu(&tofu, t.path(), &["init", "-input=false"]);
        assert!(init.status.success(), "{}", text(&init));
        let plan = project::run_tofu(&tofu, t.path(), &["plan", "-detailed-exitcode"]);
        assert_eq!(plan.status.code(), Some(0), "{}", text(&plan));
    }

    p.exec("UPDATE resources SET provider_source = 'hashicorp/random' WHERE address = 'random_id.r[\"a\"]'");
    let refused = p.fails(&["state", "export"]);
    assert!(
        refused.contains("Cannot export this state faithfully"),
        "{refused}"
    );
    assert!(
        refused.contains("OpenTofu reads one provider configuration per resource"),
        "{refused}"
    );
}

#[test]
fn sqlite_changed_provider_exports() {
    changed_provider_exports(&Db::Sqlite);
}

#[test]
fn pg_changed_provider_exports() {
    if let Some(db) = Db::pg() {
        changed_provider_exports(&db);
    }
}

/// `provider` changed to a `for_each` instance together with an attribute updated in place
/// (`time_offset.offset_days`): the updated rows record the new instance too, so the export
/// is one OpenTofu reads with no changes.
fn changed_provider_and_attribute(db: &Db) {
    let config = |days: u32, provider: &str| {
        format!(
            r#"
terraform {{
  required_providers {{
    time = {{ source = "hashicorp/time", version = "= 0.14.2" }}
  }}
}}
provider "time" {{
  alias    = "by"
  for_each = toset(["a", "b"])
}}
resource "time_offset" "o" {{
  for_each    = toset(["a", "b"])
  {provider}
  offset_days = {days}
}}
"#
        )
    };
    let p = Project::new(db, &config(1, ""));
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let v2 = config(2, "provider    = time.by[each.key]");
    p.write("main.tf", &v2);
    let applied = p.ok(&["apply", "-auto-approve"]);
    assert!(applied.contains("2 changed"), "{applied}");
    assert_eq!(
        providers(&p),
        vec![
            "time_offset.o[\"a\"] hashicorp/time.by[\"a\"]".to_string(),
            "time_offset.o[\"b\"] hashicorp/time.by[\"b\"]".to_string(),
        ]
    );
    let plan = p.run(&["plan", "-detailed-exitcode"], &[]);
    assert_eq!(plan.status.code(), Some(0), "{}", text(&plan));
    let exported = p.stdout(&["state", "export"]);
    if let Some(tofu) = project::tofu() {
        let t = Project::new(&Db::Sqlite, &v2);
        t.write("terraform.tfstate", &exported);
        let init = project::run_tofu(&tofu, t.path(), &["init", "-input=false"]);
        assert!(init.status.success(), "{}", text(&init));
        let plan = project::run_tofu(&tofu, t.path(), &["plan", "-detailed-exitcode"]);
        assert_eq!(plan.status.code(), Some(0), "{}", text(&plan));
    }
}

#[test]
fn sqlite_changed_provider_and_attribute() {
    changed_provider_and_attribute(&Db::Sqlite);
}

#[test]
fn pg_changed_provider_and_attribute() {
    if let Some(db) = Db::pg() {
        changed_provider_and_attribute(&db);
    }
}

/// A state OpenTofu wrote with provider instances imports into rows that plan no changes,
/// and exports back as OpenTofu wrote it.
#[test]
fn tofu_state_imports() {
    let Some(tofu) = project::tofu() else {
        return;
    };
    let t = project(&Db::Sqlite, CONFIG);
    let run = |args: &[&str]| {
        let o = project::run_tofu(&tofu, t.path(), args);
        assert!(o.status.success(), "tofu {args:?}:\n{}", text(&o));
    };
    run(&["init", "-input=false"]);
    run(&["apply", "-auto-approve", "-input=false"]);
    let tfstate = std::fs::read_to_string(t.join("terraform.tfstate")).unwrap();

    let p = project(&Db::Sqlite, CONFIG);
    p.write("terraform.tfstate", &tfstate);
    p.ok(&["init"]);
    p.ok(&["import", "tfstate", "terraform.tfstate"]);
    let at = "provider[\"registry.opentofu.org/hashicorp/random\"].by[\"a\"]";
    assert!(
        providers(&p).contains(&format!("random_id.r[\"a\"] {at}")),
        "{:?}",
        providers(&p)
    );
    let plan = p.run(&["plan", "-detailed-exitcode"], &[]);
    assert_eq!(plan.status.code(), Some(0), "{}", text(&plan));

    let theirs: serde_json::Value = serde_json::from_str(&tfstate).unwrap();
    let ours: serde_json::Value = serde_json::from_str(&p.stdout(&["state", "export"])).unwrap();
    let shape = |s: &serde_json::Value| {
        let mut out: Vec<String> = (s["resources"].as_array().unwrap().iter())
            .flat_map(|r| {
                (r["instances"].as_array().unwrap().iter()).map(move |i| {
                    format!(
                        "{} {} {} {} {}",
                        r["module"], r["name"], r["provider"], i["index_key"], i["provider"]
                    )
                })
            })
            .collect();
        out.sort();
        out
    };
    assert_eq!(shape(&ours), shape(&theirs));

    // An orphan stored with OpenTofu's registry finds its configured (hostless) instance.
    let destroy = p.ok(&["apply", "-auto-approve", "-var", "rkeys=[\"a\"]"]);
    assert!(destroy.contains("1 destroyed"), "{destroy}");

    // A deposed object of a provider instance (as OpenTofu writes it) is destroyed, and
    // exported with its provider.
    let mut state: serde_json::Value = serde_json::from_str(&tfstate).unwrap();
    let r = (state["resources"].as_array_mut().unwrap().iter_mut())
        .find(|r| r["name"] == "one")
        .unwrap();
    let mut old = r["instances"][0].clone();
    old["deposed"] = "00000001".into();
    old["attributes"]["id"] = "old".into();
    r["instances"].as_array_mut().unwrap().push(old);
    let d = project(&Db::Sqlite, CONFIG);
    d.write("terraform.tfstate", &state.to_string());
    d.ok(&["init"]);
    d.ok(&["import", "tfstate", "terraform.tfstate"]);
    let exported: serde_json::Value =
        serde_json::from_str(&d.stdout(&["state", "export"])).unwrap();
    let one = (exported["resources"].as_array().unwrap().iter())
        .find(|r| r["name"] == "one")
        .unwrap();
    let deposed = (one["instances"].as_array().unwrap().iter())
        .find(|i| i["deposed"] == "00000001")
        .unwrap_or_else(|| panic!("{one:#}"));
    assert_eq!(deposed["provider"], at, "{one:#}");
    let plan = d.ok(&["plan"]);
    assert!(
        plan.contains("(deposed object 00000001) will be destroyed"),
        "{plan}"
    );
    // Without its instance, OpenTofu's refusal names the deposed object.
    let gone = d.fails(&["plan", "-var", "pkeys=[\"b\"]", "-var", "rkeys=[\"b\"]"]);
    assert!(gone.contains("Provider instance not present"), "{gone}");
    let applied = d.ok(&["apply", "-auto-approve"]);
    assert!(applied.contains("1 destroyed"), "{applied}");
}
