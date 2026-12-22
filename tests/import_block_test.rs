//! `import` blocks (design 0007, 4.4) through the CLI with `terraform_data` (built in, imported
//! by any id), on SQLite and PostgreSQL. Text and counts were compared with `tofu plan` and
//! `tofu apply` 1.11.5 on the same configurations.

#![cfg(unix)]

#[path = "support/plan_modes.rs"]
mod support;

use support::{fails, ok, Db, Project};

/// `a` imported as it is, `b` imported and updated (its `input`).
const TWO: &str = r#"
resource "terraform_data" "a" {}
resource "terraform_data" "b" { input = "x" }
import {
  to = terraform_data.a
  id = "abc-123"
}
import {
  to = terraform_data.b
  id = "id-b"
}
"#;

fn plain(db: &Db) {
    let p = Project::new(db, TWO);
    let (t, code) = p.plan_code(&[]);
    assert_eq!(code, 2, "{t}");
    for line in [
        "terraform_data.a: Preparing import... [id=abc-123]",
        "terraform_data.a: Refreshing state... [id=abc-123]",
        "# terraform_data.a will be imported",
        "# terraform_data.b will be updated in-place",
        "# (imported from \"id-b\")",
        "Plan: 2 to import, 0 to add, 1 to change, 0 to destroy.",
    ] {
        assert!(t.contains(line), "no {line:?}:\n{t}");
    }
    // The plan wrote nothing.
    assert!(p.addresses().is_empty());
    assert!(p.history().is_empty());

    let t = p.apply();
    for line in [
        "terraform_data.a: Importing... [id=abc-123]",
        "terraform_data.a: Import complete [id=abc-123]",
        "Apply complete! Resources: 2 imported, 0 added, 1 changed, 0 destroyed.",
    ] {
        assert!(t.contains(line), "no {line:?}:\n{t}");
    }
    assert_eq!(p.addresses(), ["terraform_data.a", "terraform_data.b"]);
    assert_eq!(p.attr("terraform_data.a", "id"), "abc-123");
    // A dynamic value, stored with its type (the wrapper's key differs by backend).
    let input = p.attr("terraform_data.b", "input");
    let typed = input.as_object().and_then(|o| o.values().next());
    assert_eq!(typed, Some(&serde_json::json!(["string", "x"])), "{input}");
    assert_eq!(
        p.history(),
        [
            "terraform_data.a import",
            "terraform_data.b import",
            "terraform_data.b update"
        ]
    );
    // Every history row belongs to the apply's run.
    let runs = p.query("SELECT DISTINCT run_id FROM resource_history");
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(
        p.query(&format!(
            "SELECT operation FROM runs WHERE id = '{}'",
            runs[0]
        )),
        ["apply"]
    );

    // With the rows, the blocks are ignored.
    let (t, code) = p.plan_code(&[]);
    assert_eq!(code, 0, "{t}");
    assert!(!t.contains("Preparing import"), "{t}");
}
both!(plain, plain_sqlite, plain_postgres);

/// An import that changes nothing: "1 to import" and exit 2, and apply writes the row.
fn import_only(db: &Db) {
    let p = Project::new(
        db,
        "resource \"terraform_data\" \"a\" {}\nimport {\n  to = terraform_data.a\n  id = \"i\"\n}\n",
    );
    let (t, code) = p.plan_code(&[]);
    assert_eq!(code, 2, "{t}");
    assert!(
        t.contains("Plan: 1 to import, 0 to add, 0 to change, 0 to destroy."),
        "{t}"
    );
    let json = p.plan_json(&[]);
    let change = &json["resource_changes"][0];
    assert_eq!(change["change"]["importing"]["id"], "i", "{json:#}");
    assert_eq!(change["change"]["actions"], serde_json::json!(["no-op"]));

    let t = p.apply();
    assert!(
        t.contains("Apply complete! Resources: 1 imported, 0 added, 0 changed, 0 destroyed."),
        "{t}"
    );
    assert_eq!(p.history(), ["terraform_data.a import"]);
    assert_eq!(
        p.query("SELECT status FROM resources WHERE address = 'terraform_data.a'"),
        ["created"]
    );
}
both!(import_only, import_only_sqlite, import_only_postgres);

/// `for_each` over a map, `each.key` in `to` and `each.value` in `id`; into a module instance.
#[test]
fn for_each_and_module() {
    let module = "resource \"terraform_data\" \"x\" {}\n";
    let p = Project::with_files(
        &Db::Sqlite,
        &[
            ("m/main.tf", module),
            (
                "main.tf",
                r#"
locals { ids = { one = "id-1", two = "id-2" } }
resource "terraform_data" "b" {
  for_each = local.ids
}
module "m" { source = "./m" }
import {
  for_each = local.ids
  to       = terraform_data.b[each.key]
  id       = each.value
}
import {
  to = module.m.terraform_data.x
  id = "in-module"
}
"#,
            ),
        ],
    );
    let (t, code) = p.plan_code(&[]);
    assert_eq!(code, 2, "{t}");
    assert!(
        t.contains("# terraform_data.b[\"one\"] will be imported"),
        "{t}"
    );
    assert!(
        t.contains("# module.m.terraform_data.x will be imported"),
        "{t}"
    );
    assert!(t.contains("Plan: 3 to import, 0 to add"), "{t}");
    p.apply();
    assert_eq!(p.attr("terraform_data.b[\"two\"]", "id"), "id-2");
    assert_eq!(p.attr("module.m.terraform_data.x", "id"), "in-module");
}

/// An `id` read from another resource: refused while that is not created (unknown at plan),
/// planned once it is.
#[test]
fn id_from_another_resource() {
    let config = |import: bool| {
        let block = "import {\n  to = terraform_data.a\n  id = terraform_data.src.output\n}\n";
        format!(
            "resource \"terraform_data\" \"src\" {{ input = \"from-src\" }}\n\
             resource \"terraform_data\" \"a\" {{}}\n{}",
            if import { block } else { "" }
        )
    };
    let p = Project::new(&Db::Sqlite, &config(true));
    let t = fails(p.run(&["plan"]));
    assert!(
        t.contains("Invalid import id argument: The import block \"id\" argument depends on resource attributes that cannot be determined until apply"),
        "{t}"
    );
    // Applied without the block, then planned with it.
    p.write(&config(false));
    p.apply();
    ok(p.run(&["state", "rm", "terraform_data.a"]));
    p.write(&config(true));
    let t = p.apply();
    assert!(
        t.contains("terraform_data.a: Import complete [id=from-src]"),
        "{t}"
    );
    assert_eq!(p.attr("terraform_data.a", "id"), "from-src");
}

/// A sensitive id, a target with no configuration, two blocks for one address: refused as
/// OpenTofu refuses them, nothing written.
#[test]
fn refusals() {
    let cases = [
        (
            "variable \"s\" {\n  default   = \"secret-id\"\n  sensitive = true\n}\n\
             resource \"terraform_data\" \"a\" {}\nimport {\n  to = terraform_data.a\n  id = var.s\n}\n",
            "Invalid import id argument: The import ID cannot be sensitive.",
        ),
        (
            "import {\n  to = terraform_data.nope\n  id = \"x\"\n}\n",
            "Configuration for import target does not exist",
        ),
        (
            "resource \"terraform_data\" \"a\" {}\n\
             import {\n  to = terraform_data.a\n  id = \"x\"\n}\nimport {\n  to = terraform_data.a\n  id = \"y\"\n}\n",
            "Duplicate import configuration for \"terraform_data.a\"",
        ),
    ];
    for (config, error) in cases {
        let p = Project::new(&Db::Sqlite, config);
        let t = fails(p.run(&["apply", "-auto-approve"]));
        assert!(t.contains(error), "no {error:?}:\n{t}");
        assert!(!t.contains("secret-id"), "{t}");
        assert!(p.addresses().is_empty(), "{t}");
    }
}

/// A saved plan imports at apply; one whose target was stored since is stale.
fn saved_plan(db: &Db) {
    let p = Project::new(db, TWO);
    ok(p.run(&["plan", "-out", "p.bin"]));
    let t = ok(p.run(&["apply", "p.bin"]));
    assert!(t.contains("2 imported"), "{t}");
    assert_eq!(p.addresses(), ["terraform_data.a", "terraform_data.b"]);

    ok(p.run(&["state", "rm", "terraform_data.a"]));
    ok(p.run(&["plan", "-out", "p.bin"]));
    ok(p.run(&["import", "resource", "terraform_data.a", "other"]));
    let t = fails(p.run(&["apply", "p.bin"]));
    assert!(
        t.contains("changed in state after this plan was made"),
        "{t}"
    );
    assert_eq!(p.attr("terraform_data.a", "id"), "other");
}
both!(saved_plan, saved_plan_sqlite, saved_plan_postgres);

/// `-target` leaves out the blocks whose target it does not select.
#[test]
fn untargeted_blocks_import_nothing() {
    let p = Project::new(&Db::Sqlite, TWO);
    let t = ok(p.run(&["apply", "-auto-approve", "-target=terraform_data.b"]));
    assert!(!t.contains("terraform_data.a: Preparing import"), "{t}");
    assert_eq!(p.addresses(), ["terraform_data.b"]);
}
