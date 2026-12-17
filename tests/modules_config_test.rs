//! Module calls loaded into a configuration tree, and the syntax modules use (design 0002, T2):
//! each construct parses in HCL and tf.json, and what oxid does not run yet is refused at load.

use std::path::{Path, PathBuf};

use oxid::config::loader::{load_tree, load_workspace};
use oxid::config::module_source::resolve_source;
use oxid::config::types::{
    Expression, MovedBlock, RemovedBlock, TemplatePart, Value, WorkspaceConfig,
};
use oxid::hcl::json_parser::parse_tf_json;
use oxid::hcl::parser::{parse_expression_str, parse_hcl};

const FIXTURES: &str = "tests/fixtures/modules/config";

fn hcl(src: &str) -> anyhow::Result<WorkspaceConfig> {
    parse_hcl(src, Path::new("main.tf"))
}

fn json(src: &str) -> anyhow::Result<WorkspaceConfig> {
    parse_tf_json(src, Path::new("main.tf.json"))
}

fn err_of<T: std::fmt::Debug>(r: anyhow::Result<T>) -> String {
    format!("{:#}", r.expect_err("expected an error"))
}

/// A directory holding `files` (relative path, contents).
fn dir_with(files: &[(&str, &str)]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    for (name, src) in files {
        let path = dir.path().join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, src).unwrap();
    }
    dir
}

fn str_lit(s: &str) -> Expression {
    Expression::Literal(Value::String(s.into()))
}

fn reference(s: &str) -> Expression {
    Expression::Reference(s.split('.').map(String::from).collect())
}

// ─── Module calls ────────────────────────────────────────────────────────────

#[test]
fn test_module_call_arguments_parse() {
    let ws = hcl(r#"
module "net" {
  source     = "./modules/net"
  count      = 2
  depends_on = [null_resource.x, module.other]
  providers  = { aws = aws.west, aws.east = aws.usw2 }
  cidr       = "10.0.0.0/16"
  tags       = { a = var.x }
}
module "each" {
  source   = "../shared"
  for_each = toset(["a"])
}"#)
    .unwrap();
    let m = &ws.modules[0];
    assert_eq!(
        (m.name.as_str(), m.source.as_str()),
        ("net", "./modules/net")
    );
    assert_eq!(m.version, None);
    assert_eq!(m.count, Some(Expression::Literal(Value::Int(2))));
    assert_eq!(m.for_each, None);
    assert_eq!(m.depends_on, ["null_resource.x", "module.other"]);
    assert_eq!(m.providers["aws"], "aws.west");
    assert_eq!(m.providers["aws.east"], "aws.usw2");
    // Every other argument is an input; meta-arguments are not.
    let mut inputs: Vec<&str> = m.variables.keys().map(String::as_str).collect();
    inputs.sort();
    assert_eq!(inputs, ["cidr", "tags"]);
    assert_eq!(m.variables["cidr"], str_lit("10.0.0.0/16"));
    assert!(m.child.is_none());
    assert!(matches!(
        &ws.modules[1].for_each,
        Some(Expression::FunctionCall { name, .. }) if name == "toset"
    ));

    // The same call in tf.json.
    let ws = json(
        r#"{"module": {"net": {
  "source": "./modules/net", "count": 2, "depends_on": ["null_resource.x"],
  "providers": {"aws": "aws.west"}, "cidr": "${var.cidr}"}}}"#,
    )
    .unwrap();
    let m = &ws.modules[0];
    assert_eq!(m.source, "./modules/net");
    assert_eq!(m.count, Some(Expression::Literal(Value::Int(2))));
    assert_eq!(m.depends_on, ["null_resource.x"]);
    assert_eq!(m.providers["aws"], "aws.west");
    assert_eq!(m.variables["cidr"], reference("var.cidr"));
    assert_eq!(m.variables.len(), 1);
}

#[test]
fn test_module_call_refusals_are_named() {
    let cases = [
        // OpenTofu 1.8 early evaluation
        (
            r#"module "m" { source = var.src }"#,
            "`source` must be a literal string",
        ),
        (
            r#"module "m" { source = "./${var.x}" }"#,
            "early evaluation",
        ),
        (
            r#"module "m" {
  source  = "x/y/z"
  version = local.v
}"#,
            "`version` must be a literal string",
        ),
        (
            r#"module "m" {
  source = "./m"
  lifecycle { enabled = false }
}"#,
            "lifecycle blocks in module calls",
        ),
        (
            r#"module "m" {
  source = "./m"
  _ { count = 1 }
}"#,
            "the `_` escape block is not supported",
        ),
        (
            r#"module "m" {
  source = "./m"
  bogus {}
}"#,
            "unexpected `bogus` block",
        ),
        (r#"module "m" { count = 1 }"#, "`source` is required"),
        (
            r#"module "m" {
  source    = "./m"
  providers = var.p
}"#,
            "`providers` must be an object",
        ),
        (
            "module \"m\" { source = \"./a\" }\nmodule \"m\" { source = \"./b\" }",
            "Duplicate module call",
        ),
    ];
    for (src, want) in cases {
        let e = match want {
            // Duplicates are found across files, when a directory is parsed.
            "Duplicate module call" => {
                let dir = dir_with(&[("main.tf", src)]);
                err_of(load_tree(dir.path()))
            }
            _ => err_of(hcl(src)),
        };
        assert!(e.contains(want), "{src}\n{e}");
        assert!(e.contains("\"m\""), "{src}\n{e}");
    }
    let e = err_of(json(
        r#"{"module": {"m": {"source": "./m", "lifecycle": {"enabled": false}}}}"#,
    ));
    assert!(e.contains("`lifecycle` is reserved"), "{e}");
}

#[test]
fn test_resolve_source_local_paths() {
    let resolve = |s: &str, caller: &str| resolve_source(s, None, Path::new(caller), None);
    // Relative to the caller, normalized without `./` (the value of `path.module`).
    assert_eq!(
        resolve("./modules/x", ".").unwrap(),
        PathBuf::from("modules/x")
    );
    assert_eq!(
        resolve("../../m", "examples/a").unwrap(),
        PathBuf::from("m")
    );
    assert_eq!(resolve("../m", ".").unwrap(), PathBuf::from("../m"));
    assert_eq!(
        resolve("./", "modules/x").unwrap(),
        PathBuf::from("modules/x")
    );
    assert_eq!(resolve("../..", "a/b").unwrap(), PathBuf::from("."));

    // Registry, git and https sources are installed by `oxid init` (not yet).
    for remote in [
        "hashicorp/consul/aws",
        "git::https://example.com/m.git",
        "/abs/m",
    ] {
        let e = err_of(resolve(remote, "."));
        assert!(e.contains("only local paths"), "{remote}: {e}");
    }
    let e = err_of(resolve_source("./m", Some("1.0"), Path::new("."), None));
    assert!(
        e.contains("`version` applies only to registry modules"),
        "{e}"
    );

    // Inside a remote package, a local path may not leave the package root.
    let pkg = Path::new(".terraform/modules/vpc");
    let inside = resolve_source("../x", None, &pkg.join("modules/a"), Some(pkg)).unwrap();
    assert_eq!(inside, PathBuf::from(".terraform/modules/vpc/modules/x"));
    let e = err_of(resolve_source(
        "../../../other",
        None,
        &pkg.join("modules/a"),
        Some(pkg),
    ));
    assert!(e.contains("may not leave the package"), "{e}");
}

// ─── The configuration tree ──────────────────────────────────────────────────

#[test]
fn test_nested_local_modules_load_into_a_tree() {
    let root = Path::new(FIXTURES).join("nested");
    let ws = load_tree(&root).unwrap();
    let a = &ws.modules[0];
    assert_eq!(a.dir, root.join("modules/a"));
    let child = a.child.as_deref().expect("module.a is loaded");
    assert_eq!(child.resources[0].name, "a");
    let b = &child.modules[0];
    assert_eq!(b.dir, root.join("modules/b"));
    let grandchild = b.child.as_deref().expect("module.a.module.b is loaded");
    assert_eq!(grandchild.resources[0].name, "b");
    assert_eq!(grandchild.variables[0].name, "value");
    // path.root is the root's directory in every module.
    assert_eq!(grandchild.root_dir, ws.root_dir);

    // Only the root reads .tfvars: the child keeps its declared default.
    let default_of = |ws: &WorkspaceConfig| ws.variables[0].default.clone();
    assert_eq!(default_of(&ws), Some(str_lit("from-root-tfvars")));
    assert_eq!(default_of(child), Some(str_lit("a-default")));
}

// Release builds ignore the switch.
#[cfg(debug_assertions)]
#[test]
fn test_load_workspace_refuses_modules_unless_test_switch() {
    let root = Path::new(FIXTURES).join("nested");
    let e = err_of(load_workspace(&root));
    assert!(e.contains("modules are not supported yet"), "{e}");

    // Debug builds only: the switch the later tracks' CLI tests run with.
    std::env::set_var("OXID_TEST_FAULT", "allow-modules:load");
    let ws = load_workspace(&root);
    std::env::remove_var("OXID_TEST_FAULT");
    assert!(ws.unwrap().modules[0].child.is_some());
}

#[test]
fn test_module_cycle_is_refused() {
    let e = err_of(load_tree(&Path::new(FIXTURES).join("cycle")));
    assert!(e.contains("module.a.module.b.module.a"), "{e}");
    assert!(e.contains("module cycle"), "{e}");
}

#[test]
fn test_module_nesting_is_capped_at_64() {
    // m0 calls m1 calls m2 ...: `depth` nested calls below the root.
    let chain = |depth: usize| {
        let mut files = vec![(
            "main.tf".to_string(),
            "module \"m\" {\n  source = \"./m0\"\n}\n".to_string(),
        )];
        for i in 0..depth {
            let body = match i + 1 < depth {
                true => format!("module \"m\" {{\n  source = \"../m{}\"\n}}\n", i + 1),
                false => "resource \"null_resource\" \"leaf\" {}\n".to_string(),
            };
            files.push((format!("m{i}/main.tf"), body));
        }
        let files: Vec<(&str, &str)> = files
            .iter()
            .map(|(a, b)| (a.as_str(), b.as_str()))
            .collect();
        dir_with(&files)
    };
    load_tree(chain(64).path()).unwrap();
    let e = err_of(load_tree(chain(65).path()));
    assert!(e.contains("nest deeper than 64"), "{e}");
}

#[test]
fn test_missing_or_remote_child_is_an_error_naming_the_call() {
    let dir = dir_with(&[("main.tf", "module \"gone\" {\n  source = \"./nope\"\n}\n")]);
    let e = err_of(load_tree(dir.path()));
    assert!(
        e.contains("module.gone") && e.contains("no module directory"),
        "{e}"
    );

    let dir = dir_with(&[
        ("main.tf", "module \"a\" {\n  source = \"./a\"\n}\n"),
        (
            "a/main.tf",
            "module \"vpc\" {\n  source = \"terraform-aws-modules/vpc/aws\"\n}\n",
        ),
    ]);
    let e = err_of(load_tree(dir.path()));
    assert!(
        e.contains("module.a.module.vpc") && e.contains("not installed") && e.contains("oxid init"),
        "{e}"
    );

    // Override files stay refused, in a child too.
    let dir = dir_with(&[
        ("main.tf", "module \"a\" {\n  source = \"./a\"\n}\n"),
        ("a/main.tf", "resource \"null_resource\" \"x\" {}\n"),
        ("a/override.tf", "resource \"null_resource\" \"x\" {}\n"),
    ]);
    let e = err_of(load_tree(dir.path()));
    assert!(
        e.contains("module.a") && e.contains("override files are not supported"),
        "{e}"
    );
}

#[test]
fn test_yaml_modules_stay_refused() {
    let dir = dir_with(&[(
        "oxid.yaml",
        "project:\n  name: p\n  version: \"1\"\n  modules:\n    vpc:\n      source: ./vpc\n",
    )]);
    let e = err_of(load_tree(dir.path()));
    assert!(
        e.contains("modules in YAML configurations are not supported"),
        "{e}"
    );
}

// ─── dynamic blocks ──────────────────────────────────────────────────────────

/// The `DynamicBlocks` inside `v` (an element of a block list, or the value itself).
fn dynamic_of(v: &Value) -> (&Expression, &str, &Expression) {
    match v {
        Value::Expr(e) => match &**e {
            Expression::DynamicBlocks {
                for_each,
                iterator,
                content,
            } => (for_each, iterator, content),
            other => panic!("not a dynamic block: {other:?}"),
        },
        other => panic!("not a dynamic block: {other:?}"),
    }
}

#[test]
fn test_dynamic_blocks_parse_in_source_order() {
    let ws = hcl(r#"
resource "aws_security_group" "x" {
  ingress { from_port = 1 }
  dynamic "ingress" {
    for_each = var.rules
    iterator = rule
    content {
      from_port = rule.value.port
      dynamic "cidr" {
        for_each = rule.value.cidrs
        content { block = cidr.value }
      }
    }
  }
  ingress { from_port = 3 }
}
resource "aws_security_group" "y" {
  dynamic "egress" {
    for_each = [1]
    content {}
  }
}"#)
    .unwrap();
    let r = &ws.resources[0];
    // Static and dynamic `ingress` blocks concatenate in source order.
    let Expression::Literal(Value::List(items)) = &r.attributes["ingress"] else {
        panic!("{:?}", r.attributes["ingress"]);
    };
    assert_eq!(items.len(), 3);
    assert_eq!(
        items[0],
        Value::Map(vec![("from_port".into(), Value::Int(1))])
    );
    assert_eq!(
        items[2],
        Value::Map(vec![("from_port".into(), Value::Int(3))])
    );
    let (for_each, iterator, content) = dynamic_of(&items[1]);
    assert_eq!(*for_each, reference("var.rules"));
    assert_eq!(iterator, "rule");
    // A nested dynamic block inside `content`, with the default iterator (its label).
    let Expression::Literal(Value::Map(entries)) = content else {
        panic!("{content:?}");
    };
    assert_eq!(entries[0].0, "from_port");
    assert_eq!(entries[1].0, "cidr");
    let (inner_for_each, inner_iterator, _) = dynamic_of(&entries[1].1);
    assert_eq!(*inner_for_each, reference("rule.value.cidrs"));
    assert_eq!(inner_iterator, "cidr");
    // Written as blocks, not as `ingress = [...]`.
    assert!(r.block_paths.contains("ingress") && r.block_paths.contains("ingress.cidr"));

    // A lone dynamic block is the attribute's value.
    let lone = &ws.resources[1].attributes["egress"];
    assert!(matches!(lone, Expression::DynamicBlocks { iterator, .. } if iterator == "egress"));
}

#[test]
fn test_dynamic_blocks_parse_in_tf_json() {
    let ws = json(
        r#"{"resource": {"aws_security_group": {"x": {
  "dynamic": {"ingress": {
    "for_each": "${var.rules}", "iterator": "rule",
    "content": {"from_port": "${rule.value}",
      "dynamic": {"cidr": [{"for_each": "${rule.value}", "content": {"b": 1}}]}}}}}}}}"#,
    )
    .unwrap();
    let Expression::DynamicBlocks {
        for_each,
        iterator,
        content,
    } = &ws.resources[0].attributes["ingress"]
    else {
        panic!("{:?}", ws.resources[0].attributes);
    };
    assert_eq!(**for_each, reference("var.rules"));
    assert_eq!(iterator, "rule");
    let Expression::Literal(Value::Map(entries)) = &**content else {
        panic!("{content:?}");
    };
    let cidr = entries.iter().find(|(k, _)| k == "cidr").unwrap();
    assert_eq!(dynamic_of(&cidr.1).1, "cidr");
}

#[test]
fn test_invalid_dynamic_blocks_are_errors() {
    for (body, want) in [
        (
            r#"dynamic "x" {
    for_each = []
    labels   = ["a"]
    content {}
  }"#,
            "labels are not supported",
        ),
        (
            r#"dynamic "x" { for_each = [] }"#,
            "a `content` block is required",
        ),
        (
            r#"dynamic "x" {
    content {}
  }"#,
            "`for_each` is required",
        ),
        (
            r#"dynamic {
    for_each = []
    content {}
  }"#,
            "needs one label",
        ),
        (
            r#"dynamic "x" {
    for_each = []
    iterator = "a.b"
    content {}
  }"#,
            "`iterator` must be a name",
        ),
        (
            r#"dynamic "lifecycle" {
    for_each = []
    content {}
  }"#,
            "cannot generate meta-argument blocks",
        ),
    ] {
        let src = format!("resource \"a_b\" \"r\" {{\n  {body}\n}}\n");
        let e = err_of(hcl(&src));
        assert!(e.contains(want), "{src}\n{e}");
    }
}

// ─── Templates and function calls ────────────────────────────────────────────

fn template(src: &str) -> Vec<TemplatePart> {
    match parse_expression_str(src).unwrap() {
        Expression::Template(parts) => parts,
        other => panic!("{src}: {other:?}"),
    }
}

fn lit(s: &str) -> TemplatePart {
    TemplatePart::Literal(s.into())
}

#[test]
fn test_strip_markers_on_interpolations() {
    // As OpenTofu (`tofu console` gives "axb"): all adjacent whitespace, newlines included.
    let parts = template("\"a  \\n\\n  ${~ \"x\" ~}  \\n\\n b\"");
    assert_eq!(parts[0], lit("a"));
    assert_eq!(parts[2], lit("b"));
    // One side only
    let parts = template("\"a  ${~ var.x}  b\"");
    assert_eq!((&parts[0], &parts[2]), (&lit("a"), &lit("  b")));
    let parts = template("\"a  ${var.x ~}  b\"");
    assert_eq!((&parts[0], &parts[2]), (&lit("a  "), &lit("b")));
}

#[test]
fn test_template_directives_parse_with_strip_markers() {
    let parts = template(
        "<<EOT\n<%{ if var.on ~}\n  yes  \n%{~ else ~}\n  no \n%{~ endif ~}\n>%{ for k, v in var.m }${k}=${v},%{ endfor }\nEOT",
    );
    assert_eq!(parts[0], lit("<"));
    assert_eq!(
        parts[1],
        TemplatePart::If {
            condition: Box::new(reference("var.on")),
            then_parts: vec![lit("yes")],
            else_parts: vec![lit("no")],
        }
    );
    assert_eq!(parts[2], lit(">"));
    let TemplatePart::For {
        key_var,
        value_var,
        collection,
        body,
    } = &parts[3]
    else {
        panic!("{:?}", parts[3]);
    };
    assert_eq!((key_var.as_deref(), value_var.as_str()), (Some("k"), "v"));
    assert_eq!(**collection, reference("var.m"));
    assert_eq!(body.len(), 4);
    assert_eq!(body[1], lit("="));
    assert_eq!(parts[4], lit("\n"));

    // tf.json strings are templates too.
    let ws = json(r#"{"locals": {"t": "%{ if true }a%{ endif }"}}"#).unwrap();
    assert!(
        matches!(&ws.locals["t"], Expression::Template(p) if matches!(p[0], TemplatePart::If { .. }))
    );
}

#[test]
fn test_argument_expansion_parses() {
    let call = |src: &str| match parse_expression_str(src).unwrap() {
        Expression::FunctionCall {
            name,
            args,
            expand_last,
        } => (name, args.len(), expand_last),
        other => panic!("{other:?}"),
    };
    assert_eq!(
        call("concat(var.a, var.lists...)"),
        ("concat".into(), 2, true)
    );
    assert_eq!(call("concat(var.a, var.b)"), ("concat".into(), 2, false));
    let ws = json(r#"{"locals": {"x": "${max(var.n...)}"}}"#).unwrap();
    assert!(matches!(
        &ws.locals["x"],
        Expression::FunctionCall {
            expand_last: true,
            ..
        }
    ));
}

// ─── lifecycle, moved, removed, terraform ────────────────────────────────────

#[test]
fn test_lifecycle_additions_parse() {
    let hcl_ws = hcl(r#"
resource "a_b" "x" {
  lifecycle {
    ignore_changes       = [tags, scaling_config[0].desired_size, tags["Name"]]
    replace_triggered_by = [a_b.y, a_b.z[0].id]
    precondition {
      condition     = var.ok
      error_message = "not ok"
    }
    postcondition {
      condition     = self.id != ""
      error_message = "no id"
    }
  }
}"#)
    .unwrap();
    let json_ws = json(
        r#"{"resource": {"a_b": {"x": {"lifecycle": {
  "ignore_changes": ["tags", "scaling_config[0].desired_size", "tags[\"Name\"]"],
  "replace_triggered_by": ["a_b.y", "${a_b.z[0].id}"],
  "precondition": [{"condition": "${var.ok}", "error_message": "not ok"}],
  "postcondition": {"condition": "${self.id != \"\"}", "error_message": "no id"}}}}}}"#,
    )
    .unwrap();
    for ws in [hcl_ws, json_ws] {
        let lc = &ws.resources[0].lifecycle;
        assert_eq!(
            lc.ignore_changes,
            ["tags", "scaling_config[0].desired_size", "tags[\"Name\"]"]
        );
        assert_eq!(lc.replace_triggered_by[0], reference("a_b.y"));
        assert!(matches!(&lc.replace_triggered_by[1], Expression::Reference(p) if p.len() == 4));
        assert_eq!(lc.preconditions[0].condition, reference("var.ok"));
        assert_eq!(lc.preconditions[0].error_message, "not ok");
        assert_eq!(lc.postconditions[0].error_message, "no id");
    }
    // A legacy `a.0.b` index is written as `a[0].b`.
    let ws = hcl("resource \"a_b\" \"x\" {\n  lifecycle {\n    ignore_changes = [a.0.b]\n  }\n}")
        .unwrap();
    assert_eq!(ws.resources[0].lifecycle.ignore_changes, ["a[0].b"]);
    // In `depends_on` too: `a_b.y.0` is `a_b.y[0]`, as in OpenTofu (before, `a_b.y`).
    let ws = hcl("resource \"a_b\" \"x\" {\n  depends_on = [a_b.y.0, a_b.z[1]]\n}").unwrap();
    assert_eq!(ws.resources[0].depends_on, ["a_b.y[0]", "a_b.z[1]"]);
    let ws = json(r#"{"resource": {"a_b": {"x": {"lifecycle": {"ignore_changes": ["a.0.b"]}}}}}"#)
        .unwrap();
    assert_eq!(ws.resources[0].lifecycle.ignore_changes, ["a[0].b"]);
    // A second lifecycle block would replace the first (and its conditions).
    let e = err_of(hcl(
        "resource \"a_b\" \"x\" {\n  lifecycle {\n    precondition {\n      condition = false\n    }\n  }\n  lifecycle {\n    create_before_destroy = true\n  }\n}",
    ));
    assert!(e.contains("only one lifecycle block"), "{e}");

    for (lifecycle, want) in [
        ("ignore_changes = [tags[var.k]]", "not an attribute path"),
        ("ignore_changes = [tags[*]]", "not an attribute path"),
        (
            "ignore_changes = [tags[\"a${x}\"]]",
            "not an attribute path",
        ),
        (
            "ignore_changes = [\"tags[var.k]\"]",
            "not an attribute path",
        ),
        (
            "replace_triggered_by = [\"${upper(a)}\"]",
            "is not a reference",
        ),
        (
            "precondition {\n error_message = \"x\"\n}",
            "needs a `condition`",
        ),
        ("bogus {}", "unknown lifecycle block `bogus`"),
    ] {
        let src = format!("resource \"a_b\" \"x\" {{\n  lifecycle {{\n {lifecycle}\n }}\n}}\n");
        let e = err_of(hcl(&src));
        assert!(e.contains(want), "{src}\n{e}");
    }
}

#[test]
fn test_moved_and_removed_blocks_parse() {
    let hcl_ws = hcl(r#"
moved {
  from = aws_s3_bucket.b
  to   = module.s3.aws_s3_bucket.b
}
moved {
  from = module.gcr
  to   = module.gcr[0]
}
removed {
  from = module.old.aws_x.y
  lifecycle {
    destroy = false
  }
}
removed {
  from = aws_x.z
}"#)
    .unwrap();
    let json_ws = json(
        r#"{"moved": [{"from": "aws_s3_bucket.b", "to": "module.s3.aws_s3_bucket.b"},
                     {"from": "module.gcr", "to": "module.gcr[0]"}],
           "removed": [{"from": "module.old.aws_x.y", "lifecycle": {"destroy": false}},
                       {"from": "aws_x.z"}]}"#,
    )
    .unwrap();
    for ws in [hcl_ws, json_ws] {
        assert_eq!(
            ws.moved,
            [
                MovedBlock {
                    from: "aws_s3_bucket.b".into(),
                    to: "module.s3.aws_s3_bucket.b".into()
                },
                MovedBlock {
                    from: "module.gcr".into(),
                    to: "module.gcr[0]".into()
                },
            ]
        );
        assert_eq!(
            ws.removed,
            [
                RemovedBlock {
                    from: "module.old.aws_x.y".into(),
                    destroy: Some(false)
                },
                RemovedBlock {
                    from: "aws_x.z".into(),
                    destroy: None
                },
            ]
        );
    }

    for (src, want) in [
        ("moved {\n  from = aws_x.a\n}", "`to` is required"),
        (
            "moved {\n  from = var.x\n  to = aws_x.b\n}",
            "is not a resource or module address",
        ),
        (
            "removed {\n  from = module.a[\"k\"].aws_x.y\n}",
            "names an instance",
        ),
        (
            "removed {\n  from = aws_x.a\n  lifecycle {\n    destroy = true\n  }\n  lifecycle {\n    destroy = false\n  }\n}",
            "only one lifecycle block",
        ),
        (
            "moved \"x\" {\n  from = aws_x.a\n  to = aws_x.b\n}",
            "take no labels",
        ),
        (
            "moved {\n  from = data.aws_x.a\n  to = data.aws_x.b\n}",
            "is not a resource or module address",
        ),
        (
            "moved {\n  from = aws_x.a[var.k]\n  to = aws_x.b\n}",
            "is not a resource or module address",
        ),
        (
            "removed {\n  from = aws_x.a\n  lifecycle {\n    destroy = var.d\n  }\n}",
            "literal true or false",
        ),
        (
            "removed {\n  from = aws_x.a\n  provisioner \"local-exec\" {}\n}",
            "`provisioner` blocks are not supported",
        ),
    ] {
        let e = err_of(hcl(src));
        assert!(e.contains(want), "{src}\n{e}");
    }
}

#[test]
fn test_provider_meta_and_configuration_aliases_are_accepted() {
    let ws = hcl(r#"
terraform {
  required_providers {
    aws = {
      source                = "hashicorp/aws"
      configuration_aliases = [aws.west, aws.east]
    }
  }
  provider_meta "aws" {
    user_agent = ["github.com/terraform-aws-modules"]
  }
}"#)
    .unwrap();
    let tf = ws.terraform_settings.unwrap();
    assert_eq!(
        tf.required_providers["aws"].configuration_aliases,
        ["aws.west", "aws.east"]
    );
    // Flagged, so loading warns that it is ignored.
    assert!(tf.provider_meta);

    let ws = json(r#"{"terraform": {"provider_meta": {"google": {"module_name": "m"}}}}"#).unwrap();
    assert!(ws.terraform_settings.unwrap().provider_meta);
    let ws = json(
        r#"{"terraform": {"required_providers": {"aws": {"source": "hashicorp/aws", "configuration_aliases": ["aws.west"]}}}}"#,
    )
    .unwrap();
    let aws = &ws.terraform_settings.unwrap().required_providers["aws"];
    assert_eq!(aws.configuration_aliases, ["aws.west"]);
}

// ─── Refused at load until the track that runs them ──────────────────────────

#[test]
fn test_new_constructs_are_refused_at_load() {
    let cases = [
        (
            "resource \"a_b\" \"x\" {\n  dynamic \"d\" {\n    for_each = []\n    content {}\n  }\n}",
            "a_b.x: dynamic blocks are not supported yet",
        ),
        (
            "locals {\n  t = \"%{ if true }a%{ endif }\"\n}",
            "local.t: template directives",
        ),
        (
            "output \"o\" {\n  value = concat([]...)\n}",
            "output.o: argument expansion (`...`) in concat()",
        ),
        ("moved {\n  from = a_b.x\n  to = a_b.y\n}", "`moved` blocks are not supported yet"),
        ("removed {\n  from = a_b.x\n}", "`removed` blocks are not supported yet"),
        (
            "data \"a_b\" \"x\" {\n  lifecycle {\n    postcondition {\n      condition = true\n    }\n  }\n}",
            "data.a_b.x: lifecycle precondition and postcondition blocks are not supported yet",
        ),
        (
            "resource \"a_b\" \"x\" {\n  lifecycle {\n    precondition {\n      condition = true\n    }\n  }\n}",
            "precondition and postcondition blocks are not supported yet",
        ),
        (
            "resource \"a_b\" \"x\" {\n  lifecycle {\n    replace_triggered_by = [a_b.y]\n  }\n}",
            "replace_triggered_by is not supported yet",
        ),
        (
            "resource \"a_b\" \"x\" {\n  lifecycle {\n    ignore_changes = [a[0].b]\n  }\n}",
            "only top-level attribute names are supported yet, got `a[0].b`",
        ),
        // Map keys are templates parsed at evaluation; refused at load all the same.
        (
            "locals {\n  a = try({ \"%{ if true }a%{ endif }\" = 1 }, {})\n}",
            "local.a: template directives",
        ),
        (
            "locals {\n  b = can({ (concat([\"k\"]...)[0]) = 1 })\n}",
            "local.b: argument expansion",
        ),
        // So are reference indexes, kept as text too.
        (
            "locals {\n  m = {}\n  c = try(local.m[concat([\"k\"]...)[0]], 1)\n}",
            "local.c: argument expansion",
        ),
    ];
    for (src, want) in cases {
        hcl(src).unwrap();
        let dir = dir_with(&[("main.tf", src)]);
        let e = err_of(load_workspace(dir.path()));
        assert!(e.contains(want), "{src}\n{e}");
    }
    // A directive arriving through a .tfvars value.
    let dir = dir_with(&[
        ("main.tf", "variable \"v\" {}\n"),
        ("terraform.tfvars", "v = \"%{ if true }x%{ endif }\"\n"),
    ]);
    let e = err_of(load_workspace(dir.path()));
    assert!(e.contains("var.v: template directives"), "{e}");
    // A dynamic block nested in a static nested block.
    let dir = dir_with(&[(
        "main.tf",
        "resource \"a_b\" \"x\" {\n  outer {\n    dynamic \"d\" {\n      for_each = []\n      content {}\n    }\n  }\n}",
    )]);
    let e = err_of(load_workspace(dir.path()));
    assert!(
        e.contains("a_b.x: dynamic blocks are not supported yet"),
        "{e}"
    );

    // Top-level `ignore_changes` names still load.
    let dir = dir_with(&[(
        "main.tf",
        "resource \"a_b\" \"x\" {\n  lifecycle {\n    ignore_changes = [tags]\n  }\n}",
    )]);
    load_workspace(dir.path()).unwrap();

    // In a child, the error names the module.
    let dir = dir_with(&[
        ("main.tf", "module \"a\" {\n  source = \"./a\"\n}\n"),
        ("a/main.tf", "module \"b\" {\n  source = \"./b\"\n}\n"),
        ("a/b/main.tf", "resource \"a_b\" \"x\" {\n  dynamic \"d\" {\n    for_each = []\n    content {}\n  }\n}"),
    ]);
    let e = err_of(load_tree(dir.path()));
    assert!(
        e.contains("module.a.module.b: a_b.x: dynamic blocks are not supported yet"),
        "{e}"
    );

    // Every place an expression can be: provider blocks, variables, outputs, module calls.
    for (files, want) in [
        (
            vec![("main.tf", "provider \"p\" {\n  dynamic \"d\" {\n    for_each = []\n    content {}\n  }\n}")],
            "provider.p: dynamic blocks",
        ),
        (
            vec![("main.tf", "variable \"v\" {\n  default = max([1]...)\n}")],
            "var.v: argument expansion",
        ),
        (
            vec![("main.tf", "variable \"v\" {\n  validation {\n    condition = max([1]...) > 0\n  }\n}")],
            "var.v: argument expansion",
        ),
        (
            vec![("main.tf", "output \"o\" {\n  value = 1\n  precondition {\n    condition = \"%{ if true }x%{ endif }\" == \"x\"\n  }\n}")],
            "output.o: template directives",
        ),
        (
            vec![
                ("main.tf", "module \"a\" {\n  source = \"./a\"\n  x = max([1]...)\n}\n"),
                ("a/main.tf", "variable \"x\" {}\n"),
            ],
            "module.a: argument expansion",
        ),
    ] {
        let dir = dir_with(&files);
        let e = err_of(load_tree(dir.path()));
        assert!(e.contains(want), "{files:?}\n{e}");
    }
}

#[test]
fn test_tf_json_dynamic_inside_a_nested_block_is_refused() {
    // Without the schema a nested block is an object, so `dynamic` there would be sent as an
    // argument (and dropped for providers).
    for src in [
        r#"{"provider": {"azurerm": {"features": {"dynamic": {"key_vault": {"for_each": [], "content": {}}}}}}}"#,
        r#"{"resource": {"a_b": {"x": {"ingress": [{"dynamic": {"c": {"for_each": [], "content": {}}}}]}}}}"#,
        // HCL JSON also allows a list of label objects
        r#"{"resource": {"a_b": {"x": {"ingress": {"dynamic": [{"c": {"for_each": [], "content": {}}}]}}}}}"#,
    ] {
        let e = err_of(json(src));
        assert!(e.contains("holds a `dynamic` block"), "{src}\n{e}");
    }
    // Meta-arguments are never blocks.
    json(r#"{"resource": {"a_b": {"x": {"for_each": {"dynamic": "a", "static": "b"}}}}}"#).unwrap();
    // A `dynamic` key that is not shaped like dynamic blocks is an ordinary map key.
    json(r#"{"resource": {"kubernetes_manifest": {"m": {"manifest": {"spec": {"dynamic": "strict"}}}}}}"#)
        .unwrap();
    json(r#"{"provider": {"aws": {"default_tags": {"tags": {"dynamic": "yes"}}}}}"#).unwrap();
}

#[test]
fn test_tfvars_json_map_keys_are_literal() {
    // A JSON key is not a template, so it is no directive to refuse.
    let dir = dir_with(&[
        ("main.tf", "variable \"m\" {}\n"),
        (
            "terraform.tfvars.json",
            r#"{"m": {"%{ if x }literal%{ endif }": "v"}}"#,
        ),
    ]);
    let ws = load_workspace(dir.path()).unwrap();
    let Some(Expression::Literal(Value::Map(entries))) = &ws.variables[0].default else {
        panic!("{:?}", ws.variables[0].default);
    };
    assert_eq!(entries[0].0, "%%{ if x }literal%%{ endif }");
}

#[test]
fn test_argument_and_block_of_one_name_are_refused() {
    // tf.json writes static blocks as arguments: with `dynamic` blocks of the same name, one
    // would silently replace the other.
    let e = err_of(json(
        r#"{"resource": {"a_b": {"x": {"ingress": [{"p": 1}],
            "dynamic": {"ingress": {"for_each": "${var.r}", "content": {}}}}}}}"#,
    ));
    assert!(
        e.contains("`ingress` is set both as an argument and as a block"),
        "{e}"
    );
    for src in [
        "resource \"a_b\" \"x\" {\n  dynamic \"ingress\" {\n    for_each = []\n    content {}\n  }\n  ingress = []\n}",
        "resource \"a_b\" \"x\" {\n  ingress {}\n  ingress = []\n}",
        "provider \"p\" {\n  dynamic \"d\" {\n    for_each = []\n    content {}\n  }\n  d = {}\n}",
        "resource \"a_b\" \"x\" {\n  outer {\n    inner = 1\n    inner {}\n  }\n}",
    ] {
        let e = err_of(hcl(src));
        assert!(e.contains("is set both as an argument and as a block"), "{src}\n{e}");
    }
    // dynamic blocks in a provider block parse, in HCL and tf.json.
    let ws = hcl("provider \"p\" {\n  dynamic \"d\" {\n    for_each = []\n    content {}\n  }\n}")
        .unwrap();
    assert!(matches!(
        ws.providers[0].config["d"],
        Expression::DynamicBlocks { .. }
    ));
    let ws = json(r#"{"provider": {"p": {"dynamic": {"d": {"for_each": [], "content": {}}}}}}"#)
        .unwrap();
    assert!(matches!(
        ws.providers[0].config["d"],
        Expression::DynamicBlocks { .. }
    ));
}
