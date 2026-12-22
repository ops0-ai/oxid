//! Fail-closed evaluation, unknown values, locals and lifecycle decisions.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use dashmap::DashMap;
use oxid::config::types::{LifecycleConfig, WorkspaceConfig};
use oxid::dag::resource_graph::build_resource_dag;
use oxid::executor::engine::{
    apply_ignore_changes, attributes_to_json, build_variable_defaults, check_prevent_destroy,
    determine_action, eval_expression, validate_locals, EvalContext, EvalScope, ResourceAction,
};
use oxid::executor::eval::to_json;
use oxid::executor::unknown::{contains_unknown, is_unknown, unknown, UNKNOWN_SENTINEL};
use oxid::hcl::parser::parse_hcl;
use serde_json::{json, Value};

#[path = "common/states.rs"]
mod states;

fn parse(src: &str) -> anyhow::Result<WorkspaceConfig> {
    parse_hcl(src, Path::new("test.tf"))
}

fn ctx(ws: &WorkspaceConfig, states: &[(&str, Value)]) -> EvalContext {
    let map = DashMap::new();
    for (k, v) in states {
        map.insert(k.to_string(), states::state(v, None, &[]));
    }
    EvalContext::for_workspace(ws, build_variable_defaults(ws).unwrap(), Arc::new(map))
}

/// Evaluate the attributes of the first resource.
fn eval_attrs(ws: &WorkspaceConfig, states: &[(&str, Value)]) -> anyhow::Result<Value> {
    attributes_to_json(&ws.resources[0].attributes, &ctx(ws, states))
}

fn err_of(r: anyhow::Result<impl std::fmt::Debug>) -> String {
    format!("{:#}", r.expect_err("expected an error"))
}

/// Load `src` as the `name` file of a directory, as every command does.
fn load_file(name: &str, src: &str) -> anyhow::Result<WorkspaceConfig> {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(name), src).unwrap();
    oxid::config::loader::load_workspace(dir.path())
}

fn load(src: &str) -> anyhow::Result<WorkspaceConfig> {
    load_file("main.tf", src)
}

// ─── Parser: unsupported constructs are errors ─────────────────────────────

#[test]
fn unsupported_top_level_blocks_error() {
    // Parsed (design 0007, section 3), refused at load until the engine runs them.
    for (block, src) in [
        ("import", "import {\n  to = a_b.x\n  id = \"i\"\n}\n"),
        (
            "check",
            "check \"c\" {\n  assert {\n    condition = true\n    error_message = \"m\"\n  }\n}\n",
        ),
    ] {
        parse(src).unwrap();
        let e = err_of(load(src));
        assert!(e.contains("not supported yet"), "{}: {}", block, e);
        assert!(e.contains(block), "{}", e);
    }
    // Parsed and loaded (T6 runs them).
    for src in [
        "moved {\n  from = a_b.x\n  to = a_b.y\n}\n",
        "removed {\n  from = a_b.x\n}\n",
    ] {
        parse(src).unwrap();
        load(src).unwrap();
    }
    let e = err_of(parse("bogus \"x\" {\n}\n"));
    assert!(e.contains("unknown top-level block type `bogus`"), "{}", e);
}

#[test]
fn dynamic_blocks_and_provisioners_error() {
    // `dynamic` blocks load and evaluate since T4 (modules_eval_test.rs); provisioners do not.
    let src = r#"resource "aws_sg" "x" {
  dynamic "ingress" {
    for_each = [1]
    content { from_port = ingress.value }
  }
}"#;
    load(src).unwrap();

    // Parsed (design 0007, section 3), refused at load until the engine runs them.
    let src = r#"resource "null_resource" "x" {
  provisioner "local-exec" { command = "echo hi" }
}"#;
    assert_eq!(parse(src).unwrap().resources[0].provisioners.len(), 1);
    let e = err_of(load(src));
    assert!(
        e.contains("provisioner blocks are not supported yet"),
        "{}",
        e
    );
}

#[test]
fn lifecycle_parsing() {
    let ws = parse(
        r#"resource "a_b" "x" {
  lifecycle {
    prevent_destroy       = true
    create_before_destroy = true
    ignore_changes        = [tags, ami]
  }
}
resource "a_b" "y" {
  lifecycle { ignore_changes = all }
}"#,
    )
    .unwrap();
    let lc = &ws.resources[0].lifecycle;
    assert!(lc.prevent_destroy && lc.create_before_destroy);
    assert_eq!(lc.ignore_changes, vec!["tags", "ami"]);
    assert_eq!(ws.resources[1].lifecycle.ignore_changes, vec!["all"]);

    let src = r#"resource "a_b" "x" {
  lifecycle { replace_triggered_by = [a_b.y] }
}"#;
    parse(src).unwrap();
    load(src).unwrap();
}

/// A provider version with a `v` prefix is refused, as `tofu validate` refuses it (module
/// versions take one).
#[test]
fn test_provider_version_with_v_prefix_is_refused() {
    for v in ["v3.2.0", ">= 3.0, < v4"] {
        let src = format!(
            "terraform {{\n  required_providers {{\n    null = {{ source = \"hashicorp/null\", version = \"{v}\" }}\n  }}\n}}\n"
        );
        assert!(err_of(parse(&src)).contains("a \"v\" prefix should not be used"));
    }
    parse("terraform {\n  required_providers {\n    null = { version = \">= 3.0\" }\n  }\n}\n")
        .unwrap();
}

/// Bools written as strings convert as cty converts them: OpenTofu 1.11.5 plans "true" and
/// "0", and refuses "yes" and "TRUE" ("Unsuitable value: a bool is required").
#[test]
fn test_lifecycle_string_bools_convert_as_opentofu() {
    let ws = parse(
        r#"resource "a_b" "x" {
  lifecycle {
    create_before_destroy = "true"
    prevent_destroy       = "0"
  }
}
resource "a_b" "y" {
  lifecycle {
    create_before_destroy = "1"
    prevent_destroy       = "false"
  }
}"#,
    )
    .unwrap();
    let (x, y) = (&ws.resources[0].lifecycle, &ws.resources[1].lifecycle);
    assert!(x.create_before_destroy && !x.prevent_destroy);
    assert!(y.create_before_destroy && !y.prevent_destroy);
    for bad in [r#""yes""#, r#""TRUE""#] {
        let src =
            format!("resource \"a_b\" \"x\" {{\n  lifecycle {{ prevent_destroy = {bad} }}\n}}");
        assert!(err_of(parse(&src)).contains("must be a literal true or false"));
    }
}

// ─── Functions and operators ───────────────────────────────────────────────

#[test]
fn unknown_function_is_an_error_naming_it() {
    let ws = parse(r#"resource "a_b" "x" { v = frobnicate("a") }"#).unwrap();
    let e = err_of(eval_attrs(&ws, &[]));
    assert!(e.contains("frobnicate()"), "{}", e);
    assert!(e.contains("attribute `v`"), "{}", e);
}

#[test]
fn operators_evaluate_or_error() {
    let ws = parse(
        r#"resource "a_b" "x" {
  sum   = 1 + 2 * 3
  div   = 7 / 2
  cmp   = 5 > 3 && 2 <= 2
  eq    = "a" == "a"
  neq   = 1 != 1.0
  not   = !false
  neg   = -4
  modv  = 7 % 3
  cond  = 2 > 1 ? "yes" : "no"
  tmpl  = "${upper("ab")}-${1 + 1}"
  obj   = { k = lower("X"), n = [1 + 1, "z"] }
  fe    = [for s in ["a", "b"] : upper(s)]
  fm    = { for k, v in { a = 1, b = 2 } : k => v * 10 if v > 1 }
}"#,
    )
    .unwrap();
    let v = eval_attrs(&ws, &[]).unwrap();
    assert_eq!(v["sum"], json!(7));
    assert_eq!(v["div"], json!(3.5));
    assert_eq!(v["cmp"], json!(true));
    assert_eq!(v["eq"], json!(true));
    assert_eq!(v["neq"], json!(false));
    assert_eq!(v["not"], json!(true));
    assert_eq!(v["neg"], json!(-4));
    assert_eq!(v["modv"], json!(1));
    assert_eq!(v["cond"], json!("yes"));
    assert_eq!(v["tmpl"], json!("AB-2"));
    assert_eq!(v["obj"], json!({"k": "x", "n": [2, "z"]}));
    assert_eq!(v["fe"], json!(["A", "B"]));
    assert_eq!(v["fm"], json!({"b": 20}));

    for (src, needle) in [
        (r#"v = "a" * 2"#, "a number is required"),
        (r#"v = true + 1"#, "number required, but have bool"),
        (r#"v = 1 && true"#, "a bool is required"),
        (r#"v = [1][3]"#, "out of range"),
        (r#"v = "x${null}""#, "null value in a string template"),
    ] {
        let ws = parse(&format!("resource \"a_b\" \"x\" {{ {} }}", src)).unwrap();
        let e = err_of(eval_attrs(&ws, &[]));
        assert!(e.contains(needle), "{}: {}", src, e);
    }
}

/// As `tofu console` evaluates them (OpenTofu 1.11).
#[test]
fn list_functions_and_big_integers_match_opentofu() {
    let ws = parse(
        r#"resource "a_b" "x" {
  rev = reverse([1, "x"])
  sl  = slice(["a", "b", "c"], 1, 3)
  zm  = zipmap(["a", "a", "b"], [1, 2, 3])
  big = 12345678901234567890 + 1
  eq  = 12345678901234567890 == 12345678901234567891
  num = tonumber("12345678901234567890")
}"#,
    )
    .unwrap();
    let v = eval_attrs(&ws, &[]).unwrap();
    assert_eq!(v["rev"], json!(["x", 1]));
    assert_eq!(v["sl"], json!(["b", "c"]));
    assert_eq!(v["zm"], json!({"a": 2, "b": 3}));
    assert_eq!(v["big"], json!(12345678901234567891u64));
    assert_eq!(v["eq"], json!(false));
    assert_eq!(v["num"], json!(12345678901234567890u64));
    for (src, needle) in [
        (r#"v = slice(["a"], 1, 0)"#, "start_index"),
        (r#"v = slice(["a"], 0, 2)"#, "end_index"),
        (r#"v = zipmap(["a"], [])"#, "does not match"),
    ] {
        let ws = parse(&format!("resource \"a_b\" \"x\" {{ {} }}", src)).unwrap();
        let e = err_of(eval_attrs(&ws, &[]));
        assert!(e.contains(needle), "{}: {}", src, e);
    }
}

/// hclsyntax evaluates every item of an object constructor in order and keeps the last value
/// of a repeated key, however it is spelled (terraform-aws-modules/alb,
/// terraform-google-modules/network); hcl-edit refuses a repeat. Values from `tofu plan`.
#[test]
fn repeated_object_keys_keep_the_last_value() {
    let ws = load(
        r#"locals { k = "x" }
resource "a_b" "x" {
  a = { x = 1, x = 2 }
  b = { x = 1, "x" = 2, x = 3, "x" = 4 }
  c = { (local.k) = 1, (local.k) = 2, x = 5 }
  d = { "${local.k}" = 1, "${local.k}" = 2, x : 9 }
  e = { (local.k == "x" ? "p" : "q") = 1, (local.k == "x" ? "p" : "q") = 2 }
  f = {
    x = 1
    y = { z = 1, z = 2 }
    x = local.k == "x" ? "eq" : "ne"
  }
  g = "${jsonencode({ a = 1, a = 2 })}"
  h = [for i in [1, 2] : { n = i, n = i * 10 }]
  i = { a = 1, a /* c=d */ = 2, (local.k) = 1, (local.k) /* c */ = 3, "x" /* q:r */ : 4 }
}"#,
    )
    .unwrap();
    let v = eval_attrs(&ws, &[]).unwrap();
    assert_eq!(v["a"], json!({"x": 2}));
    assert_eq!(v["b"], json!({"x": 4}));
    assert_eq!(v["c"], json!({"x": 5}));
    assert_eq!(v["d"], json!({"x": 9}));
    assert_eq!(v["e"], json!({"p": 2}));
    assert_eq!(v["f"], json!({"x": "eq", "y": {"z": 2}}));
    assert_eq!(v["g"], json!(r#"{"a":2}"#));
    assert_eq!(v["h"], json!([{"n": 10}, {"n": 20}]));
    assert_eq!(v["i"], json!({"a": 2, "x": 4}));
    // The value a repeat replaces is still evaluated, and its error reported, as in OpenTofu.
    let ws = load(r#"resource "a_b" "x" { a = { x = file("nope.txt"), x = 2 } }"#).unwrap();
    assert!(err_of(eval_attrs(&ws, &[])).contains("no file exists at nope.txt"));
}

/// Exact as in OpenTofu 1.11.5: negation, numeric strings in comparisons and `%d`, and `1e23`
/// keeps its digits, as does a whole result past u64 (`18446744073709551615 + 1`).
#[test]
fn big_integers_stay_exact_as_in_opentofu() {
    let ws = parse(
        r#"resource "a_b" "x" {
  neg   = -(9223372036854775807)
  neg3  = -("9223372036854775807")
  cmp   = "9223372036854775807" > "9223372036854775806"
  cmp2  = "9223372036854775807" >= 9223372036854775806
  fmt   = format("%d", "9223372036854775807")
  fmt3  = format("%d", 1e23)
  e23   = "n${1e23}"
}"#,
    )
    .unwrap();
    let v = eval_attrs(&ws, &[]).unwrap();
    assert_eq!(v["neg"], json!(-9223372036854775807i64));
    assert_eq!(v["neg3"], json!(-9223372036854775807i64));
    assert_eq!(v["cmp"], json!(true));
    assert_eq!(v["cmp2"], json!(true));
    assert_eq!(v["fmt"], json!("9223372036854775807"));
    assert_eq!(v["fmt3"], json!("100000000000000000000000"));
    let ws = parse(
        r#"resource "a_b" "x" {
  v   = "n${18446744073709551615 + 1}"
  inf = tostring(1 / 0)
}"#,
    )
    .unwrap();
    let w = eval_attrs(&ws, &[]).unwrap();
    assert_eq!(w["v"], json!("n18446744073709551616"));
    assert_eq!(w["inf"], json!("+Inf"));
    assert_eq!(v["e23"], json!("n100000000000000000000000"));
}

/// As `tofu plan` shows them (OpenTofu 1.11.5): whole numbers beyond i64 are not clamped,
/// integers format and compare exactly, decoded JSON numbers are normalized, and numbers
/// turned into strings never use an exponent.
#[test]
fn big_numbers_match_opentofu() {
    let ws = parse(
        r#"resource "a_b" "x" {
  n19 = 1e19
  a   = "n${1e20}"
  g   = "n${-1e19}"
  neg = "n${-10000000000000000000}"
  d   = format("%d", 12345678901234567890)
  d2  = format("%d", 1e19)
  lt  = 9223372036854775807 < 9223372036854775806
  gt  = 18446744073709551615 > 18446744073709551614
  le  = 9007199254740993 <= 9007199254740992
  ge  = 9007199254740992 >= 9007199254740993
  j1  = jsonencode(jsondecode("1.0"))
  j3  = jsonencode(jsondecode("[1.0, 2e3, 1.5]"))
  dv  = "n${18014398509481984 / 2}"
  mx  = "n${max(1e16, 2)}"
}"#,
    )
    .unwrap();
    let v = eval_attrs(&ws, &[]).unwrap();
    assert_eq!(v["n19"], json!(10000000000000000000u64));
    assert_eq!(v["a"], json!("n100000000000000000000"));
    assert_eq!(v["g"], json!("n-10000000000000000000"));
    assert_eq!(v["neg"], json!("n-10000000000000000000"));
    assert_eq!(v["d"], json!("12345678901234567890"));
    assert_eq!(v["d2"], json!("10000000000000000000"));
    assert_eq!(v["lt"], json!(false));
    assert_eq!(v["gt"], json!(true));
    assert_eq!(v["le"], json!(false));
    assert_eq!(v["ge"], json!(false));
    assert_eq!(v["j1"], json!("1"));
    assert_eq!(v["j3"], json!("[1,2000,1.5]"));
    assert_eq!(v["dv"], json!("n9007199254740992"));
    assert_eq!(v["mx"], json!("n10000000000000000"));

    // .tf.json numbers too
    let ws = oxid::hcl::json_parser::parse_tf_json(
        r#"{"resource": {"a_b": {"x": {"big": 1e20}}}}"#,
        Path::new("test.tf.json"),
    )
    .unwrap();
    let v = eval_attrs(&ws, &[]).unwrap();
    assert_eq!(v["big"].as_f64(), Some(1e20));
    // A whole literal past 64 bits whose digits an f64 does not keep is refused, not rounded
    // (OpenTofu keeps -9223372036854775809 exactly). In .tf.json, serde rounds a number at
    // -2^63 into range first, so only those beyond it are caught there.
    let e = oxid::hcl::json_parser::parse_tf_json(
        r#"{"resource": {"a_b": {"x": {"neg": -12345678901234567890}}}}"#,
        Path::new("test.tf.json"),
    )
    .unwrap_err();
    assert!(
        format!("{e:#}").contains("more digits than oxid holds"),
        "{e:#}"
    );
    // Including ones whose f64 has few digits (99999999999999999999 rounds to 1e20), in a
    // template, after a comment, and in a standalone expression.
    for src in [
        "-9223372036854775809",
        "99999999999999999999",
        "-9999999999999999999",
        "- /* c */ 99999999999999999999",
        "\"n${99999999999999999999}\"",
        "[1, 99999999999999999999]",
    ] {
        let e = parse(&format!("resource \"a_b\" \"x\" {{ v = {src} }}")).unwrap_err();
        assert!(
            format!("{e:#}").contains("more digits than oxid holds"),
            "{src}: {e:#}"
        );
        let e = oxid::hcl::parser::parse_expression_str(src).unwrap_err();
        assert!(
            format!("{e:#}").contains("more digits than oxid holds"),
            "{src}: {e:#}"
        );
    }
    // A literal an f64 holds exactly is kept, whatever its form.
    let ws =
        parse("resource \"a_b\" \"x\" {\n  a = 100000000000000000000\n  b = 100e-1\n}").unwrap();
    let v = eval_attrs(&ws, &[]).unwrap();
    assert_eq!(v["a"].as_f64(), Some(1e20));
    assert_eq!(v["b"], json!(10));
}

/// A sensitive `for_each` fails what expands it, but not a destroy, which needs no keys
/// from it (they are in state).
#[test]
fn sensitive_for_each_does_not_block_destroy() {
    let ws = parse(
        r#"variable "s" {
  type      = map(string)
  sensitive = true
  default   = { a = "1" }
}
resource "null_resource" "x" {
  for_each = var.s
}"#,
    )
    .unwrap();
    let vd = build_variable_defaults(&ws).unwrap();
    let pm = oxid::executor::engine::build_provider_map(&ws);
    let e = err_of(build_resource_dag(&ws, &pm, &vd));
    assert!(e.contains("Invalid for_each argument"), "{e}");
    oxid::dag::resource_graph::build_destroy_dag(&ws, &pm, &vd).unwrap();
    let in_state = [oxid::state::models::ResourceState::new(
        "",
        "null_resource",
        "x",
        "null_resource.x[\"a\"]",
    )];
    assert_eq!(
        oxid::executor::engine::destroy_addresses(&ws, &[], &[], &in_state).unwrap(),
        vec!["null_resource.x[\"a\"]".to_string()]
    );
}

// ─── References ────────────────────────────────────────────────────────────

#[test]
fn undeclared_and_unset_references_error() {
    let ws = parse(
        r#"variable "noval" {}
resource "a_b" "x" { v = var.missing }"#,
    )
    .unwrap();
    assert!(err_of(eval_attrs(&ws, &[])).contains("undeclared variable `var.missing`"));

    let ws = parse(
        r#"variable "noval" {}
resource "a_b" "x" { v = var.noval }"#,
    )
    .unwrap();
    assert!(err_of(eval_attrs(&ws, &[])).contains("TF_VAR_noval"));

    let ws = parse(r#"resource "a_b" "x" { v = local.nope }"#).unwrap();
    assert!(err_of(eval_attrs(&ws, &[])).contains("undeclared local value `local.nope`"));

    let ws = parse(r#"resource "a_b" "x" { v = c_d.ghost.id }"#).unwrap();
    assert!(err_of(eval_attrs(&ws, &[])).contains("undeclared resource `c_d.ghost`"));

    let ws = parse(r#"resource "a_b" "x" { v = data.c_d.ghost.id }"#).unwrap();
    assert!(err_of(eval_attrs(&ws, &[])).contains("undeclared resource `data.c_d.ghost`"));
}

#[test]
fn declared_resource_without_state_is_unknown() {
    let ws = parse(
        r#"resource "a_b" "x" {
  id_ref = c_d.y.id
  tmpl   = "pre-${c_d.y.id}"
  fn     = upper(c_d.y.id)
  op     = c_d.y.n + 1
  known  = c_d.y.name
}
resource "c_d" "y" { name = "n" }"#,
    )
    .unwrap();
    // No state yet: everything is unknown
    let v = eval_attrs(&ws, &[]).unwrap();
    for k in ["id_ref", "tmpl", "fn", "op", "known"] {
        assert!(is_unknown(&v[k]), "{} = {}", k, v[k]);
    }
    // Planned state with an unknown id but a known name
    let planned = json!({"id": UNKNOWN_SENTINEL, "name": "n", "n": 1});
    let v = eval_attrs(&ws, &[("c_d.y", planned)]).unwrap();
    assert!(is_unknown(&v["id_ref"]) && is_unknown(&v["tmpl"]) && is_unknown(&v["fn"]));
    assert_eq!(v["op"], json!(2));
    assert_eq!(v["known"], json!("n"));
    // Applied state: fully known
    let v = eval_attrs(&ws, &[("c_d.y", json!({"id": "i-1", "name": "n", "n": 1}))]).unwrap();
    assert_eq!(v["tmpl"], json!("pre-i-1"));
    assert_eq!(v["fn"], json!("I-1"));
}

#[test]
fn indexed_instance_references() {
    let ws = parse(
        r#"resource "a_b" "x" {
  by_key   = c_d.y["k1"].id
  by_count = e_f.z[1].id
  splat    = e_f.z[*].id
}
resource "c_d" "y" {
  for_each = { k1 = 1 }
}
resource "e_f" "z" {
  count = 2
}"#,
    )
    .unwrap();
    let v = eval_attrs(
        &ws,
        &[
            ("c_d.y[\"k1\"]", json!({"id": "a"})),
            ("e_f.z[0]", json!({"id": "z0"})),
            ("e_f.z[1]", json!({"id": "z1"})),
        ],
    )
    .unwrap();
    assert_eq!(v["by_key"], json!("a"));
    assert_eq!(v["by_count"], json!("z1"));
    assert_eq!(v["splat"], json!(["z0", "z1"]));
}

// ─── Locals ────────────────────────────────────────────────────────────────

#[test]
fn locals_are_evaluated_in_dependency_order() {
    let ws = parse(
        r#"variable "env" { default = "dev" }
locals {
  full   = "${local.prefix}-app"
  prefix = "oxid-${var.env}"
  id     = c_d.y.id
}
resource "a_b" "x" {
  name = local.full
  ref  = local.id
}
resource "c_d" "y" {}"#,
    )
    .unwrap();
    let v = eval_attrs(&ws, &[]).unwrap();
    assert_eq!(v["name"], json!("oxid-dev-app"));
    assert!(
        is_unknown(&v["ref"]),
        "local depending on unknown is unknown"
    );
    let v = eval_attrs(&ws, &[("c_d.y", json!({"id": "y-1"}))]).unwrap();
    assert_eq!(v["ref"], json!("y-1"));
}

#[test]
fn local_cycle_is_an_error() {
    let ws = parse(
        r#"locals {
  a = local.b
  b = "${local.a}x"
}
resource "a_b" "x" { v = 1 }"#,
    )
    .unwrap();
    let e = err_of(validate_locals(&ctx(&ws, &[])));
    assert!(e.contains("cycle in local values"), "{}", e);
}

#[test]
fn dag_edges_follow_locals_transitively() {
    let ws = parse(
        r#"locals {
  vpc_id = aws_vpc.main.id
  wrapped = { id = local.vpc_id }
}
resource "aws_vpc" "main" { cidr_block = "10.0.0.0/16" }
resource "aws_subnet" "a" { vpc_id = local.wrapped.id }"#,
    )
    .unwrap();
    let vars = build_variable_defaults(&ws).unwrap();
    let (graph, nodes) = build_resource_dag(&ws, &HashMap::new(), &vars).unwrap();
    let vpc = nodes["aws_vpc.main"];
    let subnet = nodes["aws_subnet.a"];
    assert!(
        graph.contains_edge(vpc, subnet),
        "subnet must depend on vpc via locals"
    );
}

/// `try` and `can` catch only genuine evaluation failures: a feature oxid does not evaluate yet,
/// or a reference OpenTofu rejects before evaluating, is passed on (a fallback would give a
/// different value than OpenTofu).
#[test]
fn try_and_can_re_raise_unsupported_and_invalid() {
    let ws = parse(
        r#"locals {
  m = { a = 1 }
}
variable "unset" {}
resource "a_b" "x" {
  uv   = try(var.unset, "d")
  orr  = true || base64gzip("x") == ""
  app  = try(terraform.applying, false)
  ok7  = try(cidrhost("::/200", 1), "fallback")
  bare    = try(foo, "fb")
  barevar = try(var, "fb")
  barecnt = try(count, "fb")
  ok4  = try(path.module.foo, "fallback")
  ok5  = try(terraform.workspace[0], "fallback")
  ok6  = can(cidrnetmask("fd00::/64")) ? "x" : "fallback"
  gz   = try(base64gzip("x"), "y")
  f02  = try(format("web-%02d", 1), "web")
  fx   = try(format("%x", 255), "hex")
  f5s  = try(format("%5s", "a"), "pad")
  f2f  = try(format("%.2f", 1.5), "float")
  cidr = try(cidrhost("fd00::/64", 1), "none")
  can6 = can(cidrsubnet("fd00::/56", 8, 1))
  mod  = try(module.vpc.id, "x")
  cnt  = try(count.index, 0)
  slf  = try(self.id, "")
  tf   = try(terraform.foo, "")
  ok1  = try(local.m.missing, "fallback")
  ok2  = try(cidrhost("garbage/8", 1), "fallback")
  ok3  = try(format("%d", "x"), "fallback")
}"#,
    )
    .unwrap();
    let c = ctx(&ws, &[]);
    let attrs = &ws.resources[0].attributes;
    for (attr, want) in [
        ("gz", "base64gzip"),
        ("mod", "Reference to undeclared module"),
        ("cnt", "count.index is only valid"),
        (
            "slf",
            "Invalid \"self\" reference: The \"self\" object is not available in this context.",
        ),
        (
            "tf",
            "`terraform` has the attributes `workspace` and `applying` only",
        ),
        ("uv", "variable `unset` has no value"),
        ("orr", "base64gzip"),
        ("bare", "unknown name `foo`"),
        ("barevar", "invalid reference `var`"),
        ("barecnt", "invalid reference `count`"),
    ] {
        let r = eval_expression(&attrs[attr], &c);
        let e = r.expect_err(attr);
        assert!(
            oxid::executor::eval::is_uncatchable(&e),
            "{attr}: not typed: {e:#}"
        );
        assert!(format!("{e:#}").contains(want), "{attr}: {e:#}");
    }
    // The typed error itself is what `try` passes on.
    let e = eval_expression(&attrs["gz"], &c).unwrap_err();
    assert!(e
        .downcast_ref::<oxid::executor::eval::Unsupported>()
        .is_some());
    // `terraform.applying` evaluates (false outside apply), as do format flags and verbs and
    // IPv6 prefixes (T3).
    for (attr, want) in [
        ("app", json!(false)),
        ("f02", json!("web-01")),
        ("fx", json!("ff")),
        ("f5s", json!("    a")),
        ("f2f", json!("1.50")),
        ("cidr", json!("fd00::1")),
        ("can6", json!(true)),
    ] {
        assert_eq!(eval_expression(&attrs[attr], &c).unwrap(), want, "{attr}");
    }
    // Genuine failures still fall back.
    // Genuine failures, as in OpenTofu (`path.module.foo` traverses a string; there is no IPv6
    // netmask in OpenTofu either).
    for attr in ["ok1", "ok2", "ok3", "ok4", "ok5", "ok6", "ok7"] {
        assert_eq!(
            eval_expression(&attrs[attr], &c).unwrap(),
            json!("fallback"),
            "{attr}"
        );
    }
}

/// A cycle between locals is a configuration error, not a `try` fallback.
#[test]
fn local_cycle_through_try_is_an_error() {
    let ws = parse(
        r#"locals {
  a = try(local.b, 1)
  b = local.a
}
resource "a_b" "x" { v = local.a }"#,
    )
    .unwrap();
    let e = err_of(validate_locals(&ctx(&ws, &[])));
    assert!(e.contains("cycle in local values"), "{}", e);
}

/// A tf.json variable default is a literal value: neither its strings nor its keys are
/// templates (OpenTofu keeps `$${x}` and `k${1+1}` as written).
#[test]
fn tf_json_variable_default_is_literal() {
    let ws = oxid::hcl::json_parser::parse_tf_json(
        r#"{"variable": {"v": {"default": {"$${x}": "a", "k${1+1}": "b", "plain": "$${y}"}}}}"#,
        Path::new("t.tf.json"),
    )
    .unwrap();
    let c = ctx(&ws, &[]);
    assert_eq!(
        to_json(&c.var_values["v"]).unwrap(),
        json!({"$${x}": "a", "k${1+1}": "b", "plain": "$${y}"})
    );
}

/// tf.json object keys holding an interpolation are templates, as in OpenTofu.
#[test]
fn tf_json_object_keys_are_templates() {
    let ws = oxid::hcl::json_parser::parse_tf_json(
        r#"{"variable": {"env": {"default": "prod"}},
            "resource": {"a_b": {"x": {"tags": {"${var.env}": "x", "plain": "y", "$${lit}": "z"}}}}}"#,
        Path::new("t.tf.json"),
    )
    .unwrap();
    let v = eval_attrs(&ws, &[]).unwrap();
    assert_eq!(v["tags"], json!({"prod": "x", "plain": "y", "${lit}": "z"}));
}

/// A `depends_on` entry is a resource or one instance with a literal key, nothing more: an
/// attribute or a computed key would otherwise add no edge at all.
#[test]
fn depends_on_entries_are_resource_addresses() {
    for dep in ["c_d.y[local.l[0]]", "c_d.y[0].id", "c_d.y.id"] {
        let ws = parse(&format!(
            "locals {{\n  l = [0]\n}}\nresource \"c_d\" \"y\" {{ count = 1 }}\nresource \"a_b\" \"x\" {{ depends_on = [{dep}] }}"
        ))
        .unwrap();
        let vars = build_variable_defaults(&ws).unwrap();
        let e = err_of(build_resource_dag(&ws, &HashMap::new(), &vars).map(|_| ()));
        assert!(e.contains("depends_on"), "{dep}: {e}");
    }
}

/// `depends_on` with an index (`.0` or `[0]`) waits for that instance, or for the whole
/// resource when it has no such instance, never for nothing.
#[test]
fn depends_on_index_falls_back_to_the_resource() {
    let ws = parse(
        r#"resource "c_d" "y" {}
resource "c_d" "z" { count = 2 }
resource "a_b" "x" { depends_on = [c_d.y.0, c_d.z.1] }"#,
    )
    .unwrap();
    let vars = build_variable_defaults(&ws).unwrap();
    let (graph, nodes) = build_resource_dag(&ws, &HashMap::new(), &vars).unwrap();
    let x = nodes["a_b.x"];
    assert!(
        graph.contains_edge(nodes["c_d.y"], x),
        "c_d.y.0: whole resource"
    );
    assert!(
        graph.contains_edge(nodes["c_d.z[1]"], x),
        "c_d.z.1: that instance"
    );
    assert!(
        !graph.contains_edge(nodes["c_d.z[0]"], x),
        "c_d.z.1: not the others"
    );
}

#[test]
fn count_on_unknown_value_errors() {
    let ws = parse(
        r#"resource "c_d" "y" {}
resource "a_b" "x" { count = c_d.y.n }"#,
    )
    .unwrap();
    let vars = build_variable_defaults(&ws).unwrap();
    let e = err_of(build_resource_dag(&ws, &HashMap::new(), &vars).map(|_| ()));
    assert!(e.contains("Invalid count argument"), "{}", e);
}

// ─── Unknown sentinel ──────────────────────────────────────────────────────

#[test]
fn unknown_helpers_and_msgpack_codec() {
    let v = json!({"a": UNKNOWN_SENTINEL, "b": [1, "x"], "c": null});
    assert!(contains_unknown(&v) && !is_unknown(&v) && is_unknown(&unknown()));

    use oxid::cty::Type;
    use oxid::provider::protocol::{decode_msgpack_json, encode_json_msgpack};
    let ty = Type::object(
        [
            ("a".to_string(), Type::String),
            (
                "b".to_string(),
                Type::tuple(vec![Type::Number, Type::String]),
            ),
            ("c".to_string(), Type::String),
        ]
        .into(),
    );
    let bytes = encode_json_msgpack(&v, &ty).unwrap();
    // cty unknown: fixext1 (0xd4), ext type 0, one data byte
    assert!(
        bytes.windows(3).any(|w| w == [0xd4, 0x00, 0x00]),
        "{:?}",
        bytes
    );
    let back = decode_msgpack_json(&bytes, &ty).unwrap();
    assert_eq!(back, v, "unknown survives the round trip; null stays null");

    // Values without unknowns: keys in order, integers as integers, floats as float64
    let plain = json!({"n": 1, "s": "x", "f": 1.5});
    let ty = Type::object(
        [
            ("n".to_string(), Type::Number),
            ("s".to_string(), Type::String),
            ("f".to_string(), Type::Number),
        ]
        .into(),
    );
    let mut want = Vec::new();
    rmpv::encode::write_value(
        &mut want,
        &rmpv::Value::Map(vec![
            ("f".into(), rmpv::Value::F64(1.5)),
            ("n".into(), 1.into()),
            ("s".into(), "x".into()),
        ]),
    )
    .unwrap();
    assert_eq!(encode_json_msgpack(&plain, &ty).unwrap(), want);
}

#[test]
fn formatter_distinguishes_null_from_unknown() {
    use oxid::output::formatter::format_output_value;
    assert_eq!(format_output_value(&unknown(), 0), "(known after apply)");
    assert_eq!(format_output_value(&Value::Null, 0), "null");
}

// ─── Lifecycle decisions ───────────────────────────────────────────────────

#[test]
fn ignore_changes_replaces_with_prior_values() {
    let config = json!({"ami": "new", "tags": {"a": "2"}, "size": "big"});
    let prior = json!({"ami": "old", "tags": {"a": "1"}, "size": "small", "id": "i-1"});
    let out = apply_ignore_changes(&config, &prior, &["tags".into(), "ami".into()]);
    assert_eq!(
        out,
        json!({"ami": "old", "tags": {"a": "1"}, "size": "big"})
    );
    let all = apply_ignore_changes(&config, &prior, &["all".into()]);
    assert_eq!(
        all,
        json!({"ami": "old", "tags": {"a": "1"}, "size": "small"})
    );
    assert_eq!(apply_ignore_changes(&config, &prior, &[]), config);
}

#[test]
fn prevent_destroy_blocks_delete_and_replace() {
    let lc = LifecycleConfig {
        prevent_destroy: true,
        ..Default::default()
    };
    for action in [ResourceAction::Delete, ResourceAction::Replace] {
        let e = err_of(check_prevent_destroy("a_b.x", &action, &lc));
        assert!(
            e.contains("a_b.x") && e.contains("prevent_destroy"),
            "{}",
            e
        );
    }
    for action in [
        ResourceAction::Create,
        ResourceAction::Update,
        ResourceAction::NoOp,
    ] {
        check_prevent_destroy("a_b.x", &action, &lc).unwrap();
    }
    check_prevent_destroy(
        "a_b.x",
        &ResourceAction::Delete,
        &LifecycleConfig::default(),
    )
    .unwrap();
}

#[test]
fn determine_action_cases() {
    let a = json!({"x": 1});
    let b = json!({"x": 2});
    assert_eq!(
        determine_action(None, Some(&a), &[]),
        ResourceAction::Create
    );
    assert_eq!(
        determine_action(Some(&a), Some(&a), &[]),
        ResourceAction::NoOp
    );
    assert_eq!(
        determine_action(Some(&a), Some(&b), &[]),
        ResourceAction::Update
    );
    assert_eq!(
        determine_action(Some(&a), Some(&b), &["x".into()]),
        ResourceAction::Replace
    );
    assert_eq!(
        determine_action(Some(&a), None, &[]),
        ResourceAction::Delete
    );
    // A row saved by the previous version holds a dynamic list plain; this version writes
    // the provider's planned value with its type: the same value, so no change (nor a
    // replacement when that attribute forces one).
    let old_row = json!({"body": ["a"], "x": 1});
    let planned =
        json!({"body": {oxid::cty::json::TYPED_KEY: [["list", "string"], ["a"]]}, "x": 1});
    assert_eq!(
        determine_action(Some(&old_row), Some(&planned), &[]),
        ResourceAction::NoOp
    );
    let changed =
        json!({"body": {oxid::cty::json::TYPED_KEY: [["list", "string"], ["a"]]}, "x": 2});
    let replace = oxid::executor::engine::replace_paths(
        Some(&old_row),
        Some(&changed),
        &["body".to_string()],
    );
    assert!(replace.is_empty(), "{replace:?}");
}

#[test]
fn try_and_can_catch_errors() {
    let ws = parse(
        r#"variable "m" {
  default = { a = 1 }
}
resource "a_b" "x" {
  t = try(var.m["nope"], "fallback")
  c = can(var.m.nope)
  f = try([for k, v in var.m : v + 1], 0)
}"#,
    )
    .unwrap();
    let v = eval_attrs(&ws, &[]).unwrap();
    assert_eq!(v["t"], json!("fallback"));
    assert_eq!(v["c"], json!(false));
    assert_eq!(v["f"], json!([2]));
    // eval_expression is usable directly too
    let ws2 = parse(r#"output "o" { value = format("%s-%d", "a", 3) }"#).unwrap();
    assert_eq!(
        eval_expression(&ws2.outputs[0].value, &ctx(&ws2, &[])).unwrap(),
        json!("a-3")
    );
}

/// Context whose scope knows the DAG expansion of count / for_each resources.
fn graph_ctx(ws: &WorkspaceConfig, states: &[(&str, Value)]) -> EvalContext {
    let vars = build_variable_defaults(ws).unwrap();
    let (graph, _) = build_resource_dag(ws, &HashMap::new(), &vars).unwrap();
    ctx(ws, states).with_scope(Arc::new(EvalScope::from_workspace(ws).with_graph(&graph)))
}

#[test]
fn expansion_aware_references() {
    let ws = parse(
        r#"resource "a_b" "x" {
  ids   = c_d.none[*].id
  n     = length(c_d.none)
  m     = e_f.empty
  two   = length(c_d.two)
}
resource "c_d" "none" { count = 0 }
resource "c_d" "two" { count = 2 }
resource "e_f" "empty" { for_each = {} }"#,
    )
    .unwrap();
    // Stale rows for instances no longer configured are ignored
    let states = [
        ("c_d.two[0]", json!({"id": "a"})),
        ("c_d.two[1]", json!({"id": "b"})),
        ("c_d.two[2]", json!({"id": "stale"})),
    ];
    let v = attributes_to_json(&ws.resources[0].attributes, &graph_ctx(&ws, &states)).unwrap();
    assert_eq!(v["ids"], json!([]));
    assert_eq!(v["n"], json!(0));
    assert_eq!(v["m"], json!({}));
    assert_eq!(v["two"], json!(2));

    let ws = parse(
        r#"resource "a_b" "x" { v = c_d.two[5].id }
resource "c_d" "two" { count = 2 }"#,
    )
    .unwrap();
    let e = err_of(attributes_to_json(
        &ws.resources[0].attributes,
        &graph_ctx(&ws, &[]),
    ));
    assert!(e.contains("has no instance [5]"), "{}", e);
}

#[test]
fn stale_state_row_for_undeclared_resource_is_an_error() {
    let ws = parse(r#"resource "a_b" "x" { v = c_d.old.id }"#).unwrap();
    let e = err_of(eval_attrs(&ws, &[("c_d.old", json!({"id": "x"}))]));
    assert!(e.contains("undeclared resource `c_d.old`"), "{}", e);
}

#[test]
fn dollar_escape_stays_literal() {
    let ws = parse(
        r#"resource "a_b" "x" {
  s = "$${aws:username}"
  o = { k = "$${aws:username}", t = "%%{x}" }
  b {
    p = "arn:$${aws:username}"
  }
}"#,
    )
    .unwrap();
    let v = eval_attrs(&ws, &[]).unwrap();
    assert_eq!(v["s"], json!("${aws:username}"));
    assert_eq!(v["o"], json!({"k": "${aws:username}", "t": "%{x}"}));
    assert_eq!(v["b"], json!({"p": "arn:${aws:username}"}));
}

#[test]
fn nested_expressions_keep_escapes_and_dependencies() {
    let ws = parse(
        r#"variable "v" { default = "x" }
resource "a_b" "x" {
  t = { a = upper("q\"${var.v}") }
  p = var.m[c_d.y.id]
  l = { k = concat([c_d.z.id], []) }
}
variable "m" { default = {} }
resource "c_d" "y" {}
resource "c_d" "z" {}"#,
    )
    .unwrap();
    let mut attrs = ws.resources[0].attributes.clone();
    attrs.remove("p");
    let v = attributes_to_json(&attrs, &ctx(&ws, &[])).unwrap();
    assert_eq!(v["t"], json!({"a": "Q\"X"}));

    let vars = build_variable_defaults(&ws).unwrap();
    let (graph, nodes) = build_resource_dag(&ws, &HashMap::new(), &vars).unwrap();
    for dep in ["c_d.y", "c_d.z"] {
        assert!(
            graph.contains_edge(nodes[dep], nodes["a_b.x"]),
            "missing edge from {}",
            dep
        );
    }
}

#[test]
fn tf_json_dynamic_loads() {
    let src = r#"{"resource": {"a_b": {"x": {"dynamic": {"ingress": {"for_each": [], "content": {}}}}}}}"#;
    let ws = load_file("main.tf.json", src).unwrap();
    let v = eval_attrs(&ws, &[]).unwrap();
    assert_eq!(v["ingress"], json!([]));
}

/// The syntax T2 parsed and T4 evaluates, also where it is parsed only at evaluation (map keys,
/// reference indexes); values from `tofu console` (OpenTofu 1.11.5): `concat(["k"]...)` is
/// `concat("k")`, an error `try` and `can` catch.
#[test]
fn new_syntax_evaluates() {
    let ws = parse(
        r#"locals {
  m = { k = "v", a = "v" }
}
resource "a_b" "x" {
  t  = "%{ for x in [1] }${x}%{ endfor }"
  e  = concat([[1]]...)
  kt = try({ "%{ if true }a%{ endif }" = 1 }, {})
  ke = can({ (concat(["k"]...)[0]) = 1 })
  ie = try(local.m[concat(["k"]...)[0]], "swallowed")
  it = can(local.m["%{ if true }a%{ endif }"])
  ik = try({ (local.m[concat(["k"]...)[0]]) = 1 }, "swallowed")
  dynamic "d" {
    for_each = [1]
    content {}
  }
}"#,
    )
    .unwrap();
    let v = eval_attrs(&ws, &[]).unwrap();
    assert_eq!(v["t"], json!("1"));
    assert_eq!(v["e"], json!([1]));
    assert_eq!(v["kt"], json!({"a": 1}));
    assert_eq!(v["ke"], json!(false));
    assert_eq!(v["ie"], json!("swallowed"));
    assert_eq!(v["it"], json!(true));
    assert_eq!(v["ik"], json!("swallowed"));
    assert_eq!(v["d"], json!([{}]));
}

#[test]
fn cidrsubnet_rejects_huge_newbits() {
    let ws =
        parse(r#"resource "a_b" "x" { v = cidrsubnet("10.0.0.0/16", 4294967295, 0) }"#).unwrap();
    assert!(err_of(eval_attrs(&ws, &[])).contains("insufficient address space"));
}

#[test]
fn template_escapes_and_heredocs() {
    let ws = parse(
        "variable \"x\" { default = \"v\" }\nresource \"a_b\" \"x\" {\n  q = \"a\\\"b\\n${var.x}\"\n  h = <<EOT\nline ${var.x}\nEOT\n  o = { k = \"p\\\"${var.x}\" }\n}\n",
    )
    .unwrap();
    let v = eval_attrs(&ws, &[]).unwrap();
    assert_eq!(v["q"], json!("a\"b\nv"));
    assert_eq!(v["h"], json!("line v\n"));
    assert_eq!(v["o"], json!({"k": "p\"v"}));
}

/// Flush heredocs (`<<-`) dedent as hclsyntax does: after `~` strip markers have trimmed the
/// lines next to them, and inside directives too. Values from OpenTofu 1.11.5.
#[test]
fn test_flush_heredocs_dedent_as_opentofu() {
    let ws = parse(concat!(
        "resource \"a_b\" \"x\" {\n",
        "  a = <<-EOT\n",
        "    %{~ for v in [\"a\"] ~}\n",
        "    ${v}\n",
        "    %{~ endfor ~}\n",
        "    tail\n",
        "  EOT\n",
        "  b = <<-EOT\n",
        "    head\n",
        "    %{ if true }\n",
        "      in\n",
        "    %{ endif }\n",
        "    tail\n",
        "  EOT\n",
        "  c = <<-EOT\n",
        "    head\n",
        "    %{~ if true ~}\n",
        "      in\n",
        "    %{~ endif ~}\n",
        "    tail\n",
        "  EOT\n",
        "  d = <<-EOT\n",
        "      x\n",
        "\n",
        "    y\n",
        "\tz\n",
        "  EOT\n",
        "  e = <<-EOT\n",
        "    %{ for v in [\"p\", \"q\"] ~}\n",
        "      ${v}\n",
        "    %{ endfor ~}\n",
        "    end\n",
        "  EOT\n",
        "  f = <<-EOT\n",
        "    a ${\"b\"} c\n",
        "      d\n",
        "  EOT\n",
        "  g = <<-EOT\n",
        "      ${\"x\"}\n",
        "    y\n",
        "  EOT\n",
        "}\n"
    ))
    .unwrap();
    let v = eval_attrs(&ws, &[]).unwrap();
    let want = json!({
        "a": "    a\n    tail\n",
        "b": "head\n\n  in\n\ntail\n",
        "c": "    head\n      in\n    tail\n",
        "d": "     x\n\n   y\nz\n",
        "e": "      p\n      q\n    end\n",
        "f": "a b c\n  d\n",
        "g": "  x\ny\n",
    });
    for (k, want) in want.as_object().unwrap() {
        assert_eq!(&v[k], want, "{k}");
    }
    // `.tfvars` values and `-var` expressions are parsed the same way.
    let e = oxid::hcl::parser::parse_expression_str(
        "<<-EOT\n    head\n    %{~ if true ~}\n      in\n    %{~ endif ~}\n    tail\n  EOT\n",
    )
    .unwrap();
    let ctx = EvalContext::plan_only(HashMap::new());
    assert_eq!(
        eval_expression(&e, &ctx).unwrap(),
        json!("    head\n      in\n    tail\n")
    );
}

#[test]
fn try_and_can_do_not_hide_configuration_mistakes() {
    for (expr, needle) in [
        ("try(var.nope, 1)", "undeclared variable `var.nope`"),
        ("can(var.nope)", "undeclared variable `var.nope`"),
        ("can(local.nope)", "undeclared local value `local.nope`"),
        ("try(nofunc(1), 1)", "unknown function `nofunc()`"),
        ("can(c_d.nope.id)", "undeclared resource `c_d.nope`"),
        ("try(data.c_d.nope.id, 1)", "undeclared data source"),
        ("try([for v in [1] : v + var.nope], 1)", "var.nope"),
        ("try(\"${var.nope}-x\", 1)", "var.nope"),
    ] {
        let ws = parse(&format!("resource \"a_b\" \"x\" {{\n  v = {expr}\n}}\n")).unwrap();
        let e = err_of(eval_attrs(&ws, &[]));
        assert!(e.contains(needle), "{expr}: {e}");
    }
}

/// Variable values as oxid's JSON.
fn var_values(src: &str) -> anyhow::Result<HashMap<String, Value>> {
    json_vars(build_variable_defaults(&parse(src)?)?)
}

fn json_vars(vars: HashMap<String, oxid::cty::Value>) -> anyhow::Result<HashMap<String, Value>> {
    vars.iter()
        .map(|(k, v)| Ok((k.clone(), to_json(v)?)))
        .collect()
}

#[test]
fn variable_types_are_enforced_and_converted() {
    let v = var_values(
        r#"
variable "n" {
  type    = number
  default = "5"
}
variable "s" {
  type    = string
  default = 7
}
variable "b" {
  type    = bool
  default = "true"
}
variable "l" {
  type    = list(number)
  default = ["1", 2]
}
variable "st" {
  type    = set(string)
  default = ["a", "a", 1]
}
variable "m" {
  type    = map(string)
  default = { a = 1 }
}
variable "o" {
  type    = object({ name = string, port = optional(number, 80), tag = optional(string) })
  default = { name = "x", extra = 1 }
}
variable "t" {
  type    = tuple([string, number])
  default = [1, "2"]
}
variable "a" {
  type    = any
  default = { k = [1] }
}
variable "unset" {
  type = number
}
"#,
    )
    .unwrap();
    assert_eq!(v["n"], json!(5));
    assert_eq!(v["s"], json!("7"));
    assert_eq!(v["b"], json!(true));
    assert_eq!(v["l"], json!([1, 2]));
    assert_eq!(v["st"], json!(["1", "a"]));
    assert_eq!(v["m"], json!({"a": "1"}));
    assert_eq!(v["o"], json!({"name": "x", "port": 80, "tag": null}));
    assert_eq!(v["t"], json!(["1", 2]));
    assert_eq!(v["a"], json!({"k": [1]}));
    assert!(!v.contains_key("unset"));

    for (ty, value, needle) in [
        ("number", "\"abc\"", "a number is required"),
        ("bool", "1", "bool required, but have number"),
        ("string", "[1]", "string required, but have tuple"),
        ("list(string)", "{ a = 1 }", "list of string required"),
        (
            "map(number)",
            "{ a = \"x\" }",
            "[\"a\"]: a number is required",
        ),
        (
            "object({ name = string })",
            "{ other = 1 }",
            "attribute \"name\" is required",
        ),
        (
            "list(object({ port = number }))",
            "[{ port = \"x\" }]",
            "[0].port: a number is required",
        ),
        ("tuple([string])", "[\"a\", \"b\"]", "tuple required"),
    ] {
        let e = err_of(var_values(&format!(
            "variable \"v\" {{\n  type    = {ty}\n  default = {value}\n}}\n"
        )));
        assert!(e.contains("Invalid value for variable `v`"), "{ty}: {e}");
        assert!(e.contains(needle), "{ty}: {e}");
    }
}

#[test]
fn nullable_false_refuses_null() {
    let src = |nullable: &str| {
        format!("variable \"v\" {{\n  type     = string\n  nullable = {nullable}\n  default  = null\n}}\n")
    };
    assert_eq!(var_values(&src("true")).unwrap()["v"], Value::Null);
    let e = err_of(var_values(&src("false")));
    assert!(e.contains("must not be null"), "{e}");
}

#[test]
fn variable_validation_rules_are_enforced() {
    let src = |n: i32| {
        format!(
            r#"variable "n" {{
  type    = number
  default = {n}
  validation {{
    condition     = var.n > 3
    error_message = "n must be greater than 3."
  }}
  validation {{
    condition     = var.n < 10
    error_message = "n must be less than 10."
  }}
}}"#
        )
    };
    assert_eq!(var_values(&src(5)).unwrap()["n"], json!(5));
    let e = err_of(var_values(&src(2)));
    assert!(e.contains("n must be greater than 3."), "{e}");
    let e = err_of(var_values(&src(12)));
    assert!(e.contains("n must be less than 10."), "{e}");
    // A condition that is not a bool, or names something undeclared, is an error too.
    let e = err_of(var_values(
        "variable \"n\" {\n  default = 1\n  validation {\n    condition = var.other\n    error_message = \"x\"\n  }\n}\n",
    ));
    assert!(e.contains("var.other"), "{e}");
}

#[test]
fn depends_on_must_name_declared_resources() {
    let dag = |src: &str| {
        let ws = parse(src).unwrap();
        build_resource_dag(&ws, &HashMap::new(), &build_variable_defaults(&ws).unwrap()).map(|_| ())
    };
    let e = err_of(dag(
        "resource \"a_b\" \"x\" {\n  depends_on = [a_b.missing]\n}\n",
    ));
    assert!(e.contains("depends_on refers to `a_b.missing`"), "{e}");
    let e = err_of(dag(
        "resource \"a_b\" \"x\" {}\noutput \"o\" {\n  value = 1\n  depends_on = [data.c_d.nope]\n}\n",
    ));
    assert!(e.contains("data.c_d.nope"), "{e}");
    // Declared ones are fine, also with no instances (count = 0) or an index.
    dag(r#"resource "a_b" "zero" {
  count = 0
}
data "c_d" "y" {}
resource "a_b" "x" {
  depends_on = [a_b.zero, a_b.zero[0], data.c_d.y]
}"#)
    .unwrap();
}

#[test]
fn path_module_and_root_are_the_config_directory() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = dir.path().join("infra");
    std::fs::create_dir(&cfg).unwrap();
    std::fs::write(
        cfg.join("main.tf"),
        "output \"m\" { value = path.module }\noutput \"r\" { value = \"${path.root}/x\" }\n",
    )
    .unwrap();
    let ws = oxid::config::loader::load_workspace(&cfg).unwrap();
    let c = ctx(&ws, &[]);
    let want = cfg.to_string_lossy().to_string();
    assert_eq!(
        eval_expression(&ws.outputs[0].value, &c).unwrap(),
        json!(want)
    );
    assert_eq!(
        eval_expression(&ws.outputs[1].value, &c).unwrap(),
        json!(format!("{want}/x"))
    );
}

#[test]
fn provider_named_null_keeps_its_alias() {
    let ws = parse(
        r#"provider "null" {
  alias = "west"
}
resource "null_resource" "a" {
  provider   = null.west
  depends_on = []
}"#,
    )
    .unwrap();
    assert_eq!(ws.resources[0].provider_ref.as_deref(), Some("null.west"));
    assert_eq!(
        oxid::dag::resource_graph::resolve_provider_source(&ws.resources[0], &HashMap::new()),
        "hashicorp/null.west"
    );
}

fn eval_one(expr: &str) -> anyhow::Result<Value> {
    let ws = parse(&format!(
        "variable \"x\" {{\n  default = null\n}}\nresource \"a_b\" \"x\" {{\n  v = {expr}\n}}\n"
    ))?;
    Ok(eval_attrs(&ws, &[])?["v"].clone())
}

/// String, collection and logic functions, with Terraform's results (checked with
/// `tofu console` 1.11).
#[test]
fn terraform_functions_used_in_validations() {
    for (expr, want) in [
        (r#"regex("^[a-z]+", "abc1")"#, json!("abc")),
        (r#"regex("a(b)", "ab")"#, json!(["b"])),
        (
            r#"regex("(?P<x>a)(?P<y>b)", "ab")"#,
            json!({"x": "a", "y": "b"}),
        ),
        (r#"regexall("a(b)?", "aab")"#, json!([[null], ["b"]])),
        (r#"regexall("[0-9]", "a1b2")"#, json!(["1", "2"])),
        (r#"can(regex("^a", "bcd"))"#, json!(false)),
        (r#"can(regex("^b", "bcd"))"#, json!(true)),
        (r#"contains(["a", "b"], "b")"#, json!(true)),
        (r#"contains(["1"], 1)"#, json!(false)),
        (r#"alltrue([true, "true"])"#, json!(true)),
        (r#"alltrue([])"#, json!(true)),
        (r#"anytrue([false])"#, json!(false)),
        (r#"anytrue([])"#, json!(false)),
        (r#"startswith("abc", "ab")"#, json!(true)),
        (r#"endswith("abc", "ab")"#, json!(false)),
        (r#"strcontains("abc", "bc")"#, json!(true)),
        (r#"min(3, 1.5, 2)"#, json!(1.5)),
        (r#"max(3, 1, 2)"#, json!(3)),
        (r#"substr("hello", 1, 3)"#, json!("ell")),
        (r#"substr("hello", -3, -1)"#, json!("llo")),
        (r#"substr("hello", 1, 10)"#, json!("ello")),
        (r#"substr("hello", -10, 2)"#, json!("he")),
        (r#"substr("hello", 7, 2)"#, json!("")),
        (r#"min("2", 1)"#, json!(1)),
        (r#"regexall("x", "abc")"#, json!([])),
        (r#"toset(["b", "1", "a"])"#, json!(["1", "a", "b"])),
        (r#"one([])"#, Value::Null),
        (r#"one(["x"])"#, json!("x")),
        (r#"sum([1, 2.5])"#, json!(3.5)),
        // `||` and `&&` short-circuit (Terraform 1.12+, OpenTofu 1.11)
        (r#"var.x == null || length(var.x) > 0"#, json!(true)),
        (r#"var.x != null && length(var.x) > 0"#, json!(false)),
        (r#"false && tonumber("x") == 1"#, json!(false)),
        (r#"true || tonumber("x") == 1"#, json!(true)),
        // null operands and bool sets, as `tofu console` 1.11.5 gives them
        (r#"toset([true, false, true])"#, json!([false, true])),
        (r#"toset([true, false, null])"#, json!([false, true, null])),
        (r#"toset(["b", null, "a"])"#, json!(["a", "b", null])),
        (r#"toset([2, null, 1])"#, json!([1, 2, null])),
        // mixed element types become strings
        (r#"toset(["b", 1, null])"#, json!(["1", "b", null])),
        (r#"toset(["a", true, 2, "2"])"#, json!(["2", "a", "true"])),
        (r#"tolist(["b", 1])"#, json!(["b", "1"])),
        (r#"alltrue([null])"#, json!(false)),
        (r#"anytrue([true, null])"#, json!(true)),
        (r#"null || true"#, json!(true)),
        (r#"true || null"#, json!(true)),
        (r#"null && true"#, json!(false)),
        (r#"true && null"#, json!(false)),
    ] {
        assert_eq!(eval_one(expr).unwrap(), want, "{expr}");
    }
    for (expr, needle) in [
        (r#"regex("^b", "abc")"#, "did not match"),
        (r#"one([1, 2])"#, "either zero or one elements"),
        (r#"one(null)"#, "argument must not be null"),
        (r#"min()"#, "at least one"),
        (r#"sum([])"#, "empty"),
        (r#"toset([1, true])"#, "any single type"),
        (r#"true && tonumber("x") == 1"#, "cannot convert"),
        // a short-circuited right side must still be a bool
        (r#"true || 1"#, "a bool is required"),
        (r#"false && "x""#, "a bool is required"),
        (r#"null || false"#, "must not be null"),
        (r#"alltrue([1])"#, "element 0: bool required"),
        // can() catches runtime errors only, not mistakes in the configuration
        (r#"can(regexx("a", "b"))"#, "regexx()"),
    ] {
        let e = err_of(eval_one(expr));
        assert!(e.contains(needle), "{expr}: {e}");
    }
}

/// Validation conditions written the common way work.
#[test]
fn common_variable_validations_pass() {
    let src = |name: &str| {
        format!(
            r#"variable "env" {{
  type    = string
  default = "{name}"
  validation {{
    condition     = can(regex("^[a-z]+$", var.env)) && contains(["dev", "prod"], var.env)
    error_message = "bad env"
  }}
}}"#
        )
    };
    assert_eq!(var_values(&src("dev")).unwrap()["env"], json!("dev"));
    let e = err_of(var_values(&src("Dev")));
    assert!(e.contains("bad env"), "{e}");
}

/// `set(string)` values are ordered as Terraform orders them: sorted.
#[test]
fn string_sets_are_sorted() {
    let v = var_values(
        "variable \"s\" {\n  type    = set(string)\n  default = [\"b\", \"c\", \"a\", \"b\"]\n}\n",
    )
    .unwrap();
    assert_eq!(v["s"], json!(["a", "b", "c"]));
    assert_eq!(eval_one(r#"toset(["b", "a"])"#).unwrap(), json!(["a", "b"]));
}

/// An explicit null for a `nullable = false` variable takes its default, as in Terraform;
/// without a default it is an error.
#[test]
fn nullable_false_null_value_takes_the_default() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("main.tf"),
        "variable \"v\" {\n  type     = string\n  nullable = false\n  default  = \"d\"\n}\n",
    )
    .unwrap();
    std::fs::write(dir.path().join("terraform.tfvars"), "v = null\n").unwrap();
    let ws = oxid::hcl::parse_directory(dir.path()).unwrap();
    assert_eq!(
        json_vars(build_variable_defaults(&ws).unwrap()).unwrap()["v"],
        json!("d")
    );

    std::fs::write(
        dir.path().join("main.tf"),
        "variable \"v\" {\n  type     = string\n  nullable = false\n}\n",
    )
    .unwrap();
    let ws = oxid::hcl::parse_directory(dir.path()).unwrap();
    let e = err_of(build_variable_defaults(&ws));
    assert!(e.contains("must not be null"), "{e}");
}

/// History and drift show a sensitive value masked: where the resource's marks point, and
/// wherever a value of a sensitive attribute shows; `id` is kept.
#[test]
fn history_and_drift_mask_sensitive_values() {
    use oxid::executor::engine::{history_masked, masked_at, Secrets};
    let state = json!({
        "id": "none",
        "result": "pw-123456",
        "tags": { "copy": "pw-123456", "plain": "x" },
    });
    let marks = vec!["result".to_string(), "id".to_string()];
    let secrets = Secrets::new(&["pw-123456".to_string()]).unwrap();
    assert_eq!(
        history_masked(&state, &marks, &secrets),
        json!({
            "id": "none",
            "result": "(sensitive value)",
            "tags": { "copy": "(sensitive value)", "plain": "x" },
        })
    );
    let none = Secrets::new(&[]).unwrap();
    assert_eq!(
        masked_at(&state, "result", &marks, &none),
        Some(json!("(sensitive value)"))
    );
    assert_eq!(
        masked_at(&state, "tags.copy", &marks, &secrets),
        Some(json!("(sensitive value)"))
    );
    assert_eq!(masked_at(&state, "tags.plain", &marks, &secrets), None);
    assert_eq!(masked_at(&state, "id", &marks, &secrets), None);
    // A map marked whole hides each of its keys.
    let marks = vec!["tags".to_string()];
    assert_eq!(
        masked_at(&state, "tags.plain", &marks, &none),
        Some(json!("(sensitive value)"))
    );
}

/// Every secret is masked whole: a longer one containing a shorter one is masked first, and
/// JSON-escaped forms (as errors quote values) are masked too.
#[test]
fn mask_error_masks_whole_and_escaped_secrets() {
    use oxid::executor::eval::mask_error;
    let secrets = vec!["admin".to_string(), "admin-S3cret!".to_string()];
    let e = mask_error(
        anyhow::anyhow!("cannot convert \"admin-S3cret!\" to a number"),
        &secrets,
    );
    assert!(!format!("{e:#}").contains("S3cret"), "{e:#}");

    let quoted = vec!["pa\"ss\\word".to_string()];
    let e = mask_error(
        anyhow::anyhow!("value \"pa\\\"ss\\\\word\" is invalid"),
        &quoted,
    );
    assert!(!format!("{e:#}").contains("ss"), "{e:#}");
}
