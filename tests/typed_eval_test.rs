//! Typed evaluation (design 0003, step 3): values keep their types, marks and precision
//! through expressions, resource states and oxid's JSON.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use oxid::cty::json::{from_oxid_json, to_oxid_json};
use oxid::cty::number::Number;
use oxid::cty::{Marks, Type, Value};
use oxid::executor::engine::{build_variable_defaults, EvalContext};
use oxid::executor::eval::{eval, to_json};
use oxid::hcl::parser::{parse_expression_str, parse_hcl};
use serde_json::json;

#[path = "common/states.rs"]
mod states;

fn ws(src: &str) -> oxid::config::types::WorkspaceConfig {
    parse_hcl(src, Path::new("main.tf")).unwrap()
}

fn eval_in(ctx: &EvalContext, src: &str) -> anyhow::Result<Value> {
    eval(&parse_expression_str(src)?, ctx)
}

fn s(x: &str) -> Value {
    Value::string(x)
}

/// A schema with a dynamic attribute `input`, a sensitive string `secret` and a `tags` map.
fn schema() -> serde_json::Value {
    json!({"block": {"attributes": [
        {"name": "id", "type": "string", "computed": true},
        {"name": "input", "type": "dynamic", "optional": true},
        {"name": "secret", "type": "string", "optional": true, "sensitive": true},
        {"name": "tags", "type": ["map", "string"], "optional": true},
        {"name": "names", "type": ["set", "string"], "optional": true},
    ]}})
}

#[test]
fn values_keep_their_types_through_expressions() {
    let w = ws(r#"
variable "ss" {
  type    = set(string)
  default = ["b", "a", "b"]
}
variable "ln" {
  type    = list(number)
  default = [1, "2"]
}
"#);
    let vars = build_variable_defaults(&w).unwrap();
    assert_eq!(vars["ss"].ty(), Type::set(Type::String));
    let ctx = EvalContext::for_workspace(&w, vars, Arc::default());
    let ev = |src: &str| eval_in(&ctx, src).unwrap();
    // A set is no list: `for` binds elements, and it is not equal to a tuple.
    assert_eq!(
        ev("[for k, v in var.ss : k]"),
        Value::tuple(vec![s("a"), s("b")])
    );
    assert_eq!(ev(r#"var.ss == ["a", "b"]"#), Value::Bool(false));
    assert_eq!(ev(r#"var.ss == toset(["a", "b"])"#), Value::Bool(true));
    assert!(eval_in(&ctx, "var.ss[0]").is_err());
    // Conditional arms unify (a literal null takes the other arm's type).
    assert_eq!(ev(r#"true ? 1 : "a""#), s("1"));
    assert_eq!(ev("true ? var.ln : null").ty(), Type::list(Type::Number));
    assert_eq!(
        ev("false ? var.ln : null"),
        Value::null(Type::list(Type::Number))
    );
    // An ordinary error in the arm not taken is no error, as in OpenTofu.
    assert_eq!(ev(r#"true ? "x" : var.ln[5]"#), s("x"));
    // `count.index` and `length()` are 64-bit, literals 512: their quotient is 512-bit.
    assert_eq!(
        ev(r#"tostring(length(["a", "b"]) / 3)"#),
        ev(r#"tostring(2 / 3)"#)
    );
    assert_eq!(
        ev(r#"ceil(length(["a", "b"]) / 3)"#),
        Value::Number(Number::int(1))
    );
    // Arguments of no common type keep their own (`tofu console`: `list(string)`).
    assert_eq!(
        ev(r#"coalesce(tolist(["a"]), null)"#).ty(),
        Type::list(Type::String)
    );
    // A wrapper-shaped object from a function is an object.
    assert_eq!(
        ev(r#"jsondecode("{\"type\":\"string\",\"value\":\"x\"}").value"#),
        s("x")
    );
}

#[test]
fn review_cases_match_opentofu() {
    let w = ws("variable \"s\" {\n  default   = true\n  sensitive = true\n}\n");
    let vars = build_variable_defaults(&w).unwrap();
    let ctx = EvalContext::for_workspace(&w, vars, Arc::default());
    let ev = |src: &str| eval_in(&ctx, src);
    // `tofu console`: an undeclared name fails even in the result not taken.
    assert!(ev("true ? 1 : nosuch.x").is_err());
    // `coalesce(null, "", ["a"])` is "" (go-cty passes "" over only for a string result).
    assert_eq!(ev(r#"coalesce(null, "", ["a"])"#).unwrap(), s(""));
    // A deciding operand keeps the operands' marks (`sensitive(true) || false` is sensitive).
    assert_eq!(ev("var.s || false").unwrap().marks(), Marks::SENSITIVE);
    // An object indexed by a marked key is not marked by it.
    assert_eq!(
        ev(r#"{a = 1}[sensitive("a")]"#).unwrap().marks(),
        Marks::NONE
    );
    // A wrapper-shaped object a provider returns is data, whatever is around it.
    let mut v = json!({"tags": {"type": "string", "value": "v"}});
    oxid::cty::json::strip_wrappers(&mut v);
    assert_eq!(v, json!({"tags": {"type": "string", "value": "v"}}));
    // A dynamic value is written alike whether or not it is known yet, so the plan at apply
    // agrees with the approved one.
    let ty = Type::object([("d".to_string(), Type::Dynamic)].into_iter().collect());
    let obj = |v: Value| Value::object([("d".to_string(), v)].into_iter().collect());
    let inner = |v: Value| Value::object([("a".to_string(), v)].into_iter().collect());
    let (planned, _) =
        to_oxid_json(&obj(inner(Value::unknown(Type::list(Type::String)))), &ty).unwrap();
    let list = Value::list(Type::String, vec![s("x")]).unwrap();
    let (applied, _) = to_oxid_json(&obj(inner(list)), &ty).unwrap();
    assert!(
        oxid::executor::unknown::known_values_match(&planned, &applied),
        "{planned} {applied}"
    );
    // State export writes it in Terraform's form.
    let mut t = applied.clone();
    oxid::cty::json::wrappers_as_cty(&mut t);
    assert_eq!(
        t,
        json!({"d": {"value": {"a": ["x"]}, "type": ["object", {"a": ["list", "string"]}]}})
    );
}

#[test]
fn logic_operators_short_circuit_as_hcl() {
    let w = ws("resource \"x_thing\" \"u\" {}\n");
    let ctx = EvalContext::for_workspace(&w, HashMap::new(), Arc::default());
    let ev = |src: &str| eval_in(&ctx, src);
    // `tofu console`: true, false, false; an error beside a deciding value is dropped.
    assert_eq!(ev("x_thing.u.id || true").unwrap(), Value::Bool(true));
    assert_eq!(ev("false && x_thing.u.id").unwrap(), Value::Bool(false));
    assert_eq!(ev("x_thing.u.id && false").unwrap(), Value::Bool(false));
    assert_eq!(ev("[1][5] || true").unwrap(), Value::Bool(true));
    assert_eq!(
        ev("x_thing.u.id || false").unwrap(),
        Value::unknown(Type::Bool)
    );
    // A known operand that is not a bool fails (`true || 1`, as `tofu console`).
    assert!(ev("true || 1").is_err());
}

#[test]
fn marks_travel_on_values() {
    let w = ws(r#"
variable "s" {
  default   = "secret"
  sensitive = true
}
resource "x_thing" "u" {}
"#);
    let vars = build_variable_defaults(&w).unwrap();
    assert_eq!(vars["s"].marks(), Marks::SENSITIVE);
    let ctx = EvalContext::for_workspace(&w, vars, Arc::default());
    let ev = |src: &str| eval_in(&ctx, src).unwrap();
    // Path-precise in a tuple, and through a function that keeps its elements' marks.
    let t = ev(r#"["pub", var.s]"#);
    assert!(t.marks().is_empty() && t.has_marks());
    assert_eq!(ev(r#"["pub", var.s][0]"#).marks(), Marks::NONE);
    let t = ev(r#"concat(["pub"], [var.s])"#);
    assert!(t.marks().is_empty() && t.has_marks());
    assert_eq!(ev(r#"concat(["pub"], [var.s])[0]"#).marks(), Marks::NONE);
    assert_eq!(ev("upper(var.s)").marks(), Marks::SENSITIVE);
    assert_eq!(ev(r#"sensitive("x")"#).marks(), Marks::SENSITIVE);
    assert_eq!(ev("nonsensitive(var.s)").marks(), Marks::NONE);
    // A set takes its elements' marks.
    assert_eq!(ev("toset([var.s])").marks(), Marks::SENSITIVE);
    // A `for` whose condition leaves every entry out holds nothing sensitive (`tofu console`:
    // `issensitive(...)` is false), so an output of it is not refused; the static analysis
    // before step 5 could not fold the condition over `try(...)` and refused it.
    assert!(!ev(r#"[for k, v in try({a = var.s}, {}) : var.s if k == "z"]"#).has_marks());
    // A conversion function of a marked unknown is unknown and unmarked, as in OpenTofu
    // (`MakeToFunc` allows marks, not unknowns): apply marks it once known.
    let u = "sensitive(x_thing.u.id)";
    let v = eval_in(&ctx, &format!("tostring({u})")).unwrap();
    assert!(!v.is_known() && !v.has_marks(), "{v:?}");
    // Errors are hidden from the values they read (step 5): one reading a marked value, and
    // one inside `sensitive(...)`, whose value was to be marked.
    for src in [
        r#"tonumber(var.s)"#,
        r#"{a = 1}[upper(var.s)]"#,
        r#"sensitive(tonumber("hunter2x"))"#,
    ] {
        let e = format!("{:#}", eval_in(&ctx, src).unwrap_err());
        assert!(!e.contains("secret") && !e.contains("SECRET"), "{src}: {e}");
        assert!(!e.contains("hunter2x"), "{src}: {e}");
    }
}

#[test]
fn resource_states_are_typed_and_marked() {
    let w = ws(r#"
resource "x_thing" "a" {}
resource "x_thing" "fe" {
  for_each = toset(["k"])
}
"#);
    let schema = schema();
    let a = states::state(
        &json!({"id": "i-1", "input": {oxid::cty::json::TYPED_KEY: [["list", "string"], ["p"]]},
                "secret": "pw", "tags": {"t": "v"}, "names": ["n"]}),
        Some(&schema),
        &[r#"tags["t"]"#],
    );
    assert_eq!(a.get_attr("input").unwrap().ty(), Type::list(Type::String));
    assert_eq!(a.get_attr("secret").unwrap().marks(), Marks::SENSITIVE);
    assert_eq!(a.get_attr("id").unwrap().marks(), Marks::NONE);
    let tags = a.get_attr("tags").unwrap();
    assert_eq!(tags.ty(), Type::map(Type::String));
    assert_eq!(tags.index(&s("t")).unwrap().marks(), Marks::SENSITIVE);
    let fe = states::state(&json!({"id": "i-2"}), Some(&schema), &[]);
    let vars = build_variable_defaults(&w).unwrap();
    let (graph, _) =
        oxid::dag::resource_graph::build_resource_dag(&w, &HashMap::new(), &vars).unwrap();
    let st = states::states([("x_thing.a", a), (r#"x_thing.fe["k"]"#, fe)]);
    let scope = oxid::executor::engine::EvalScope::from_workspace(&w).with_graph(&graph);
    let ctx = EvalContext::for_workspace(&w, vars, st).with_scope(Arc::new(scope));
    let ev = |src: &str| eval_in(&ctx, src);
    // The set stays a set, so it can be a `for_each`.
    assert_eq!(ev("x_thing.a.names").unwrap().ty(), Type::set(Type::String));
    // A `for_each` resource is an object of instances: a splat over it is one element.
    let e = format!("{:#}", ev("x_thing.fe[*].id").unwrap_err());
    assert!(e.contains("unsupported attribute `id`"), "{e}");
    assert_eq!(ev(r#"x_thing.fe["k"].id"#).unwrap(), s("i-2"));
}

#[test]
fn dynamic_values_keep_their_types_in_oxids_json() {
    let ty = Type::object([("input".to_string(), Type::Dynamic)].into_iter().collect());
    let obj = |v: Value| Value::object([("input".to_string(), v)].into_iter().collect());
    let big = Value::Number(
        Number::parse("1")
            .unwrap()
            .div(&Number::parse("3").unwrap())
            .unwrap(),
    );
    let ambiguous = Value::object(
        [
            ("value".to_string(), s("x")),
            ("type".to_string(), s("string")),
        ]
        .into_iter()
        .collect(),
    );
    for v in [
        Value::list(Type::String, vec![s("a")]).unwrap(),
        Value::map(
            Type::Number,
            [("k".to_string(), big.clone())].into_iter().collect(),
        )
        .unwrap(),
        Value::set(Type::String, vec![s("a")]).unwrap(),
        big,
        ambiguous,
        Value::tuple(vec![s("plain")]),
    ] {
        let (j, _) = to_oxid_json(&obj(v.clone()), &ty).unwrap();
        assert_eq!(from_oxid_json(&j, &ty).unwrap(), obj(v.clone()), "{j}");
    }
    // Every value is written with its type (design 0002, 4.8), a typed null or unknown too, so
    // whether a value is known does not change its form; one of no type stays plain.
    let (j, _) = to_oxid_json(&obj(Value::tuple(vec![s("plain")])), &ty).unwrap();
    assert_eq!(
        j,
        json!({"input": {oxid::cty::json::TYPED_KEY: [["tuple", ["string"]], ["plain"]]}})
    );
    let (j, _) = to_oxid_json(&obj(Value::unknown(Type::Dynamic)), &ty).unwrap();
    assert_eq!(
        j,
        json!({"input": oxid::executor::unknown::UNKNOWN_SENTINEL})
    );
    for v in [
        Value::null(Type::list(Type::String)),
        Value::unknown(Type::map(Type::String)),
        Value::unknown(Type::String),
    ] {
        let (j, _) = to_oxid_json(&obj(v.clone()), &ty).unwrap();
        assert_eq!(from_oxid_json(&j, &ty).unwrap(), obj(v), "{j}");
    }
    // Read without a schema (outputs after apply), a wrapped value at any depth has its type.
    let row = json!({"input": {
        oxid::cty::json::TYPED_KEY: [["map", ["list", "string"]], {"k": ["a"]}]
    }});
    let v = oxid::executor::eval::typed_state(&row, None, std::iter::empty());
    assert_eq!(
        v.get_attr("input").unwrap().ty(),
        Type::map(Type::list(Type::String))
    );
    // Shown as Terraform shows a dynamic value.
    let mut shown = row.clone();
    oxid::cty::json::strip_wrappers(&mut shown);
    assert_eq!(shown, json!({"input": {"k": ["a"]}}));
    // Plain JSON (a configuration, a function's result) is never unwrapped.
    let plain = json!({"type": "string", "value": "x"});
    assert_eq!(
        oxid::cty::json::from_plain_json(&plain, &Type::Dynamic)
            .unwrap()
            .ty(),
        Type::object(
            [
                ("type".to_string(), Type::String),
                ("value".to_string(), Type::String)
            ]
            .into_iter()
            .collect()
        )
    );
    // A row an earlier version stored with a `[type, value]` pair keeps its type.
    use base64::Engine;
    let pair = base64::engine::general_purpose::STANDARD.encode(r#"["list","string"]"#);
    let mut row = json!({"input": [pair, ["a"]]});
    oxid::provider::protocol::current_stored_state(&mut row, &ty);
    let v = from_oxid_json(&row, &ty).unwrap();
    assert_eq!(v.get_attr("input").unwrap().ty(), Type::list(Type::String));
}

#[test]
fn unify_to_dynamic_makes_values_unknown() {
    let list = Value::list(Type::String, vec![s("a")]).unwrap();
    let (ty, vs) = oxid::cty::convert::unify_values(&[list, Value::null(Type::Dynamic)]).unwrap();
    assert_eq!(ty, Type::Dynamic);
    assert!(vs.iter().all(|v| *v == Value::unknown(Type::Dynamic)));
    // Primitives beside a dynamic type keep their values.
    let (ty, vs) = oxid::cty::convert::unify_values(&[s("a"), Value::null(Type::Dynamic)]).unwrap();
    assert_eq!(ty, Type::String);
    assert_eq!(vs[0], s("a"));
}

/// Values nested to the decoders' limit go through the evaluator (decoding, equality,
/// conversion, sets, `for` and oxid's JSON) on a 2 MiB thread in a debug build; one level
/// more is refused.
#[test]
fn nesting_limit_is_safe_under_the_evaluator() {
    std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(|| {
            let nested = |n: usize| format!("{}1{}", "[".repeat(n), "]".repeat(n));
            let ctx = EvalContext::plan_only(HashMap::new());
            let deep = format!("jsondecode({:?})", nested(100));
            for src in [
                format!("{deep} == {deep}"),
                format!("tolist({deep})"),
                format!("toset([{deep}])"),
                format!("[for v in {deep} : v]"),
                format!("true ? {deep} : null"),
                format!("jsonencode({deep})"),
            ] {
                let v = eval_in(&ctx, &src).unwrap();
                to_json(&v).unwrap();
            }
            let too_deep = format!("jsondecode({:?})", nested(101));
            let e = eval_in(&ctx, &too_deep).unwrap_err();
            assert!(
                e.downcast_ref::<oxid::cty::Unsupported>().is_some(),
                "{e:#}"
            );
        })
        .unwrap()
        .join()
        .unwrap();
}
