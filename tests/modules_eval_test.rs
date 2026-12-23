//! Module evaluation (design 0002, track T4): child variables from the call's arguments,
//! outputs read as `module.x.o`, marks across module boundaries, `path.*`, template directives,
//! `templatefile` / `templatestring`, argument expansion and `dynamic` blocks.
//!
//! Every expected value and message was recorded with `tofu console` or `tofu plan` (OpenTofu
//! 1.11.5) on the same configuration; where oxid differs on purpose the test says so.

use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::sync::Arc;

use dashmap::DashMap;
use oxid::config::loader::load_workspace;
use oxid::config::types::WorkspaceConfig;
use oxid::executor::engine::{build_variable_defaults, eval_expression, EvalContext};
use oxid::executor::functions::{FnEnv, Phase};
use oxid::hcl::parser::parse_expression_str;
use serde_json::{json, Value};

/// The fixture `tofu console` was run in (paths are relative to the package root, the working
/// directory of tests).
const BASIC: &str = "tests/fixtures/modules/eval/basic";

fn ctx(ws: &WorkspaceConfig) -> EvalContext {
    EvalContext::for_workspace(
        ws,
        build_variable_defaults(ws).unwrap(),
        Arc::new(DashMap::new()),
    )
}

fn ev(c: &EvalContext, src: &str) -> anyhow::Result<Value> {
    eval_expression(&parse_expression_str(src)?, c)
}

fn err_of<T: std::fmt::Debug>(r: anyhow::Result<T>) -> String {
    format!("{:#}", r.expect_err("expected an error"))
}

/// A configuration directory with `files`, loaded as a tree.
fn tree(files: &[(&str, &str)]) -> (tempfile::TempDir, anyhow::Result<WorkspaceConfig>) {
    let dir = tempfile::tempdir().unwrap();
    for (name, src) in files {
        let p = dir.path().join(name);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, src).unwrap();
    }
    let ws = load_workspace(dir.path());
    (dir, ws)
}

// ─── Inputs and outputs ─────────────────────────────────────────────────────

#[test]
fn test_module_outputs_match_tofu_console() {
    let ws = load_workspace(Path::new(BASIC)).unwrap();
    let c = ctx(&ws);
    let dir = format!("{BASIC}/modules/c");
    for (expr, want) in [
        ("module.c.a", json!("x")),
        // A local over a variable whose null argument takes the default (`nullable = false`)
        ("module.c.l", json!("x-dflt")),
        // `optional(number, 3)` filled in
        ("module.c.o", json!({"name": "z", "size": 3})),
        // "5" converted to the variable's type, then validated
        ("module.c.num", json!(5)),
        ("module.c.ws", json!("default")),
        ("module.c.inner", json!("x!")),
        ("module.c.anything", json!(null)),
        ("module.cnt[1].a", json!("c1")),
        ("module.cnt[*].l", json!(["c0-dflt", "c1-dflt"])),
        ("module.fe[\"k2\"].l", json!("v2-dflt")),
        (
            "[for k, m in module.fe : \"${k}=${m.a}\"]",
            json!(["k1=v1", "k2=v2"]),
        ),
        ("module.chain.a", json!("x-dflt")),
        ("nonsensitive(module.chain.pw)", json!("v1")),
        ("module.c.tpl", json!("0=p\n1=q\nnamed x")),
        ("module.cnt[0].tpl", json!("0=p\n1=q\nother")),
        ("length(module.cnt)", json!(2)),
        ("keys(module.fe)", json!(["k1", "k2"])),
        ("module.fe[\"k1\"].o", json!({"name": "d", "size": 3})),
        ("nonsensitive(module.c.pw)", json!("hunter2")),
        // Run from the package root: `path.*` are relative to the working directory, as in
        // OpenTofu (which gives "modules/c" and "." run from the fixture; see the CLI test).
        ("module.c.mod", json!(dir)),
        ("module.c.root", json!(BASIC)),
    ] {
        let got = ev(&c, expr).unwrap_or_else(|e| panic!("{expr}: {e:#}"));
        assert_eq!(got, want, "{expr}");
    }
    for (expr, want) in [
        // declared sensitive
        ("issensitive(module.c.pw)", true),
        // a sensitive root variable passed in keeps its mark through an undeclared output
        ("issensitive(module.c.pwplain)", true),
        // a child's sensitive variable marks what reads it
        ("issensitive(module.c.s)", true),
        ("issensitive(module.cnt[0].pwplain)", false),
        // the object of outputs is not itself marked
        ("issensitive(module.c)", false),
    ] {
        assert_eq!(ev(&c, expr).unwrap(), json!(want), "{expr}");
    }
    // The whole call: an object; with `count` a tuple of them, with `for_each` an object.
    let whole = ev(&c, "module.fe").unwrap();
    assert_eq!(whole["k1"]["a"], json!("v1"));
    assert_eq!(ev(&c, "length(module.cnt[0])").unwrap(), json!(13));
}

#[test]
fn test_undeclared_module_and_output_are_errors() {
    let ws = load_workspace(Path::new(BASIC)).unwrap();
    let c = ctx(&ws);
    let e = err_of(ev(&c, "module.nope.x"));
    assert!(
        e.contains(
            "Reference to undeclared module: No module call named \"nope\" is declared in the root module."
        ),
        "{e}"
    );
    let e = err_of(ev(&c, "module.c.nope"));
    assert!(
        e.contains("This object does not have an attribute named \"nope\"."),
        "{e}"
    );
    // Neither is a `try` fallback.
    assert!(ev(&c, "try(module.nope.x, 1)").is_err());
    // tofu: "Invalid index"; oxid indexes the whole tuple, whose objects hold sensitive
    // outputs, so the error is hidden (more than OpenTofu hides, never less).
    let e = err_of(ev(&c, "module.cnt[5].a"));
    assert!(e.contains("sensitive value"), "{e}");
}

#[test]
fn test_module_input_errors_match_tofu() {
    let child = r#"
variable "a" { type = number }
variable "nn" {
  type     = string
  nullable = false
}
output "o" { value = var.a }
output "nn" { value = var.nn }
"#;
    // tofu plan: "The given value is not suitable for module.x.var.a declared at m/main.tf:1,1-13:
    // a number is required." (oxid has no source positions)
    let (_d, ws) = tree(&[
        (
            "main.tf",
            "module \"x\" {\n  source = \"./m\"\n  a = \"notnum\"\n  nn = \"v\"\n}\n",
        ),
        ("m/main.tf", child),
    ]);
    let c = ctx(&ws.unwrap());
    let e = err_of(ev(&c, "module.x.o"));
    assert!(
        e.contains("Invalid value for input variable: The given value is not suitable for module.x.var.a: a number is required."),
        "{e}"
    );
    // A failing module is not a `try` fallback: OpenTofu fails the variable, not the reference.
    assert!(ev(&c, "try(module.x.o, 1)").is_err());
    // tofu plan: "...module.x.var.nn defined at m/main.tf:6,1-14: required variable may not be
    // set to null."
    let (_d, ws) = tree(&[
        (
            "main.tf",
            "module \"x\" {\n  source = \"./m\"\n  a = 1\n  nn = null\n}\n",
        ),
        ("m/main.tf", child),
    ]);
    let c = ctx(&ws.unwrap());
    assert_eq!(ev(&c, "module.x.o").unwrap(), json!(1));
    let e = err_of(ev(&c, "module.x.nn"));
    assert!(
        e.contains("Required variable not set: The given value is not suitable for module.x.var.nn: required variable may not be set to null."),
        "{e}"
    );
}

#[test]
fn test_validation_runs_known_and_waits_for_unknown() {
    let child = r#"
variable "num" {
  type = number
  validation {
    condition     = var.num > 0
    error_message = "num must be positive, got ${var.num}."
  }
}
variable "pw" {
  type = string
  default = "x"
  validation {
    condition     = length(var.pw) > 3
    error_message = "bad pw ${var.pw}"
  }
}
output "num" { value = var.num }
output "pw" {
  value = var.pw
  sensitive = true
}
"#;
    let root = |num: &str, pw: &str| {
        format!(
            "resource \"a_b\" \"r\" {{}}\nvariable \"s\" {{\n  default = \"ab\"\n  sensitive = true\n}}\nmodule \"x\" {{\n  source = \"./m\"\n  num = {num}\n  pw = {pw}\n}}\n"
        )
    };
    // Known and failing: the message is evaluated as a template (tofu: "num must be positive,
    // got 0.").
    let (_d, ws) = tree(&[("main.tf", &root("0", "\"long\"")), ("m/main.tf", child)]);
    let c = ctx(&ws.unwrap());
    let e = err_of(ev(&c, "module.x.num"));
    assert!(
        e.contains("Invalid value for variable: num must be positive, got 0."),
        "{e}"
    );
    // A message that refers to a sensitive value is not shown, as OpenTofu's.
    let (_d, ws) = tree(&[("main.tf", &root("1", "var.s")), ("m/main.tf", child)]);
    let c = ctx(&ws.unwrap());
    // tofu: "The error message included a sensitive value, so it will not be displayed."; oxid
    // hides the whole error, as the evaluation that failed read a sensitive value.
    let e = err_of(ev(&c, "module.x.pw"));
    assert!(e.contains("sensitive value"), "{e}");
    assert!(!e.contains("bad pw ab"), "{e}");
    // Unknown (a resource not applied yet): skipped, the value unknown, at plan and at apply
    // (apply expands the graph before upstream resources exist), as OpenTofu skips it.
    let (_d, ws) = tree(&[
        ("main.tf", &root("a_b.r.n", "\"long\"")),
        ("m/main.tf", child),
    ]);
    let ws = ws.unwrap();
    let plan = ctx(&ws).with_fn_env(FnEnv::new(Phase::Plan, chrono::Utc::now()));
    let v = ev(&plan, "module.x.num").unwrap();
    assert!(oxid::executor::unknown::is_unknown(&v), "{v}");
    let apply = ctx(&ws).with_fn_env(FnEnv::new(Phase::Apply, chrono::Utc::now()));
    let v = ev(&apply, "module.x.num").unwrap();
    assert!(oxid::executor::unknown::is_unknown(&v), "{v}");
}

#[test]
fn test_unknown_arguments_pass_conversion() {
    let (_d, ws) = tree(&[
        (
            "main.tf",
            "resource \"a_b\" \"r\" {}\nmodule \"x\" {\n  source = \"./m\"\n  o = { name = a_b.r.name }\n  l = [a_b.r.id]\n}\n",
        ),
        (
            "m/main.tf",
            "variable \"o\" {\n  type = object({ name = string, size = optional(number, 3) })\n}\nvariable \"l\" { type = list(string) }\noutput \"o\" { value = var.o }\noutput \"l\" { value = var.l }\n",
        ),
    ]);
    let c = ctx(&ws.unwrap());
    let o = ev(&c, "module.x.o").unwrap();
    assert_eq!(o["size"], json!(3), "{o}");
    assert!(oxid::executor::unknown::is_unknown(&o["name"]), "{o}");
    assert_eq!(ev(&c, "length(module.x.l)").unwrap(), json!(1));
}

#[test]
fn test_module_cycles_are_errors_but_mutual_reads_are_not() {
    let child = "variable \"in\" {}\noutput \"echo\" { value = var.in }\noutput \"fixed\" { value = \"f\" }\n";
    // a reads b's `fixed`, b reads a's `fixed`: no cycle (OpenTofu's graph has a node per
    // output and variable).
    let (_d, ws) = tree(&[
        (
            "main.tf",
            "module \"a\" {\n  source = \"./m\"\n  in = module.b.fixed\n}\nmodule \"b\" {\n  source = \"./m\"\n  in = module.a.fixed\n}\n",
        ),
        ("m/main.tf", child),
    ]);
    let c = ctx(&ws.unwrap());
    assert_eq!(ev(&c, "module.a.echo").unwrap(), json!("f"));
    // a's input is its own output: a cycle.
    let (_d, ws) = tree(&[
        (
            "main.tf",
            "module \"a\" {\n  source = \"./m\"\n  in = module.a.echo\n}\n",
        ),
        ("m/main.tf", child),
    ]);
    let c = ctx(&ws.unwrap());
    let e = err_of(ev(&c, "module.a.echo"));
    assert!(e.contains("cycle"), "{e}");
}

#[test]
fn test_secrets_in_child_errors_are_hidden() {
    // The secret is a literal argument to a variable the child declares sensitive, so only the
    // value's mark (not the root's list of sensitive values) can hide it.
    for output in [
        "tonumber(var.s)",
        "templatestring(\"$${x}\", { y = var.s })",
        "{ for k in [var.s, var.s] : k => 1 }",
        "file(var.s)",
    ] {
        let (_d, ws) = tree(&[
            (
                "main.tf",
                "module \"x\" {\n  source = \"./m\"\n  s = \"hunter2secret\"\n}\n",
            ),
            (
                "m/main.tf",
                &format!(
                    "variable \"s\" {{\n  sensitive = true\n}}\noutput \"n\" {{\n  value = {output}\n  sensitive = true\n}}\n"
                ),
            ),
        ]);
        let c = ctx(&ws.unwrap());
        let e = err_of(ev(&c, "module.x.n"));
        assert!(!e.contains("hunter2secret"), "{output}: {e}");
        assert!(e.contains("sensitive value"), "{output}: {e}");
    }
}

/// tofu: "Invalid count argument: The "count" value depends on resource attributes that cannot
/// be determined until apply"; refused, not planned as unknown.
#[test]
fn test_unknown_module_expansion_is_refused() {
    // Evaluation leaves an unknown expansion unknown; the graph builder refuses it (or waits
    // for the data sources it reads), as `tofu plan` refuses it.
    let (_d, ws) = tree(&[
        (
            "main.tf",
            "resource \"a_b\" \"r\" {}\nmodule \"x\" {\n  source = \"./m\"\n  count = a_b.r.n == \"\" ? 1 : 2\n}\n",
        ),
        ("m/main.tf", "output \"o\" { value = 1 }\n"),
    ]);
    let ws = ws.unwrap();
    let c = ctx(&ws);
    assert!(oxid::executor::unknown::is_unknown(
        &ev(&c, "module.x").unwrap()
    ));
    oxid::executor::eval::validate_locals(&c).unwrap();
    let vars = build_variable_defaults(&ws).unwrap();
    let e = err_of(oxid::dag::resource_graph::build_resource_dag(
        &ws,
        &oxid::executor::engine::build_provider_map(&ws),
        &vars,
    ));
    assert!(
        e.contains("module.x: Invalid count or for_each argument"),
        "{e}"
    );
    assert!(e.contains("cannot be determined until apply"), "{e}");

    // Known keys with unknown values expand, as `tofu plan` plans them.
    let (_d, ws) = tree(&[
        (
            "main.tf",
            "resource \"a_b\" \"r\" {}\nmodule \"x\" {\n  source = \"./m\"\n  for_each = { k = a_b.r.n }\n}\n",
        ),
        ("m/main.tf", "output \"o\" { value = 1 }\n"),
    ]);
    assert_eq!(
        ev(&ctx(&ws.unwrap()), "module.x").unwrap(),
        json!({"k": {"o": 1}})
    );
}

/// tofu fails on an undeclared name in an `error_message` even when the condition holds.
#[test]
fn test_error_message_references_are_checked() {
    let (_d, ws) = tree(&[
        ("main.tf", "module \"x\" {\n  source = \"./m\"\n  a = 1\n}\n"),
        (
            "m/main.tf",
            "variable \"a\" {\n  validation {\n    condition = true\n    error_message = \"bad ${local.nope}\"\n  }\n}\noutput \"o\" { value = var.a }\n",
        ),
    ]);
    let e = err_of(ev(&ctx(&ws.unwrap()), "module.x.o"));
    assert!(e.contains("undeclared local value `local.nope`"), "{e}");
    let (_d, ws) = tree(&[(
        "main.tf",
        "variable \"a\" {\n  default = 1\n  validation {\n    condition = true\n    error_message = \"bad ${local.nope}\"\n  }\n}\n",
    )]);
    let e = err_of(build_variable_defaults(&ws.unwrap()));
    assert!(e.contains("undeclared local value `local.nope`"), "{e}");
}

#[test]
fn test_fn_env_reaches_functions() {
    let ws = load_workspace(Path::new(BASIC)).unwrap();
    let ts = chrono::DateTime::parse_from_rfc3339("2026-01-02T03:04:05Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let c = ctx(&ws).with_fn_env(FnEnv::new(Phase::Plan, ts));
    assert_eq!(
        ev(&c, "plantimestamp()").unwrap(),
        json!("2026-01-02T03:04:05Z")
    );
    // timestamp() is unknown at plan, as in OpenTofu
    assert!(oxid::executor::unknown::is_unknown(
        &ev(&c, "timestamp()").unwrap()
    ));
    // Without the engine's environment it is refused rather than guessed.
    assert!(ev(&ctx(&ws), "plantimestamp()").is_err());
}

// ─── Templates ──────────────────────────────────────────────────────────────

#[test]
fn test_template_directives_match_tofu_console() {
    let (_d, ws) = tree(&[(
        "main.tf",
        "variable \"pw\" {\n  default = \"s3cret\"\n  sensitive = true\n}\nlocals {\n  m = { b = 2, a = 1 }\n}\n",
    )]);
    let c = ctx(&ws.unwrap());
    for (expr, want) in [
        (
            r#""%{ for k, v in local.m }${k}=${v};%{ endfor }""#,
            "a=1;b=2;",
        ),
        (
            r#""%{ for v in [1, 2] ~}  ${v}  %{~ endfor ~} end""#,
            "12end",
        ),
        (r#""%{ if true }a%{ else }b%{ endif }""#, "a"),
        (
            r#""%{ if false }a%{ else }b%{ endif }|%{ if false }a%{ endif }|""#,
            "b||",
        ),
        (r#""x  %{~ if true ~}  y  %{~ endif ~}  z""#, "xyz"),
        (r#""%{ for x in toset(["b", "a"]) }${x}%{ endfor }""#, "ab"),
        (r#""%{ if "true" }s%{ endif }""#, "s"),
    ] {
        assert_eq!(ev(&c, expr).unwrap(), json!(want), "{expr}");
    }
    for (expr, want) in [
        (
            r#""%{ if null }a%{ endif }""#,
            "The condition value is null. Conditions must either be true or false.",
        ),
        (
            r#""%{ for x in null }a%{ endfor }""#,
            "A null value cannot be used as the collection in a 'for' expression.",
        ),
        (
            r#""%{ for x in [null] }${x}%{ endfor }""#,
            "The expression result is null. Cannot include a null value in a string template.",
        ),
        (
            r#""%{ if 1 }a%{ endif }""#,
            "The condition expression must be of type bool.",
        ),
    ] {
        let e = err_of(ev(&c, expr));
        assert!(e.contains(want), "{expr}: {e}");
    }
    for expr in [
        r#"issensitive("%{ if var.pw == "x" }a%{ endif }")"#,
        r#"issensitive("%{ for c in [var.pw] }${c}%{ endfor }")"#,
    ] {
        assert_eq!(ev(&c, expr).unwrap(), json!(true), "{expr}");
    }
    // An unknown condition or collection makes the string unknown.
    let v = ev(&c, r#""%{ if timestamp() == "" }a%{ endif }""#);
    assert!(v.is_err(), "no phase: timestamp() is refused");
    let c = c.with_fn_env(FnEnv::new(Phase::Plan, chrono::Utc::now()));
    let v = ev(&c, r#""%{ if timestamp() == "" }a%{ endif }""#).unwrap();
    assert!(oxid::executor::unknown::is_unknown(&v), "{v}");
}

#[test]
fn test_templatefile_and_templatestring_match_tofu_console() {
    let (d, ws) = tree(&[
        (
            "main.tf",
            "variable \"pw\" {\n  default = \"s3cret\"\n  sensitive = true\n}\n",
        ),
        ("one.tpl", "${x}"),
        ("two.tpl", "a ${x} %{ if x == \"q\" }yes%{ endif }"),
        ("rec.tpl", "${templatefile(\"REC\", {})}"),
    ]);
    let c = ctx(&ws.unwrap());
    // `/` in HCL strings (a `\\` starts an escape there), on Windows too.
    let p = |f: &str| d.path().join(f).display().to_string().replace('\\', "/");
    // The recursive template calls itself by its full path.
    std::fs::write(
        p("rec.tpl"),
        format!("${{templatefile(\"{}\", {{}})}}", p("rec.tpl")),
    )
    .unwrap();
    let tf = |f: &str, vars: &str| format!("templatefile(\"{}\", {vars})", p(f));
    // A single interpolation keeps its type
    assert_eq!(
        ev(&c, &tf("one.tpl", "{ x = [1, 2] }")).unwrap(),
        json!([1, 2])
    );
    assert_eq!(
        ev(&c, &tf("two.tpl", "{ x = \"q\" }")).unwrap(),
        json!("a q yes")
    );
    // templatefile's vars allow no marks: one sensitive value marks the result, used or not.
    for vars in ["{ x = var.pw }", "{ x = 1, y = var.pw }"] {
        let f = if vars.contains("y") {
            "one.tpl"
        } else {
            "two.tpl"
        };
        assert_eq!(
            ev(&c, &format!("issensitive({})", tf(f, vars))).unwrap(),
            json!(true),
            "{vars}"
        );
    }
    let e = err_of(ev(&c, &tf("two.tpl", "{}")));
    assert!(
        e.contains("Invalid value for \"vars\" parameter: vars map does not contain key \"x\", referenced at"),
        "{e}"
    );
    let e = err_of(ev(&c, &tf("two.tpl", "{ x = \"q\", \"a b\" = 1 }")));
    assert!(e.contains("invalid template variable name \"a b\": must start with a letter, followed by zero or more letters, digits, and underscores"), "{e}");
    let e = err_of(ev(&c, &tf("two.tpl", "[1]")));
    assert!(e.contains("invalid vars value: must be a map"), "{e}");
    let e = err_of(ev(&c, &tf("nope.tpl", "{}")));
    assert!(e.contains("no file exists at"), "{e}");
    // OpenTofu stops at 1024 nested calls; oxid refuses past 16 (its evaluator recurses on the
    // thread's stack), never overflowing it.
    let e = err_of(ev(&c, &tf("rec.tpl", "{}")));
    assert!(e.contains("nested deeper than 16"), "{e}");

    for (expr, want) in [
        (
            r#"templatestring("$${a}-$${b}", { a = 1, b = "x" })"#,
            json!("1-x"),
        ),
        (r#"templatestring("$${a}", { a = [1, 2] })"#, json!([1, 2])),
        (r#"templatestring("$${a}", { "a-b" = 1, a = 2 })"#, json!(2)),
        (
            r#"templatestring("$${[for v in xs : v * 2]}", { xs = [1] })"#,
            json!([2]),
        ),
        (
            r#"templatestring("%%{ for v in xs }$${v}%%{ endfor }", { xs = [1, 2] })"#,
            json!("12"),
        ),
        (r#"templatestring("$${upper(a)}", { a = "q" })"#, json!("Q")),
        // templatestring's vars keep their marks inside: only what is used marks the result.
        (
            r#"issensitive(templatestring("$${a}", { a = var.pw }))"#,
            json!(true),
        ),
        (
            r#"issensitive(templatestring("$${b}", { a = var.pw, b = 1 }))"#,
            json!(false),
        ),
        (
            r#"issensitive(templatestring(sensitive("$${b}"), { b = 1 }))"#,
            json!(true),
        ),
        // OpenTofu panics on vars marked as a whole ("value is marked, so must be unmarked
        // first"); oxid marks the result.
        (
            r#"issensitive(templatestring("$${b}", sensitive({ b = 1 })))"#,
            json!(true),
        ),
    ] {
        assert_eq!(
            ev(&c, expr).unwrap_or_else(|e| panic!("{expr}: {e:#}")),
            want,
            "{expr}"
        );
    }
    for (expr, want) in [
        (
            r#"templatestring("$${a}", { c = 1 })"#,
            "vars map does not contain key \"a\".",
        ),
        (
            r#"templatestring("$${a}", { "1a" = 1, a = 2 })"#,
            "invalid template variable name \"1a\"",
        ),
        (
            r#"templatestring("$${a}", 5)"#,
            "invalid vars value: must be a map",
        ),
        (
            r#"templatestring("x", null)"#,
            "Invalid value for \"vars\" parameter: argument must not be null.",
        ),
        // `path` is not one of the vars, though the template could not read it anyway
        (
            r#"templatestring("%%{ for v in xs }$${v}%%{ endfor }$${path.module}", { xs = [1] })"#,
            "vars map does not contain key \"path\"",
        ),
    ] {
        let e = err_of(ev(&c, expr));
        assert!(e.contains(want), "{expr}: {e}");
    }
}

// ─── Argument expansion ─────────────────────────────────────────────────────

#[test]
fn test_argument_expansion_matches_tofu_console() {
    let c = EvalContext::plan_only(Default::default());
    for (expr, want) in [
        ("max([1, 5, 3]...)", json!(5)),
        (
            r#"concat(["a"], [["b"], ["c"]]...)"#,
            json!(["a", "b", "c"]),
        ),
        (r#"format("%s-%s", ["a", "b"]...)"#, json!("a-b")),
        ("max(toset([2, 9])...)", json!(9)),
        ("issensitive(max(sensitive([1, 4])...))", json!(true)),
    ] {
        assert_eq!(ev(&c, expr).unwrap(), want, "{expr}");
    }
    for (expr, want) in [
        (
            "max(null...)",
            "The expanding argument (indicated by ...) must not be null.",
        ),
        (
            "max(1...)",
            "The expanding argument (indicated by ...) must be of a tuple, list, or set type.",
        ),
        ("nope([1]...)", "unknown function"),
    ] {
        let e = err_of(ev(&c, expr));
        assert!(e.contains(want), "{expr}: {e}");
    }
}

// ─── Dynamic blocks ─────────────────────────────────────────────────────────

#[test]
fn test_dynamic_blocks_evaluate_to_blocks() {
    let (_d, ws) = tree(&[(
        "main.tf",
        r#"
variable "pw" {
  default   = "s3cret"
  sensitive = true
}
resource "a_b" "x" {
  ingress {
    port = 1
  }
  dynamic "ingress" {
    for_each = { a = 2, b = 3 }
    iterator = rule
    content {
      port = rule.value
      name = rule.key
      dynamic "cidr" {
        for_each = [rule.key]
        content {
          v = "${cidr.value}-${rule.value}"
        }
      }
    }
  }
  dynamic "single" {
    for_each = []
    content {}
  }
  dynamic "marked" {
    for_each = sensitive(["m"])
    content {
      v = marked.value
    }
  }
  dynamic "unknown" {
    for_each = timestamp() == "" ? [1] : []
    content {}
  }
}
"#,
    )]);
    let ws = ws.unwrap();
    let c = ctx(&ws).with_fn_env(FnEnv::new(Phase::Plan, chrono::Utc::now()));
    let attrs = &ws.resources[0].attributes;
    let v = eval_expression(&attrs["ingress"], &c).unwrap();
    assert_eq!(
        v,
        json!([
            {"port": 1},
            {"port": 2, "name": "a", "cidr": [{"v": "a-2"}]},
            {"port": 3, "name": "b", "cidr": [{"v": "b-3"}]}
        ])
    );
    assert_eq!(eval_expression(&attrs["single"], &c).unwrap(), json!([]));
    // for_each's marks go to each block's attributes, not to the blocks
    let marked = oxid::executor::eval::eval(&attrs["marked"], &c).unwrap();
    assert!(
        marked.marks().is_empty() && marked.has_marks(),
        "{marked:?}"
    );
    let block =
        oxid::executor::eval::eval(&parse_expression_str("[for b in [1] : b]").unwrap(), &c)
            .unwrap();
    assert!(!block.has_marks());
    // An unknown for_each makes the blocks unknown (hcldec's unknown block list)
    let u = eval_expression(&attrs["unknown"], &c).unwrap();
    assert!(oxid::executor::unknown::is_unknown(&u), "{u}");
}

#[test]
fn test_dynamic_for_each_errors_match_hcl() {
    for (for_each, want) in [
        (
            "null",
            "Invalid dynamic for_each value: Cannot use a null value in for_each.",
        ),
        (
            "1",
            "Invalid dynamic for_each value: Cannot use a number value in for_each. An iterable collection is required.",
        ),
    ] {
        let (_d, ws) = tree(&[(
            "main.tf",
            &format!("resource \"a_b\" \"x\" {{\n  dynamic \"d\" {{\n    for_each = {for_each}\n    content {{}}\n  }}\n}}\n"),
        )]);
        let ws = ws.unwrap();
        let e = err_of(eval_expression(&ws.resources[0].attributes["d"], &ctx(&ws)));
        assert!(e.contains(want), "{for_each}: {e}");
    }
}

// ─── Through the CLI ────────────────────────────────────────────────────────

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

/// Root outputs read from modules, planned through the CLI from the configuration directory,
/// match `tofu show -json` of `tofu plan` there; one that reads a sensitive value without being
/// declared sensitive is refused, as by OpenTofu ("Output refers to sensitive values").
#[test]
fn test_plan_outputs_from_modules_match_tofu() {
    let dir = tempfile::tempdir().unwrap();
    copy_dir(Path::new(BASIC), dir.path());
    let mut main = std::fs::read_to_string(dir.path().join("main.tf")).unwrap();
    main.push_str(
        r#"
output "c" { value = module.c.l }
output "tpl" { value = module.c.tpl }
output "mod" { value = module.c.mod }
output "root" { value = module.c.root }
output "inner" { value = module.chain.inner }
output "cntl" { value = module.cnt[*].l }
"#,
    );
    std::fs::write(dir.path().join("main.tf"), &main).unwrap();
    let o = oxid(dir.path(), &["init"]);
    assert!(o.status.success(), "{}", text(&o));
    let o = oxid(dir.path(), &["plan", "--json"]);
    let out = text(&o);
    assert!(o.status.success(), "{out}");
    let plan: Value = serde_json::Deserializer::from_str(&out[out.find('{').unwrap()..])
        .into_iter()
        .next()
        .unwrap()
        .unwrap();
    let after = |k: &str| plan["output_changes"][k]["after"].clone();
    // tofu show -json: {'c': 'x-dflt', 'cntl': ['c0-dflt', 'c1-dflt'], 'inner': 'x-dflt!',
    // 'mod': 'modules/c', 'tpl': '0=p\n1=q\nnamed x'}
    assert_eq!(after("c"), json!("x-dflt"));
    assert_eq!(after("cntl"), json!(["c0-dflt", "c1-dflt"]));
    assert_eq!(after("inner"), json!("x-dflt!"));
    assert_eq!(after("mod"), json!("modules/c"));
    assert_eq!(after("root"), json!("."));
    assert_eq!(after("tpl"), json!("0=p\n1=q\nnamed x"));

    std::fs::write(
        dir.path().join("leak.tf"),
        "output \"leak\" { value = module.c.pwplain }\n",
    )
    .unwrap();
    let o = oxid(dir.path(), &["plan"]);
    let out = text(&o);
    assert!(!o.status.success(), "{out}");
    assert!(out.contains("Output refers to sensitive values"), "{out}");
    assert!(!out.contains("hunter2"), "{out}");
}

/// The usual ways to read an optional module (`count = var.on ? 1 : 0`) when it has no
/// instance; values from `tofu console`.
#[test]
fn test_optional_module_patterns_match_tofu_console() {
    let (_d, ws) = tree(&[
        (
            "main.tf",
            "variable \"on\" { default = false }\nmodule \"c\" {\n  source = \"./m\"\n  count  = var.on ? 1 : 0\n  in     = \"v\"\n}\n",
        ),
        ("m/main.tf", "variable \"in\" {}\noutput \"x\" { value = var.in }\n"),
    ]);
    let c = ctx(&ws.unwrap());
    for (expr, want) in [
        ("var.on ? module.c[0].x : null", json!(null)),
        ("try(module.c[0].x, \"fb\")", json!("fb")),
        ("one(module.c[*].x)", json!(null)),
        ("module.c", json!([])),
        ("length(module.c)", json!(0)),
    ] {
        assert_eq!(
            ev(&c, expr).unwrap_or_else(|e| panic!("{expr}: {e:#}")),
            want,
            "{expr}"
        );
    }
}

/// Escapes inside directives in quoted strings are decoded, and strip markers in heredocs,
/// template files and `.tf.json` strings trim one line, as OpenTofu reads them (`tofu plan`
/// outputs of the same configuration).
#[test]
fn test_template_escapes_and_line_strip_match_tofu() {
    let (_d, ws) = tree(&[
        (
            "main.tf",
            r#"
output "h" {
  value = <<EOT
%{~ for x in [1, 2] ~}
  - ${x}
  %{~ endfor ~}
end
EOT
}
output "f1" { value = templatefile("${path.module}/f1.tpl", { xs = [1, 2] }) }
output "f2" { value = templatefile("${path.module}/f2.tpl", {}) }
output "q1" { value = "%{ if true }\"q\"%{ endif }" }
output "q2" { value = "%{ if true }a\nb%{ endif }" }
output "q3" { value = "x%{ for i in [1] }\\${i}%{ endfor }" }
output "q4" { value = "%{ if true }é\t|%{ endif }" }
"#,
        ),
        (
            "f1.tpl",
            "items:\n%{~ for x in xs ~}\n  - ${x}\n  %{~ endfor ~}\nend",
        ),
        (
            "f2.tpl",
            "a  \n  %{~ if true ~}  \n  b  \n  %{~ endif ~}  \n  c",
        ),
        (
            "j.tf.json",
            r#"{"output": {"j1": {"value": "a  \n  %{~ if true ~}  \n  b \\t %{~ endif ~}  \n  c"}, "j2": {"value": "x%{ if true }\\\"q\\\"%{ endif }"}}}"#,
        ),
    ]);
    let ws = ws.unwrap();
    let c = ctx(&ws);
    let out = |n: &str| {
        let o = ws.outputs.iter().find(|o| o.name == n).unwrap();
        eval_expression(&o.value, &c).unwrap()
    };
    for (name, want) in [
        ("h", "  - 1\n  - 2\nend\n"),
        ("f1", "items:  - 1\n  - 2\nend"),
        ("f2", "a  \n  b  \n  c"),
        ("q1", "\"q\""),
        ("q2", "a\nb"),
        ("q3", "x\\1"),
        ("q4", "\u{e9}\t|"),
        ("j1", "a  \n  b \\t  c"),
        ("j2", "x\\\"q\\\""),
    ] {
        assert_eq!(out(name), json!(want), "{name}");
    }
}

/// Every child variable and output is evaluated once per plan (`validate_locals`), so one that
/// fails fails the plan even when nothing reads it, as in OpenTofu.
#[test]
fn test_unread_child_values_are_checked() {
    for (child, want) in [
        (
            "variable \"a\" { type = number }\n",
            "a number is required",
        ),
        (
            "variable \"a\" {\n  validation {\n    condition = var.a == \"ok\"\n    error_message = \"bad a\"\n  }\n}\n",
            "bad a",
        ),
        (
            "variable \"a\" {}\noutput \"o\" { value = tonumber(var.a) }\n",
            "cannot convert \"notnum\" to number",
        ),
    ] {
        let (_d, ws) = tree(&[
            ("main.tf", "module \"x\" {\n  source = \"./m\"\n  a = \"notnum\"\n}\n"),
            ("m/main.tf", child),
        ]);
        let c = ctx(&ws.unwrap());
        let e = err_of(oxid::executor::eval::validate_locals(&c));
        assert!(e.contains(want), "{child}: {e}");
    }
    // A cycle through modules nothing reads.
    let (_d, ws) = tree(&[
        (
            "main.tf",
            "module \"a\" {\n  source = \"./m\"\n  in = module.a.echo\n}\n",
        ),
        (
            "m/main.tf",
            "variable \"in\" {}\noutput \"echo\" { value = var.in }\n",
        ),
    ]);
    let e = err_of(oxid::executor::eval::validate_locals(&ctx(&ws.unwrap())));
    assert!(e.contains("cycle"), "{e}");
}

/// Arguments are evaluated in the caller's context, with its caches: a chain of calls that each
/// read the previous module's output twice does not evaluate the chain again per argument.
#[test]
fn test_fan_in_arguments_evaluate_once() {
    let mut main =
        String::from("module \"m0\" {\n  source = \"./m\"\n  a = \"x\"\n  b = \"y\"\n}\n");
    for i in 1..=24 {
        main.push_str(&format!(
            "module \"m{i}\" {{\n  source = \"./m\"\n  a = module.m{p}.o\n  b = module.m{p}.o\n}}\n",
            p = i - 1
        ));
    }
    let (_d, ws) = tree(&[
        ("main.tf", &main),
        (
            "m/main.tf",
            "variable \"a\" {}\nvariable \"b\" {}\noutput \"o\" { value = substr(\"${var.a}${var.b}\", 0, 4) }\n",
        ),
    ]);
    let c = ctx(&ws.unwrap());
    let started = std::time::Instant::now();
    assert_eq!(ev(&c, "module.m24.o").unwrap(), json!("xyxy"));
    // 2^24 evaluations would take hours.
    assert!(started.elapsed().as_secs() < 10, "{:?}", started.elapsed());
}

/// The chain guard is best effort: it counts module values, not stack frames, so very deep
/// expressions in each link can still exhaust a thread's stack, as a long chain of root locals
/// can (before T4 too).
#[test]
fn test_long_module_chains_are_refused_not_overflowed() {
    let mut main = String::from("module \"m0\" {\n  source = \"./m\"\n  a = \"x\"\n}\n");
    for i in 1..=80 {
        main.push_str(&format!(
            "module \"m{i}\" {{\n  source = \"./m\"\n  a = module.m{}.o\n}}\n",
            i - 1
        ));
    }
    let (_d, ws) = tree(&[
        ("main.tf", &main),
        (
            "m/main.tf",
            "variable \"a\" {}\noutput \"o\" { value = var.a }\n",
        ),
    ]);
    let ws = ws.unwrap();
    // On a 2 MiB thread, as the engine's workers have.
    let e = std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(move || err_of(ev(&ctx(&ws), "module.m80.o")))
        .unwrap()
        .join()
        .unwrap();
    assert!(e.contains("are not supported"), "{e}");
    // 20 levels evaluate.
    let mut main = String::from("module \"m0\" {\n  source = \"./m\"\n  a = \"x\"\n}\n");
    for i in 1..=20 {
        main.push_str(&format!(
            "module \"m{i}\" {{\n  source = \"./m\"\n  a = module.m{}.o\n}}\n",
            i - 1
        ));
    }
    let (_d, ws) = tree(&[
        ("main.tf", &main),
        (
            "m/main.tf",
            "variable \"a\" {}\noutput \"o\" { value = var.a }\n",
        ),
    ]);
    let ws = ws.unwrap();
    let v = std::thread::Builder::new()
        .stack_size(2 << 20)
        .spawn(move || ev(&ctx(&ws), "module.m20.o").unwrap())
        .unwrap()
        .join()
        .unwrap();
    assert_eq!(v, json!("x"));
}

/// tofu: "Invalid default value for variable: A null default value is not valid when
/// nullable=false."
#[test]
fn test_null_default_with_nullable_false_is_refused() {
    for files in [
        vec![(
            "main.tf",
            "variable \"v\" {\n  default = null\n  nullable = false\n}\n",
        )],
        vec![
            (
                "main.tf",
                "module \"x\" {\n  source = \"./m\"\n  v = 1\n}\n",
            ),
            (
                "m/main.tf",
                "variable \"v\" {\n  default = null\n  nullable = false\n}\n",
            ),
        ],
    ] {
        let (_d, ws) = tree(&files);
        let e = err_of(ws);
        assert!(
            e.contains("A null default value is not valid when nullable=false."),
            "{e}"
        );
    }
}

// ─── Parser regressions ─────────────────────────────────────────────────────

/// A conditional broken across lines in an object `for` key or value (and, already parsed, `if`);
/// hcl-edit before 0.10.1 rejected the key and value. Values are `tofu console`'s.
#[test]
fn test_multiline_conditional_in_object_for_matches_tofu_console() {
    let (_d, ws) = tree(&[(
        "main.tf",
        "locals {\n  a = { for k in [\"x\"] : k => true ? 1 :\n  2 }\n  b = { for k in [\"x\", \"y\"] : k == \"x\" ? \"p\" :\n    k => k == \"x\" ? 1 :\n    2 if k !=\n    \"z\" }\n  c = [for k in [\"x\"] : true ? 1 :\n  2]\n}\n",
    )]);
    let c = ctx(&ws.unwrap());
    for (expr, want) in [
        ("local.a", json!({"x": 1})),
        ("local.b", json!({"p": 1, "y": 2})),
        ("local.c", json!([1])),
    ] {
        assert_eq!(ev(&c, expr).unwrap(), want, "{expr}");
    }
}

/// cloudposse/terraform-null-label 0.25.0, vendored unchanged; values are `tofu console`'s.
#[test]
fn test_cloudposse_label_matches_tofu_console() {
    let ws = load_workspace(Path::new("tests/fixtures/modules/eval/cloudposse-label")).unwrap();
    let c = ctx(&ws);
    let tags = |name: &str, attrs: &str| json!({"Attributes": attrs, "Name": name, "Namespace": "Eg", "Stage": "Prod", "Team": "core"});
    for (expr, want) in [
        ("module.label.id", json!("Eg-Prod-App-Blue-Xy")),
        ("module.label.attributes", json!(["Blue", "Xy"])),
        ("module.label.tags", tags("Eg-Prod-App-Blue-Xy", "Blue-Xy")),
        ("module.label.descriptors", json!({"stack": "Prod/App"})),
        (
            "module.label.tags_as_list_of_maps",
            json!([
                {"key": "Attributes", "value": "Blue-Xy"},
                {"key": "Name", "value": "Eg-Prod-App-Blue-Xy"},
                {"key": "Namespace", "value": "Eg"},
                {"key": "Stage", "value": "Prod"},
                {"key": "Team", "value": "core"},
            ]),
        ),
        ("module.child.id", json!("Eg-Prod-Db-Blue-Xy-Replica")),
        ("module.child.id_full", json!("Eg-Prod-Db-Blue-Xy-Replica")),
        (
            "module.child.tags",
            tags("Eg-Prod-Db-Blue-Xy-Replica", "Blue-Xy-Replica"),
        ),
    ] {
        let got = ev(&c, expr).unwrap_or_else(|e| panic!("{expr}: {e:#}"));
        assert_eq!(got, want, "{expr}");
    }
}
