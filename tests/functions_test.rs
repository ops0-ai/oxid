//! Built-in functions against OpenTofu: every case of tests/fixtures/functions/corpus.json
//! (captured from `tofu console` by scripts/gen-function-corpus.py) evaluated by oxid. The cases
//! oxid gets wrong today are listed in tests/fixtures/functions/gaps.txt.
//!
//! The corpus test changes the working directory (file functions read relative to it), so it is
//! the only test in this binary that evaluates the corpus; the others do not touch files.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use chrono::TimeZone;
use oxid::config::loader::load_workspace;
use oxid::executor::engine::{build_variable_defaults, eval_expression, EvalContext};
use oxid::executor::eval::eval;
use oxid::executor::eval::Unsupported;
use oxid::executor::functions::{call, FnEnv, Phase};
use oxid::executor::marks::Marks;
use oxid::executor::unknown::is_unknown;
use oxid::hcl::parser::parse_expression_str;
use serde_json::{json, Value};

#[path = "common/states.rs"]
mod states;

/// JSON values equal as cty values: numbers by value.
fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => match (x.as_i64(), y.as_i64()) {
            (Some(p), Some(q)) => p == q,
            _ => match (x.as_u64(), y.as_u64()) {
                (Some(p), Some(q)) => p == q,
                _ => x.as_f64() == y.as_f64(),
            },
        },
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same(p, q))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| same(v, w)))
        }
        _ => a == b,
    }
}

#[test]
fn test_functions_match_opentofu_corpus() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/functions");
    let corpus: Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("corpus.json")).unwrap()).unwrap();
    std::env::set_current_dir(&dir).unwrap();
    let ws = load_workspace(Path::new(".")).unwrap();
    let vars = build_variable_defaults(&ws).unwrap();
    let ctx = EvalContext::for_workspace(&ws, vars.clone(), Arc::default());
    let cases = corpus["cases"].as_array().unwrap();
    // `expr` -> why oxid differs from OpenTofu.
    let mut failures: Vec<(&str, String)> = Vec::new();
    let mut unsupported = 0;
    for case in cases {
        let expr_text = case["expr"].as_str().unwrap();
        // The typed value as cty's JSON text (`tofu console` shows `jsonencode` of it, which
        // fails on an infinity), or unknown.
        let result = parse_expression_str(expr_text).and_then(|e| {
            let v = eval(&e, &ctx)?;
            let mut marks = Marks::new(&ws, HashMap::new(), &vars, &HashSet::new());
            let marks = marks.expr_paths(&e);
            if !v.is_wholly_known() {
                return Ok((None, marks));
            }
            let (v, _) = v.unmark_deep();
            Ok((Some(oxid::cty::json::encode(&v, &v.ty())?), marks))
        });
        let fail = |why: String| (expr_text, why);
        if case["unsupported"] == json!(true) {
            unsupported += 1;
            match &result {
                Err(e) if e.downcast_ref::<Unsupported>().is_some() => {}
                other => failures.push(fail(format!("expected Unsupported, got {other:?}"))),
            }
            continue;
        }
        if case.get("error").is_some() {
            if let Ok((v, _)) = &result {
                failures.push(fail(format!("OpenTofu errors, oxid gave {v:?}")));
            }
            continue;
        }
        let (v, marks) = match result {
            Ok(r) => r,
            Err(e) => {
                // A number past f64 (1e400), which oxid must refuse as unsupported.
                let beyond_f64 = case["json"]
                    .as_str()
                    .is_some_and(|t| serde_json::from_str::<Value>(t).is_err());
                if !(beyond_f64 && e.downcast_ref::<Unsupported>().is_some()) {
                    failures.push(fail(format!("oxid errors: {e:#}")));
                }
                continue;
            }
        };
        let tofu_marks = case
            .get("sensitive")
            .and_then(Value::as_str)
            .unwrap_or("none");
        let oxid_marks = match marks.as_slice() {
            [] => "none",
            [m] if m.is_empty() => "whole",
            _ => "part",
        };
        // `unknown`: a wholly unknown result, whose marks `tofu console` cannot show.
        if tofu_marks != "unknown" && tofu_marks != oxid_marks {
            failures.push(fail(format!(
                "sensitivity: OpenTofu {tofu_marks}, oxid {oxid_marks} ({marks:?})"
            )));
        }
        let unknown = case["unknown"] == json!(true);
        let v = match (v, unknown) {
            (None, true) => continue,
            (Some(v), true) => {
                failures.push(fail(format!("OpenTofu: unknown, oxid: {v}")));
                continue;
            }
            (None, false) => {
                failures.push(fail("OpenTofu: known, oxid: unknown".into()));
                continue;
            }
            (Some(v), false) => v,
        };
        let text = case["json"].as_str().unwrap();
        // Numbers past f64 (1e400) are compared by their exact value.
        match (
            serde_json::from_str::<Value>(text),
            serde_json::from_str::<Value>(&v),
        ) {
            (Ok(want), Ok(got)) if same(&want, &got) => {}
            (Err(_), Err(_)) if exact(text) == exact(&v) => {}
            _ => failures.push(fail(format!("OpenTofu {text}, oxid {v}"))),
        }
    }
    let gaps = read_gaps(&dir.join("gaps.txt"));
    let exprs: HashSet<&str> = cases.iter().map(|c| c["expr"].as_str().unwrap()).collect();
    let failed: HashSet<&str> = failures.iter().map(|(e, _)| *e).collect();
    let mut problems: Vec<String> = failures
        .iter()
        .filter(|(e, _)| !gaps.contains_key(*e))
        .map(|(e, why)| format!("{e}: {why}"))
        .collect();
    for (e, step) in &gaps {
        if !exprs.contains(e.as_str()) {
            problems.push(format!(
                "{e}: in gaps.txt (step {step}) but not in the corpus"
            ));
        } else if !failed.contains(e.as_str()) {
            problems.push(format!(
                "{e}: passes; remove it from gaps.txt (step {step})"
            ));
        }
    }
    println!(
        "{} corpus cases, {} expected unsupported, {} known gaps, {} problems",
        cases.len(),
        unsupported,
        gaps.len(),
        problems.len()
    );
    assert!(problems.is_empty(), "{}", problems.join("\n"));

    let eval = |src: &str| eval_expression(&parse_expression_str(src).unwrap(), &ctx).unwrap();
    // oxid today: a list with an unknown element may be a set whose unknowns merge, so its
    // length is unknown (OpenTofu gives 2; gaps.txt, step 4). A map's is known.
    assert!(is_unknown(&eval("length([terraform_data.u.output, 1])")));
    assert_eq!(eval("length({a = terraform_data.u.output})"), json!(1));
    // A literal fileset pattern is a path checked as written: on a case-insensitive file
    // system (macOS) it matches in any case, as doublestar's does in OpenTofu.
    let insensitive = Path::new("files/HELLO.TXT").exists();
    assert_eq!(
        eval(r#"fileset("files", "HELLO.TXT")"#),
        match insensitive {
            true => json!(["HELLO.TXT"]),
            false => json!([]),
        }
    );

    // An error from an expression that reads a sensitive value never quotes it, or anything
    // derived from it (OpenTofu shows no such value).
    for (src, secret) in [
        ("tonumber(strrev(var.s))", "terces"),
        ("{a = 1}[upper(var.s)]", "SECRET"),
        ("file(upper(var.s))", "SECRET"),
        ("tonumber(base64encode(var.s))", "c2VjcmV0"),
        ("tonumber(substr(var.s, 0, 3))", "sec"),
        (r#"tonumber(sensitive("hunter2x"))"#, "hunter2x"),
        ("tonumber(var.short)", "ab"),
        ("file(var.n + 1)", "42"),
        ("tonumber(local.m.a)", "secret"),
    ] {
        let e = eval_expression(&parse_expression_str(src).unwrap(), &ctx).unwrap_err();
        assert!(!format!("{e:#}").contains(secret), "{src}: {e:#}");
    }
    // The error is still an ordinary one, which try() catches.
    assert_eq!(eval(r#"try(tonumber(strrev(var.s)), "x")"#), json!("x"));

    // abspath keeps a symlinked working directory as $PWD names it, as Go's os.Getwd does
    // (here, since this test owns the process's working directory).
    #[cfg(unix)]
    check_abspath_keeps_symlinked_pwd(&dir);
}

/// JSON text as cty reads and writes it again: numbers with every digit.
fn exact(text: &str) -> Option<String> {
    let ty = oxid::cty::json::implied_type(text).ok()?;
    let v = oxid::cty::json::decode(text, &ty).ok()?;
    oxid::cty::json::encode(&v, &ty).ok()
}

/// gaps.txt: one `<step> <expr>` per line (`#` comments), each a corpus case oxid gets wrong
/// today and the T4a step (docs/design/0003-typed-values.md section 9) expected to fix it.
fn read_gaps(path: &Path) -> HashMap<String, u8> {
    let mut gaps = HashMap::new();
    for line in std::fs::read_to_string(path).unwrap().lines() {
        if line.trim().is_empty() || line.starts_with('#') {
            continue;
        }
        let (step, expr) = line
            .split_once(' ')
            .unwrap_or_else(|| panic!("gaps.txt: {line}"));
        let step: u8 = step.parse().unwrap_or_else(|_| panic!("gaps.txt: {line}"));
        assert!((1..=8).contains(&step), "gaps.txt: step {step}: {line}");
        assert!(
            gaps.insert(expr.to_string(), step).is_none(),
            "gaps.txt: duplicate {expr}"
        );
    }
    gaps
}

#[cfg(unix)]
fn check_abspath_keeps_symlinked_pwd(dir: &Path) {
    let tmp = tempfile::tempdir().unwrap();
    let link = tmp.path().join("linked");
    std::os::unix::fs::symlink(dir, &link).unwrap();
    std::env::set_current_dir(&link).unwrap();
    std::env::set_var("PWD", &link);
    let v = call("abspath", &[json!("x")], &FnEnv::default()).unwrap();
    assert_eq!(v, json!(format!("{}/x", link.display())));
    // path.cwd too.
    let ctx = EvalContext::plan_only(HashMap::new());
    let cwd = eval_expression(&parse_expression_str("path.cwd").unwrap(), &ctx).unwrap();
    assert_eq!(cwd, json!(link.display().to_string()));
    std::env::set_var("PWD", "/nonexistent");
    let v = call("abspath", &[json!("x")], &FnEnv::default()).unwrap();
    assert!(!v.as_str().unwrap().contains("linked"), "{v}");
}

fn env(phase: Phase) -> FnEnv {
    FnEnv::new(
        phase,
        chrono::Utc.with_ymd_and_hms(2024, 5, 6, 7, 8, 9).unwrap(),
    )
}

#[test]
fn test_plantimestamp_is_the_plan_start_in_both_phases() {
    for phase in [Phase::Plan, Phase::Apply] {
        let v = call("plantimestamp", &[], &env(phase)).unwrap();
        assert_eq!(v, json!("2024-05-06T07:08:09Z"));
        // Constant within the run.
        assert_eq!(call("plantimestamp", &[], &env(phase)).unwrap(), v);
    }
}

#[test]
fn test_impure_functions_are_unknown_during_plan_and_known_at_apply() {
    for name in ["timestamp", "uuid", "bcrypt"] {
        let args: Vec<Value> = match name {
            "bcrypt" => vec![json!("pw"), json!(4)],
            _ => vec![],
        };
        assert!(
            is_unknown(&call(name, &args, &env(Phase::Plan)).unwrap()),
            "{name}"
        );
        let v = call(name, &args, &env(Phase::Apply)).unwrap();
        assert!(
            v.as_str().is_some_and(|s| !s.is_empty()) && !is_unknown(&v),
            "{name}"
        );
    }
    let ts = call("timestamp", &[], &env(Phase::Apply)).unwrap();
    assert!(regex::Regex::new(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")
        .unwrap()
        .is_match(ts.as_str().unwrap()));
    let hash = call("bcrypt", &[json!("pw"), json!(4)], &env(Phase::Apply)).unwrap();
    assert!(bcrypt::verify("pw", hash.as_str().unwrap()).unwrap());
}

/// A workspace loaded from `files` (name, content) in a new directory.
fn workspace(files: &[(&str, &str)]) -> oxid::config::types::WorkspaceConfig {
    let dir = tempfile::tempdir().unwrap();
    for (name, content) in files {
        std::fs::write(dir.path().join(name), content).unwrap();
    }
    load_workspace(dir.path()).unwrap()
}

/// The error loading `files` and evaluating their variables gives.
fn load_err(files: &[(&str, &str)]) -> String {
    let dir = tempfile::tempdir().unwrap();
    for (name, content) in files {
        std::fs::write(dir.path().join(name), content).unwrap();
    }
    let e = load_workspace(dir.path()).and_then(|ws| build_variable_defaults(&ws).map(|_| ()));
    format!("{:#}", e.unwrap_err())
}

#[test]
fn test_sensitive_is_a_constant_bool_expression() {
    for v in [
        r#""true""#,
        "(true)",
        "!false",
        "true && true",
        "1 == 1",
        r#""1""#,
    ] {
        let tf = format!(
            "variable \"s\" {{\n  default = \"x\"\n  sensitive = {v}\n}}\n\
             output \"o\" {{\n  value = 1\n  sensitive = {v}\n}}\n"
        );
        let ws = workspace(&[("main.tf", &tf)]);
        assert!(ws.variables[0].sensitive, "variable: {v}");
        assert!(ws.outputs[0].sensitive, "output: {v}");
    }
    let ws = workspace(&[(
        "main.tf.json",
        r#"{"variable": {"s": {"default": "x", "sensitive": "true"}}}"#,
    )]);
    assert!(ws.variables[0].sensitive);
    let ws = workspace(&[("main.tf", "variable \"s\" {\n  sensitive = \"false\"\n}\n")]);
    assert!(!ws.variables[0].sensitive);
    // Not a constant, or not a bool: an error, never silently false.
    for v in [r#"tobool("true")"#, "var.p", r#""yes""#, "1"] {
        let tf = format!("variable \"s\" {{\n  sensitive = {v}\n}}\nvariable \"p\" {{}}\n");
        assert!(load_err(&[("main.tf", &tf)]).contains("sensitive"), "{v}");
    }
}

#[test]
fn test_errors_never_quote_secrets_in_keys_conditions_or_input_paths() {
    let base = "variable \"s\" {\n  default = \"secret1\"\n  sensitive = true\n}\n\
                locals { km = {(lower(var.s)) = 1} }\n";
    let ws = workspace(&[("main.tf", base)]);
    let vars = build_variable_defaults(&ws).unwrap();
    let ctx = EvalContext::for_workspace(&ws, vars, Arc::default());
    // Keys written as expressions.
    for src in [
        "tonumber(keys({(lower(var.s)) = 1})[0])",
        "tonumber(keys({a = {(lower(var.s)) = 1}}.a)[0])",
        "tonumber(keys([{(lower(var.s)) = 1}][0])[0])",
        "tonumber(keys({for k in [1] : lower(var.s) => k})[0])",
        "tonumber(keys(merge({(lower(var.s)) = 1}))[0])",
        r#"tonumber(keys({"${lower(var.s)}" = 1})[0])"#,
        "tonumber(keys(local.km)[0])",
    ] {
        let e = eval_expression(&parse_expression_str(src).unwrap(), &ctx).unwrap_err();
        assert!(!format!("{e:#}").contains("secret1"), "{src}: {e:#}");
    }

    // A condition that is not a bool, in a variable validation and an output precondition.
    let e = load_err(&[(
        "main.tf",
        "variable \"s\" {\n  default = \"secret1\"\n  sensitive = true\n  validation {\n    \
         condition = lower(var.s)\n    error_message = \"bad\"\n  }\n}\n",
    )]);
    assert!(
        !e.contains("secret1") && e.contains("a bool is required"),
        "{e}"
    );
    let ws = workspace(&[(
        "main.tf",
        &format!(
            "{base}output \"o\" {{\n  value = 1\n  precondition {{\n    \
             condition = keys(local.km)[0]\n    error_message = \"bad\"\n  }}\n}}\n"
        ),
    )]);
    let vars = build_variable_defaults(&ws).unwrap();
    let ctx = EvalContext::for_workspace(&ws, vars, Arc::default());
    let e = oxid::executor::engine::check_output_preconditions(&ws.outputs[0], &ctx, false)
        .unwrap_err();
    assert!(!format!("{e:#}").contains("secret1"), "{e:#}");

    // A sensitive variable set from .tfvars: its map keys are not shown.
    let e = load_err(&[
        (
            "main.tf",
            "variable \"s\" {\n  type = map(number)\n  sensitive = true\n}\n",
        ),
        ("terraform.tfvars", "s = { SECRETKEY = \"SECRETVAL\" }\n"),
    ]);
    assert!(!e.contains("SECRET"), "{e}");
    assert!(
        e.contains(
            "The given value is not suitable for var.s, which is sensitive: a number is required"
        ),
        "{e}"
    );
}

#[test]
fn test_errors_hide_values_derived_from_marked_resources_and_each() {
    let ws = workspace(&[(
        "main.tf",
        "variable \"s\" {\n  default = \"hunter2\"\n  sensitive = true\n}\n\
         resource \"null_resource\" \"a\" {\n  triggers = { y = sensitive(\"topsecret\"), w = \"clear\" }\n}\n\
         resource \"null_resource\" \"u\" {\n  triggers = { y = upper(var.s) }\n}\n\
         resource \"null_resource\" \"e\" {\n  for_each = { a = upper(var.s) }\n}\n",
    )]);
    let vars = build_variable_defaults(&ws).unwrap();
    // As the engine keeps them: marked where the configuration marked them.
    let states = states::states([
        (
            "null_resource.a",
            states::state(
                &json!({"triggers": {"y": "topsecret", "w": "clear"}}),
                None,
                &[r#"triggers["y"]"#],
            ),
        ),
        (
            "null_resource.u",
            states::state(&json!({"triggers": {"y": "HUNTER2"}}), None, &["triggers"]),
        ),
    ]);
    let ctx = EvalContext::for_workspace(&ws, vars.clone(), states);
    for (src, secret) in [
        (
            "tostring(tonumber(null_resource.a.triggers.y))",
            "topsecret",
        ),
        ("{k = 1}[null_resource.a.triggers.y]", "topsecret"),
        ("tonumber(null_resource.u.triggers.y)", "HUNTER2"),
        ("{k = 1}[null_resource.u.triggers.y]", "HUNTER2"),
    ] {
        let e = eval_expression(&parse_expression_str(src).unwrap(), &ctx).unwrap_err();
        assert!(!format!("{e:#}").contains(secret), "{src}: {e:#}");
    }
    let value = oxid::cty::Value::string("HUNTER2").mark(oxid::cty::Marks::SENSITIVE);
    let index = oxid::config::types::ResourceIndex::ForEach("a".into(), Arc::new(value));
    let ctx = EvalContext::for_workspace(&ws, vars, Arc::default()).with_index(Some(&index));
    for src in ["tonumber(each.value)", "{k = 1}[each.value]"] {
        let e = eval_expression(&parse_expression_str(src).unwrap(), &ctx).unwrap_err();
        assert!(!format!("{e:#}").contains("HUNTER2"), "{src}: {e:#}");
    }

    // A negative sensitive count: OpenTofu's message, without the value.
    let ws = workspace(&[(
        "main.tf",
        "variable \"n\" {\n  default = -7\n  sensitive = true\n}\n\
         resource \"null_resource\" \"r\" {\n  count = var.n\n}\n",
    )]);
    let vars = build_variable_defaults(&ws).unwrap();
    let e = oxid::dag::resource_graph::build_resource_dag(&ws, &HashMap::new(), &vars).unwrap_err();
    let e = format!("{e:#}");
    assert!(
        !e.contains("-7") && e.contains("must be greater than or equal to zero"),
        "{e}"
    );
}

#[test]
fn test_input_values_are_constant_and_sensitive_ones_are_not_echoed() {
    let decl = "variable \"r6s\" {\n  type = map(string)\n  sensitive = true\n}\n";
    // Function calls and references are refused in .tfvars.
    for (tfvars, why) in [
        (
            "r6s = { a = tonumber(\"1\") }\n",
            "Function calls not allowed",
        ),
        ("r6s = { a = local.x }\n", "Variables not allowed"),
        (
            "r6s = { (upper(\"k\")) = \"v\" }\n",
            "Function calls not allowed",
        ),
    ] {
        let e = load_err(&[("main.tf", decl), ("terraform.tfvars", tfvars)]);
        assert!(e.contains(why), "{tfvars}: {e}");
    }
    // A `for` variable is not a reference to refuse.
    let ws = workspace(&[
        ("main.tf", decl),
        (
            "terraform.tfvars",
            "r6s = { for k in [\"a\"] : k => \"v\" }\n",
        ),
    ]);
    assert_eq!(
        oxid::executor::eval::to_json(&build_variable_defaults(&ws).unwrap()["r6s"]).unwrap(),
        json!({"a": "v"})
    );
    // An index that fails keeps its error, without the value.
    let e = load_err(&[
        ("main.tf", decl),
        (
            "terraform.tfvars",
            "r6s = { k = { a = \"b\" }[\"hunter2\"] }\n",
        ),
    ]);
    assert!(!e.contains("hunter2") && e.contains("var.r6s"), "{e}");

    // TF_VAR_*: a syntax error does not echo the source; a function call is refused.
    std::env::set_var("TF_VAR_r6s", "{a=\"hunter2\"");
    let e = load_err(&[("main.tf", decl)]);
    assert!(
        !e.contains("hunter2") && e.contains("source code not available"),
        "{e}"
    );
    std::env::set_var("TF_VAR_r6s", "{a = upper(\"x\")}");
    let e = load_err(&[("main.tf", decl)]);
    std::env::remove_var("TF_VAR_r6s");
    assert!(e.contains("Function calls not allowed"), "{e}");

    // `sensitive`: a `for` variable is allowed; a JSON string is not a template.
    let ws = workspace(&[(
        "main.tf",
        "variable \"s\" {\n  sensitive = [for x in [true] : x][0]\n}\n",
    )]);
    assert!(ws.variables[0].sensitive);
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("main.tf.json"),
        r#"{"variable": {"s": {"sensitive": "${true}"}}}"#,
    )
    .unwrap();
    assert!(load_workspace(dir.path()).is_err());
}

#[test]
fn test_provider_text_is_masked_with_the_run_secrets() {
    let ws = workspace(&[(
        "main.tf",
        "variable \"s\" {\n  type = string\n  default = \"r6-provider-secret\"\n  sensitive = true\n}\n",
    )]);
    build_variable_defaults(&ws).unwrap();
    let text = oxid::executor::eval::mask_run_secrets(
        "Incorrect attribute value type: ElementKeyString(\"r6-provider-secret\")",
    );
    assert!(!text.contains("r6-provider-secret"), "{text}");
}

#[test]
fn test_nonsensitive_keeps_configured_marks_under_a_schema_mark() {
    let ws = workspace(&[(
        "main.tf",
        "variable \"s\" {\n  default = \"secret1\"\n  sensitive = true\n}\n\
         resource \"null_resource\" \"r\" {\n  triggers = { a = var.s, b = \"pub\" }\n}\n\
         resource \"null_resource\" \"q\" {\n  triggers = { b = \"pub\" }\n}\n",
    )]);
    let vars = build_variable_defaults(&ws).unwrap();
    let schema: HashMap<String, Vec<String>> = ["r", "q"]
        .iter()
        .map(|n| (format!("null_resource.{n}"), vec!["triggers".to_string()]))
        .collect();
    let mut marks = Marks::new(&ws, schema, &vars, &HashSet::new());
    let mut paths = |src: &str| marks.expr_paths(&parse_expression_str(src).unwrap());
    assert_eq!(paths("null_resource.r.triggers"), vec![String::new()]);
    assert_eq!(
        paths("nonsensitive(null_resource.r.triggers).a"),
        vec![String::new()]
    );
    assert!(paths("nonsensitive(null_resource.r.triggers).b").is_empty());
    assert!(paths("nonsensitive(null_resource.q.triggers)").is_empty());
    // A sensitive variable marked twice: nonsensitive removes both.
    assert!(paths("nonsensitive(sensitive(var.s))").is_empty());
}

#[test]
fn test_phase_dependent_functions_are_unsupported_without_a_phase() {
    for name in ["timestamp", "uuid", "plantimestamp"] {
        let e = call(name, &[], &FnEnv::default()).unwrap_err();
        assert!(e.downcast_ref::<Unsupported>().is_some(), "{name}: {e}");
    }
}
