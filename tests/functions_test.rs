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
use oxid::cty::Value as V;
use oxid::executor::engine::{build_variable_defaults, eval_expression, EvalContext};
use oxid::executor::eval::eval;
use oxid::executor::eval::Unsupported;
use oxid::executor::functions::{call, FnEnv, Phase};
use oxid::hcl::parser::parse_expression_str;
use serde_json::{json, Value};

#[path = "common/states.rs"]
mod states;

#[test]
fn test_functions_match_opentofu_corpus() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/functions");
    // Not committed: GitHub Actions cannot load the action from a repository holding a
    // dangling symlink.
    #[cfg(unix)]
    let _ = std::os::unix::fs::symlink("missing-target", dir.join("links/dangling"));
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
        // The corpus is OpenTofu on unix; on Windows Go's filepath answers with `\` (and
        // `~` is a drive path), so the path functions are checked by tests/platform_test.rs.
        // `links/` holds symlinks, which a Windows checkout makes plain files (and the
        // dangling one above is unix only).
        let os_paths = [
            "basename(",
            "dirname(",
            "pathexpand(",
            "abspath(",
            "\"links",
        ];
        if cfg!(windows) && os_paths.iter().any(|f| expr_text.contains(f)) {
            continue;
        }
        // The typed value as cty's JSON text (`tofu console` shows `jsonencode` of it, which
        // fails on an infinity), or unknown.
        let result = parse_expression_str(expr_text).and_then(|e| {
            let v = eval(&e, &ctx)?;
            let (ty, marks) = (v.ty().to_json(), sensitive_paths(&v));
            if !v.is_wholly_known() {
                return Ok((None, ty, marks));
            }
            let (v, _) = v.unmark_deep();
            Ok((Some(oxid::cty::json::encode(&v, &v.ty())?), ty, marks))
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
            if let Ok((v, ..)) = &result {
                failures.push(fail(format!("OpenTofu errors, oxid gave {v:?}")));
            }
            continue;
        }
        let (v, ty, marks) = match result {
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
        if case["type"] != ty {
            failures.push(fail(format!("type: OpenTofu {}, oxid {ty}", case["type"])));
        }
        // The marked paths as the generator reads them (`None`: a wholly unknown result).
        let tofu_marks = match case.get("sensitive").and_then(Value::as_str) {
            Some("unknown") => None,
            _ => Some(sorted(
                case.get("sensitive_paths")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default(),
            )),
        };
        let oxid_marks = marks.map(sorted);
        if tofu_marks != oxid_marks {
            failures.push(fail(format!(
                "marked paths: OpenTofu {tofu_marks:?}, oxid {oxid_marks:?}"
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
        // Values as cty reads them, numbers with every digit; JSON text either side.
        match exact(text).zip(exact(&v)) {
            Some((want, got)) if want == got => {}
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
    // A list's length is known whatever its elements are; a map's too.
    assert_eq!(eval("length([terraform_data.u.output, 1])"), json!(2));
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

/// Every marked path of `v` as tests/fixtures/functions/corpus.json records them (the
/// generator's `marked_paths`): `[]` for the value itself, then keys and positions, through
/// lists, tuples, maps and objects (a set holds no marks); `None` for an unknown value, and
/// nothing below a value that is not known.
fn sensitive_paths(v: &oxid::cty::Value) -> Option<Vec<Value>> {
    use oxid::cty::Value as V;
    if !v.is_known() {
        return None;
    }
    let mut out = Vec::new();
    if !v.marks().is_empty() {
        out.push(json!([]));
    }
    let mut child = |step: Value, c: &V| {
        for p in sensitive_paths(c).unwrap_or_default() {
            let mut path = vec![step.clone()];
            path.extend(p.as_array().unwrap().iter().cloned());
            out.push(Value::Array(path));
        }
    };
    match v.unmarked() {
        V::List(_, items) | V::Tuple(items) => {
            for (i, c) in items.iter().enumerate() {
                child(json!(i), c);
            }
        }
        V::Map(_, m) | V::Object(m) => m.iter().for_each(|(k, c)| child(json!(k), c)),
        _ => {}
    }
    Some(out)
}

fn sorted(mut paths: Vec<Value>) -> Vec<String> {
    let mut out: Vec<String> = paths.drain(..).map(|p| p.to_string()).collect();
    out.sort();
    out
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
    let v = call("abspath", &[V::string("x")], &FnEnv::default()).unwrap();
    assert_eq!(v, V::string(&format!("{}/x", link.display())));
    // path.cwd too.
    let ctx = EvalContext::plan_only(HashMap::new());
    let cwd = eval_expression(&parse_expression_str("path.cwd").unwrap(), &ctx).unwrap();
    assert_eq!(cwd, json!(link.display().to_string()));
    std::env::set_var("PWD", "/nonexistent");
    let v = call("abspath", &[V::string("x")], &FnEnv::default()).unwrap();
    assert!(!text(&v).contains("linked"), "{v:?}");
}

/// A known string's text.
fn text(v: &V) -> &str {
    match v {
        V::String(s) => s,
        v => panic!("not a string: {v:?}"),
    }
}

fn env(phase: Phase) -> FnEnv {
    FnEnv::new(
        phase,
        chrono::Utc.with_ymd_and_hms(2024, 5, 6, 7, 8, 9).unwrap(),
    )
}

/// `log` is Go's `math.Log`, whose last bit differs between OpenTofu's arm64 build (`tofu
/// console` on darwin/arm64) and its amd64 one (Go's amd64 `math.Log`, run under Rosetta);
/// oxid matches the OpenTofu built for its own CPU. The corpus holds cases both agree on.
#[test]
fn test_log_matches_opentofu_built_for_the_same_cpu() {
    let ctx = EvalContext::plan_only(HashMap::new());
    let eval = |src: &str| eval_expression(&parse_expression_str(src).unwrap(), &ctx).unwrap();
    let want = match cfg!(target_arch = "aarch64") {
        true => ["7.459431618637297", "10.573647187493322"],
        false => ["7.459431618637298", "10.573647187493323"],
    };
    assert_eq!(eval("tostring(log(176, 2))"), json!(want[0]));
    assert_eq!(eval("tostring(log(1524, 2))"), json!(want[1]));
}

/// A one-character class (`[a]`, `[^x]`) closes at its `]`, so a class after it is a class
/// too (0.9.0 escaped the second `[`). Values from OpenTofu 1.11.5.
#[test]
fn test_regex_one_character_class_closes_before_the_next_class() {
    let ctx = EvalContext::plan_only(HashMap::new());
    let eval = |src: &str| eval_expression(&parse_expression_str(src).unwrap(), &ctx).unwrap();
    assert_eq!(
        eval(
            r#"[length(regexall("^[^x]+[a]$", "ra")), length(regexall("[r][a]", "ra")),
                length(regexall("^[^%]+[^ %.]$", "role_assignment")),
                length(regexall("[]a][b]", "]b")), replace("a]b", "/[]][b]/", "X")]"#
        ),
        json!([1, 1, 1, 1, "aX"])
    );
}

#[test]
fn test_numbers_keep_their_precision_through_functions() {
    // `pow` gives a 53-bit number; a function passing it on keeps those bits, so arithmetic on
    // it rounds as OpenTofu's does (values from `tofu console`).
    let ctx = EvalContext::plan_only(HashMap::new());
    let eval = |src: &str| eval_expression(&parse_expression_str(src).unwrap(), &ctx).unwrap();
    let times3 = "4.2426406871192854364238655762164853513240814208984375";
    let plus1 = "2.4142135623730951454746218587388284504413604736328125";
    for (src, want) in [
        ("tostring(element([pow(2, 0.5)], 0) * 3)", times3),
        ("tostring(pow(2, 0.5) * 3)", times3),
        ("tostring(coalesce(pow(2, 0.5)) + 1)", plus1),
        ("tostring(max(pow(2, 0.5), 1) + 1)", plus1),
    ] {
        assert_eq!(eval(src), json!(want), "{src}");
    }
    // Go's ldexp reaches 2^1023 times a mantissa below 2 (not +Inf).
    let big = |head: &str, len: usize| format!("{head}{}", "0".repeat(len - head.len()));
    assert_eq!(
        eval("tostring(pow(2, 1023))"),
        json!(big("898846567431158", 308))
    );
    assert_eq!(
        eval("tostring(pow(1.5, 1750))"),
        json!(big("14444527745742024", 309))
    );
    // `format` and friends print from JSON, where `-0` would lose its sign (OpenTofu: "-0").
    for src in [
        r#"format("%v", jsondecode("-0"))"#,
        r#"formatlist("%v", [jsondecode("-0")])"#,
        r#"yamlencode(jsondecode("-0"))"#,
    ] {
        let e = eval_expression(&parse_expression_str(src).unwrap(), &ctx).unwrap_err();
        assert!(e.downcast_ref::<Unsupported>().is_some(), "{src}: {e:#}");
    }
}

#[test]
fn test_setproduct_is_as_known_as_opentofu_makes_it() {
    // go-cty refines the result from the arguments' length bounds (values from `tofu
    // console`): a set whose length is not known has no bound; bounds of 1 make one element.
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/functions");
    let ws = load_workspace(&dir).unwrap();
    let vars = build_variable_defaults(&ws).unwrap();
    let ctx = EvalContext::for_workspace(&ws, vars, Arc::default());
    let ev = |src: &str| eval(&parse_expression_str(src).unwrap(), &ctx).unwrap();
    let one = ev(r#"length(setproduct(terraform_data.u.output == null ? ["a"] : ["b"], ["x"]))"#);
    assert_eq!(one, V::Number(oxid::cty::Number::int(1)));
    let u = ev(r#"length(setproduct(toset([terraform_data.u.output, "a"]), []))"#);
    assert!(!u.is_known(), "{u:?}");
}

#[test]
fn test_plantimestamp_is_the_plan_start_in_both_phases() {
    for phase in [Phase::Plan, Phase::Apply] {
        let v = call("plantimestamp", &[], &env(phase)).unwrap();
        assert_eq!(v, V::string("2024-05-06T07:08:09Z"));
        // Constant within the run.
        assert_eq!(call("plantimestamp", &[], &env(phase)).unwrap(), v);
    }
}

#[test]
fn test_impure_functions_are_unknown_during_plan_and_known_at_apply() {
    for name in ["timestamp", "uuid", "bcrypt"] {
        let args = match name {
            "bcrypt" => vec![V::string("pw"), V::Number(oxid::cty::Number::int(4))],
            _ => vec![],
        };
        let v = call(name, &args, &env(Phase::Plan)).unwrap();
        assert_eq!(v, V::unknown(oxid::cty::Type::String), "{name}");
        let v = call(name, &args, &env(Phase::Apply)).unwrap();
        assert!(!text(&v).is_empty(), "{name}");
    }
    let ts = call("timestamp", &[], &env(Phase::Apply)).unwrap();
    assert!(regex::Regex::new(r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")
        .unwrap()
        .is_match(text(&ts)));
    let args = [V::string("pw"), V::Number(oxid::cty::Number::int(4))];
    let hash = call("bcrypt", &args, &env(Phase::Apply)).unwrap();
    assert!(bcrypt::verify("pw", text(&hash)).unwrap());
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
    // `triggers` sensitive in the schema; `r`'s configuration marks `triggers["a"]` too, as its
    // planned or stored state carries it.
    let schema = json!({"block": {"attributes": [
        {"name": "triggers", "type": ["map", "string"], "optional": true, "sensitive": true}
    ]}});
    let states = states::states([
        (
            "null_resource.r",
            states::state(
                &json!({"triggers": {"a": "secret1", "b": "pub"}}),
                Some(&schema),
                &[r#"triggers["a"]"#],
            ),
        ),
        (
            "null_resource.q",
            states::state(&json!({"triggers": {"b": "pub"}}), Some(&schema), &[]),
        ),
    ]);
    let ctx = EvalContext::for_workspace(&ws, vars, states);
    let paths = |src: &str| -> Vec<String> {
        let v = eval(&parse_expression_str(src).unwrap(), &ctx).unwrap();
        v.marked_paths()
            .iter()
            .map(|(p, _)| p.to_string())
            .collect()
    };
    assert!(paths("null_resource.r.triggers").contains(&String::new()));
    assert_eq!(paths("nonsensitive(null_resource.r.triggers).a"), [""]);
    assert!(paths("nonsensitive(null_resource.r.triggers).b").is_empty());
    assert!(paths("nonsensitive(null_resource.q.triggers)").is_empty());
    // A sensitive variable marked twice: nonsensitive removes both.
    assert!(paths("nonsensitive(sensitive(var.s))").is_empty());
}

/// `provider::terraform::encode_tfvars`, `decode_tfvars` and `encode_expr` (design 0007, 4.7)
/// against OpenTofu 1.11.5. `tofu console` cannot call provider functions ("BUG: Uninitialized
/// function provider"), so the expected values are `tofu plan`'s, of `jsonencode(<case>)` as
/// an output (the errors: of the case itself), with the built-in provider required.
#[test]
fn test_builtin_provider_functions_match_opentofu() {
    let ws = oxid::hcl::parser::parse_hcl(
        "terraform {\n  required_providers {\n    terraform = { source = \"terraform.io/builtin/terraform\" }\n  }\n}\nvariable \"s\" {\n  default   = \"secret\"\n  sensitive = true\n}\nresource \"terraform_data\" \"u\" { input = \"x\" }\n",
        Path::new("main.tf"),
    )
    .unwrap();
    let ctx =
        EvalContext::for_workspace(&ws, build_variable_defaults(&ws).unwrap(), Arc::default());
    let eval = |src: &str| eval(&parse_expression_str(src).unwrap(), &ctx);
    let t = |s: &str| json!(s);
    for (expr, want) in [
        (
            r#"encode_tfvars({b = 1, a = "s", l = [1, 2], m = {k = true}})"#,
            t("a = \"s\"\nb = 1\nl = [1, 2]\nm = {\n  k = true\n}\n"),
        ),
        (
            r#"encode_tfvars({s = "a\"b\\c\n$${x} %%{y} é", n = 1.5, z = null, big = 12345678901234567890, neg = -3})"#,
            t("big = 12345678901234567890\nn   = 1.5\nneg = -3\ns   = \"a\\\"b\\\\c\\n$${x} %%{y} é\"\nz   = null\n"),
        ),
        (
            r#"encode_tfvars({lo = [{a = 1, b = [true, false]}, {a = 2, b = []}], st = toset(["b", "a"]), e = {}, el = [], t = ["x", 1]})"#,
            t("e  = {}\nel = []\nlo = [{\n  a = 1\n  b = [true, false]\n  }, {\n  a = 2\n  b = []\n}]\nst = [\"a\", \"b\"]\nt  = [\"x\", 1]\n"),
        ),
        ("encode_tfvars({})", t("")),
        (r#"encode_expr({b = 1, a = "s"})"#, t("{\n  a = \"s\"\n  b = 1\n}")),
        (
            r#"encode_expr([{a = 1, "b c" = {d = "x"}}, "y"])"#,
            t("[{\n  a = 1\n  \"b c\" = {\n    d = \"x\"\n  }\n}, \"y\"]"),
        ),
        (
            r#"encode_expr({"1a" = 1, "a-b" = 2, "for" = 3, "" = 4, "a.b" = 5})"#,
            t("{\n  \"\"    = 4\n  \"1a\"  = 1\n  a-b   = 2\n  \"a.b\" = 5\n  for   = 3\n}"),
        ),
        (
            "encode_expr({a = {b = {c = [1, {d = 2}]}}})",
            t("{\n  a = {\n    b = {\n      c = [1, {\n        d = 2\n      }]\n    }\n  }\n}"),
        ),
        ("encode_expr([[1, 2], [{}]])", t("[[1, 2], [{}]]")),
        (r#"encode_expr(tomap({a = "1"}))"#, t("{\n  a = \"1\"\n}")),
        ("encode_expr(toset([3, 1, 2]))", t("[1, 2, 3]")),
        (r#"encode_expr("str")"#, t("\"str\"")),
        (r#"encode_expr("multi\nline\ttab")"#, t("\"multi\\nline\\ttab\"")),
        (
            r#"encode_expr("\u0001\u007f\u00a0\u200b")"#,
            t("\"\\u0001\\u007f\\u00a0\\u200b\""),
        ),
        ("encode_expr(true)", t("true")),
        ("encode_expr(1e30)", t("1000000000000000000000000000000")),
        ("encode_expr(0.1)", t("0.1")),
        ("encode_expr(-0.5)", t("-0.5")),
        ("encode_expr([])", t("[]")),
        ("encode_expr({})", t("{}")),
        ("encode_expr({a = null})", t("{\n  a = null\n}")),
        (
            r#"decode_tfvars("a = 1\nb = \"x\"\nc = [1, {d = true}]\n")"#,
            json!({"a": 1, "b": "x", "c": [1, {"d": true}]}),
        ),
        (r#"decode_tfvars("")"#, json!({})),
        (
            r#"decode_tfvars("a = [for x in [1, 2] : x * 2]\nb = 1.5e3\n")"#,
            json!({"a": [2, 4], "b": 1500}),
        ),
    ] {
        let src = format!("provider::terraform::{expr}");
        let v = eval(&src).unwrap_or_else(|e| panic!("{src}: {e:#}"));
        assert_eq!(oxid::executor::eval::to_json(&v).unwrap(), want, "{src}");
    }
    for (expr, want) in [
        (
            "encode_tfvars(null)",
            "Invalid value for \"input\" parameter: argument must not be null.",
        ),
        (
            "encode_tfvars([1])",
            "Call to function \"provider::terraform::encode_tfvars\" failed: invalid input: must be an object.",
        ),
        (
            r#"encode_tfvars(tomap({a = "1"}))"#,
            "invalid input: must be an object.",
        ),
        (
            r#"encode_tfvars({"a b" = 1})"#,
            "invalid input: object key: a b - must be a valid identifier.",
        ),
        (
            "encode_expr(null)",
            "Invalid value for \"expr\" parameter: argument must not be null.",
        ),
        // OpenTofu's text goes on with HCL's diagnostic (`:0,4-7: Variables not allowed; ...`).
        (
            r#"decode_tfvars("a = var.x")"#,
            "Call to function \"provider::terraform::decode_tfvars\" failed: failed to decode tfvars content",
        ),
        (
            r#"decode_tfvars("x = upper(\"a\")")"#,
            "failed to decode tfvars content",
        ),
        (
            r#"decode_tfvars("b {\n}\n")"#,
            "Unexpected \"b\" block; Blocks are not allowed here.",
        ),
        (
            "nope(1)",
            "Function not found in provider: Function \"provider::terraform::nope\" was not registered by provider",
        ),
    ] {
        let src = format!("provider::terraform::{expr}");
        let e = format!("{:#}", eval(&src).unwrap_err());
        assert!(e.contains(want), "{src}: {e}");
    }
    // Where OpenTofu 1.11.5 panics (an unknown, or a sensitive value, given to hclwrite), oxid
    // gives an unknown result, or a marked one.
    for src in [
        "encode_tfvars({a = terraform_data.u.output})",
        "encode_expr(terraform_data.u.output)",
        "decode_tfvars(terraform_data.u.output)",
    ] {
        let v = eval(&format!("provider::terraform::{src}")).unwrap();
        assert!(!v.is_wholly_known(), "{src}");
    }
    let v = eval("provider::terraform::encode_expr(var.s)").unwrap();
    assert!(v.has_mark(oxid::cty::Marks::SENSITIVE));
    // A function of a provider the module does not require is OpenTofu's error.
    let bare = oxid::hcl::parser::parse_hcl("", Path::new("main.tf")).unwrap();
    let c = EvalContext::for_workspace(&bare, HashMap::new(), Arc::default());
    let e = format!(
        "{:#}",
        oxid::executor::eval::eval(
            &parse_expression_str("provider::terraform::encode_expr(1)").unwrap(),
            &c
        )
        .unwrap_err()
    );
    assert!(e.contains("Unknown function provider"), "{e}");
}

#[test]
fn test_phase_dependent_functions_are_unsupported_without_a_phase() {
    for name in ["timestamp", "uuid", "plantimestamp"] {
        let e = call(name, &[], &FnEnv::default()).unwrap_err();
        assert!(e.downcast_ref::<Unsupported>().is_some(), "{name}: {e}");
    }
}
