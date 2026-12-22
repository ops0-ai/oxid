//! Track B of design 0007 (OpenTofu 1.11 parity): ephemeral marks (4.1), `ephemeralasnull`,
//! `terraform.applying` (4.8), ephemeral resources refused at expansion (4.10, 3.3),
//! `lifecycle { enabled }` (4.5) and deprecation warnings (4.6), at evaluation and graph level,
//! and through the CLI for the load refusals track B removed. Expected texts are OpenTofu
//! 1.11.5's, from `tofu plan` on the same configurations.

#[cfg(feature = "postgres")]
mod common;

use std::collections::HashMap;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::sync::Arc;

use dashmap::DashMap;
use oxid::config::types::WorkspaceConfig;
use oxid::cty::{Marks, Value};
use oxid::dag::resource_graph::{build_graph, build_graph_in, Expansion};
use oxid::executor::engine::{build_provider_map, build_variable_defaults, EvalContext};
use oxid::executor::eval::{eval, to_json};
use oxid::executor::functions::{Deprecation, FnEnv, Phase};
use oxid::hcl::parser::{parse_expression_str, parse_hcl};
use serde_json::json;

fn parse(src: &str) -> WorkspaceConfig {
    parse_hcl(src, Path::new("main.tf")).unwrap()
}

/// A configuration directory with `files`, loaded as a tree.
fn tree(files: &[(&str, &str)]) -> (tempfile::TempDir, WorkspaceConfig) {
    let dir = tempfile::tempdir().unwrap();
    for (name, src) in files {
        let p = dir.path().join(name);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(p, src).unwrap();
    }
    let ws = oxid::config::loader::load_workspace(dir.path()).unwrap();
    (dir, ws)
}

fn ctx(ws: &WorkspaceConfig) -> EvalContext {
    EvalContext::for_workspace(
        ws,
        build_variable_defaults(ws).unwrap(),
        Arc::new(DashMap::new()),
    )
}

fn value(src: &str, c: &EvalContext) -> anyhow::Result<Value> {
    eval(&parse_expression_str(src).unwrap(), c)
}

fn err(r: anyhow::Result<impl std::fmt::Debug>) -> String {
    format!("{:#}", r.expect_err("expected an error"))
}

fn graph(ws: &WorkspaceConfig) -> anyhow::Result<oxid::dag::resource_graph::BuiltGraph> {
    let vars = build_variable_defaults(ws)?;
    build_graph(
        ws,
        &build_provider_map(ws),
        &vars,
        Expansion::Data(&HashMap::new()),
        false,
    )
}

fn ephemeral(v: &Value) -> bool {
    v.has_mark(Marks::EPHEMERAL)
}

// ─── Ephemeral values (4.1) ────────────────────────────────────────────────

const ROOT: &str = r#"
variable "e" {
  default   = "ephemeral-canary-1"
  ephemeral = true
}
variable "m" {
  default   = { a = 1 }
  ephemeral = true
}
variable "b" {
  default   = true
  ephemeral = true
}
"#;

#[test]
fn ephemeral_variables_are_marked_and_ephemeralasnull_nulls_them() {
    let ws = parse(ROOT);
    let c = ctx(&ws);
    let e = value("var.e", &c).unwrap();
    assert!(ephemeral(&e));
    assert!(!e.has_mark(Marks::SENSITIVE));
    // Derived values are ephemeral too.
    assert!(ephemeral(&value("upper(var.e)", &c).unwrap()));
    assert!(ephemeral(&value("\"x-${var.e}\"", &c).unwrap()));
    // `nonsensitive` removes sensitivity only (tofu: the output is still refused).
    let v = value("nonsensitive(sensitive(var.e))", &c).unwrap();
    assert!(ephemeral(&v) && !v.has_mark(Marks::SENSITIVE));
    assert_eq!(
        to_json(&value("issensitive(var.e)", &c).unwrap()).unwrap(),
        json!(false)
    );
    // As `tofu plan` shows them: each ephemeral part a null, the rest kept; a set holds its
    // elements' marks, so it is null whole.
    for (src, want) in [
        ("ephemeralasnull(var.e)", json!(null)),
        (
            "ephemeralasnull({a = var.e, b = \"k\"})",
            json!({"a": null, "b": "k"}),
        ),
        ("ephemeralasnull([var.e, \"k\"])", json!([null, "k"])),
        ("ephemeralasnull(toset([var.e, \"k\"]))", json!(null)),
        ("ephemeralasnull(\"plain\")", json!("plain")),
        ("ephemeralasnull(sensitive(var.e))", json!(null)),
    ] {
        let v = value(src, &c).unwrap();
        assert!(!ephemeral(&v), "{src}");
        assert_eq!(to_json(&v).unwrap(), want, "{src}");
    }
    // Another mark is kept on the null.
    let v = value("ephemeralasnull(sensitive(var.e))", &c).unwrap();
    assert!(v.has_mark(Marks::SENSITIVE));
    // Noted for the run: masked in provider text, and listed for the byte scan.
    assert!(oxid::executor::eval::run_ephemerals().contains(&"ephemeral-canary-1".to_string()));
    let masked = oxid::executor::eval::mask_run_secrets("echo ephemeral-canary-1 done");
    assert!(!masked.contains("ephemeral-canary-1"), "{masked}");
}

#[test]
fn ephemeral_values_in_count_for_each_and_enabled() {
    // `count` takes one (tofu 1.11.5 plans it).
    let ws = parse(&format!(
        "{ROOT}resource \"terraform_data\" \"a\" {{\n  count = length(var.e) > 0 ? 1 : 0\n}}\n"
    ));
    assert!(graph(&ws)
        .unwrap()
        .nodes
        .contains_key("terraform_data.a[0]"));
    // `for_each` refuses an ephemeral value, but not one holding an ephemeral element.
    let ws = parse(&format!(
        "{ROOT}resource \"terraform_data\" \"a\" {{\n  for_each = var.m\n}}\n"
    ));
    let e = format!("{:#}", graph(&ws).err().expect("an error"));
    assert!(
        e.contains(
            "terraform_data.a: Invalid for_each argument: Ephemeral values, or values derived \
             from ephemeral values, cannot be used as for_each arguments. If used, the ephemeral \
             value could be exposed as a resource instance key."
        ),
        "{e}"
    );
    let ws = parse(&format!(
        "{ROOT}resource \"terraform_data\" \"a\" {{\n  for_each = {{ k = var.e }}\n}}\n"
    ));
    assert!(graph(&ws)
        .unwrap()
        .nodes
        .contains_key("terraform_data.a[\"k\"]"));
    // `enabled` refuses it.
    let ws = parse(&format!(
        "{ROOT}resource \"terraform_data\" \"a\" {{\n  lifecycle {{ enabled = var.b }}\n}}\n"
    ));
    let e = format!("{:#}", graph(&ws).err().expect("an error"));
    assert!(
        e.contains(
            "terraform_data.a: Invalid enabled argument: The given \"enabled\" argument value is \
             unsuitable: the given value is ephemeral."
        ),
        "{e}"
    );
}

/// A module call: the child variable sink, and an ephemeral child output.
#[test]
fn child_variables_and_outputs_carry_or_refuse_ephemeral_values() {
    let (_dir, mut ws) = tree(&[
        (
            "main.tf",
            "variable \"e\" {\n  default = \"x\"\n}\nmodule \"c\" {\n  source = \"./child\"\n  v = var.e\n}\n",
        ),
        (
            "child/main.tf",
            "variable \"v\" {}\noutput \"o\" {\n  value = var.v\n}\n",
        ),
    ]);
    // Loaded without `ephemeral` (refused at load until track C1 stores none), set here.
    ws.variables[0].ephemeral = true;
    let e = err(value("module.c.o", &ctx(&ws)));
    assert!(
        e.contains(
            "module.c: Variable does not allow ephemeral value: The value used for the variable \
             \"v\" is ephemeral, but it is not configured to allow one."
        ),
        "{e}"
    );
    let child = ws.modules[0].child.as_mut().unwrap();
    child.variables[0].ephemeral = true;
    let e = err(value("module.c.o", &ctx(&ws)));
    assert!(
        e.contains(
            "Output does not allow ephemeral value: The value that was generated for the output \
             is ephemeral, but it is not configured to allow one."
        ),
        "{e}"
    );
    let child = ws.modules[0].child.as_mut().unwrap();
    child.outputs[0].ephemeral = true;
    let c = ctx(&ws);
    assert!(ephemeral(&value("module.c.o", &c).unwrap()));
    let v = value("ephemeralasnull(module.c.o)", &c).unwrap();
    assert_eq!(to_json(&v).unwrap(), json!(null));
    // A child variable declared ephemeral is ephemeral whatever it is given.
    ws.variables[0].ephemeral = false;
    assert!(ephemeral(&value("module.c.o", &ctx(&ws)).unwrap()));
}

// ─── terraform.applying (4.8) ──────────────────────────────────────────────

#[test]
fn terraform_applying_is_an_ephemeral_bool_of_the_phase() {
    let ws = parse("locals {\n  a = terraform.applying\n}\n");
    for (phase, want) in [(Phase::Plan, false), (Phase::Apply, true)] {
        let c = ctx(&ws).with_fn_env(FnEnv::new(phase, chrono::Utc::now()));
        let v = value("local.a", &c).unwrap();
        assert!(ephemeral(&v), "{phase:?}");
        assert_eq!(to_json(&v).unwrap(), json!(want), "{phase:?}");
    }
    // `count` takes it (tofu plans `count = terraform.applying ? 1 : 0`, with no instance).
    let ws =
        parse("resource \"terraform_data\" \"a\" {\n  count = terraform.applying ? 1 : 0\n}\n");
    let g = graph(&ws).unwrap();
    assert!(!g.nodes.keys().any(|a| a.starts_with("terraform_data.a")));
    // Until the engine checks ephemeral sinks (track C1), a plan refuses it where it would be
    // stored: a resource argument (also through a local) or a root output.
    for src in [
        "resource \"terraform_data\" \"a\" {\n  input = terraform.applying\n}\n",
        "locals {\n  l = !terraform.applying\n}\nresource \"terraform_data\" \"a\" {\n  input = local.l\n}\n",
        "output \"o\" {\n  value = terraform.applying\n}\n",
        "resource \"terraform_data\" \"a\" {\n  for_each = { k = terraform.applying }\n  input = each.value\n}\n",
        "resource \"terraform_data\" \"a\" {\n  input = { \"${terraform.applying}\" = 1 }\n}\n",
    ] {
        let e = format!("{:#}", graph(&parse(src)).err().expect("refused"));
        assert!(e.contains("`terraform.applying` (an ephemeral value)"), "{src}\n{e}");
        assert!(e.contains("not supported yet"), "{e}");
        // `validate` and `graph` take it.
        let ws = parse(src);
        let vars = build_variable_defaults(&ws).unwrap();
        build_graph(&ws, &build_provider_map(&ws), &vars, Expansion::State(&[]), false).unwrap();
    }
}

// ─── Ephemeral resources (4.10) ────────────────────────────────────────────

#[test]
fn ephemeral_resources_without_instances_plan_and_read_as_empty() {
    for (expansion, read, want) in [
        ("count = 0", "length(ephemeral.random_password.p)", json!(0)),
        ("for_each = {}", "ephemeral.random_password.p", json!({})),
        (
            "lifecycle { enabled = false }",
            "ephemeral.random_password.p == null",
            json!(true),
        ),
    ] {
        let src = format!(
            "variable \"x\" {{ default = false }}\nephemeral \"random_password\" \"p\" {{\n  {expansion}\n  length = 8\n}}\n\
             resource \"terraform_data\" \"a\" {{\n  input = var.x ? ephemeral.random_password.p[0].result : \"none\"\n}}\n"
        );
        let ws = parse(&src);
        let g = graph(&ws).unwrap_or_else(|e| panic!("{expansion}: {e:#}"));
        assert!(g.nodes.contains_key("terraform_data.a"), "{expansion}");
        let c = ctx(&ws);
        let v = value(read, &c).unwrap();
        // Values derived from an ephemeral resource are ephemeral (tofu refuses them in a
        // plain output).
        assert!(ephemeral(&v), "{expansion}");
        assert_eq!(to_json(&v).unwrap(), want, "{expansion}");
        let input = eval(&ws.resources[0].attributes["input"], &c).unwrap();
        assert_eq!(to_json(&input).unwrap(), json!("none"), "{expansion}");
    }
}

#[test]
fn ephemeral_resources_with_instances_are_refused_at_expansion() {
    for (expansion, why) in [
        ("count = 1", "it expands to 1 instance(s)"),
        ("for_each = { a = 1, b = 2 }", "it expands to 2 instance(s)"),
        (
            "lifecycle { enabled = true }",
            "it expands to 1 instance(s)",
        ),
        // Unknown at plan, and reading nothing that planning could make known.
        ("count = timestamp() == \"\" ? 1 : 0", "not known at plan"),
    ] {
        let src = format!(
            "resource \"terraform_data\" \"u\" {{ input = \"x\" }}\nephemeral \"random_password\" \"p\" {{\n  {expansion}\n  length = 8\n}}\n"
        );
        let ws = parse(&src);
        let e = plan_graph(&ws)
            .err()
            .unwrap_or_else(|| panic!("{expansion}: no refusal"));
        let refused = e
            .downcast_ref::<oxid::state::error::Refused>()
            .unwrap_or_else(|| panic!("{expansion}: not a refusal: {e:#}"));
        assert_eq!(refused.code, "unsupported", "{expansion}");
        let text = format!("{e:#}");
        assert!(
            text.contains("ephemeral.random_password.p (main.tf:2): ephemeral resources are not supported yet"),
            "{expansion}: {text}"
        );
        assert!(text.contains(why), "{expansion}: {text}");
        // `validate` and `graph` build without refusing (section 3.1); a destroy refuses too.
        let vars = build_variable_defaults(&ws).unwrap();
        let env = || Some(Arc::new(FnEnv::new(Phase::Plan, chrono::Utc::now())));
        let p = build_provider_map(&ws);
        build_graph_in(&ws, &p, &vars, Expansion::State(&[]), false, env()).unwrap();
        for expansion in [Expansion::State(&[]), Expansion::Data(&HashMap::new())] {
            let e = build_graph_in(&ws, &p, &vars, expansion, true, env()).err();
            let e = format!(
                "{:#}",
                e.unwrap_or_else(|| panic!("{expansion:?}: destroy"))
            );
            assert!(
                e.contains("ephemeral resources are not supported yet"),
                "{e}"
            );
        }
    }
    // In a child module too, named with its module path.
    let (_dir, ws) = tree(&[
        ("main.tf", "module \"c\" {\n  source = \"./child\"\n}\n"),
        (
            "child/main.tf",
            "ephemeral \"random_password\" \"p\" {\n  length = 8\n}\n",
        ),
    ]);
    let e = format!("{:#}", graph(&ws).err().unwrap());
    assert!(e.contains("module.c.ephemeral.random_password.p"), "{e}");
    // A `count` waiting for a resource or data source is expanded once it is planned or read
    // (as OpenTofu does), and refused then if still not known.
    let ws = parse(
        "resource \"terraform_data\" \"u\" { input = \"x\" }\nephemeral \"random_password\" \"p\" {\n  count  = terraform_data.u.output == \"\" ? 1 : 0\n  length = 8\n}\n",
    );
    let g = plan_graph(&ws).unwrap();
    let p = &g.pending[0];
    assert_eq!(p.waits_for, ["terraform_data.u"]);
    assert!(
        p.error
            .contains("ephemeral resources are not supported yet"),
        "{}",
        p.error
    );
}

/// A plan's graph: with the plan phase, so `timestamp()` is unknown.
fn plan_graph(ws: &WorkspaceConfig) -> anyhow::Result<oxid::dag::resource_graph::BuiltGraph> {
    let vars = build_variable_defaults(ws)?;
    let env = FnEnv::new(Phase::Plan, chrono::Utc::now());
    build_graph_in(
        ws,
        &build_provider_map(ws),
        &vars,
        Expansion::Data(&HashMap::new()),
        false,
        Some(Arc::new(env)),
    )
}

// ─── Deprecation warnings (4.6) ────────────────────────────────────────────

#[test]
fn deprecations_are_collected_once_each_with_tofus_text() {
    let (_dir, ws) = tree(&[
        (
            "main.tf",
            "module \"c\" {\n  source = \"./child\"\n  v = \"x\"\n}\noutput \"x\" {\n  value = module.c.o\n}\n",
        ),
        (
            "child/main.tf",
            "variable \"v\" {\n  deprecated = \"use w instead\"\n}\nvariable \"w\" {\n  default = 1\n  deprecated = \"w too\"\n}\noutput \"o\" {\n  value      = \"1\"\n  deprecated = \"o is going away\"\n}\n",
        ),
    ]);
    let env = FnEnv::new(Phase::Plan, chrono::Utc::now());
    let vars = build_variable_defaults(&ws).unwrap();
    for _ in 0..2 {
        build_graph_in(
            &ws,
            &build_provider_map(&ws),
            &vars,
            Expansion::Data(&HashMap::new()),
            false,
            Some(Arc::new(env.clone())),
        )
        .unwrap();
        let c = ctx(&ws).with_fn_env(env.clone());
        value("module.c.o", &c).unwrap();
    }
    // `w` is not set by the call: no warning for it.
    assert_eq!(
        env.deprecations(),
        [
            Deprecation {
                summary: "Variable marked as deprecated by the module author".into(),
                detail: "Variable \"v\" is marked as deprecated with the following message:\nuse w instead".into(),
                local: true,
            },
            Deprecation {
                summary: "Value derived from a deprecated source".into(),
                detail: "This value is derived from module.c.o, which is deprecated with the following message:\n\no is going away".into(),
                local: true,
            },
        ]
    );
}

// ─── Through the CLI: the load refusals track B removed ────────────────────

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

fn oxid(dir: &Path, env: &[(&'static str, String)], args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_oxid"))
        .current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .env_remove("OXID_DATABASE_SCHEMA")
        .envs(env.iter().map(|(k, v)| (*k, v.as_str())))
        .stdin(Stdio::null())
        .output()
        .unwrap()
}

fn ok(dir: &Path, env: &[(&'static str, String)], args: &[&str]) -> String {
    let o = oxid(dir, env, args);
    let t = text(&o);
    assert!(o.status.success(), "oxid {args:?} failed:\n{t}");
    t
}

/// The `Plan:` line `tofu plan` prints for `config` after applying `before` (OpenTofu 1.11.5,
/// built-in resources only, so nothing is downloaded); `None` without tofu on PATH.
fn tofu_plan_line(before: &str, config: &str) -> Option<String> {
    Command::new("tofu").arg("version").output().ok()?;
    let dir = tempfile::tempdir().unwrap();
    let run = |args: &[&str]| {
        let o = Command::new("tofu")
            .current_dir(dir.path())
            .args(args)
            .env("TF_IN_AUTOMATION", "1")
            .env("CHECKPOINT_DISABLE", "1")
            .stdin(Stdio::null())
            .output()
            .unwrap();
        assert!(o.status.success(), "tofu {args:?}:\n{}", text(&o));
        text(&o)
    };
    std::fs::write(dir.path().join("main.tf"), before).unwrap();
    run(&["init", "-input=false", "-no-color"]);
    run(&["apply", "-auto-approve", "-input=false", "-no-color"]);
    std::fs::write(dir.path().join("main.tf"), config).unwrap();
    let t = run(&["plan", "-input=false", "-no-color"]);
    t.lines()
        .find(|l| l.starts_with("Plan:"))
        .map(str::to_string)
}

const ENABLED_ON: &str = "resource \"terraform_data\" \"a\" {\n  input = \"v\"\n  lifecycle { enabled = true }\n}\nmodule \"m\" {\n  source = \"./m\"\n  lifecycle { enabled = false }\n}\n";
const ENABLED_OFF: &str = "resource \"terraform_data\" \"a\" {\n  input = \"v\"\n  lifecycle { enabled = false }\n}\nmodule \"m\" {\n  source = \"./m\"\n  lifecycle { enabled = false }\n}\noutput \"o\" { value = try(terraform_data.a.input, \"off\") }\n";
const MODULE: &str = "resource \"terraform_data\" \"x\" {}\n";

/// `enabled` (no longer refused at load): one instance without a key when true, none when
/// false (a disabled module creates nothing), and turning it false deletes the instance.
fn enabled_creates_and_deletes(env: &[(&'static str, String)]) {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::create_dir_all(d.join("m")).unwrap();
    std::fs::write(d.join("m/main.tf"), MODULE).unwrap();
    std::fs::write(d.join("main.tf"), ENABLED_ON).unwrap();
    ok(d, env, &["init"]);
    let t = ok(d, env, &["apply", "--auto-approve"]);
    assert!(
        t.contains("Plan: 1 to add, 0 to change, 0 to destroy."),
        "{t}"
    );
    assert_eq!(
        ok(d, env, &["state", "list"])
            .lines()
            .filter(|l| l.contains("terraform_data"))
            .collect::<Vec<_>>(),
        ["terraform_data.a"]
    );
    std::fs::write(d.join("main.tf"), ENABLED_OFF).unwrap();
    let t = ok(d, env, &["plan"]);
    // As `tofu plan` (see `enabled_plan_matches_tofu`).
    let line = t
        .lines()
        .find(|l| l.starts_with("Plan:"))
        .unwrap_or_default();
    assert_eq!(line, "Plan: 0 to add, 0 to change, 1 to destroy.", "{t}");
    let t = ok(d, env, &["apply", "--auto-approve"]);
    assert!(t.contains("o = \"off\""), "{t}");
    let listed = ok(d, env, &["state", "list"]);
    assert!(!listed.contains("terraform_data"), "{listed}");
}

/// An ephemeral resource (no longer refused at load) with an instance is refused by `plan`
/// and `apply` before anything changes; without one, the configuration plans and applies.
fn ephemeral_resource_refused_before_any_change(env: &[(&'static str, String)]) {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let with = |count: u8| {
        format!(
            "ephemeral \"random_password\" \"p\" {{\n  count  = {count}\n  length = 8\n}}\nresource \"terraform_data\" \"a\" {{\n  input = {count} > 0 ? \"x\" : \"none\"\n}}\n"
        )
    };
    std::fs::write(d.join("main.tf"), with(1)).unwrap();
    ok(d, env, &["init"]);
    for args in [&["plan"][..], &["apply", "--auto-approve"]] {
        let o = oxid(d, env, args);
        let t = text(&o);
        assert!(!o.status.success(), "{args:?}:\n{t}");
        assert!(
            t.contains("ephemeral.random_password.p (./main.tf:1): ephemeral resources are not supported yet: it expands to 1 instance(s)"),
            "{args:?}:\n{t}"
        );
        assert!(!t.contains("Apply complete"), "{args:?}:\n{t}");
    }
    let listed = ok(d, env, &["state", "list"]);
    assert!(
        !listed.contains("terraform_data"),
        "nothing changed:\n{listed}"
    );
    std::fs::write(d.join("main.tf"), with(0)).unwrap();
    let t = ok(d, env, &["apply", "--auto-approve"]);
    assert!(
        t.contains("Plan: 1 to add, 0 to change, 0 to destroy."),
        "{t}"
    );
}

#[test]
fn removed_load_refusals_on_sqlite() {
    enabled_creates_and_deletes(&[]);
    ephemeral_resource_refused_before_any_change(&[]);
}

#[test]
fn enabled_plan_matches_tofu() {
    let Some(tofu) = tofu_plan_line(
        "resource \"terraform_data\" \"a\" {\n  input = \"v\"\n  lifecycle { enabled = true }\n}\n",
        "resource \"terraform_data\" \"a\" {\n  input = \"v\"\n  lifecycle { enabled = false }\n}\n",
    ) else {
        eprintln!("skipped: tofu is not on PATH");
        return;
    };
    assert_eq!(tofu, "Plan: 0 to add, 0 to change, 1 to destroy.");
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread")]
async fn removed_load_refusals_on_postgres() {
    let Some(url) = common::pg_url() else {
        return;
    };
    let schemas: Vec<String> = (0..2)
        .map(|_| format!("oxid_t_{}", uuid::Uuid::new_v4().simple()))
        .collect();
    let (u, s) = (url.clone(), schemas.clone());
    let result = tokio::task::spawn_blocking(move || {
        let env = |schema: &str| {
            vec![
                ("OXID_DATABASE_URL", u.clone()),
                ("OXID_DATABASE_SCHEMA", schema.to_string()),
            ]
        };
        enabled_creates_and_deletes(&env(&s[0]));
        ephemeral_resource_refused_before_any_change(&env(&s[1]));
    })
    .await;
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    for schema in &schemas {
        sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
            .execute(&pool)
            .await
            .unwrap();
    }
    result.unwrap();
}
