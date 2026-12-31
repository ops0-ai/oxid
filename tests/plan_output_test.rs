//! Plan output of the 0.10 constructs (design 0007, track D) against OpenTofu 1.11.5: import
//! blocks, `-replace`, `-refresh-only`, `check` blocks, `local-exec` provisioners and sensitive
//! paths inside dynamic attributes (L-20). The engine does not plan these yet, so each test
//! builds the `PlanSummary` the engine is to give (section 11.2) from the objects `tofu`
//! planned, and compares what oxid prints and writes with what `tofu plan`, `tofu show -json`
//! and `tofu plan -json` / `tofu apply -json` gave for the same configuration (captured with
//! `tofu` 1.11.5 into `tests/fixtures/plan_output`, the JSON UI without `@timestamp`).

use std::io::{Read, Seek};
use std::sync::Mutex;

use oxid::config::types::{Expression, ProvisionerConfig, Value};
use oxid::executor::engine::{CheckResult, CheckStatus, Importing, PlanSummary, PlannedChange};
use oxid::output::{formatter, json_ui};
use serde_json::{json, Value as Json};

const FIXTURES: &str = "tests/fixtures/plan_output";

fn fixture(name: &str) -> String {
    std::fs::read_to_string(format!("{FIXTURES}/{name}")).unwrap()
}

fn change(address: &str, action: &str, provider: &str) -> PlannedChange {
    serde_json::from_value(json!({
        "address": address, "action": action, "resource_type": "", "provider_source": provider,
        "requires_replace": [], "planned_private": [],
    }))
    .unwrap()
}

fn summary(changes: Vec<PlannedChange>) -> PlanSummary {
    let mut plan: PlanSummary = serde_json::from_value(json!({
        "changes": [], "outputs": [], "creates": 0, "updates": 0, "deletes": 0, "replaces": 0,
        "no_ops": 0,
    }))
    .unwrap();
    plan.changes = changes;
    plan
}

/// A value of a dynamically typed attribute, as oxid holds it: with its type.
fn typed(ty: Json, v: Json) -> Json {
    json!({ oxid::cty::json::TYPED_KEY: [ty, v] })
}

fn unknown() -> Json {
    json!(oxid::executor::unknown::UNKNOWN_SENTINEL)
}

const TERRAFORM: &str = "terraform.io/builtin/terraform";

/// What oxid prints for `plan`, without colour.
fn text(plan: &PlanSummary) -> String {
    colored::control::set_override(false);
    formatter::plan_text(plan)
}

/// The actions a plan lists, from `will perform the following actions` to the `Plan:` line
/// (the line itself is the summary's, not this track's).
fn actions(plan: &str) -> String {
    let start = plan.find("will perform the following actions").unwrap();
    let end = plan[start..].find("\nPlan: ").unwrap() + start;
    plan[start..end].trim_end().to_string()
}

/// Prose as oxid writes it: OpenTofu's name for itself as oxid's, and paragraphs that tofu
/// wraps on one line.
fn as_oxid(s: &str) -> String {
    let s = s
        .replace("OpenTofu", "Oxid")
        .replace("\"tofu apply\"", "\"oxid apply\"");
    let prose = |l: &str| l.starts_with(|c: char| c.is_ascii_alphabetic());
    let mut out: Vec<String> = Vec::new();
    for line in s.lines() {
        match out.last_mut() {
            Some(last) if prose(line) && prose(last) => {
                last.push(' ');
                last.push_str(line);
            }
            _ => out.push(line.to_string()),
        }
    }
    out.join("\n").trim().to_string()
}

/// Plan JSON as oxid writes it: the providers' registry host is `registry.terraform.io`.
fn comparable(mut v: Json) -> Json {
    fn walk(v: &mut Json) {
        match v {
            Json::Object(m) => m.values_mut().for_each(walk),
            Json::Array(a) => a.iter_mut().for_each(walk),
            Json::String(s) => *s = s.replace("registry.opentofu.org/", "registry.terraform.io/"),
            _ => {}
        }
    }
    walk(&mut v);
    v
}

#[track_caller]
fn assert_same_json(what: &str, expected: &Json, actual: &Json) {
    let pretty = |v: &Json| serde_json::to_string_pretty(v).unwrap();
    assert_eq!(
        pretty(expected),
        pretty(actual),
        "{what} differs from OpenTofu's"
    );
}

fn fixture_json(name: &str) -> Json {
    comparable(serde_json::from_str(&fixture(name)).unwrap())
}

// ─── import blocks ──────────────────────────────────────────────────────────

fn imported(address: &str, id: &str, planned_input: Option<Json>) -> PlannedChange {
    let prior = json!({"id": id, "input": null, "output": null, "triggers_replace": null});
    let mut c = change(
        address,
        if planned_input.is_some() {
            "Update"
        } else {
            "NoOp"
        },
        TERRAFORM,
    );
    c.planned_state = Some(match planned_input {
        Some(input) => {
            json!({"id": id, "input": input, "output": unknown(), "triggers_replace": null})
        }
        None => prior.clone(),
    });
    c.prior_state = Some(prior);
    c.importing = Some(Importing { id: id.into() });
    c
}

fn import_noop_plan() -> PlanSummary {
    let mut b = imported("terraform_data.b[\"k\"]", "id-k", None);
    b.index = Some(json!("k"));
    let mut plan = summary(vec![imported("terraform_data.a", "abc-123", None), b]);
    plan.imports = 2;
    plan.no_ops = 2;
    plan
}

fn import_update_plan() -> PlanSummary {
    let a = imported(
        "terraform_data.a",
        "abc-123",
        Some(typed(json!("string"), json!("x"))),
    );
    let mut plan = summary(vec![a]);
    plan.imports = 1;
    plan.updates = 1;
    plan
}

/// `# x will be imported` for an import that changes nothing (no legend), and `# (imported
/// from "id")` under an update's header; plan JSON's `importing`.
#[test]
fn test_import_matches_tofu() {
    for (plan, name) in [
        (import_noop_plan(), "import-noop"),
        (import_update_plan(), "import-update"),
    ] {
        let expected = fixture(&format!("{name}.txt"));
        let shown = text(&plan);
        assert_eq!(actions(&expected), actions(&shown), "{name}:\n{shown}");
        let legend = shown.contains("Resource actions are indicated");
        assert_eq!(
            legend,
            expected.contains("Resource actions are indicated"),
            "{shown}"
        );
        let json = formatter::plan_json(&plan);
        let expected = fixture_json(&format!("{name}.json"));
        assert_same_json(name, &expected, &json["resource_changes"]);
    }
}

/// An import that must be replaced (`random_string` imported with another `length`): the
/// warning that it destroys the imported object, and every attribute, unchanged ones too.
#[test]
fn test_import_replace_matches_tofu() {
    let tofu = fixture_json("import-replace.json");
    let rc = &tofu[0]["change"];
    let mut planned = rc["after"].clone();
    for k in ["id", "result"] {
        planned[k] = unknown();
    }
    let mut a = change("random_string.s", "Replace", "hashicorp/random");
    a.resource_type = "random_string".into();
    a.prior_state = Some(rc["before"].clone());
    a.planned_state = Some(planned);
    a.requires_replace = vec!["length".into()];
    a.action_reason = Some("replace_because_cannot_update".into());
    a.importing = Some(Importing { id: "abc".into() });
    let mut plan = summary(vec![a]);
    (plan.imports, plan.replaces) = (1, 1);
    let shown = text(&plan);
    let expected = fixture("import-replace.txt");
    assert_eq!(actions(&expected), actions(&shown), "{shown}");
    assert_same_json(
        "import-replace",
        &tofu,
        &formatter::plan_json(&plan)["resource_changes"],
    );
}

/// Ephemeral instances (one in a module) in plan JSON: opened, in `resource_changes` and
/// `planned_values`, never with a value, as `tofu show -json` lists them.
#[test]
fn test_ephemeral_instances_in_plan_json() {
    let mut plan = summary(vec![]);
    plan.ephemerals = [
        "module.m.ephemeral.random_password.p",
        "ephemeral.random_password.q",
    ]
    .map(|a| oxid::executor::engine::PlannedEphemeral {
        address: a.into(),
        provider_source: "hashicorp/random".into(),
        index: None,
    })
    .into();
    let json = formatter::plan_json(&plan);
    let tofu = fixture_json("ephemeral.json");
    for k in ["resource_changes", "planned_values"] {
        assert_same_json(k, &tofu[k], &json[k]);
    }
    // A refresh-only plan lists none.
    plan.refresh_only = true;
    let json = formatter::plan_json(&plan);
    assert!(json.get("resource_changes").is_none(), "{json:#}");
    assert_eq!(
        json["planned_values"],
        json!({"root_module": {}}),
        "{json:#}"
    );
}

// ─── -replace ───────────────────────────────────────────────────────────────

fn replace_plan() -> PlanSummary {
    let id = "3908bcbb-65b5-5934-2aa2-a30da724e773";
    let x = || typed(json!("string"), json!("x"));
    let mut a = change("terraform_data.a", "Replace", TERRAFORM);
    a.prior_state = Some(json!({"id": id, "input": x(), "output": x(), "triggers_replace": null}));
    a.planned_state =
        Some(json!({"id": unknown(), "input": x(), "output": unknown(), "triggers_replace": null}));
    a.action_reason = Some("replace_by_request".into());
    let mut plan = summary(vec![a]);
    plan.replaces = 1;
    plan
}

#[test]
fn test_replace_by_request_matches_tofu() {
    let plan = replace_plan();
    let shown = text(&plan);
    assert_eq!(actions(&fixture("replace.txt")), actions(&shown), "{shown}");
    let json = formatter::plan_json(&plan);
    assert_same_json(
        "replace",
        &fixture_json("replace.json"),
        &json["resource_changes"],
    );
}

/// A delete because `enabled` became false gives OpenTofu's reason line.
#[test]
fn test_delete_because_enabled_false_reason() {
    let mut a = change("terraform_data.a", "Delete", TERRAFORM);
    a.prior_state =
        Some(json!({"id": "x", "input": null, "output": null, "triggers_replace": null}));
    a.action_reason = Some("delete_because_enabled_false".into());
    let mut plan = summary(vec![a]);
    plan.deletes = 1;
    let shown = text(&plan);
    assert!(
        shown.contains("  # terraform_data.a will be destroyed\n  # (because enabled is false)\n"),
        "{shown}"
    );
}

// ─── -refresh-only ──────────────────────────────────────────────────────────

/// `local_file.b` deleted outside, `local_file.a` and `terraform_data.c` unchanged, as the
/// engine is to give them: `refreshed` changes (prior: the stored object, planned: the
/// refreshed one, none when gone) and no-ops.
fn refresh_only_plan(gone: bool) -> PlanSummary {
    let tofu = fixture_json("refresh-only.json");
    let prior = |address: &str| {
        let resources = tofu["prior_state"]["root_module"]["resources"]
            .as_array()
            .unwrap();
        let r = resources.iter().find(|r| r["address"] == address).unwrap();
        r["values"].clone()
    };
    let local = "hashicorp/local";
    let unchanged = |address: &str, provider: &str| {
        let mut c = change(address, "NoOp", provider);
        c.prior_state = Some(prior(address));
        c.planned_state = Some(prior(address));
        c.sensitive_attrs = vec!["sensitive_content".into()];
        c
    };
    let mut c = unchanged("terraform_data.c", TERRAFORM);
    c.sensitive_attrs.clear();
    let mut changes = vec![unchanged("local_file.a", local), c];
    if gone {
        let mut b = change("local_file.b", "NoOp", local);
        b.prior_state = Some(tofu["resource_drift"][0]["change"]["before"].clone());
        b.sensitive_attrs = vec!["sensitive_content".into()];
        b.refreshed = true;
        b.refreshed_gone = true;
        changes.push(b);
    }
    let mut plan = summary(changes);
    plan.refresh_only = true;
    plan.no_ops = plan.changes.len();
    plan
}

/// "Objects have changed outside", the gone object as deleted, the refresh-only note and no
/// `Plan:` line; JSON's `resource_drift`, no `resource_changes`, empty `planned_values` and
/// the refreshed prior state without the gone object.
#[test]
fn test_refresh_only_matches_tofu() {
    let plan = refresh_only_plan(true);
    let shown = text(&plan);
    let expected = fixture("refresh-only.txt");
    let from = |s: &str| as_oxid(&s[s.find("Note: Objects").unwrap()..]);
    assert_eq!(from(&expected), from(&shown), "{shown}");
    assert!(!shown.contains("Plan:"), "{shown}");

    let json = formatter::plan_json(&plan);
    let expected = fixture_json("refresh-only.json");
    assert_same_json(
        "resource_drift",
        &expected["resource_drift"],
        &json["resource_drift"],
    );
    assert_same_json(
        "planned_values",
        &expected["planned_values"],
        &json["planned_values"],
    );
    assert_same_json(
        "prior_state",
        &expected["prior_state"],
        &json["prior_state"]["values"],
    );
    assert!(json.get("resource_changes").is_none(), "{json:#}");

    // A refreshed object equal to the stored one is no drift.
    let mut plan = refresh_only_plan(false);
    plan.changes[0].refreshed = true;
    let shown = text(&plan);
    let expected = fixture("refresh-only-none.txt");
    let from = |s: &str| as_oxid(&s[s.find("No changes.").unwrap()..]);
    assert_eq!(from(&expected), from(&shown), "{shown}");
}

/// The outputs a refresh-only plan changes follow its drift, as `tofu plan -refresh-only`
/// shows them (without OpenTofu's separator lines, which oxid prints nowhere).
#[test]
fn test_refresh_only_shows_output_changes() {
    let mut plan = refresh_only_plan(true);
    plan.outputs = vec![serde_json::from_value(json!({
        "name": "o", "action": "Update", "value_known": false, "prior": "bye",
    }))
    .unwrap()];
    let shown = text(&plan);
    let expected = fixture("refresh-only-outputs.txt");
    let outputs = |s: &str| {
        let from = &s[s.find("Changes to Outputs:").unwrap()..];
        as_oxid(from.trim_end().trim_end_matches('─'))
    };
    assert_eq!(outputs(&expected), outputs(&shown), "{shown}");
    assert!(shown.contains("This is a refresh-only plan"), "{shown}");
}

/// Drift that changed an object shows as an update from the stored object to the refreshed
/// one (`# x has changed`, OpenTofu's renderer), with the unchanged attributes hidden.
#[test]
fn test_refresh_only_shows_a_changed_object_as_updated() {
    let mut c = change("local_file.a", "NoOp", "hashicorp/local");
    c.prior_state = Some(json!({"id": "1", "content": "a", "filename": "f"}));
    c.planned_state = Some(json!({"id": "1", "content": "b", "filename": "f"}));
    c.refreshed = true;
    let mut plan = summary(vec![c]);
    plan.refresh_only = true;
    let shown = text(&plan);
    let block = "  # local_file.a has changed\n  ~ resource \"local_file\" \"a\" {\n      \
                 ~ content  = \"a\" -> \"b\"\n        id       = \"1\"\n        \
                 # (1 unchanged attribute hidden)\n    }\n";
    assert!(shown.contains(block), "{shown}");
    let json = formatter::plan_json(&plan);
    assert_eq!(
        json["resource_drift"][0]["change"]["actions"],
        json!(["update"])
    );
}

// ─── check blocks ───────────────────────────────────────────────────────────

fn check_plan() -> PlanSummary {
    let tofu = fixture_json("check.json");
    let mut read = change("data.local_file.f", "Read", "hashicorp/local");
    read.planned_state = Some(tofu["resource_changes"][0]["change"]["after"].clone());
    read.action_reason = Some("read_because_check_nested".into());
    let mut t = change("terraform_data.t", "Create", TERRAFORM);
    t.planned_state = Some(json!({
        "id": unknown(), "input": typed(json!("string"), json!("x")), "output": unknown(),
        "triggers_replace": null,
    }));
    let mut plan = summary(vec![t, read]);
    plan.creates = 1;
    plan.check_reads = 1;
    let check = |name: &str, status, failures: &[&str]| CheckResult {
        address: format!("check.{name}"),
        status,
        failures: failures.iter().map(|f| f.to_string()).collect(),
    };
    plan.checks = vec![
        check("scoped", CheckStatus::Fail, &["content is not nope"]),
        check("pass", CheckStatus::Pass, &[]),
        check(
            "fails",
            CheckStatus::Fail,
            &["one is not two", "two is not three"],
        ),
        check("unknown", CheckStatus::Unknown, &[]),
    ];
    plan
}

/// The scoped data source's deferred read with its two comment lines, `<=` in the legend;
/// plan JSON's read change (`read_because_check_nested`) and `checks`.
#[test]
fn test_check_blocks_match_tofu() {
    let plan = check_plan();
    let shown = text(&plan);
    let expected = fixture("check.txt");
    assert_eq!(actions(&expected), actions(&shown), "{shown}");
    assert!(shown.contains(" <= read (data resources)"), "{shown}");

    let json = formatter::plan_json(&plan);
    let tofu = fixture_json("check.json");
    assert_same_json(
        "resource_changes",
        &tofu["resource_changes"],
        &json["resource_changes"],
    );
    assert_same_json("checks", &tofu["checks"], &json["checks"]);
    // The scoped data source's read result is in the prior state, as tofu lists it.
    assert_same_json(
        "prior_state",
        &tofu["prior_state"],
        &json["prior_state"]["values"],
    );

    // Each warning's summary and message, as `tofu plan` prints them.
    let warnings = formatter::check_warnings(&plan.checks);
    let summaries: Vec<String> = (expected.lines())
        .filter_map(|l| l.strip_prefix("Warning: "))
        .map(String::from)
        .collect();
    let ours: Vec<String> = warnings.iter().map(|(s, _)| s.clone()).collect();
    assert_eq!(summaries, ours);
    for (_, detail) in &warnings {
        assert!(as_oxid(&expected).contains(detail.as_str()), "{detail}");
    }
}

/// Checks in a module instance: one entry per block, with its instances, as OpenTofu groups
/// them (a block fails when one instance does).
#[test]
fn test_checks_in_module_instances_are_grouped_by_block() {
    let mut plan = summary(vec![]);
    plan.checks = ["0", "1"]
        .iter()
        .map(|k| CheckResult {
            address: format!("module.m[{k}].check.c"),
            status: if *k == "0" {
                CheckStatus::Pass
            } else {
                CheckStatus::Fail
            },
            failures: if *k == "0" {
                vec![]
            } else {
                vec!["bad".into()]
            },
        })
        .collect();
    let json = formatter::plan_json(&plan);
    assert_eq!(
        json["checks"],
        json!([{
            "address": {"kind": "check", "module": "module.m", "name": "c",
                        "to_display": "module.m.check.c"},
            "status": "fail",
            "instances": [
                {"address": {"module": "module.m[0]", "to_display": "module.m[0].check.c"},
                 "status": "pass"},
                {"address": {"module": "module.m[1]", "to_display": "module.m[1].check.c"},
                 "status": "fail", "problems": [{"message": "bad"}]},
            ],
        }])
    );
}

// ─── Sensitive paths inside dynamic attributes (L-20) ───────────────────────

/// `terraform_data.s` and `.body` of the fixture: marks inside their dynamic `input`. (`label`,
/// not `name`: OpenTofu shows an unchanged `id`, `name` or `tags` in nested objects too, which
/// oxid's renderer does only at the top level, apart from this track.)
fn sensitive_change(address: &str, action: &str, pw: &str, before: Option<&str>) -> PlannedChange {
    let input = |pw: &str| match address {
        "terraform_data.s" => typed(
            json!(["object", {"k": "string", "l": ["tuple", ["string", "string"]], "plain": "string"}]),
            json!({"k": pw.to_uppercase(), "l": [pw, "x"], "plain": "p"}),
        ),
        _ => typed(
            json!(["object", {"properties": ["object", {"label": "string", "secrets": ["tuple", [
                ["object", {"key": "string", "value": "string"}],
                ["object", {"key": "string", "value": "string"}]]]}]}]),
            json!({"properties": {"label": "n", "secrets": [
                {"key": "a", "value": pw}, {"key": "b", "value": "clear"}]}}),
        ),
    };
    let marks: Vec<String> = match address {
        "terraform_data.s" => vec![r#"input["k"]"#.into(), r#"input["l"][0]"#.into()],
        _ => vec![r#"input["properties"]["secrets"][0]["value"]"#.into()],
    };
    let mut c = change(address, action, TERRAFORM);
    let object = |pw: &str, id: Json, output: Json| json!({"id": id, "input": input(pw), "output": output, "triggers_replace": null});
    c.planned_state = (action != "Delete").then(|| object(pw, unknown(), unknown()));
    if let Some(old) = before {
        // Its `output` is not compared (OpenTofu shows the stored copy of the secret).
        c.prior_state = Some(object(old, json!("ID"), json!("o")));
        if let Some(p) = c.planned_state.as_mut() {
            p["id"] = json!("ID");
        }
    }
    c.sensitive_attrs = marks.clone();
    c.new_sensitive = marks;
    c
}

/// The lines of the `input` attribute of the resource `name` in a plan's text, up to the next
/// attribute.
fn input_lines(text: &str, name: &str) -> String {
    let start = text
        .find(&format!("\"terraform_data\" \"{name}\" {{"))
        .unwrap();
    let mut lines = text[start..]
        .lines()
        .skip_while(|l| !l.contains(" input  = "));
    let first = lines.next().unwrap();
    let indent = |l: &str| l.len() - l.trim_start().len();
    let rest = lines.take_while(|l| indent(l) > indent(first));
    std::iter::once(first)
        .chain(rest)
        .collect::<Vec<_>>()
        .join("\n")
}

/// `k`, `l[0]` and the secret in a list of objects show as `(sensitive value)` and the rest in
/// clear, created, updated and destroyed, as `tofu plan` shows them; plan JSON marks the same
/// paths.
#[test]
fn test_sensitive_paths_inside_dynamic_attributes_match_tofu() {
    for (action, pw, before, name) in [
        ("Create", "hunter2", None, "sensitive-create"),
        ("Update", "other", Some("hunter2"), "sensitive-update"),
        ("Delete", "hunter2", Some("hunter2"), "sensitive-delete"),
    ] {
        let changes = ["terraform_data.body", "terraform_data.s"]
            .map(|a| sensitive_change(a, action, pw, before))
            .to_vec();
        let shown = text(&summary(changes.clone()));
        let expected = fixture(&format!("{name}.txt"));
        for r in ["body", "s"] {
            assert_eq!(
                input_lines(&expected, r),
                input_lines(&shown, r),
                "{name} {r}:\n{shown}"
            );
        }
        assert!(
            !shown.contains("hunter2") && !shown.contains("HUNTER2"),
            "{shown}"
        );
        if action == "Delete" {
            continue;
        }
        let json = formatter::plan_json(&summary(changes));
        let tofu = fixture_json(&format!("{name}.json"));
        for (i, c) in tofu.as_array().unwrap().iter().enumerate() {
            let ours = &json["resource_changes"][i]["change"];
            for side in ["before_sensitive", "after_sensitive"] {
                if let Some(t) = c["change"].get(side) {
                    assert_eq!(
                        t["input"], ours[side]["input"],
                        "{name} {side} {}",
                        c["address"]
                    );
                }
            }
        }
    }
}

/// A whole-attribute mark (or a path that does not resolve) still masks the whole dynamic
/// attribute: masking is never less than the marks say.
#[test]
fn test_unresolved_marks_in_dynamic_attributes_mask_the_whole_attribute() {
    for marks in [
        vec!["input".to_string()],
        vec![r#"input["nope"][3]"#.to_string()],
    ] {
        let mut c = sensitive_change("terraform_data.s", "Create", "hunter2", None);
        c.sensitive_attrs = marks.clone();
        c.new_sensitive = marks.clone();
        let plan = summary(vec![c]);
        let json = formatter::plan_json(&plan);
        let after = &json["resource_changes"][0]["change"]["after_sensitive"];
        assert_eq!(after["input"], json!(true), "{marks:?}");
    }
    let mut c = sensitive_change("terraform_data.s", "Create", "hunter2", None);
    c.sensitive_attrs = vec!["input".into()];
    let shown = text(&summary(vec![c]));
    assert!(shown.contains("+ input  = (sensitive value)"), "{shown}");
}

// ─── local-exec provisioners ────────────────────────────────────────────────

/// The lines a provisioner prints, as `tofu apply` printed them for the fixture: its start,
/// the `Executing` line, the output by line, and the `quiet` and suppressed lines.
#[test]
fn test_provisioner_lines_match_tofu() {
    let sh = |c: &str| vec!["/bin/sh".to_string(), "-c".into(), c.into()];
    let mut lines = Vec::new();
    let mut run = |address: &str, outputs: &[String]| {
        lines.push(formatter::provision_start_line(address, "local-exec"));
        for o in outputs {
            lines.extend(formatter::provision_output_lines(address, "local-exec", o));
        }
    };
    colored::control::set_override(false);
    let executing = formatter::local_exec_executing;
    run(
        "terraform_data.plain",
        &[
            executing(&sh("echo hello; echo world")),
            "hello\r\nworld\r\n\n".into(),
        ],
    );
    run("terraform_data.cont", &[executing(&sh("exit 3"))]);
    run(
        "terraform_data.quiet",
        &[formatter::LOCAL_EXEC_QUIET.into(), "shh  \n".into()],
    );
    let suppressed = formatter::OUTPUT_SUPPRESSED_SENSITIVE.to_string();
    run("terraform_data.secret", &[suppressed.clone(), suppressed]);
    assert_eq!(fixture("provision.txt").trim_end(), lines.join("\n"));
}

/// Plan JSON's `configuration` lists a resource's provisioners (type and expressions), as
/// `tofu show -json` writes them; `when` and `on_failure` are not written.
#[test]
fn test_provisioners_in_configuration_json_match_tofu() {
    let lit = |s: &str| Expression::Literal(Value::String(s.into()));
    let prov = |config: Vec<(&str, Expression)>| ProvisionerConfig {
        provisioner_type: "local-exec".into(),
        config: config
            .into_iter()
            .map(|(k, e)| (k.to_string(), e))
            .collect(),
        when: Default::default(),
        on_failure: oxid::config::types::OnFailure::Continue,
        connection: None,
        location: None,
    };
    // Constants only: the engine writes each expression as its other expressions.
    let expr = |e: &Expression| match e {
        Expression::Literal(Value::String(s)) => json!({ "constant_value": s }),
        Expression::Literal(Value::Bool(b)) => json!({ "constant_value": b }),
        _ => json!({}),
    };
    let tofu = fixture_json("provision-config.json");
    let of = |address: &str| {
        let r = tofu
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["address"] == address);
        r.unwrap()["provisioners"].clone()
    };
    let cont = formatter::provisioners_json(&[prov(vec![("command", lit("exit 3"))])], expr);
    assert_eq!(cont, Some(of("terraform_data.cont")));
    let quiet = vec![
        ("command", lit("echo shh")),
        ("quiet", Expression::Literal(Value::Bool(true))),
    ];
    let quiet = formatter::provisioners_json(&[prov(quiet)], expr);
    assert_eq!(quiet, Some(of("terraform_data.quiet")));
    assert_eq!(formatter::provisioners_json(&[], expr), None);
}

// ─── JSON UI ────────────────────────────────────────────────────────────────

/// The UI is on once per process: messages are read back from where it writes them.
static UI: Mutex<Option<std::fs::File>> = Mutex::new(None);

/// The JSON UI messages `f` writes, without `@timestamp` and with OpenTofu's `@module`.
fn ui_messages(f: impl FnOnce()) -> Vec<Json> {
    let mut ui = UI.lock().unwrap_or_else(|p| p.into_inner());
    let file = ui.get_or_insert_with(|| {
        let file = tempfile::tempfile().unwrap();
        json_ui::start_to(file.try_clone().unwrap()).unwrap();
        file
    });
    let start = file.seek(std::io::SeekFrom::End(0)).unwrap();
    f();
    file.seek(std::io::SeekFrom::Start(start)).unwrap();
    let mut out = String::new();
    file.read_to_string(&mut out).unwrap();
    out.lines()
        .map(|l| {
            let mut v: Json = serde_json::from_str(l).unwrap();
            let m = v.as_object_mut().unwrap();
            assert!(m.remove("@timestamp").is_some(), "{l}");
            m.insert("@module".into(), json!("tofu.ui"));
            v
        })
        .collect()
}

fn fixture_lines(name: &str) -> Vec<Json> {
    (fixture(name).lines())
        .map(|l| comparable(serde_json::from_str(l).unwrap()))
        .collect()
}

#[track_caller]
fn assert_same_messages(what: &str, expected: &[Json], actual: &[Json]) {
    let lines = |v: &[Json]| {
        v.iter()
            .map(|m| m.to_string())
            .collect::<Vec<_>>()
            .join("\n")
    };
    assert_eq!(lines(expected), lines(actual), "{what}");
}

/// `planned_change`'s `import` action and `importing`, the `N to import` / `N imported`
/// summaries, `requested`, refresh-only `resource_drift`, the check read and its warnings,
/// and the provisioner messages, as `tofu plan -json` and `tofu apply -json` wrote them.
#[test]
fn test_json_ui_matches_tofu() {
    let plan = |p: PlanSummary| {
        ui_messages(|| {
            json_ui::refresh_only_drift(&p);
            json_ui::plan(&p, false);
            json_ui::check_results(&p.checks);
            json_ui::flush_warnings();
        })
    };
    assert_same_messages(
        "import",
        &fixture_lines("import-noop.jsonl"),
        &plan(import_noop_plan()),
    );
    // Applying a saved plan, an import that changes nothing is not reported (tofu 1.11.5).
    assert!(ui_messages(|| json_ui::plan(&import_noop_plan(), true)).is_empty());
    let ours = plan(import_update_plan());
    assert_same_messages(
        "import update",
        &fixture_lines("import-update.jsonl"),
        &ours[..1],
    );
    let ours = ui_messages(|| {
        json_ui::set_applying(&import_noop_plan());
        json_ui::import_start("terraform_data.a", "abc-123");
        json_ui::import_complete("terraform_data.a", "abc-123");
        json_ui::import_start("terraform_data.b[\"k\"]", "id-k");
        json_ui::import_complete("terraform_data.b[\"k\"]", "id-k");
        json_ui::apply_summary(None);
    });
    // The apply's summary (the fixture's first line is the plan's).
    let tofu = fixture_lines("import-apply.jsonl");
    assert_same_messages("import apply", &tofu[tofu.len() - 1..], &ours);

    let ours = plan(replace_plan());
    assert_same_messages("replace", &fixture_lines("replace.jsonl"), &ours[..1]);

    let ours = plan(refresh_only_plan(true));
    assert_same_messages("refresh-only", &fixture_lines("refresh-only.jsonl"), &ours);

    // The check read, then the warnings (tofu gives no source location here: oxid's results
    // carry none, so `range` and `snippet` are compared apart).
    let ours = plan(check_plan());
    let tofu = fixture_lines("check.jsonl");
    let read = |v: &[Json]| v.iter().find(|m| m["change"]["action"] == "read").cloned();
    assert_eq!(read(&tofu), read(&ours));
    let warnings = |v: &[Json]| {
        let mut w: Vec<Json> = (v.iter())
            .filter(|m| m["type"] == "diagnostic")
            .map(|m| {
                let d = &m["diagnostic"];
                json!([m["@message"], d["severity"], d["summary"], d["detail"]])
            })
            .collect();
        w.sort_by_key(|w| w.to_string());
        w
    };
    assert_eq!(warnings(&tofu), warnings(&ours));
    // An apply reports the checks after it, not the plan's it showed first (as tofu does).
    let ours = ui_messages(|| {
        json_ui::check_results(&check_plan().checks);
        json_ui::check_results(&check_plan().checks[2..3]);
        json_ui::apply_summary(None);
    });
    let summaries: Vec<&Json> = (ours.iter())
        .filter(|m| m["type"] == "diagnostic")
        .map(|m| &m["diagnostic"]["detail"])
        .collect();
    assert_eq!(
        summaries,
        [&json!("one is not two"), &json!("two is not three")]
    );

    let ours = ui_messages(|| {
        let sh = |c: &str| vec!["/bin/sh".to_string(), "-c".into(), c.into()];
        let a = "terraform_data.fail";
        json_ui::provision_start(a, "local-exec");
        let executing = formatter::local_exec_executing(&sh("echo out; exit 3"));
        json_ui::provision_progress(a, "local-exec", &executing);
        json_ui::provision_progress(a, "local-exec", "out\n\n");
        json_ui::provision_errored(a, "local-exec");
        let a = "terraform_data.quiet";
        json_ui::provision_start(a, "local-exec");
        json_ui::provision_progress(a, "local-exec", formatter::LOCAL_EXEC_QUIET);
        json_ui::provision_progress(a, "local-exec", "shh");
        json_ui::provision_complete(a, "local-exec");
    });
    let tofu: Vec<Json> = (fixture_lines("provision-failed.jsonl").into_iter())
        .chain(
            fixture_lines("provision.jsonl")
                .into_iter()
                .filter(|m| m["hook"]["resource"]["addr"] == "terraform_data.quiet"),
        )
        .collect();
    assert_same_messages("provisioners", &tofu, &ours);
}

/// A multi-line string becoming unknown is shown whole, then `(known after apply)`: never the
/// unknown sentinel diffed line by line (it holds NUL characters).
#[test]
fn a_heredoc_becoming_unknown_shows_known_after_apply() {
    let mut c = change("tls_self_signed_cert.ca", "Update", "hashicorp/tls");
    c.resource_type = "tls_self_signed_cert".into();
    c.prior_state = Some(json!({"id": "1", "cert_pem": "-----BEGIN-----\nAAAA\n-----END-----\n"}));
    c.planned_state = Some(json!({"id": "1", "cert_pem": unknown()}));
    let mut plan = summary(vec![c]);
    plan.updates = 1;
    let shown = text(&plan);
    assert!(
        !shown.contains('\0') && !shown.contains("oxid:unknown"),
        "{shown}"
    );
    assert!(shown.contains("EOT -> (known after apply)"), "{shown}");
}

/// Plan JSON reports the provider schema's version of each resource, as OpenTofu does (AWS's
/// `aws_vpc` is at 1), not 0: `migration verify` compares it.
#[test]
fn plan_json_reports_the_schema_version() {
    let mut c: PlannedChange = serde_json::from_value(json!({
        "address": "aws_vpc.main", "action": "Update", "resource_type": "aws_vpc",
        "provider_source": "hashicorp/aws", "requires_replace": [], "planned_private": [],
        "schema_version": 1,
    }))
    .unwrap();
    c.prior_state = Some(json!({"id": "vpc-1", "cidr_block": "10.0.0.0/16"}));
    c.planned_state = Some(json!({"id": "vpc-1", "cidr_block": "10.1.0.0/16"}));
    let mut plan = summary(vec![c]);
    plan.updates = 1;
    let json = formatter::plan_json(&plan);
    for section in ["planned_values", "prior_state"] {
        let root = &json[section]["root_module"];
        let root = if section == "prior_state" {
            &json[section]["values"]["root_module"]
        } else {
            root
        };
        assert_eq!(
            root["resources"][0]["schema_version"], 1,
            "{section}: {json:#}"
        );
    }
}

/// A plan lists what its refresh found changed outside in `resource_drift`, as OpenTofu does
/// (AWS reads back `tags = {}` for `null` right after an apply): `migration verify` compares it.
#[test]
fn plan_json_lists_in_place_drift() {
    let mut c: PlannedChange = serde_json::from_value(json!({
        "address": "aws_vpc.main", "action": "NoOp", "resource_type": "aws_vpc",
        "provider_source": "hashicorp/aws", "requires_replace": [], "planned_private": [],
        "drifted": {"id": "vpc-1", "tags": null},
    }))
    .unwrap();
    c.prior_state = Some(json!({"id": "vpc-1", "tags": {}}));
    c.planned_state = c.prior_state.clone();
    let mut plan = summary(vec![c]);
    plan.no_ops = 1;
    let json = formatter::plan_json(&plan);
    let drift = &json["resource_drift"][0];
    assert_eq!(drift["address"], "aws_vpc.main", "{json:#}");
    assert_eq!(drift["change"]["actions"], json!(["update"]));
    assert_eq!(drift["change"]["before"]["tags"], Json::Null);
    assert_eq!(drift["change"]["after"]["tags"], json!({}));
}
