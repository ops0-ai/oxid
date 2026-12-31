//! Design 0010 (8.3), owned by track V: `oxid migration verify`'s report, redaction and accepted differences.

use std::collections::BTreeSet;

use oxid::migration::verify::diff::{self, Accepted, Status};
use oxid::migration::verify::normalize::{self, Normalized, Profile, SetPaths};
use oxid::migration::verify::report::{VerifyReport, REDACTED};
use serde_json::{json, Value};

const CANARY: &str = "OXID_CANARY_7c1e0f6a-3b0d-4e55-9a51-1f2d3c4b5a69";

fn rc(address: &str, actions: &[&str], before: Value, after: Value) -> Value {
    json!({"address": address, "mode": "managed", "type": address.split('.').next().unwrap(),
        "name": "x", "provider_name": "registry.opentofu.org/hashicorp/null",
        "change": {"actions": actions, "before": before, "after": after, "after_unknown": {},
            "before_sensitive": {}, "after_sensitive": {}}})
}

fn plan(changes: Vec<Value>) -> Value {
    json!({"format_version": "1.2", "terraform_version": "1.11.5", "resource_changes": changes})
}

fn n(plan: &Value) -> Normalized {
    normalize::normalize(plan, Profile::V1_11, &SetPaths::new())
}

fn report(o: &Value, r: &Value, accepted: &[Accepted]) -> VerifyReport {
    let (o, r) = (n(o), n(r));
    let mut c = diff::compare(&o, &r);
    let (used, stale) = diff::apply_accepted(&mut c, accepted, "1.11.5");
    let secrets: BTreeSet<String> = o
        .sensitive_values
        .union(&r.sensitive_values)
        .cloned()
        .collect();
    VerifyReport::new(c, used, stale, &secrets)
}

fn same() -> Value {
    plan(vec![
        rc(
            "terraform_data.a",
            &["no-op"],
            json!({"input": "x"}),
            json!({"input": "x"}),
        ),
        rc(
            "null_resource.b",
            &["create"],
            Value::Null,
            json!({"id": null}),
        ),
    ])
}

#[test]
fn identical_plans_are_equal() {
    let r = report(&same(), &same(), &[]);
    assert_eq!(r.result, "equal");
    assert_eq!(r.exit_code(), 0);
    assert_eq!(r.summary.addresses, 2);
    assert_eq!(r.summary.equal, 2);
    assert!(
        r.addresses.is_empty(),
        "equal addresses are counted, not listed"
    );
    assert!(r
        .text()
        .starts_with("verify  against the reference: equal (2 addresses"));
}

#[test]
fn a_no_op_only_one_engine_lists_is_the_same_plan() {
    let o = plan(vec![rc(
        "null_resource.b",
        &["create"],
        Value::Null,
        json!({"id": null}),
    )]);
    assert_eq!(report(&o, &same(), &[]).result, "equal");
    let r = plan(vec![rc(
        "null_resource.c",
        &["create"],
        Value::Null,
        json!({}),
    )]);
    let got = report(&o, &r, &[]);
    assert_eq!(got.result, "differs");
    assert_eq!(got.summary.oxid_only, 1);
    assert_eq!(got.summary.reference_only, 1);
    assert_eq!(
        got.summary.destructive_differences, 2,
        "a create only one engine plans"
    );
}

#[test]
fn a_value_difference_is_reported_at_its_path() {
    let o = plan(vec![rc(
        "aws_s3_bucket.logs",
        &["update"],
        json!({"tags": {}}),
        json!({"tags": {"Owner": "team-a", "Env": "prod"}}),
    )]);
    let r = plan(vec![rc(
        "aws_s3_bucket.logs",
        &["update"],
        json!({"tags": {}}),
        json!({"tags": {"Env": "prod"}}),
    )]);
    let got = report(&o, &r, &[]);
    assert_eq!(got.result, "differs");
    assert_eq!(got.exit_code(), 2);
    let a = &got.addresses[0];
    assert_eq!(a.status, Status::Differs);
    assert!(!a.destructive);
    assert_eq!(a.paths.len(), 1);
    assert_eq!(json!(a.paths[0].path), json!(["tags", "Owner"]));
    assert_eq!(a.paths[0].what, "after");
    assert_eq!(a.paths[0].oxid, json!("team-a"));
    assert_eq!(a.paths[0].reference, Value::Null);
    let text = got.text();
    assert!(
        text.contains("aws_s3_bucket.logs: differs (oxid update, reference update)"),
        "{text}"
    );
    assert!(
        text.contains("after [\"tags\",\"Owner\"]: differs (oxid \"team-a\", reference null)"),
        "{text}"
    );
}

#[test]
fn a_replace_against_an_update_is_destructive() {
    let o = plan(vec![rc(
        "terraform_data.a",
        &["delete", "create"],
        json!({}),
        json!({}),
    )]);
    let r = plan(vec![rc(
        "terraform_data.a",
        &["update"],
        json!({}),
        json!({}),
    )]);
    let got = report(&o, &r, &[]);
    assert_eq!(got.summary.destructive_differences, 1);
    assert!(got.text().contains(", destructive)"));
}

#[test]
fn sensitive_paths_and_secret_values_are_redacted() {
    let mut o = rc(
        "terraform_data.s",
        &["update"],
        json!({"input": "a", "other": "b"}),
        json!({"input": CANARY, "other": format!("x-{CANARY}")}),
    );
    o["change"]["after_sensitive"] = json!({"input": true});
    let r = rc(
        "terraform_data.s",
        &["update"],
        json!({"input": "a", "other": "b"}),
        json!({"input": "z", "other": "y"}),
    );
    let vars = |p: Value| {
        let mut p = p;
        p["configuration"] = json!({"root_module": {"variables": {"secret": {"sensitive": true}}}});
        p["variables"] = json!({"secret": {"value": CANARY}});
        p
    };
    let got = report(&vars(plan(vec![o])), &vars(plan(vec![r])), &[]);
    assert_eq!(got.result, "differs");
    let paths = &got.addresses[0].paths;
    let input = paths
        .iter()
        .find(|p| json!(p.path) == json!(["input"]))
        .unwrap();
    assert!(input.sensitive);
    assert_eq!(input.oxid, json!(REDACTED));
    assert_eq!(
        input.reference,
        json!(REDACTED),
        "both sides of a sensitive path"
    );
    let other = paths
        .iter()
        .find(|p| json!(p.path) == json!(["other"]))
        .unwrap();
    assert!(!other.sensitive);
    assert_eq!(
        other.oxid,
        json!(REDACTED),
        "a string holding a sensitive variable's value"
    );
    let doc = serde_json::to_string(&got).unwrap();
    assert!(!doc.contains(CANARY), "{doc}");
    assert!(!got.text().contains(CANARY));
}

#[test]
fn accepted_differences_are_applied_and_stale_ones_warned() {
    let o = plan(vec![rc(
        "terraform_data.a",
        &["update"],
        json!({}),
        json!({"input": "o"}),
    )]);
    let r = plan(vec![rc(
        "terraform_data.a",
        &["update"],
        json!({}),
        json!({"input": "r"}),
    )]);
    let entry = |address: &str, path: Value, reference: Option<&str>| Accepted {
        address: address.into(),
        path: serde_json::from_value(path).unwrap(),
        reason: "provider default differs".into(),
        accepted_by: "chaitanya".into(),
        accepted_at: "2026-12-29".into(),
        reference: reference.map(String::from),
    };
    let accepted = [
        entry("terraform_data.a", json!(["input"]), Some("1.11.5")),
        entry("terraform_data.gone", json!([]), None),
        entry("terraform_data.a", json!(["input"]), Some("1.12.16")),
    ];
    let got = report(&o, &r, &accepted);
    assert_eq!(got.result, "accepted");
    assert_eq!(got.exit_code(), 0);
    assert_eq!(got.summary.accepted, 1);
    assert_eq!(got.accepted, vec![accepted[0].clone()]);
    assert_eq!(
        got.stale_accepted.len(),
        2,
        "no match, and another reference's entry"
    );
    assert!(got.text().contains(
        "warning: accepted difference terraform_data.gone [] matches no difference (stale)"
    ));

    // A different action needs an entry naming no path.
    let o = plan(vec![rc(
        "terraform_data.a",
        &["update"],
        json!({}),
        json!({}),
    )]);
    let r = plan(vec![rc(
        "terraform_data.a",
        &["no-op"],
        json!({}),
        json!({}),
    )]);
    assert_eq!(report(&o, &r, &accepted[..1]).result, "differs");
    let whole = [entry("terraform_data.a", json!([]), None)];
    let got = report(&o, &r, &whole);
    assert_eq!(got.result, "accepted");
    assert!(got.stale_accepted.is_empty());
}

#[test]
fn the_same_drift_is_labelled_drift() {
    let drift = rc(
        "local_file.f",
        &["update"],
        json!({"content": "a"}),
        json!({"content": "b"}),
    );
    let mut p = same();
    p["resource_drift"] = json!([drift]);
    let got = report(&p, &p, &[]);
    assert_eq!(got.result, "equal");
    assert_eq!(got.summary.drift, 1);
    let mut other = same();
    other["resource_drift"] = json!([]);
    let got = report(&p, &other, &[]);
    assert_eq!(
        got.result, "differs",
        "drift only one engine sees is a difference"
    );
}

/// ADR 0003.5: a difference in a refreshed value whose reference value moved between two
/// reference runs is `inconclusive`, never `equal`; a stable one stays `differs`.
#[test]
fn a_moving_refreshed_value_is_inconclusive() {
    let with_prior = |after: &str, prior: &str| {
        let mut p = plan(vec![rc(
            "fake_clock.now",
            &["update"],
            json!({"t": prior}),
            json!({"t": after}),
        )]);
        p["prior_state"] = json!({"values": {"root_module": {"resources": [
            {"address": "fake_clock.now", "mode": "managed", "type": "fake_clock", "values": {"t": prior}}]}}});
        p
    };
    let (o1, r1) = (n(&with_prior("1", "1")), n(&with_prior("2", "2")));
    let first = diff::compare(&o1, &r1);
    assert!(diff::has_refreshed_difference(&first));
    let (o2, r2) = (n(&with_prior("3", "3")), n(&with_prior("4", "4")));
    let mut second = diff::compare(&o2, &r2);
    assert!(diff::settle_refreshed(&mut second, &r1, &r2));
    let got = VerifyReport::new(second, vec![], vec![], &BTreeSet::new());
    assert_eq!(got.result, "inconclusive");
    assert_eq!(got.exit_code(), 2);

    // The reference read the same value twice: a real difference.
    let mut stable = diff::compare(&n(&with_prior("1", "1")), &r1);
    assert!(!diff::settle_refreshed(&mut stable, &r1, &r1));
    assert_eq!(
        VerifyReport::new(stable, vec![], vec![], &BTreeSet::new()).result,
        "differs"
    );
}

#[test]
fn schema_versions_and_errored_differ() {
    let mut o = same();
    o["errored"] = json!(true);
    let got = report(&o, &same(), &[]);
    assert_eq!(got.result, "differs");
    assert!(got.text().contains("errored: oxid true, reference false"));
}

#[test]
fn the_report_names_what_it_does_not_compare() {
    let got = serde_json::to_value(report(&same(), &same(), &[])).unwrap();
    assert_eq!(got["report"], "oxid-migration-verify");
    assert_eq!(got["report_version"], 1);
    let nc: Vec<&str> = (got["not_compared"].as_array().unwrap().iter())
        .map(|v| v.as_str().unwrap())
        .collect();
    for section in [
        "configuration",
        "prior_state",
        "relevant_attributes",
        "checks",
        "variables",
    ] {
        assert!(nc.contains(&section), "{section}");
    }
}

#[test]
fn a_sensitivity_mark_prints_as_the_mark() {
    let mut o = rc(
        "terraform_data.s",
        &["no-op"],
        json!({"output": CANARY}),
        json!({"output": CANARY}),
    );
    o["change"]["after_sensitive"] = json!({"output": true});
    let r = rc(
        "terraform_data.s",
        &["no-op"],
        json!({"output": CANARY}),
        json!({"output": CANARY}),
    );
    let got = report(&plan(vec![o]), &plan(vec![r]), &[]);
    let p = &got.addresses[0].paths[0];
    assert_eq!(p.what, "after_sensitive");
    assert!(p.sensitive);
    assert_eq!((&p.oxid, &p.reference), (&json!(true), &json!(false)));
    assert!(!serde_json::to_string(&got).unwrap().contains(CANARY));
}

#[test]
fn a_sensitive_number_variable_is_redacted_where_it_appears() {
    let pin = 790_413_265_u64;
    let o = rc(
        "terraform_data.s",
        &["update"],
        json!({"input": 1}),
        json!({"input": pin}),
    );
    let r = rc(
        "terraform_data.s",
        &["update"],
        json!({"input": 1}),
        json!({"input": 2}),
    );
    let vars = |mut p: Value| {
        p["configuration"] = json!({"root_module": {"variables": {"pin": {"sensitive": true}}}});
        p["variables"] = json!({"pin": {"value": pin}});
        p
    };
    let got = report(&vars(plan(vec![o])), &vars(plan(vec![r])), &[]);
    let input = &got.addresses[0].paths[0];
    assert_eq!(input.oxid, json!(REDACTED), "{input:?}");
    assert_eq!(input.reference, json!(2));
    let doc = serde_json::to_string(&got).unwrap();
    assert!(!doc.contains(&pin.to_string()), "{doc}");
}
