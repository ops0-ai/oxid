//! Provenance capture (design 0006, 10.1): the pure `capture`, the sanitizer, cloud identities
//! and the provider environment, fed with maps instead of the process environment.

use std::collections::HashMap;

use oxid::provenance::{
    capture, child_env, cloud_identities, cloud_identity, record_cloud, sanitize,
    sanitize_plan_maker, Captured, OsFacts,
};
use oxid::state::models::PlanMaker;
use serde_json::{json, Value};

fn run(vars: &[(&str, &str)]) -> Captured {
    run_with(vars, OsFacts::default(), None)
}

fn run_with(vars: &[(&str, &str)], os: OsFacts, reason: Option<&str>) -> Captured {
    let map: HashMap<String, String> = vars
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    capture(move |k| map.get(k).cloned(), os, reason)
}

fn details(c: &Captured) -> &Value {
    c.provenance.details.as_ref().unwrap()
}

fn source(c: &Captured, field: &str) -> Option<String> {
    details(c)["sources"][field].as_str().map(String::from)
}

fn rejected(c: &Captured) -> Vec<String> {
    details(c)["rejected"]
        .as_array()
        .map(|a| a.iter().map(|v| v.as_str().unwrap().to_string()).collect())
        .unwrap_or_default()
}

/// Everything capture produced, as one string, for canary greps.
fn all_text(c: &Captured) -> String {
    format!("{:?} {}", c.provenance, c.warnings.join("\n"))
}

// ─── 10.1.1 CI systems ───

#[test]
fn test_github_actions_fields() {
    let c = run(&[
        ("GITHUB_ACTIONS", "true"),
        ("GITHUB_SERVER_URL", "https://github.com"),
        ("GITHUB_REPOSITORY", "o/r"),
        ("GITHUB_RUN_ID", "100"),
        ("GITHUB_RUN_ATTEMPT", "2"),
        ("GITHUB_SHA", "abc123"),
        ("GITHUB_ACTOR", "pr-author"),
        ("GITHUB_TRIGGERING_ACTOR", "bob"),
        ("GITHUB_REF", "refs/pull/7/merge"),
        ("GITHUB_EVENT_NAME", "pull_request"),
        (
            "GITHUB_WORKFLOW_REF",
            "o/r/.github/workflows/d.yml@refs/heads/main",
        ),
        ("GITHUB_JOB", "apply"),
    ]);
    let p = &c.provenance;
    assert_eq!(p.ci_system.as_deref(), Some("github_actions"));
    assert_eq!(
        p.ci_run_url.as_deref(),
        Some("https://github.com/o/r/actions/runs/100/attempts/2")
    );
    assert_eq!(p.vcs_commit.as_deref(), Some("abc123"));
    assert_eq!(p.actor.as_deref(), Some("bob"));
    assert_eq!(
        p.actor_source.as_deref(),
        Some("env:GITHUB_TRIGGERING_ACTOR")
    );
    assert_eq!(p.initiator_kind.as_deref(), Some("ci"));
    let ci = &details(&c)["ci"];
    assert_eq!(ci["pr"], "7");
    assert_eq!(ci["run_id"], "100");
    assert_eq!(ci["run_attempt"], "2");
    assert_eq!(ci["event"], "pull_request");
    assert_eq!(ci["actor"], "pr-author");
    assert_eq!(ci["triggering_actor"], "bob");
    assert_eq!(ci["job"], "apply");
    assert_eq!(ci["repo"], "o/r");
    assert_eq!(
        source(&c, "ci_system").as_deref(),
        Some("env:GITHUB_ACTIONS")
    );
}

#[test]
fn test_github_partial_url_is_null_and_actor_falls_back() {
    let c = run(&[
        ("GITHUB_ACTIONS", "true"),
        ("GITHUB_REPOSITORY", "o/r"),
        ("GITHUB_RUN_ID", "100"),
        ("GITHUB_RUN_ATTEMPT", "1"),
        ("GITHUB_ACTOR", "merger"),
        ("GITHUB_REF", "refs/heads/main"),
    ]);
    assert_eq!(c.provenance.ci_run_url, None);
    assert_eq!(details(&c)["ci"]["run_id"], "100");
    assert_eq!(details(&c)["ci"].get("pr"), None);
    assert_eq!(c.provenance.actor.as_deref(), Some("merger"));
    assert_eq!(
        c.provenance.actor_source.as_deref(),
        Some("env:GITHUB_ACTOR")
    );
}

#[test]
fn test_every_ci_system_row() {
    // (env, system, run url, commit, actor, details key/value to check)
    type Row<'a> = (
        Vec<(&'a str, &'a str)>,
        &'a str,
        Option<&'a str>,
        &'a str,
        Option<&'a str>,
        (&'a str, &'a str),
    );
    let rows: Vec<Row> = vec![
        (
            vec![
                ("GITLAB_CI", "true"),
                ("CI_PIPELINE_URL", "https://gl/p/1"),
                ("CI_JOB_URL", "https://gl/j/2"),
                ("CI_COMMIT_SHA", "c1"),
                ("GITLAB_USER_LOGIN", "gl-user"),
                ("GITLAB_USER_EMAIL", "never@example.com"),
                ("CI_MERGE_REQUEST_IID", "12"),
            ],
            "gitlab_ci",
            Some("https://gl/j/2"),
            "c1",
            Some("gl-user"),
            ("pr", "12"),
        ),
        (
            vec![
                ("JENKINS_URL", "https://j/"),
                ("BUILD_URL", "https://j/job/x/3/"),
                ("GIT_COMMIT", "c2"),
                ("BUILD_USER_ID", "jk"),
                ("CHANGE_ID", "4"),
            ],
            "jenkins",
            Some("https://j/job/x/3/"),
            "c2",
            Some("jk"),
            ("pr", "4"),
        ),
        (
            vec![
                ("CIRCLECI", "true"),
                ("CIRCLE_BUILD_URL", "https://c/5"),
                ("CIRCLE_SHA1", "c3"),
                ("CIRCLE_USERNAME", "cu"),
                ("CIRCLE_JOB", "deploy"),
            ],
            "circleci",
            Some("https://c/5"),
            "c3",
            Some("cu"),
            ("job", "deploy"),
        ),
        (
            vec![
                ("BUILDKITE", "true"),
                ("BUILDKITE_BUILD_URL", "https://bk/6"),
                ("BUILDKITE_COMMIT", "c4"),
                ("BUILDKITE_BUILD_CREATOR", "Bk User"),
                ("BUILDKITE_BUILD_CREATOR_EMAIL", "never@example.com"),
                ("BUILDKITE_PULL_REQUEST", "9"),
            ],
            "buildkite",
            Some("https://bk/6"),
            "c4",
            Some("Bk User"),
            ("pr", "9"),
        ),
        (
            vec![
                ("TF_BUILD", "True"),
                ("SYSTEM_COLLECTIONURI", "https://dev.azure.com/org/"),
                ("SYSTEM_TEAMPROJECT", "My Project"),
                ("BUILD_BUILDID", "77"),
                ("BUILD_SOURCEVERSION", "c5"),
                ("BUILD_REQUESTEDFOR", "Az User"),
                ("BUILD_REQUESTEDFOREMAIL", "never@example.com"),
                ("BUILD_REASON", "PullRequest"),
            ],
            "azure_pipelines",
            Some("https://dev.azure.com/org/My%20Project/_build/results?buildId=77"),
            "c5",
            Some("Az User"),
            ("event", "PullRequest"),
        ),
        (
            vec![
                ("BITBUCKET_BUILD_NUMBER", "8"),
                ("BITBUCKET_PIPELINE_UUID", "{u-1}"),
                ("BITBUCKET_COMMIT", "c6"),
                ("BITBUCKET_STEP_TRIGGERER_UUID", "{t-1}"),
            ],
            "bitbucket",
            None,
            "c6",
            None,
            ("run_id", "{u-1}"),
        ),
        (
            vec![
                ("CODEBUILD_BUILD_ID", "proj:abc"),
                ("CODEBUILD_BUILD_URL", "https://cb/1"),
                ("CODEBUILD_RESOLVED_SOURCE_VERSION", "c7"),
                ("CODEBUILD_INITIATOR", "codepipeline/x"),
            ],
            "codebuild",
            Some("https://cb/1"),
            "c7",
            Some("codepipeline/x"),
            ("run_id", "proj:abc"),
        ),
        (
            vec![
                ("BASE_REPO_OWNER", "o"),
                ("BASE_REPO_NAME", "r"),
                ("PULL_NUM", "3"),
                ("HEAD_COMMIT", "c8"),
                ("PULL_URL", "https://gh/o/r/pull/3"),
                ("USER_NAME", "commenter"),
            ],
            "atlantis",
            Some("https://gh/o/r/pull/3"),
            "c8",
            Some("commenter"),
            ("pr", "3"),
        ),
        (
            vec![
                ("TF_VAR_spacelift_run_id", "01RUN"),
                ("TF_VAR_spacelift_commit_sha", "c9"),
                ("TF_VAR_spacelift_stack_id", "stack-1"),
            ],
            "spacelift",
            None,
            "c9",
            None,
            ("stack", "stack-1"),
        ),
        (
            vec![
                ("ENV0_ENVIRONMENT_ID", "e1"),
                ("ENV0_DEPLOYMENT_LOG_ID", "d1"),
                ("ENV0_COMMIT_HASH", "c10"),
                ("ENV0_DEPLOYER_NAME", "Env Zero"),
            ],
            "env0",
            None,
            "c10",
            Some("Env Zero"),
            ("run_id", "d1"),
        ),
    ];
    for (env, system, url, commit, actor, (k, v)) in rows {
        let c = run(&env);
        let p = &c.provenance;
        assert_eq!(p.ci_system.as_deref(), Some(system), "{system}");
        assert_eq!(p.ci_run_url.as_deref(), url, "{system}");
        assert_eq!(p.vcs_commit.as_deref(), Some(commit), "{system}");
        assert_eq!(p.initiator_kind.as_deref(), Some("ci"), "{system}");
        match actor {
            Some(a) => assert_eq!(p.actor.as_deref(), Some(a), "{system}"),
            None => assert_eq!(p.actor, None, "{system}"),
        }
        assert_eq!(details(&c)["ci"][k], v, "{system}");
        assert!(!all_text(&c).contains("never@example.com"), "{system}");
    }
}

#[test]
fn test_ci_alone_is_generic_not_ci() {
    let c = run(&[("CI", "1")]);
    assert_eq!(details(&c)["ci_generic"], true);
    assert_eq!(c.provenance.ci_system, None);
    assert_eq!(c.provenance.initiator_kind.as_deref(), Some("unknown"));
    assert_eq!(details(&run(&[]))["ci_generic"], false);
}

#[test]
fn test_marker_not_true_selects_nothing() {
    let c = run(&[("GITHUB_ACTIONS", "false"), ("GITLAB_CI", "")]);
    assert_eq!(c.provenance.ci_system, None);
    // Atlantis needs all four of its variables.
    let c = run(&[("BASE_REPO_OWNER", "o"), ("PULL_NUM", "3")]);
    assert_eq!(c.provenance.ci_system, None);
}

// ─── 10.1.2 Agents ───

#[test]
fn test_agent_markers_and_precedence() {
    for (var, val, name) in [
        ("CLAUDECODE", "1", "claude-code"),
        ("GEMINI_CLI", "1", "gemini-cli"),
        ("CURSOR_AGENT", "1", "cursor"),
        ("CODEX_SANDBOX", "seatbelt", "codex"),
    ] {
        let c = run(&[(var, val)]);
        assert_eq!(c.provenance.agent.as_deref(), Some(name));
        assert_eq!(c.provenance.initiator_kind.as_deref(), Some("agent"));
        assert_eq!(source(&c, "agent"), Some(format!("env:{var}")));
    }
    assert_eq!(run(&[("CLAUDECODE", "0")]).provenance.agent, None);
    let c = run(&[
        ("CLAUDECODE", "1"),
        ("AI_AGENT", "claude-code_2-1-296_agent"),
        ("CLAUDE_CODE_SESSION_ID", "s-1"),
    ]);
    assert_eq!(
        c.provenance.agent.as_deref(),
        Some("claude-code_2-1-296_agent")
    );
    assert_eq!(c.provenance.agent_session.as_deref(), Some("s-1"));
    assert_eq!(
        source(&c, "agent_session").as_deref(),
        Some("env:CLAUDE_CODE_SESSION_ID")
    );
    let c = run(&[
        ("OXID_AGENT_ID", "mine"),
        ("AI_AGENT", "other"),
        ("OXID_AGENT_SESSION", "s-2"),
        ("CLAUDE_CODE_SESSION_ID", "s-1"),
    ]);
    assert_eq!(c.provenance.agent.as_deref(), Some("mine"));
    assert_eq!(c.provenance.agent_id.as_deref(), Some("mine"));
    assert_eq!(c.provenance.agent_session.as_deref(), Some("s-2"));
}

// ─── 10.1.3 Precedence ───

#[test]
fn test_actor_and_kind_precedence() {
    let os = || OsFacts {
        uid: Some(501),
        hostname: Some("desk-01".into()),
        tty: true,
    };
    let base = [
        ("USER", "u"),
        ("SUDO_USER", "s"),
        ("GITHUB_ACTIONS", "true"),
        ("GITHUB_ACTOR", "g"),
        ("OXID_ACTOR", "o"),
    ];
    for (n, want, src) in [
        (5, "o", "env:OXID_ACTOR"),
        (4, "g", "env:GITHUB_ACTOR"),
        (2, "s", "env:SUDO_USER"),
        (1, "u", "env:USER"),
    ] {
        let c = run_with(&base[..n], os(), None);
        assert_eq!(c.provenance.actor.as_deref(), Some(want));
        assert_eq!(c.provenance.actor_source.as_deref(), Some(src));
        assert_eq!(source(&c, "actor").as_deref(), Some(src));
    }
    let c = run_with(&[], os(), None);
    assert_eq!(c.provenance.os_user.as_deref(), Some("uid:501"));
    assert_eq!(c.provenance.actor.as_deref(), Some("uid:501"));
    assert_eq!(c.provenance.actor_source.as_deref(), Some("os"));
    assert_eq!(c.provenance.hostname.as_deref(), Some("desk-01"));
    assert_eq!(c.provenance.initiator_kind.as_deref(), Some("human"));
    assert_eq!(details(&c)["uid"], 501);
    assert_eq!(details(&c)["tty"], true);
    let c = run_with(&[("LOGNAME", "ln")], os(), None);
    assert_eq!(c.provenance.os_user.as_deref(), Some("ln"));
    assert_eq!(source(&c, "os_user").as_deref(), Some("env:LOGNAME"));
    // agent beats ci beats tty
    let c = run_with(
        &[("GITHUB_ACTIONS", "true"), ("OXID_AGENT_ID", "a")],
        os(),
        None,
    );
    assert_eq!(c.provenance.initiator_kind.as_deref(), Some("agent"));
    assert_eq!(c.provenance.ci_system.as_deref(), Some("github_actions"));
    let c = run_with(&[("GITHUB_ACTIONS", "true")], os(), None);
    assert_eq!(c.provenance.initiator_kind.as_deref(), Some("ci"));
    assert_eq!(
        run(&[]).provenance.initiator_kind.as_deref(),
        Some("unknown")
    );
}

#[test]
fn test_agent_inside_ci_uses_triggering_actor() {
    let c = run(&[
        ("GITHUB_ACTIONS", "true"),
        ("GITHUB_ACTOR", "copilot-swe-agent[bot]"),
        ("GITHUB_TRIGGERING_ACTOR", "alice"),
        ("OXID_AGENT_ID", "copilot"),
    ]);
    assert_eq!(c.provenance.initiator_kind.as_deref(), Some("agent"));
    assert_eq!(c.provenance.actor.as_deref(), Some("alice"));
    assert_eq!(c.provenance.ci_system.as_deref(), Some("github_actions"));
}

#[test]
fn test_reason_flag_then_env_and_other_fields() {
    let c = run_with(
        &[("OXID_REASON", "env reason")],
        OsFacts::default(),
        Some("rotate"),
    );
    assert_eq!(c.provenance.reason.as_deref(), Some("rotate"));
    assert_eq!(source(&c, "reason").as_deref(), Some("flag:--reason"));
    let c = run(&[("OXID_REASON", "env reason"), ("OXID_REQUEST_ID", "OPS-1")]);
    assert_eq!(c.provenance.reason.as_deref(), Some("env reason"));
    assert_eq!(source(&c, "reason").as_deref(), Some("env:OXID_REASON"));
    assert_eq!(details(&c)["request_id"], "OPS-1");
    let id = c.provenance.invocation_id.as_deref().unwrap();
    assert!(id.len() == 32 && id.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_eq!(
        c.provenance.oxid_version.as_deref(),
        Some(env!("CARGO_PKG_VERSION"))
    );
}

// ─── 10.1.4 Sanitizer ───

#[test]
fn test_sanitizer_removes_controls_and_caps() {
    assert_eq!(
        sanitize("a\0b\x1b[31mc\r\nd\x7fe\u{85}f\u{9f}", 256).as_deref(),
        Some("ab[31mcdef")
    );
    assert_eq!(sanitize("  \0 \t ", 256), None);
    assert_eq!(sanitize("", 256), None);
    let big = "é".repeat(500_000); // 1 MB, two bytes each
    let s = sanitize(&big, 255).unwrap();
    assert_eq!(s.len(), 254);
    assert!(s.chars().all(|c| c == 'é'));
    // capture: every field capped, multibyte at the cut
    let big = format!("x{}", "€".repeat(350_000));
    let c = run_with(
        &[("USER", &big), ("OXID_REASON", &big), ("OXID_ACTOR", &big)],
        OsFacts::default(),
        None,
    );
    assert!(c.provenance.os_user.as_ref().unwrap().len() <= 256);
    assert!(c.provenance.actor.as_ref().unwrap().len() <= 256);
    assert!(c.provenance.reason.as_ref().unwrap().len() <= 512);
}

#[test]
fn test_sanitizer_rejects_secret_shapes() {
    let secrets = [
        "AKIAIOSFODNN7EXAMPLE",
        "key=ASIAY34FZKBOKMUTVV7A",
        "ghp_aBcDeFgHiJkLmNoPqRsTuVwXyZ0123456789",
        "gho_aBcDeFgHiJkLmNoPqRsTuVwXyZ0123456789",
        "github_pat_11ABCDEFG0123456789_abcdefghijklmnopqrstuvwxyz",
        "glpat-abcdefghij0123456789",
        "xoxb-1234567890-abcdefghij",
        "ya29.a0AfH6SMBabcdefghijklmnopqrstuvwxyz",
        "sk-abcdefghijklmnopqrstuvwxyz0123",
        "sk-proj-abcdefghijklmnopqrstuvwxyz0123",
        "Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.sig",
        "-----BEGIN RSA PRIVATE KEY-----\nMIIE",
        "https://user:pass@example.com/x",
        // A control character cannot split a secret past the check.
        "AKIA\0IOSFODNN7EXAMPLE",
    ];
    for s in secrets {
        assert_eq!(sanitize(s, 256), None, "{s}");
        let c = run_with(&[], OsFacts::default(), Some(s));
        assert_eq!(c.provenance.reason, None, "{s}");
        assert_eq!(rejected(&c), ["reason"], "{s}");
    }
    // A secret past the cap is still rejected, not cut into a prefix.
    let long = format!("{}AKIAIOSFODNN7EXAMPLE", "a ".repeat(300));
    assert_eq!(sanitize(&long, 256), None);
    // OXID_REASON from 10.4 is rejected
    let c = run(&[("OXID_REASON", "AKIAABCDEFGHIJKLMNOP")]);
    assert_eq!(c.provenance.reason, None);
    assert_eq!(rejected(&c), ["reason"]);
    assert!(!all_text(&c).contains("AKIAABCDEFGHIJKLMNOP"));
}

#[test]
fn test_sanitizer_no_false_rejections() {
    for ok in [
        "task-runner",
        "desk-01",
        "risk-team",
        "gh_user",
        "sk-short",
        "sk-production-cluster-eu",
        "AKIA",
        "https://github.com/o/r/actions/runs/1/attempts/1",
        "alice@example",
        "rotate keys for OPS-123",
        // No token boundary before the key shape.
        "XAKIAIOSFODNN7EXAMPLE",
        "xghp_aBcDeFgHiJkLmNoPqRsTuVwXyZ0123456789",
    ] {
        assert_eq!(sanitize(ok, 256).as_deref(), Some(ok), "{ok}");
        assert!(rejected(&run(&[("OXID_ACTOR", ok)])).is_empty(), "{ok}");
    }
}

// ─── 10.1.5 OXID_RUN_CONTEXT ───

#[test]
fn test_run_context() {
    let c = run(&[(
        "OXID_RUN_CONTEXT",
        r#"{"ticket":"OPS-1","n":3,"ok":true,"x":null,"s":"a\u0000b"}"#,
    )]);
    assert!(c.warnings.is_empty());
    assert_eq!(
        details(&c)["run_context"],
        json!({"ticket":"OPS-1","n":3,"ok":true,"x":null,"s":"ab"})
    );
    assert_eq!(
        source(&c, "run_context").as_deref(),
        Some("env:OXID_RUN_CONTEXT")
    );
    let many: String = format!(
        "{{{}}}",
        (0..33)
            .map(|i| format!("\"k{i}\":1"))
            .collect::<Vec<_>>()
            .join(",")
    );
    let big = format!("{{\"a\":\"{}\",\"b\":\"{}\",\"c\":\"{}\",\"d\":\"{}\",\"e\":\"{}\",\"f\":\"{}\",\"g\":\"{}\",\"h\":\"{}\",\"i\":\"{}\"}}",
        "x".repeat(250), "x".repeat(250), "x".repeat(250), "x".repeat(250), "x".repeat(250),
        "x".repeat(250), "x".repeat(250), "x".repeat(250), "x".repeat(250));
    let long_key = format!("{{\"{}\":1}}", "k".repeat(65));
    for bad in [
        "not json",
        "[1,2]",
        "\"s\"",
        r#"{"a":{"b":1}}"#,
        r#"{"a":[1]}"#,
        many.as_str(),
        big.as_str(),
        r#"{"a\u0000":1}"#,
        r#"{"":1}"#,
        long_key.as_str(),
        r#"{"a b":1}"#,
    ] {
        let c = run(&[("OXID_RUN_CONTEXT", bad)]);
        assert_eq!(c.warnings.len(), 1, "{bad}");
        assert!(!c.warnings[0].contains(bad), "{bad}");
        assert_eq!(details(&c).get("run_context"), None, "{bad}");
    }
    // A secret value is dropped, and named.
    let c = run(&[("OXID_RUN_CONTEXT", r#"{"k":"AKIAIOSFODNN7EXAMPLE"}"#)]);
    assert_eq!(details(&c)["run_context"], json!({"k": null}));
    assert_eq!(rejected(&c), ["run_context"]);
}

// ─── 10.1.6 TRACEPARENT ───

#[test]
fn test_traceparent() {
    let good = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let c = run(&[("TRACEPARENT", good)]);
    assert_eq!(
        c.provenance.trace_id.as_deref(),
        Some("4bf92f3577b34da6a3ce929d0e0e4736")
    );
    assert_eq!(source(&c, "trace_id").as_deref(), Some("env:TRACEPARENT"));
    for bad in [
        "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
        "00-4bf92f3577b34da6a3ce929d0e0e473-00f067aa0ba902b7-01",
        "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
        "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
        "garbage",
    ] {
        assert_eq!(
            run(&[("TRACEPARENT", bad)]).provenance.trace_id,
            None,
            "{bad}"
        );
    }
}

// ─── 10.1.7 Cloud identities ───

const CANARY: &str = "CANARY-7f3a9c1e";

fn no_env(_: &str) -> Option<String> {
    None
}

#[test]
fn test_cloud_identity_aws() {
    let config = json!({
        "region": "us-west-2",
        "profile": null,
        "access_key": CANARY,
        "secret_key": CANARY,
        "token": CANARY,
        "assume_role": [{"role_arn": "arn:aws:iam::123456789012:role/deploy",
                         "session_name": "s", "external_id": CANARY}],
        "assume_role_with_web_identity": [{"web_identity_token": CANARY}],
        "shared_credentials_files": [CANARY],
    });
    let e = cloud_identity(
        "registry.terraform.io/hashicorp/aws.west",
        "registry.terraform.io/hashicorp/aws",
        &config,
        |k| (k == "AWS_PROFILE").then(|| "dev".to_string()),
    );
    assert_eq!(
        e,
        json!({"provider": "registry.terraform.io/hashicorp/aws",
               "config": "registry.terraform.io/hashicorp/aws.west",
               "region": "us-west-2", "account": "123456789012",
               "principal": "arn:aws:iam::123456789012:role/deploy", "profile": "dev",
               "sources": {"region": "config", "account": "derived", "principal": "config",
                           "profile": "env:AWS_PROFILE"}})
    );
    // env fills a null; allowed_account_ids gives the account
    let e = cloud_identity(
        "a",
        "registry.opentofu.org/hashicorp/aws",
        &json!({"region": null, "allowed_account_ids": ["210987654321"]}),
        |k| match k {
            "AWS_DEFAULT_REGION" => Some("eu-central-1".into()),
            "AWS_ROLE_ARN" => Some("arn:aws:iam::111111111111:role/x".into()),
            _ => None,
        },
    );
    assert_eq!(e["region"], "eu-central-1");
    assert_eq!(e["sources"]["region"], "env:AWS_DEFAULT_REGION");
    assert_eq!(e["account"], "210987654321");
    assert_eq!(e["sources"]["account"], "config");
    assert_eq!(e["principal"], "arn:aws:iam::111111111111:role/x");
}

#[test]
fn test_cloud_identity_google_and_azure() {
    let g = cloud_identity(
        "registry.terraform.io/hashicorp/google-beta",
        "registry.terraform.io/hashicorp/google-beta",
        &json!({"project": null, "region": "europe-west3", "credentials": CANARY,
                "access_token": CANARY, "impersonate_service_account": "sa@p.iam.gserviceaccount.com"}),
        |k| (k == "GOOGLE_CLOUD_PROJECT").then(|| "ops0".to_string()),
    );
    assert_eq!(g["account"], "ops0");
    assert_eq!(g["sources"]["account"], "env:GOOGLE_CLOUD_PROJECT");
    assert_eq!(g["region"], "europe-west3");
    assert_eq!(g["principal"], "sa@p.iam.gserviceaccount.com");
    let a = cloud_identity(
        "registry.terraform.io/hashicorp/azurerm",
        "registry.terraform.io/hashicorp/azurerm",
        &json!({"subscription_id": "sub-1", "tenant_id": null, "client_id": "cid",
                "client_secret": CANARY, "client_certificate": CANARY, "oidc_token": CANARY}),
        |k| (k == "ARM_TENANT_ID").then(|| "ten-1".to_string()),
    );
    assert_eq!(a["account"], "sub-1");
    assert_eq!(a["tenant"], "ten-1");
    assert_eq!(a["principal"], "cid");
    assert!(!format!("{g}{a}").contains(CANARY));
}

#[test]
fn test_cloud_identity_never_credentials_or_unknown_provider() {
    let creds = json!({"access_key": CANARY, "secret_key": CANARY, "token": CANARY,
                       "credentials": CANARY, "client_secret": CANARY, "access_token": CANARY,
                       "password": CANARY, "region": CANARY, "project": CANARY});
    let e = cloud_identity(
        "example.com/acme/fake",
        "example.com/acme/fake",
        &creds,
        |_| Some(CANARY.into()),
    );
    assert_eq!(
        e,
        json!({"provider": "example.com/acme/fake", "config": "example.com/acme/fake"})
    );
    for source in [
        "registry.terraform.io/hashicorp/aws",
        "registry.terraform.io/hashicorp/google",
        "registry.terraform.io/hashicorp/azurerm",
    ] {
        let creds = json!({"access_key": CANARY, "secret_key": CANARY, "token": CANARY,
                           "credentials": CANARY, "client_secret": CANARY, "access_token": CANARY});
        let e = cloud_identity(source, source, &creds, no_env);
        assert!(!e.to_string().contains(CANARY), "{source}: {e}");
    }
    // A secret-shaped value in an allowlisted attribute is not recorded either.
    let e = cloud_identity(
        "a",
        "registry.terraform.io/hashicorp/aws",
        &json!({"profile": "AKIAIOSFODNN7EXAMPLE"}),
        no_env,
    );
    assert_eq!(e.get("profile"), None);
}

// ─── 10.1.8 and 10.1.9 Provider environment ───

#[test]
fn test_oxid_secret_vars_are_not_passed_to_children() {
    use oxid::provenance::is_oxid_secret_var;
    for name in [
        "OXID_STATE_PASSPHRASE",
        "OXID_STATE_OLD_PASSPHRASE",
        "OXID_STATE_ENCRYPTION",
        "OXID_STATE_ENCRYPTION_KEY",
        "TF_ENCRYPTION",
        "OXID_DATABASE_URL",
        "OXID_QUERY_DATABASE_URL",
        "OXID_WRITER_PASSWORD",
        "oxid_database_url",
    ] {
        assert!(is_oxid_secret_var(name), "{name}");
    }
    for name in [
        "PGPASSWORD",
        "PGHOST",
        "OXID_DATABASE_SCHEMA",
        "OXID_WORKSPACE",
        "TF_VAR_password",
        "AWS_SECRET_ACCESS_KEY",
    ] {
        assert!(!is_oxid_secret_var(name), "{name}");
    }
}

#[test]
fn test_child_env_user_agent_and_headers() {
    let token = format!("oxid-invocation/{}", oxid::provenance::invocation_id());
    assert_eq!(token.len(), "oxid-invocation/".len() + 32);
    let get = |pairs: &'static [(&'static str, &'static str)]| {
        move |k: &str| {
            pairs
                .iter()
                .find(|(n, _)| *n == k)
                .map(|(_, v)| v.to_string())
        }
    };
    let (set, remove) = child_env(get(&[]));
    assert_eq!(set, [("TF_APPEND_USER_AGENT".to_string(), token.clone())]);
    let mut remove = remove;
    remove.sort();
    assert_eq!(
        remove,
        [
            "OTEL_EXPORTER_OTLP_HEADERS",
            "OTEL_EXPORTER_OTLP_LOGS_HEADERS",
            "OTEL_EXPORTER_OTLP_METRICS_HEADERS",
            "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
        ]
    );
    let (set, _) = child_env(get(&[
        ("TF_APPEND_USER_AGENT", "foo"),
        ("GOOGLE_TERRAFORM_USERAGENT_EXTENSION", "bar/1"),
    ]));
    // Google's own variable is left as the user set it: the provider appends both.
    assert_eq!(
        set,
        [("TF_APPEND_USER_AGENT".to_string(), format!("foo {token}"))]
    );
    // Already tagged: unchanged (not set again).
    let tagged: &'static str = Box::leak(format!("x {token}").into_boxed_str());
    let pairs: &'static [(&'static str, &'static str)] = Box::leak(Box::new([
        ("TF_APPEND_USER_AGENT", tagged),
        ("GOOGLE_TERRAFORM_USERAGENT_EXTENSION", tagged),
    ]));
    assert!(child_env(get(pairs)).0.is_empty());
    // The opt-out leaves both exactly as the user set them; headers still go.
    let (set, remove) = child_env(get(&[
        ("OXID_NO_USER_AGENT_TAG", "1"),
        ("TF_APPEND_USER_AGENT", "foo"),
    ]));
    assert!(set.is_empty());
    assert_eq!(remove.len(), 4);
    // TRACEPARENT and other OTEL_* are never touched.
    let (set, remove) = child_env(get(&[
        (
            "TRACEPARENT",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        ),
        ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://c"),
    ]));
    assert!(set
        .iter()
        .all(|(k, _)| !k.starts_with("OTEL") && k != "TRACEPARENT"));
    assert!(remove.iter().all(|r| r.ends_with("_HEADERS")));
    // An endpoint with userinfo, a query or a fragment may hold a credential: removed.
    const NAME: &str = "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT";
    for pairs in [
        &[(NAME, "https://u:p@c")],
        &[(NAME, "https://c/v1?token=t")],
        &[(NAME, "https://c/v1#t")],
    ] {
        let (_, remove) = child_env(get(pairs));
        assert!(remove.contains(&NAME.to_string()), "{pairs:?}");
    }
}

// ─── Plan maker ───

#[test]
fn test_sanitize_plan_maker() {
    let m = sanitize_plan_maker(PlanMaker {
        invocation_id: Some("a\0b".into()),
        initiator_kind: Some("root".into()),
        actor: Some("ghp_aBcDeFgHiJkLmNoPqRsTuVwXyZ0123456789".into()),
        reason: Some("r".repeat(2000)),
        ci_run_url: Some(format!("https://x/{}", "y".repeat(300))),
        ci_system: Some("github_actions".into()),
        ..Default::default()
    });
    assert_eq!(m.invocation_id.as_deref(), Some("ab"));
    assert_eq!(m.initiator_kind, None);
    assert_eq!(m.actor, None);
    assert_eq!(m.reason.as_ref().unwrap().len(), 512);
    assert_eq!(m.ci_run_url, None);
    assert_eq!(m.ci_system.as_deref(), Some("github_actions"));
}

// ─── 10.4 Canary secrets in every credential variable ───

#[test]
fn test_canary_env_never_captured() {
    let canary_vars = [
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
        "AWS_ACCESS_KEY_ID",
        "GITHUB_TOKEN",
        "ACTIONS_ID_TOKEN_REQUEST_TOKEN",
        "ACTIONS_RUNTIME_TOKEN",
        "CI_JOB_TOKEN",
        "CI_JOB_JWT",
        "SPACELIFT_API_TOKEN",
        "CLAUDE_CODE_MESSAGING_TOKEN",
        "TF_VAR_password",
        "TF_CLI_ARGS_apply",
        "TF_CLI_ARGS",
        "OTEL_EXPORTER_OTLP_HEADERS",
        "GOOGLE_CREDENTIALS",
        "GOOGLE_OAUTH_ACCESS_TOKEN",
        "ARM_CLIENT_SECRET",
        "ARM_OIDC_TOKEN",
        "ENV0_API_SECRET",
        "BUILDKITE_AGENT_ACCESS_TOKEN",
        "GITLAB_USER_EMAIL",
        "SYSTEM_ACCESSTOKEN",
    ];
    let mut vars: Vec<(&str, &str)> = canary_vars.iter().map(|v| (*v, CANARY)).collect();
    // Every CI system and agent marker on, so every table row is read.
    vars.extend([
        ("GITHUB_ACTIONS", "true"),
        ("CLAUDECODE", "1"),
        ("CI", "true"),
        ("USER", "alice"),
        ("OXID_RUN_CONTEXT", r#"{"t":"OPS-1"}"#),
    ]);
    let c = run_with(&vars, OsFacts::default(), Some("ok"));
    let text = all_text(&c);
    assert!(!text.contains(CANARY), "{text}");
    for (k, _) in &vars {
        if canary_vars.contains(k) {
            assert!(!text.contains(k), "variable name {k} recorded");
        }
    }
    for source in [
        "registry.terraform.io/hashicorp/aws",
        "registry.terraform.io/hashicorp/google",
        "registry.terraform.io/hashicorp/azurerm",
    ] {
        let e = cloud_identity(source, source, &json!({}), |k| {
            canary_vars.contains(&k).then(|| CANARY.to_string())
        });
        assert!(!e.to_string().contains(CANARY), "{e}");
    }
}

#[test]
fn test_hostile_values_in_every_allowlisted_variable() {
    // Every name capture reads, with NUL-free 1 MB junk, control bytes and a JSON NUL escape.
    let names = [
        "USER",
        "LOGNAME",
        "USERNAME",
        "SUDO_USER",
        "OXID_AGENT_ID",
        "AI_AGENT",
        "OXID_AGENT_SESSION",
        "CLAUDE_CODE_SESSION_ID",
        "OXID_ACTOR",
        "OXID_REASON",
        "OXID_REQUEST_ID",
        "GITHUB_ACTIONS",
        "GITHUB_SERVER_URL",
        "GITHUB_REPOSITORY",
        "GITHUB_RUN_ID",
        "GITHUB_RUN_ATTEMPT",
        "GITHUB_SHA",
        "GITHUB_ACTOR",
        "GITHUB_TRIGGERING_ACTOR",
        "GITHUB_REF",
        "GITHUB_EVENT_NAME",
        "GITHUB_JOB",
        "GITHUB_WORKFLOW_REF",
    ];
    let junk = format!("\x1b\x07{}\u{9b}", "ж".repeat(500_000));
    let mut vars: Vec<(&str, &str)> = names.iter().map(|n| (*n, junk.as_str())).collect();
    vars.push(("GITHUB_ACTIONS", "true"));
    vars.push(("OXID_RUN_CONTEXT", r#"{"a":"\u0000\u001b"}"#));
    vars.push(("TRACEPARENT", junk.as_str()));
    let c = run_with(&vars, OsFacts::default(), Some(&junk));
    let json = serde_json::to_string(&c.provenance).unwrap();
    assert!(!json.contains("\\u0000") && !json.contains('\0'));
    assert!(!json.chars().any(|ch| ch.is_control()));
    for v in [
        &c.provenance.actor,
        &c.provenance.os_user,
        &c.provenance.agent,
        &c.provenance.agent_session,
        &c.provenance.vcs_commit,
    ] {
        assert!(v.as_ref().unwrap().len() <= 256);
    }
    assert!(c.provenance.reason.as_ref().unwrap().len() <= 512);
    // A URL past the cap is dropped, never cut.
    assert_eq!(c.provenance.ci_run_url, None);
    assert_eq!(c.provenance.trace_id, None);
}

// ─── Review additions ───

#[test]
fn test_refused_value_is_not_replaced_by_a_weaker_source() {
    let key = "AKIAIOSFODNN7EXAMPLE";
    let c = run_with(
        &[("OXID_REASON", "env reason")],
        OsFacts::default(),
        Some(key),
    );
    assert_eq!(c.provenance.reason, None);
    assert_eq!(source(&c, "reason"), None);
    let c = run(&[
        ("OXID_ACTOR", key),
        ("GITHUB_ACTIONS", "true"),
        ("GITHUB_ACTOR", "g"),
        ("USER", "u"),
    ]);
    assert_eq!(c.provenance.actor, None);
    assert_eq!(c.provenance.actor_source, None);
    assert_eq!(rejected(&c), ["actor"]);
    let c = run(&[("OXID_AGENT_ID", key), ("CLAUDECODE", "1")]);
    assert_eq!(c.provenance.agent, None);
    assert_eq!(c.provenance.agent_id, None);
    let c = run(&[("USER", key), ("LOGNAME", "ln")]);
    assert_eq!(c.provenance.os_user, None);
}

#[test]
fn test_ci_row_edges() {
    // GitLab falls back to the pipeline URL; Buildkite's `false` is no PR; a trailing slash
    // on the GitHub server URL is not doubled.
    let c = run(&[("GITLAB_CI", "true"), ("CI_PIPELINE_URL", "https://gl/p/1")]);
    assert_eq!(c.provenance.ci_run_url.as_deref(), Some("https://gl/p/1"));
    let c = run(&[("BUILDKITE", "true"), ("BUILDKITE_PULL_REQUEST", "false")]);
    assert_eq!(details(&c)["ci"].get("pr"), None);
    let c = run(&[
        ("GITHUB_ACTIONS", "true"),
        ("GITHUB_SERVER_URL", "https://ghe.example/"),
        ("GITHUB_REPOSITORY", "o/r"),
        ("GITHUB_RUN_ID", "1"),
        ("GITHUB_RUN_ATTEMPT", "1"),
    ]);
    assert_eq!(
        c.provenance.ci_run_url.as_deref(),
        Some("https://ghe.example/o/r/actions/runs/1/attempts/1")
    );
    // GitHub sets CI=true too: not generic then.
    assert_eq!(details(&c)["ci_generic"], false);
    for (env, k, v) in [
        (
            vec![
                ("CIRCLECI", "true"),
                ("CIRCLE_PULL_REQUEST", "https://gh/o/r/pull/5"),
            ],
            "pr",
            "https://gh/o/r/pull/5",
        ),
        (
            vec![
                ("TF_BUILD", "True"),
                ("SYSTEM_PULLREQUEST_PULLREQUESTID", "6"),
            ],
            "pr",
            "6",
        ),
        (
            vec![
                ("TF_BUILD", "True"),
                ("SYSTEM_PULLREQUEST_PULLREQUESTNUMBER", "7"),
                ("SYSTEM_PULLREQUEST_PULLREQUESTID", "6"),
            ],
            "pr",
            "7",
        ),
        (
            vec![("BITBUCKET_BUILD_NUMBER", "1"), ("BITBUCKET_PR_ID", "8")],
            "pr",
            "8",
        ),
        (vec![("TF_VAR_spacelift_run_id", "R1")], "run_id", "R1"),
        (
            vec![
                ("TF_VAR_spacelift_run_id", "R1"),
                ("TF_VAR_spacelift_run_type", "TRACKED"),
            ],
            "run_type",
            "TRACKED",
        ),
        (vec![("CODEBUILD_BUILD_ID", "proj:abc")], "project", "proj"),
        (
            vec![
                ("GITLAB_CI", "true"),
                ("CI_PIPELINE_SOURCE", "merge_request_event"),
            ],
            "event",
            "merge_request_event",
        ),
    ] {
        let c = run(&env);
        assert_eq!(details(&c)["ci"][k], v, "{env:?}");
    }
}

#[test]
fn test_run_context_secret_key_drops_the_object() {
    let c = run(&[(
        "OXID_RUN_CONTEXT",
        r#"{"AKIAIOSFODNN7EXAMPLE":1,"v":"AKIAIOSFODNN7EXAMPLE"}"#,
    )]);
    assert_eq!(c.warnings.len(), 1);
    assert_eq!(details(&c).get("run_context"), None);
    assert!(rejected(&c).is_empty());
    assert!(!all_text(&c).contains("AKIAIOSFODNN7EXAMPLE"));
}

#[test]
fn test_cloud_config_wins_over_env() {
    let env = |k: &str| match k {
        "AWS_REGION" => Some("env-region".to_string()),
        "AWS_PROFILE" => Some("env-profile".to_string()),
        "AWS_ROLE_ARN" => Some("arn:aws:iam::111111111111:role/env".to_string()),
        "GOOGLE_PROJECT" => Some("env-project".to_string()),
        "ARM_SUBSCRIPTION_ID" => Some("env-sub".to_string()),
        _ => None,
    };
    let aws = "registry.terraform.io/hashicorp/aws";
    let e = cloud_identity(
        aws,
        aws,
        &json!({"region": "cfg-region", "profile": "cfg-profile",
                "assume_role": {"role_arn": "arn:aws-us-gov:iam::222222222222:role/cfg"}}),
        env,
    );
    assert_eq!(e["region"], "cfg-region");
    assert_eq!(e["profile"], "cfg-profile");
    assert_eq!(e["principal"], "arn:aws-us-gov:iam::222222222222:role/cfg");
    assert_eq!(e["account"], "222222222222");
    assert_eq!(e["sources"]["principal"], "config");
    let g = "registry.terraform.io/hashicorp/google";
    assert_eq!(
        cloud_identity(g, g, &json!({"project": "cfg-p"}), env)["account"],
        "cfg-p"
    );
    let a = "registry.terraform.io/hashicorp/azurerm";
    assert_eq!(
        cloud_identity(a, a, &json!({"subscription_id": "cfg-s"}), env)["account"],
        "cfg-s"
    );
    // Not an IAM ARN: no account.
    let e = cloud_identity(
        aws,
        aws,
        &json!({"assume_role": [{"role_arn": "arn:aws:s3:::bucket"}]}),
        |_| None,
    );
    assert_eq!(e.get("account"), None);
}

#[test]
fn test_record_cloud_replaces_a_restarted_instance() {
    // An unknown provider: no env is read.
    let src = "example.com/acme/recorded";
    record_cloud(
        "example.com/acme/recorded.one",
        src,
        &json!({"secret": CANARY}),
    );
    record_cloud("example.com/acme/recorded.one", src, &json!({}));
    record_cloud("example.com/acme/recorded.two", src, &json!({}));
    let all = cloud_identities().unwrap();
    let mine: Vec<&Value> = all
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["provider"] == src)
        .collect();
    assert_eq!(mine.len(), 2, "{all}");
    assert!(!all.to_string().contains(CANARY));
}

#[test]
fn test_cloud_identities_are_ordered_by_config() {
    // Recorded in start order, which varies between runs.
    let src = "example.com/acme/ordered";
    for key in ["c", "a", "b"] {
        record_cloud(&format!("{src}.{key}"), src, &json!({}));
    }
    let all = cloud_identities().unwrap();
    let configs: Vec<&str> = all
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["config"].as_str().unwrap())
        .collect();
    let mut sorted = configs.clone();
    sorted.sort();
    assert_eq!(configs, sorted);
    let mine: Vec<&str> = configs.into_iter().filter(|c| c.starts_with(src)).collect();
    assert_eq!(
        mine,
        [format!("{src}.a"), format!("{src}.b"), format!("{src}.c")]
    );
}

#[test]
fn test_hostile_values_in_other_ci_rows_and_cloud_env() {
    let junk = format!("\x1b{}\u{0}", "ж".repeat(200_000));
    let names = [
        "CI_JOB_URL",
        "CI_COMMIT_SHA",
        "GITLAB_USER_LOGIN",
        "CI_PIPELINE_ID",
        "CI_JOB_ID",
        "CI_JOB_NAME",
        "CI_PROJECT_PATH",
        "CI_COMMIT_REF_NAME",
        "CI_MERGE_REQUEST_IID",
        "CI_PIPELINE_SOURCE",
        "TF_VAR_spacelift_commit_sha",
        "TF_VAR_spacelift_stack_id",
        "TF_VAR_spacelift_commit_branch",
        "TF_VAR_spacelift_run_trigger",
        "TF_VAR_spacelift_run_type",
    ];
    for marker in [("GITLAB_CI", "true"), ("TF_VAR_spacelift_run_id", "R")] {
        let mut vars: Vec<(&str, &str)> = names.iter().map(|n| (*n, junk.as_str())).collect();
        vars.push(marker);
        let c = run(&vars);
        let json = serde_json::to_string(&c.provenance).unwrap();
        assert!(!json.chars().any(|ch| ch.is_control()) && !json.contains("\\u0000"));
        for v in details(&c)["ci"].as_object().unwrap().values() {
            assert!(v.as_str().unwrap().len() <= 256);
        }
    }
    for source in [
        "registry.terraform.io/hashicorp/aws",
        "registry.terraform.io/hashicorp/google",
        "registry.terraform.io/hashicorp/azurerm",
    ] {
        let e = cloud_identity(source, source, &json!({}), |_| Some(junk.clone()));
        let text = e.to_string();
        assert!(!text.chars().any(|ch| ch.is_control()) && !text.contains("\\u0000"));
        for v in e.as_object().unwrap().values().filter_map(|v| v.as_str()) {
            assert!(v.len() <= 256);
        }
    }
}

#[test]
fn test_instance_provider_source() {
    use oxid::provider::manager::instance_provider_source;
    for (key, want) in [
        (
            "registry.terraform.io/hashicorp/aws",
            "registry.terraform.io/hashicorp/aws",
        ),
        (
            "registry.terraform.io/hashicorp/aws.west",
            "registry.terraform.io/hashicorp/aws",
        ),
        (
            "module.a.provider[\"registry.terraform.io/hashicorp/aws.west\"]",
            "registry.terraform.io/hashicorp/aws",
        ),
        (
            "module.a.provider[\"registry.terraform.io/hashicorp/aws\"]",
            "registry.terraform.io/hashicorp/aws",
        ),
    ] {
        assert_eq!(instance_provider_source(key), want, "{key}");
    }
}

#[test]
fn test_sanitizer_closes_boundary_and_invisible_tricks() {
    for s in [
        "deploy\nAKIAABCDEFGHIJKLMNOP",
        "deploy\tghp_aBcDeFgHiJkLmNoPqRsTuVwXyZ0123456789",
        "Bearer\u{7f}eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.sig",
        "AKIA\u{200b}IOSFODNN7EXAMPLE",
        "x\u{feff}AKIAIOSFODNN7EXAMPLE",
        "restore from postgres://admin:ab/cd@db.internal",
        "https:/u:p@h",
        "//u:p@h",
    ] {
        assert_eq!(sanitize(s, 256), None, "{s:?}");
    }
    assert_eq!(sanitize("a\u{202e}b\u{2028}c", 256).as_deref(), Some("abc"));
    // Azure: percent-encoding does not hide a key in the project name.
    let c = run(&[
        ("TF_BUILD", "True"),
        ("SYSTEM_COLLECTIONURI", "https://dev.azure.com/org/"),
        ("SYSTEM_TEAMPROJECT", "x/AKIAIOSFODNN7EXAMPLE"),
        ("BUILD_BUILDID", "1"),
    ]);
    assert_eq!(c.provenance.ci_run_url, None);
    assert!(!all_text(&c).contains("AKIAIOSFODNN7EXAMPLE"));
}

#[test]
fn test_cloud_env_only_for_null_config() {
    let aws = "registry.terraform.io/hashicorp/aws";
    let env = |k: &str| (k == "AWS_REGION").then(|| "us-east-1".to_string());
    let unknown = json!({"region": "\u{0}oxid:unknown\u{0}"});
    assert_eq!(cloud_identity(aws, aws, &unknown, env).get("region"), None);
    let refused = json!({"region": "AKIAIOSFODNN7EXAMPLE"});
    assert_eq!(cloud_identity(aws, aws, &refused, env).get("region"), None);
    assert_eq!(
        cloud_identity(aws, aws, &json!({"region": null}), env)["region"],
        "us-east-1"
    );
    assert_eq!(
        cloud_identity(aws, aws, &json!({}), env)["region"],
        "us-east-1"
    );
}

/// #61: a saved plan's cloud identities against the apply's, built by `cloud_identity` as the
/// provider manager records them. Each field is compared only when both sides know it: another
/// region refuses; with the account known on both sides, another profile or principal does
/// not; with no account known (plain profiles), another profile refuses; an account known on
/// one side only (a role's derived account in an EKS pod, exported keys in CI) does not; an
/// instance in one list only is not compared.
#[test]
fn test_saved_plan_cloud_identity_mismatch() {
    use oxid::provenance::cloud_mismatch;
    let source = "registry.terraform.io/hashicorp/aws";
    let made = |config: Value, env: &[(&str, &str)]| {
        let env: HashMap<String, String> = (env.iter())
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        json!([cloud_identity(source, source, &config, |k| env
            .get(k)
            .cloned())])
    };
    let role = "arn:aws:iam::111111111111:role/plan";
    let planned = made(
        json!({}),
        &[
            ("AWS_PROFILE", "staging"),
            ("AWS_REGION", "eu-central-1"),
            ("AWS_ROLE_ARN", role),
        ],
    );
    // The same, its region from the configuration instead of the environment.
    let same = made(
        json!({ "region": "eu-central-1" }),
        &[("AWS_ROLE_ARN", role)],
    );
    assert_eq!(cloud_mismatch(&planned, &same), None);
    // Exported keys at apply: no account, principal or profile known there.
    let keys = made(json!({}), &[("AWS_REGION", "eu-central-1")]);
    assert_eq!(cloud_mismatch(&planned, &keys), None);
    // Another profile and role of the same account.
    let apply_role = "arn:aws:iam::111111111111:role/apply";
    let other_role = made(
        json!({}),
        &[
            ("AWS_PROFILE", "ci"),
            ("AWS_REGION", "eu-central-1"),
            ("AWS_ROLE_ARN", apply_role),
        ],
    );
    assert_eq!(cloud_mismatch(&planned, &other_role), None);
    // Both know the account, and it differs; so does the region.
    let prod = made(
        json!({}),
        &[
            ("AWS_REGION", "us-east-1"),
            ("AWS_ROLE_ARN", "arn:aws:iam::222222222222:role/plan"),
        ],
    );
    let why = cloud_mismatch(&planned, &prod).unwrap();
    assert!(
        why.contains(source)
            && why.contains("account \"111111111111\" when planned, \"222222222222\" now")
            && why.contains("region \"eu-central-1\" when planned, \"us-east-1\" now")
            && !why.contains("unset"),
        "{why}"
    );
    assert_eq!(cloud_mismatch(&planned, &json!([])), None);
    // No account oxid can see on either side: two profiles may be two accounts.
    let staging = made(
        json!({}),
        &[("AWS_PROFILE", "staging"), ("AWS_REGION", "eu-central-1")],
    );
    let production = made(
        json!({}),
        &[
            ("AWS_PROFILE", "production"),
            ("AWS_REGION", "eu-central-1"),
        ],
    );
    let why = cloud_mismatch(&staging, &production).unwrap();
    assert!(
        why.contains("profile \"staging\" when planned, \"production\" now"),
        "{why}"
    );
    assert_eq!(cloud_mismatch(&staging, &staging.clone()), None);
}

/// #61: values unknown when the plan was made (a role from a resource, a region from a data
/// source) are recorded as `unknown` and not compared at apply.
#[test]
fn test_saved_plan_identity_unknown_at_plan() {
    use oxid::provenance::cloud_mismatch;
    let source = "registry.terraform.io/hashicorp/aws";
    let unknown = oxid::cty::json::UNKNOWN_SENTINEL;
    let config = json!({ "region": unknown, "assume_role": [{ "role_arn": unknown }] });
    let planned = json!([cloud_identity(source, source, &config, |_| None)]);
    assert_eq!(
        planned[0]["unknown"],
        json!(["region", "account", "principal"])
    );
    let known = json!({
        "region": "us-east-1",
        "assume_role": [{ "role_arn": "arn:aws:iam::222222222222:role/x" }],
    });
    let now = json!([cloud_identity(source, source, &known, |_| None)]);
    assert_eq!(cloud_mismatch(&planned, &now), None);
    // A known field still counts.
    let config = json!({ "region": "eu-west-1", "assume_role": [{ "role_arn": unknown }] });
    let planned = json!([cloud_identity(source, source, &config, |_| None)]);
    assert!(cloud_mismatch(&planned, &now).unwrap().contains("region"));
}
