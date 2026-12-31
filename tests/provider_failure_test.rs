//! Design 0010 (11, M6.3), owned by track X: classified provider failures, one per stage. Each
//! failure names the provider, the stage and whether a retry may succeed, read from the gRPC
//! status or the transport, never from the text. Through the CLI with hashicorp/null 3.2.4
//! (`OXID_TEST_FAULT` makes an RPC hang past `OXID_PROVIDER_RPC_TIMEOUT`, a deadline, so
//! retryable; or answer with an error diagnostic, not retryable); the stages no fault reaches
//! (schema, upgrade, close) and the download's transport through the library.

#![cfg(unix)]

#[path = "support/plan_modes.rs"]
mod support;

use oxid::provider::failure::{retryable, Classify, ProviderFailure, Stage};
use support::{Db, Project};

const NULL: &str = r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
  }
}
resource "null_resource" "a" {}
"#;

const PROVIDER: &str = "provider registry.terraform.io/hashicorp/null";

/// `args` with `fault` (`hang-rpc:<rpc>` hangs past a 1 s deadline) fails, naming `stage`.
#[track_caller]
fn fails_at(p: &Project, args: &[&str], fault: &str, stage: &str, retryable: bool) {
    let o = (p.cmd(args))
        .env("OXID_TEST_FAULT", fault)
        .env("OXID_PROVIDER_RPC_TIMEOUT", "1s")
        .output()
        .unwrap();
    let t = support::text(&o);
    assert!(!o.status.success(), "{fault}: {t}");
    let yes = if retryable { "yes" } else { "no" };
    let want = format!("{PROVIDER}, stage {stage}, retryable: {yes}");
    assert!(t.contains(&want), "{fault}: no `{want}` in:\n{t}");
}

#[test]
fn classified_at_each_provider_call() {
    let p = Project::new(&Db::Sqlite, NULL);
    let plan = ["plan", "-no-color"];
    fails_at(&p, &plan, "hang-rpc:Configure", "configure", true);
    fails_at(
        &p,
        &plan,
        "hang-rpc:ValidateResourceTypeConfig",
        "validate",
        true,
    );
    fails_at(&p, &plan, "hang-rpc:PlanResourceChange", "plan", true);
    let apply = ["apply", "-auto-approve", "-no-color"];
    fails_at(&p, &apply, "apply-diagnostic:null_resource", "apply", false);
    p.apply();
    fails_at(&p, &plan, "hang-rpc:ReadResource", "read", true);
    p.write(&format!(
        "{NULL}\nimport {{\n  to = null_resource.i\n  id = \"x\"\n}}\nresource \"null_resource\" \"i\" {{}}\n"
    ));
    fails_at(&p, &plan, "hang-rpc:ImportResourceState", "import", true);
}

/// A provider binary that exits before its handshake (start), and a `dev_overrides` directory
/// without one (install): neither is retryable.
#[test]
fn classified_at_start_and_install() {
    let p = Project::new(&Db::Sqlite, "resource \"null_resource\" \"a\" {}\n");
    let script = "#!/bin/sh\nexit 3\n";
    p.write_file("bin/terraform-provider-null", script);
    std::fs::create_dir_all(p.path().join("empty")).unwrap();
    use std::os::unix::fs::PermissionsExt;
    let bin = p.path().join("bin/terraform-provider-null");
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    for (dir, stage) in [("bin", "start"), ("empty", "install")] {
        let rc = format!(
            "provider_installation {{\n  dev_overrides {{\n    \"hashicorp/null\" = \"{}\"\n  }}\n  direct {{}}\n}}\n",
            p.path().join(dir).display()
        );
        p.write_file("cli.tfrc", &rc);
        let o = (p.cmd(&["plan", "-no-color"]))
            .env("TF_CLI_CONFIG_FILE", p.path().join("cli.tfrc"))
            .output()
            .unwrap();
        let t = support::text(&o);
        assert!(!o.status.success(), "{t}");
        let want = format!("{PROVIDER}, stage {stage}, retryable: no");
        assert!(t.contains(&want), "no `{want}` in:\n{t}");
    }
}

fn status(code: tonic::Code, message: &str) -> anyhow::Error {
    anyhow::Error::new(tonic::Status::new(code, message)).context("an RPC failed")
}

fn err(e: anyhow::Error) -> anyhow::Result<()> {
    Err(e)
}

fn failure(e: anyhow::Result<()>) -> ProviderFailure {
    ProviderFailure::of(&e.unwrap_err()).cloned().unwrap()
}

/// Retryable from the gRPC code only: unavailable, past a deadline, or throttled; not from a
/// message that merely says so. The stages no fault reaches are classified the same way.
#[test]
fn retryable_from_the_status_never_the_text() {
    use tonic::Code;
    for (code, want) in [
        (Code::Unavailable, true),
        (Code::DeadlineExceeded, true),
        (Code::ResourceExhausted, true),
        (Code::Unknown, false),
        (Code::InvalidArgument, false),
        (Code::Internal, false),
    ] {
        assert_eq!(retryable(&status(code, "x")), want, "{code:?}");
    }
    let text = status(Code::Unknown, "Unavailable: deadline exceeded, retry later");
    assert!(!retryable(&text));
    assert!(!retryable(&anyhow::anyhow!("Unavailable")));
    // An apply past its deadline may have made the object: reconciled first, not retried.
    let late = err(status(Code::DeadlineExceeded, "late")).classify("hashicorp/x", Stage::Apply);
    assert!(!failure(late).retryable);
    let late = err(status(Code::DeadlineExceeded, "late")).classify("hashicorp/x", Stage::Plan);
    assert!(failure(late).retryable);
    for stage in [Stage::Schema, Stage::Upgrade, Stage::Close] {
        let f = failure(err(status(Code::Unavailable, "gone")).classify("hashicorp/x", stage));
        assert_eq!((f.stage, f.retryable), (stage, true));
        assert_eq!(
            f.to_string(),
            format!(
                "provider hashicorp/x, stage {}, retryable: yes",
                stage.as_str()
            )
        );
    }
}

/// A failed download that could not connect is retryable (install); a failure classified
/// already keeps its stage; the engine fills in the instance and the run.
#[test]
fn transport_classified_once_and_located() {
    let refused = reqwest::blocking::get("http://127.0.0.1:1/").unwrap_err();
    let e = err(anyhow::Error::new(refused).context("downloading"));
    let f = failure(e.classify("hashicorp/x", Stage::Install));
    assert!(f.retryable);

    let once = err(status(tonic::Code::Internal, "boom"))
        .classify("hashicorp/x", Stage::Install)
        .classify("hashicorp/x", Stage::Start);
    let e = oxid::provider::failure::locate(once.unwrap_err(), "x.a", Some("run-1"));
    let f = ProviderFailure::of(&e).unwrap();
    assert_eq!(f.stage, Stage::Install);
    assert!(!f.retryable);
    assert_eq!(f.address.as_deref(), Some("x.a"));
    assert_eq!(f.run_id.as_deref(), Some("run-1"));
    let json = serde_json::to_value(f).unwrap();
    assert_eq!(
        json,
        serde_json::json!({"provider": "hashicorp/x", "address": "x.a", "stage": "install",
                           "retryable": false, "run_id": "run-1"})
    );
}
