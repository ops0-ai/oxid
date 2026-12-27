//! Preflight (design 0009, 8) and the re-init hint (section 6): `init -backend=false` installs
//! modules and providers and opens no database; plan, apply and destroy before `init` are
//! refused (`not_initialized`) creating nothing; `validate` warns of what a plan or apply would
//! refuse; and `init` lists a backend's other workspaces only after it read the backend.

mod common;
#[path = "backend_import/harness.rs"]
mod harness;
#[path = "common/project.rs"]
mod project;
#[path = "common/roots.rs"]
mod roots;

use harness::{config, tfstate, Stub};
use roots::*;

const MODULE: &str = "variable \"v\" {}\nresource \"terraform_data\" \"m\" {\n  input = var.v\n}\n";

/// A configuration with a local module, an s3 backend at `url`, and `random` required.
fn preflight_config(url: &str) -> String {
    format!(
        "terraform {{\n  backend \"s3\" {{\n    bucket = \"bkt\"\n    key = \"app.tfstate\"\n    region = \"eu-central-1\"\n    use_path_style = true\n    endpoints = {{ s3 = \"{url}\" }}\n  }}\n  required_providers {{\n    random = {{\n      source = \"hashicorp/random\"\n    }}\n  }}\n}}\nmodule \"m\" {{\n  source = \"./m\"\n  v = \"x\"\n}}\n{}",
        config(&["a"])
    )
}

#[test]
fn init_without_backend_opens_no_database() {
    for pg in dbs() {
        let base = tempfile::tempdir().unwrap();
        let stub = Stub::start(|_| (500, "text/plain", "no".into()));
        let mut r = Root::new(base.path(), "app", &preflight_config(&stub.url()), pg);
        for (k, v) in AWS {
            r.set(k, v);
        }
        std::fs::create_dir_all(r.dir.join("m")).unwrap();
        r.write("m/main.tf", MODULE);
        let t = r.ok(&["init", "-backend=false", "-backend-config=key=other"]);
        assert!(
            t.contains("-backend-config is ignored with -backend=false"),
            "{t}"
        );
        assert!(
            t.contains("No state database was opened and nothing was imported (-backend=false)"),
            "{t}"
        );
        assert!(
            t.contains("hashicorp/random"),
            "the provider installed:\n{t}"
        );
        assert!(r.dir.join(".terraform/modules/modules.json").is_file());
        assert!(r.state.join("providers").is_dir());
        assert!(!r.state.join("oxid.db").exists());
        assert!(stub.requests().is_empty(), "{:?}", stub.requests());
        if let Some(schema) = r.env.iter().find(|(k, _)| k == "OXID_DATABASE_SCHEMA") {
            let url = r
                .env
                .iter()
                .find(|(k, _)| k == "OXID_DATABASE_URL")
                .unwrap();
            let found = project::pg_run(
                &url.1,
                None,
                &format!(
                    "SELECT schema_name FROM information_schema.schemata WHERE schema_name = '{}'",
                    schema.1
                ),
            )
            .unwrap();
            assert!(found.is_empty(), "no schema created: {found:?}");
        }
        // Validate, the preflight's other half.
        let t = r.ok(&["validate"]);
        assert!(
            t.contains("1 provider(s)"),
            "required_providers alone counts:\n{t}"
        );
    }
}

#[test]
fn plan_apply_and_destroy_need_init() {
    let base = tempfile::tempdir().unwrap();
    let r = Root::new(base.path(), "app", &config(&["a"]), false);
    for args in [
        &["plan"][..],
        &["apply", "-auto-approve"],
        &["destroy", "-auto-approve"],
        &["refresh"],
    ] {
        let t = r.fails(args);
        assert!(
            t.contains("No oxid state database here") && t.contains("run `oxid init` first"),
            "{args:?}:\n{t}"
        );
        assert!(!r.state.exists(), "{args:?} created {}", r.state.display());
    }
    let o = r.run(&["refresh", "-json"], &[]);
    let doc: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["error"]["code"], "not_initialized", "{doc}");
}

#[test]
fn validate_warns_of_lazy_refusals() {
    let base = tempfile::tempdir().unwrap();
    let r = Root::new(
        base.path(),
        "app",
        "output \"z\" {\n  value = base64gzip(\"x\")\n}\n",
        false,
    );
    let t = r.ok(&["validate"]);
    assert!(
        t.contains("Warning: output.z:") && t.contains("(refused at"),
        "{t}"
    );
    let o = r.run(&["validate", "-json"], &[]);
    assert_eq!(o.status.code(), Some(0), "{}", harness::text(&o));
    let doc: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["valid"], true, "{doc}");
    assert_eq!(doc["error_count"], 0, "{doc}");
    assert_eq!(doc["warning_count"], 1, "{doc}");
    assert_eq!(doc["diagnostics"][0]["severity"], "warning", "{doc}");
    assert!(
        doc["diagnostics"][0]["detail"]
            .as_str()
            .unwrap()
            .starts_with("output.z:"),
        "{doc}"
    );
    // A clean configuration: no warning.
    r.write("main.tf", &config(&["a"]));
    let o = r.run(&["validate", "-json"], &[]);
    let doc: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(doc["warning_count"], 0, "{doc}");
}

// ─── The hint (section 6) ───

/// An s3 stub: `default` at `app.tfstate` (or none), `stage` at `env:/stage/app.tfstate`, and
/// the listing of `env:/` (failing with `list_fails`).
fn s3_workspaces(default: Option<String>, stage: String, list_fails: bool) -> Stub {
    Stub::start(move |r| {
        let missing = || {
            (
                404,
                "application/xml",
                "<Error><Code>NoSuchKey</Code></Error>".to_string(),
            )
        };
        if r.path.starts_with("/bkt?") || r.path.starts_with("/bkt/?") {
            if list_fails {
                return (
                    500,
                    "application/xml",
                    "<Error><Code>InternalError</Code></Error>".into(),
                );
            }
            return (
                200,
                "application/xml",
                "<ListBucketResult><Name>bkt</Name><Prefix>env:/</Prefix><KeyCount>1</KeyCount><IsTruncated>false</IsTruncated><Contents><Key>env:/stage/app.tfstate</Key></Contents></ListBucketResult>".into(),
            );
        }
        match r.path.as_str() {
            p if p.starts_with("/bkt/app.tfstate") => match &default {
                Some(s) => (200, "application/json", s.clone()),
                None => missing(),
            },
            p if p.starts_with("/bkt/env%3A/stage/app.tfstate")
                || p.starts_with("/bkt/env:/stage/app.tfstate") =>
            {
                (200, "application/json", stage.clone())
            }
            _ => missing(),
        }
    })
}

fn s3_root(base: &std::path::Path, name: &str, url: &str) -> Root {
    let tf = format!(
        "terraform {{\n  backend \"s3\" {{\n    bucket = \"bkt\"\n    key = \"app.tfstate\"\n    region = \"eu-central-1\"\n    use_path_style = true\n    endpoints = {{ s3 = \"{url}\" }}\n  }}\n}}\n{}",
        config(&["a"])
    );
    let mut r = Root::new(base, name, &tf, false);
    for (k, v) in AWS {
        r.set(k, v);
    }
    r
}

const HINT: &str = "Terraform workspace \"stage\" has state too";

#[test]
fn the_hint_follows_a_read_of_the_backend() {
    let base = tempfile::tempdir().unwrap();
    let stage = tfstate(base.path(), &["a"], "stage");
    // A fresh import of `default` names `stage`; a re-init makes no request and no hint.
    let stub = s3_workspaces(
        Some(tfstate(base.path(), &["a"], "default")),
        stage.clone(),
        false,
    );
    let r = s3_root(base.path(), "app", &stub.url());
    let t = r.ok(&["init"]);
    assert_eq!(t.matches(HINT).count(), 1, "{t}");
    let before = stub.requests().len();
    let t = r.ok(&["init"]);
    assert!(!t.contains(HINT), "{t}");
    assert_eq!(stub.requests().len(), before, "a re-init reads nothing");
    // `stage` imported first: not named again by a fresh init of `default`.
    let r = s3_root(base.path(), "staged", &stub.url());
    harness::ok(r.run(
        &["init"],
        &[("TF_WORKSPACE", "stage"), ("OXID_WORKSPACE", "stage")],
    ));
    let t = r.ok(&["init"]);
    assert!(t.contains("Imported 1"), "{t}");
    assert!(!t.contains(HINT), "{t}");
    // `default` empty, `stage` holding state: the hint shows.
    let empty = s3_workspaces(None, stage.clone(), false);
    let r = s3_root(base.path(), "green", &empty.url());
    let t = r.ok(&["init"]);
    assert_eq!(t.matches(HINT).count(), 1, "{t}");
    // A listing that fails: one warning, init succeeds.
    let failing = s3_workspaces(None, stage, true);
    let r = s3_root(base.path(), "failing", &failing.url());
    let t = r.ok(&["init"]);
    assert_eq!(
        t.matches("could not list the s3 backend's other workspaces")
            .count(),
        1,
        "{t}"
    );
}
