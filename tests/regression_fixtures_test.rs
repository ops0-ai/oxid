//! Guards for fixes of the 0.10.0 to 0.11.3 changelogs that had no test (design 0010, M0.1);
//! `tests/fixtures/regressions.csv` maps each to its bullet. State-dependent ones run on SQLite
//! and, with `OXID_TEST_PG_URL`, in a PostgreSQL schema of their own.

#[path = "support/plan_modes.rs"]
mod support;

#[path = "common/stub.rs"]
mod stub;

#[allow(dead_code)]
mod common;

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use support::{ok, text, Db, Project};

/// `oxid` in `dir` with its state in `state`, on SQLite, with no ambient database or agent.
fn oxid_in(dir: &Path, state: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .args(["-c", ".", "-w", state.to_str().unwrap()])
        .args(args)
        .env("NO_COLOR", "1")
        .env("OXID_AGENT_DETECT", "0")
        .env("OXID_TEST_PLAIN_HTTP", "1")
        .env("GIT_CEILING_DIRECTORIES", dir.parent().unwrap())
        .env("AWS_ACCESS_KEY_ID", "AKIABASE")
        .env("AWS_SECRET_ACCESS_KEY", "base")
        .env("AWS_REGION", "eu-central-1")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("AWS_CONFIG_FILE", "/dev/null")
        .env("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
        .envs(env.iter().copied())
        .stdin(Stdio::null());
    for var in [
        "OXID_DATABASE_URL",
        "OXID_DATABASE_SCHEMA",
        "OXID_WORKSPACE",
        "TF_WORKSPACE",
        "OXID_AGENT_ID",
        "OXID_STATE_ENCRYPTION_KEY",
        "OXID_TEST_FAULT",
        "CLAUDECODE",
        "AI_AGENT",
    ]
    .iter()
    // `apply -take-over` of an s3 state on SQLite is refused under CI (design 0009, 4.6).
    .chain(common::CI_VARS)
    {
        if !env.iter().any(|(k, _)| k == var) {
            cmd.env_remove(var);
        }
    }
    cmd.output().unwrap()
}

/// The environment that puts oxid's state in `db`.
fn db_env(db: &Db) -> Vec<(&'static str, &str)> {
    match db {
        Db::Sqlite => Vec::new(),
        #[cfg(feature = "postgres")]
        Db::Pg { url, schema } => vec![
            ("OXID_DATABASE_URL", url.as_str()),
            ("OXID_DATABASE_SCHEMA", schema.as_str()),
        ],
    }
}

/// Another database of `db`'s kind (a second PostgreSQL schema), for a second root.
fn another(db: &Db) -> Db {
    match db {
        Db::Sqlite => Db::Sqlite,
        #[cfg(feature = "postgres")]
        Db::Pg { .. } => Db::pg().unwrap(),
    }
}

fn mkdir(root: &Path, name: &str, files: &[(&str, &str)]) -> PathBuf {
    let dir = root.join(name);
    std::fs::create_dir_all(&dir).unwrap();
    for (file, content) in files {
        std::fs::write(dir.join(file), content).unwrap();
    }
    dir
}

/// 0.10.0: a registry's download response may give URLs relative to the request, as OpenTofu
/// reads them.
#[tokio::test]
async fn registry_download_urls_resolve_against_the_request() {
    let registry = stub::Stub::start(|_| {
        let body = serde_json::json!({
            "os": "linux", "arch": "amd64", "filename": "p.zip", "shasum": "00",
            "protocols": ["5.0"],
            "download_url": "p.zip",
            "shasums_url": "/sums/SHA256SUMS",
            "shasums_signature_url": "../SHA256SUMS.sig",
        });
        (200, "application/json", body.to_string())
    });
    let client = oxid::provider::registry::RegistryClient::with_base_url(&registry.url());
    let source = client
        .get_download_info("acme", "thing", "1.0.0")
        .await
        .unwrap();
    let (os, arch) = oxid::provider::registry::detect_platform();
    let request = format!(
        "{}/v1/providers/acme/thing/1.0.0/download/{os}/{arch}",
        registry.url()
    );
    assert_eq!(registry.requests()[0].path, request[registry.url().len()..]);
    let dir = request.rsplit_once('/').unwrap().0;
    assert_eq!(source.download_url, format!("{dir}/p.zip"));
    assert_eq!(
        source.shasums_url,
        format!("{}/sums/SHA256SUMS", registry.url())
    );
    assert_eq!(
        source.shasums_signature_url,
        format!("{}/SHA256SUMS.sig", dir.rsplit_once('/').unwrap().0)
    );
}

const OUTPUT: &str = r#"
resource "terraform_data" "t" { input = "x" }
output "o" { value = "VALUE" }
"#;

/// 0.11.0: an apply that changes nothing does not rewrite unchanged outputs (each output
/// write moves the serial); one that changes only outputs saves them in an `apply` run.
fn outputs_only_written_when_they_change(db: &Db) {
    let p = Project::new(db, &OUTPUT.replace("VALUE", "one"));
    p.apply();
    let serial = || p.query("SELECT CAST(serial AS TEXT) FROM workspaces WHERE name = 'default'");
    let applies = || p.query("SELECT CAST(count(*) AS TEXT) FROM runs WHERE operation = 'apply'");
    let first = serial();
    p.apply();
    assert_eq!(serial(), first, "a no-op apply wrote");

    p.write(&OUTPUT.replace("VALUE", "two"));
    let runs = applies();
    p.apply();
    assert_ne!(serial(), first);
    let value = p.query("SELECT output_value FROM resource_outputs WHERE output_name = 'o'");
    assert!(value[0].contains("two"), "{value:?}");
    let now: u64 = applies()[0].parse().unwrap();
    assert_eq!(
        now,
        runs[0].parse::<u64>().unwrap() + 1,
        "not saved in an apply run"
    );
}
both!(
    outputs_only_written_when_they_change,
    outputs_only_written_when_they_change_sqlite,
    outputs_only_written_when_they_change_postgres
);

/// 0.11.0: a plain `init` after one given `-backend-config` is not refused "backend settings
/// changed", and `import tfstate` with no path reads the backend `-backend-config` names.
fn plain_init_after_backend_config_and_import_takes_it(db: &Db) {
    let root = tempfile::tempdir().unwrap();
    let resource = "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\n";
    let scratch = mkdir(root.path(), "scratch", &[("main.tf", resource)]);
    let s = scratch.join(".oxid");
    ok(oxid_in(&scratch, &s, &["init"], &[]));
    ok(oxid_in(&scratch, &s, &["apply", "-auto-approve"], &[]));
    let tfstate = root.path().join("other.tfstate");
    let to = tfstate.to_str().unwrap();
    ok(oxid_in(&scratch, &s, &["state", "export", "-out", to], &[]));

    let local = format!("terraform {{\n  backend \"local\" {{}}\n}}\n{resource}");
    let path = format!("-backend-config=path={to}");
    let (db_b, ea) = (another(db), db_env(db));
    let eb = db_env(&db_b);
    let a = mkdir(root.path(), "a", &[("main.tf", &local)]);
    let sa = a.join(".oxid");
    ok(oxid_in(&a, &sa, &["init", &path], &ea));
    let t = ok(oxid_in(&a, &sa, &["init"], &ea));
    assert!(!t.contains("backend settings changed"), "{t}");
    let o = oxid_in(&a, &sa, &["plan", "-detailed-exitcode"], &ea);
    assert_eq!(o.status.code(), Some(0), "{}", text(&o));

    let b = mkdir(root.path(), "b", &[("main.tf", &local)]);
    let sb = b.join(".oxid");
    ok(oxid_in(&b, &sb, &["import", "tfstate", &path], &eb));
    let t = oxid_in(&b, &sb, &["state", "list"], &eb);
    assert!(ok(t).contains("terraform_data.a"));
}
both!(
    plain_init_after_backend_config_and_import_takes_it,
    plain_init_after_backend_config_and_import_takes_it_sqlite,
    plain_init_after_backend_config_and_import_takes_it_postgres
);

/// 0.11.0: `state export` without the plan's variables uses the stored sensitive marks, with
/// a warning, instead of refusing.
fn export_without_the_plans_variables_warns(db: &Db) {
    let p = Project::new(
        db,
        "variable \"v\" {}\nresource \"terraform_data\" \"t\" { input = var.v }\n",
    );
    ok(p.run(&["apply", "-auto-approve", "-var", "v=x"]));
    let o = p.run(&["state", "export"]);
    let t = ok(o.clone());
    assert!(t.contains("sensitive marks are the stored ones"), "{t}");
    let state: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(state["resources"][0]["type"], "terraform_data", "{state:#}");
}
both!(
    export_without_the_plans_variables_warns,
    export_without_the_plans_variables_warns_sqlite,
    export_without_the_plans_variables_warns_postgres
);

/// 0.11.2 (#86): plan JSON's `configuration` lists the data source a `check` block scopes.
fn check_scoped_data_source_in_the_configuration(db: &Db) {
    let p = Project::new(
        db,
        r#"
terraform {
  required_providers {
    local = { source = "hashicorp/local", version = "2.5.3" }
  }
}
resource "terraform_data" "t" { input = "x" }
check "scoped" {
  data "local_file" "f" { filename = "${path.module}/f.txt" }
  assert {
    condition     = data.local_file.f.content == "hi"
    error_message = "content is not hi"
  }
}
"#,
    );
    p.write_file("f.txt", "hi");
    let json = p.plan_json(&[]);
    let resources = json["configuration"]["root_module"]["resources"]
        .as_array()
        .unwrap_or_else(|| panic!("{json:#}"));
    let data = resources
        .iter()
        .find(|r| r["address"] == "data.local_file.f")
        .unwrap_or_else(|| panic!("no data.local_file.f: {:#}", json["configuration"]));
    assert_eq!(data["mode"], "data");
}
both!(
    check_scoped_data_source_in_the_configuration,
    check_scoped_data_source_in_the_configuration_sqlite,
    check_scoped_data_source_in_the_configuration_postgres
);

/// 0.11.2 (#165): a cached provider schema another user may write is not used.
#[cfg(unix)]
#[test]
fn a_schema_cache_others_may_write_is_ignored() {
    use std::os::unix::fs::PermissionsExt;
    fn caches(dir: &Path, out: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                caches(&path, out);
            } else if path
                .file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with(".oxid-schema-"))
            {
                out.push(path);
            }
        }
    }
    let p = Project::new(
        &Db::Sqlite,
        r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
  }
}
resource "null_resource" "n" {}
"#,
    );
    ok(p.run(&["plan"]));
    let mut found = Vec::new();
    caches(p.path(), &mut found);
    assert!(!found.is_empty(), "no schema cache written");
    let debug = |p: &Project| ok(p.cmd(&["plan"]).env("TF_LOG", "DEBUG").output().unwrap());
    let t = debug(&p);
    assert!(t.contains("Loaded provider schema from"), "{t}");
    for f in &found {
        std::fs::set_permissions(f, std::fs::Permissions::from_mode(0o666)).unwrap();
    }
    let t = debug(&p);
    assert!(t.contains("is not private to this user, ignoring"), "{t}");
    assert!(!t.contains("Loaded provider schema from"), "{t}");
}

/// 0.11.3 (#194): `destroy` reads `terraform_remote_state` outputs from oxid's copy, as plan
/// and apply do, with no request to the backend the producer was imported from.
fn destroy_reads_remote_state_from_oxid(db: &Db) {
    use std::sync::atomic::{AtomicBool, Ordering};
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    let resource = "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\n";
    let scratch = mkdir(
        root.path(),
        "scratch",
        &[(
            "main.tf",
            &format!("{resource}output \"v\" {{\n  value = \"one\"\n}}\n"),
        )],
    );
    let s = scratch.join(".oxid");
    ok(oxid_in(&scratch, &s, &["init"], &[]));
    ok(oxid_in(&scratch, &s, &["apply", "-auto-approve"], &[]));
    let tfstate =
        String::from_utf8(oxid_in(&scratch, &s, &["state", "export"], &[]).stdout).unwrap();
    let up = std::sync::Arc::new(AtomicBool::new(true));
    let serving = std::sync::Arc::clone(&up);
    let s3 =
        stub::Stub::start(
            move |r| match serving.load(Ordering::SeqCst) && r.method == "GET" {
                true if r.path.starts_with("/bkt/net.tfstate") => {
                    (200, "application/json", tfstate.clone())
                }
                true => (
                    404,
                    "application/xml",
                    "<Error><Code>NoSuchKey</Code></Error>".into(),
                ),
                false => (
                    503,
                    "application/xml",
                    "<Error><Code>SlowDown</Code></Error>".into(),
                ),
            },
        );
    let settings = format!(
        "bucket = \"bkt\"\n    key = \"net.tfstate\"\n    region = \"eu-central-1\"\n    use_path_style = true\n    endpoints = {{ s3 = \"{}\" }}",
        s3.url()
    );
    let net = mkdir(
        root.path(),
        "net",
        &[(
            "main.tf",
            &format!(
                "terraform {{\n  backend \"s3\" {{\n    {settings}\n  }}\n}}\n{resource}output \"v\" {{\n  value = \"two\"\n}}\n"
            ),
        )],
    );
    let producer = db_env(db);
    ok(oxid_in(&net, &state, &["init"], &producer));
    ok(oxid_in(
        &net,
        &state,
        &["apply", "-auto-approve", "-take-over"],
        &producer,
    ));
    let app = mkdir(
        root.path(),
        "app",
        &[(
            "main.tf",
            &format!(
                "data \"terraform_remote_state\" \"n\" {{\n  backend = \"s3\"\n  config = {{\n    {settings}\n  }}\n}}\nresource \"terraform_data\" \"c\" {{\n  input = data.terraform_remote_state.n.outputs.v\n}}\n"
            ),
        )],
    );
    let mut consumer = db_env(db);
    consumer.push(("OXID_WORKSPACE", "app"));
    ok(oxid_in(&app, &state, &["init"], &consumer));
    up.store(false, Ordering::SeqCst);
    let before = s3.requests().len();
    ok(oxid_in(
        &app,
        &state,
        &["apply", "-auto-approve"],
        &consumer,
    ));
    // The endpoint answers 503 now: a read of it would fail the destroy.
    ok(oxid_in(
        &app,
        &state,
        &["destroy", "-auto-approve"],
        &consumer,
    ));
    assert_eq!(s3.requests().len(), before, "the s3 endpoint was asked");
}
both!(
    destroy_reads_remote_state_from_oxid,
    destroy_reads_remote_state_from_oxid_sqlite,
    destroy_reads_remote_state_from_oxid_postgres
);
