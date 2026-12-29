//! Design 0010 (6), owned by track A: `oxid migration assess`: its report, statuses, bundle and
//! credential probes. Every report is checked against `src/migration/schema/assess-v1.json`;
//! static runs make no request and create no database, `-check-credentials` only metadata
//! calls (HEAD, HCP GET); no secret reaches the report, the output or the bundle.

mod common;
#[path = "common/stub.rs"]
mod stub;

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use oxid::state::backend::StateBackend;
use serde_json::Value;
use stub::Stub;

/// Values that must never be printed or bundled.
const ENV_CANARY: &str = "ENV-CANARY-0XID-41";
const VAR_CANARY: &str = "VAR-CANARY-0XID-42";
const STATE_CANARY: &str = "STATE-CANARY-0XID-43";
const HCP_PLAIN: &str = "HCP-PLAIN-0XID-44";
const HCP_SENSITIVE: &str = "HCP-SENSITIVE-0XID-45";
const TOKEN: &str = "tok-0XID-46-secret";

fn fixture(name: &str, into: &Path) -> PathBuf {
    let from = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/assess")
        .join(name);
    let dir = into.join(name);
    std::fs::create_dir_all(&dir).unwrap();
    for e in std::fs::read_dir(from).unwrap().flatten() {
        std::fs::copy(e.path(), dir.join(e.file_name())).unwrap();
    }
    dir
}

fn oxid(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env("OXID_AGENT_DETECT", "0")
        .env("OXID_TEST_PLAIN_HTTP", "1")
        .env("TF_CLI_CONFIG_FILE", "/dev/null")
        .env("AWS_CONFIG_FILE", "/dev/null")
        .env("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
        .env("AWS_EC2_METADATA_DISABLED", "true");
    for var in [
        "OXID_DATABASE_URL",
        "OXID_DATABASE_SCHEMA",
        "OXID_WORKSPACE",
        "TF_WORKSPACE",
        "TF_ENCRYPTION",
        "AWS_PROFILE",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_SESSION_TOKEN",
    ]
    .iter()
    .chain(common::CI_VARS)
    {
        cmd.env_remove(var);
    }
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd.output().unwrap()
}

/// The JSON report of `assess -json`, with the exit code; checked against the schema.
fn report(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> (i32, Value, Output) {
    let mut all = vec!["migration", "assess", "-json"];
    all.extend(args);
    let out = oxid(dir, &all, env);
    let doc: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "{e}: {}\n{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    });
    let schema: Value = serde_json::from_str(oxid::migration::report::ASSESS_SCHEMA).unwrap();
    conforms(&schema, &doc, "$");
    (out.status.code().unwrap(), doc, out)
}

/// A small JSON Schema check: `type` (one or a list), `required`, `properties`, `items`,
/// `enum` and `const`.
fn conforms(schema: &Value, v: &Value, at: &str) {
    let kind = match v {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(n) if n.is_i64() || n.is_u64() => "integer",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    };
    if let Some(t) = schema.get("type") {
        let types: Vec<&str> = match t {
            Value::String(s) => vec![s.as_str()],
            Value::Array(a) => a.iter().filter_map(|t| t.as_str()).collect(),
            _ => panic!("bad schema at {at}"),
        };
        assert!(types.contains(&kind), "{at}: {kind} is not {types:?}");
    }
    if let Some(e) = schema.get("enum").and_then(|e| e.as_array()) {
        assert!(e.contains(v), "{at}: {v} not in {e:?}");
    }
    if let Some(c) = schema.get("const") {
        assert_eq!(c, v, "{at}");
    }
    if let Value::Object(o) = v {
        for r in schema["required"].as_array().into_iter().flatten() {
            assert!(o.contains_key(r.as_str().unwrap()), "{at}: {r} missing");
        }
        for (k, s) in schema["properties"].as_object().into_iter().flatten() {
            if let Some(x) = o.get(k) {
                conforms(s, x, &format!("{at}.{k}"));
            }
        }
    }
    if let (Value::Array(a), Some(items)) = (v, schema.get("items")) {
        for (n, x) in a.iter().enumerate() {
            conforms(items, x, &format!("{at}[{n}]"));
        }
    }
}

fn codes(doc: &Value) -> Vec<String> {
    let mut out: Vec<String> = doc["workspaces"][0]["findings"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["code"].as_str().unwrap().to_string())
        .collect();
    out.sort();
    out
}

fn text(out: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

#[test]
fn fixtures_have_their_status_and_validate_against_the_schema() {
    let root = tempfile::tempdir().unwrap();
    for (name, exit, status, expected) in [
        ("ready", 0, "ready", vec![]),
        (
            "degraded",
            2,
            "degraded",
            vec!["lock_missing", "module_not_installed"],
        ),
        (
            "blocked",
            2,
            "blocked",
            vec!["encryption_unsupported", "lazy_refusal", "lock_unmet"],
        ),
    ] {
        let dir = fixture(name, root.path());
        let (code, doc, _) = report(&dir, &[], &[]);
        assert_eq!(code, exit, "{name}: {doc}");
        let ws = &doc["workspaces"][0];
        assert_eq!(ws["status"], status, "{name}: {doc}");
        assert_eq!(codes(&doc), expected, "{name}: {doc}");
        assert_eq!(doc["summary"][status], 1, "{name}");
        assert_eq!(doc["report_version"], 1);
        // Never a database, nothing written next to the configuration.
        assert!(!dir.join(".oxid").exists(), "{name}: .oxid created");
        // The text report: one line per workspace, then each finding.
        let out = oxid(&dir, &["migration", "assess"], &[]);
        let first = String::from_utf8_lossy(&out.stdout)
            .lines()
            .next()
            .unwrap()
            .to_string();
        assert!(first.starts_with(&format!("default  {status}")), "{first}");
    }
    let blocked = report(&fixture("blocked", root.path()), &[], &[]).1;
    let null = &blocked["workspaces"][0]["providers"][0];
    assert_eq!(null["lock"], "unmet");
    assert_eq!(null["locked"], "2.1.2");
    let enc = &blocked["workspaces"][0]["encryption"];
    assert_eq!(
        (&enc["method"], &enc["supported"]),
        (&Value::from("aes_cbc"), &Value::from(false))
    );
}

#[test]
fn an_unsupported_backend_is_blocked() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    std::fs::write(
        dir.join("main.tf"),
        "terraform {\n  backend \"consul\" {\n    path = \"x\"\n  }\n}\n",
    )
    .unwrap();
    let (code, doc, _) = report(dir, &[], &[]);
    assert_eq!(code, 2);
    assert_eq!(codes(&doc), vec!["backend_unsupported"], "{doc}");
}

fn s3_project(root: &Path, stub: &Stub) -> PathBuf {
    let dir = root.join("s3");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("main.tf"),
        format!(
            "terraform {{\n  backend \"s3\" {{\n    bucket = \"bkt\"\n    key = \"app.tfstate\"\n    \
             region = \"eu-central-1\"\n    use_path_style = true\n    endpoints = {{ s3 = \"{}\" }}\n  \
             }}\n}}\nvariable \"x\" {{\n  default = \"d\"\n}}\nresource \"terraform_data\" \"a\" {{\n  \
             input = var.x\n}}\n",
            stub.url()
        ),
    )
    .unwrap();
    // A state file the assessment never reads.
    std::fs::write(
        dir.join("terraform.tfstate"),
        format!("{{\"canary\":\"{STATE_CANARY}\"}}"),
    )
    .unwrap();
    dir
}

const AWS: [(&str, &str); 3] = [
    ("AWS_ACCESS_KEY_ID", "AKIAOXIDTEST"),
    ("AWS_SECRET_ACCESS_KEY", ENV_CANARY),
    ("TF_VAR_x", VAR_CANARY),
];

fn assert_no_canary(what: &str, text: &str) {
    for c in [
        ENV_CANARY,
        VAR_CANARY,
        STATE_CANARY,
        HCP_PLAIN,
        HCP_SENSITIVE,
        TOKEN,
    ] {
        assert!(!text.contains(c), "{c} in {what}: {text}");
    }
}

/// The bundle's files, by name, with their modes; the bundle itself is owner-only.
fn bundle(path: &Path) -> Vec<(String, u32, String)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "bundle mode");
    }
    let mut tar = tar::Archive::new(std::fs::File::open(path).unwrap());
    let mut out = Vec::new();
    for e in tar.entries().unwrap() {
        let mut e = e.unwrap();
        let name = e.path().unwrap().display().to_string();
        let mode = e.header().mode().unwrap();
        let mut body = String::new();
        std::io::Read::read_to_string(&mut e, &mut body).unwrap();
        out.push((name, mode, body));
    }
    out
}

#[test]
fn s3_static_makes_no_request_and_check_credentials_only_head() {
    let stub = Stub::start_with_headers(|r| match r.method.as_str() {
        "HEAD" => (
            200,
            "application/json",
            String::new(),
            vec![("etag".into(), "\"e1\"".into())],
        ),
        _ => (500, "text/plain", "NOT A METADATA CALL".into(), vec![]),
    });
    let root = tempfile::tempdir().unwrap();
    let dir = s3_project(root.path(), &stub);

    let (code, doc, out) = report(&dir, &[], &AWS);
    assert_eq!(code, 0, "{doc}");
    assert!(stub.requests().is_empty(), "static: {:?}", stub.requests());
    let backend = &doc["workspaces"][0]["backend"];
    assert_eq!(backend["label"], "s3://bkt/app.tfstate");
    assert_eq!(backend["credentials"], Value::Null);
    assert_no_canary("static output", &text(&out));

    let path = root.path().join("bundle.tar");
    let (code, doc, out) = report(
        &dir,
        &["-check-credentials", "-bundle", path.to_str().unwrap()],
        &AWS,
    );
    assert_eq!(code, 0, "{doc}");
    assert_eq!(doc["dynamic"], true);
    assert_eq!(doc["workspaces"][0]["backend"]["credentials"], "ready");
    let requests = stub.requests();
    assert!(!requests.is_empty());
    assert!(requests.iter().all(|r| r.method == "HEAD"), "{requests:?}");
    assert!(!dir.join(".oxid").exists(), ".oxid created");
    assert_no_canary("dynamic output", &text(&out));

    let files = bundle(&path);
    let names: Vec<&str> = files.iter().map(|(n, _, _)| n.as_str()).collect();
    assert_eq!(names, ["report.json", "versions.json", "log.txt"]);
    for (name, mode, body) in &files {
        assert_eq!(*mode, 0o600, "{name}");
        assert_no_canary(name, body);
    }
    let report_json: Value = serde_json::from_str(&files[0].2).unwrap();
    assert_eq!(report_json, doc);
    let versions: Value = serde_json::from_str(&files[1].2).unwrap();
    assert_eq!(versions["oxid"], doc["oxid_version"]);
    assert!(versions.get("opentofu").is_some());
    // The log is this run's, at debug level.
    assert!(files[2].2.contains("DEBUG"), "{}", files[2].2);
    // An existing bundle is never overwritten, and is refused before any check: no report.
    let again = oxid(
        &dir,
        &["migration", "assess", "-bundle", path.to_str().unwrap()],
        &AWS,
    );
    assert_eq!(again.status.code(), Some(1), "{}", text(&again));
    assert!(!text(&again).contains("default  "), "{}", text(&again));
    assert_eq!(bundle(&path).len(), 3);
}

/// An assessment that fails (exit 1) leaves no bundle behind.
#[test]
fn a_failed_assessment_leaves_no_bundle() {
    let root = tempfile::tempdir().unwrap();
    let dir = fixture("ready", root.path());
    let path = root.path().join("b.tar");
    let out = oxid(
        &dir,
        &["migration", "assess", "-bundle", path.to_str().unwrap()],
        &[("OXID_DATABASE_URL", "postgres://u:p@127.0.0.1:1/db")],
    );
    assert_eq!(out.status.code(), Some(1), "{}", text(&out));
    assert!(!path.exists());
}

/// A workspace name oxid cannot hold is a blocked finding, not a failure.
#[test]
fn an_odd_workspace_name_is_a_finding() {
    let root = tempfile::tempdir().unwrap();
    let dir = fixture("ready", root.path());
    let (code, doc, _) = report(&dir, &["-workspace", "a/b", "-workspace", "default"], &[]);
    assert_eq!(code, 2, "{doc}");
    let names: Vec<&str> = (doc["workspaces"].as_array().unwrap().iter())
        .map(|w| w["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["default", "a/b"]);
    assert_eq!(
        doc["workspaces"][1]["findings"][0]["code"],
        "workspace_name"
    );
    assert_eq!(doc["summary"]["blocked"], 1);
}

/// The http address's password and query values are masked in the bundle.
#[test]
fn url_credentials_are_masked_in_the_bundle() {
    let stub = Stub::start(|_| (200, "application/json", String::new()));
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("h");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("main.tf"),
        format!(
            "terraform {{\n  backend \"http\" {{\n    address = \"http://u:PASSWORD-0XID-47@127.0.0.1:{}/state?token=QTOKEN-0XID-48\"\n  }}\n}}\n",
            stub.port
        ),
    )
    .unwrap();
    let path = root.path().join("h.tar");
    let (code, doc, _) = report(
        &dir,
        &["-check-credentials", "-bundle", path.to_str().unwrap()],
        &[],
    );
    assert_eq!(code, 0, "{doc}");
    assert!(
        !doc.to_string().contains("PASSWORD-0XID-47")
            && !doc.to_string().contains("QTOKEN-0XID-48")
    );
    for (name, _, body) in bundle(&path) {
        assert!(!body.contains("PASSWORD-0XID-47"), "{name}: {body}");
        assert!(!body.contains("QTOKEN-0XID-48"), "{name}: {body}");
    }
}

#[test]
fn denied_credentials_block() {
    let stub = Stub::start(|_| (403, "application/xml", String::new()));
    let root = tempfile::tempdir().unwrap();
    let dir = s3_project(root.path(), &stub);
    let (code, doc, _) = report(&dir, &["-check-credentials"], &AWS);
    assert_eq!(code, 2);
    assert_eq!(doc["workspaces"][0]["status"], "blocked", "{doc}");
    assert_eq!(doc["workspaces"][0]["backend"]["credentials"], "denied");
    assert_eq!(codes(&doc), vec!["credentials_denied"]);
    assert!(stub.requests().iter().all(|r| r.method == "HEAD"));
}

#[test]
fn http_backend_probe_is_head_only() {
    let stub = Stub::start(|r| match r.method.as_str() {
        "HEAD" => (200, "application/json", String::new()),
        _ => (500, "text/plain", "NOT A METADATA CALL".into()),
    });
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    std::fs::write(
        dir.join("main.tf"),
        format!(
            "terraform {{\n  backend \"http\" {{\n    address = \"{}/state/app\"\n  }}\n}}\n",
            stub.url()
        ),
    )
    .unwrap();
    let (code, doc, _) = report(dir, &[], &[]);
    assert_eq!(code, 0, "{doc}");
    assert!(stub.requests().is_empty());
    let (code, doc, _) = report(dir, &["-check-credentials"], &[]);
    assert_eq!(code, 0, "{doc}");
    assert_eq!(doc["workspaces"][0]["backend"]["credentials"], "ready");
    let requests = stub.requests();
    assert_eq!(requests.len(), 1, "{requests:?}");
    assert_eq!(requests[0].method, "HEAD");
}

fn hcp_mock() -> Stub {
    Stub::start(|r| {
        if r.method != "GET" {
            return (405, "text/plain", "WRITE ATTEMPT".into());
        }
        if r.header("authorization") != Some(&format!("Bearer {TOKEN}")) {
            return (401, "application/json", "{}".into());
        }
        let api = "application/vnd.api+json";
        match r.path.split('?').next().unwrap_or("") {
            "/api/v2/organizations/org/workspaces/app" => (
                200,
                api,
                r#"{"data":{"id":"ws-1","attributes":{"name":"app","execution-mode":"remote"},"relationships":{}}}"#.into(),
            ),
            "/api/v2/workspaces/ws-1/vars" => (
                200,
                api,
                format!(
                    r#"{{"data":[{{"id":"v1","type":"vars","attributes":{{"key":"region","value":"{HCP_PLAIN}","category":"terraform","hcl":false,"sensitive":false}}}},{{"id":"v2","type":"vars","attributes":{{"key":"AWS_SECRET_ACCESS_KEY","value":"{HCP_SENSITIVE}","category":"env","hcl":false,"sensitive":true}}}}]}}"#
                ),
            ),
            "/api/v2/workspaces/ws-1/varsets" => (
                200,
                api,
                r#"{"data":[{"id":"vs-1","attributes":{"name":"shared"}}]}"#.into(),
            ),
            "/api/v2/workspaces/ws-1/run-triggers" => (
                200,
                api,
                r#"{"data":[{"id":"rt-1","attributes":{"sourceable-name":"network"}}]}"#.into(),
            ),
            _ => (404, "application/json", "{}".into()),
        }
    })
}

#[test]
fn hcp_dependencies_get_only_never_a_value() {
    let stub = hcp_mock();
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("hcp");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("main.tf"),
        format!(
            "terraform {{\n  backend \"remote\" {{\n    hostname = \"127.0.0.1:{}\"\n    \
             organization = \"org\"\n    workspaces {{\n      name = \"app\"\n    }}\n  }}\n}}\n",
            stub.port
        ),
    )
    .unwrap();
    let token = format!("token={TOKEN}");
    // Static: nothing read, said so.
    let (code, doc, out) = report(&dir, &["-backend-config", &token], &[]);
    assert_eq!(code, 2, "{doc}");
    assert_eq!(codes(&doc), vec!["hcp_unchecked"]);
    assert!(stub.requests().is_empty());
    assert_no_canary("static", &text(&out));

    let path = root.path().join("hcp.tar");
    let (code, doc, out) = report(
        &dir,
        &[
            "-backend-config",
            &token,
            "-check-credentials",
            "-bundle",
            path.to_str().unwrap(),
        ],
        &[],
    );
    assert_eq!(code, 2, "{doc}");
    let requests = stub.requests();
    assert!(requests.len() >= 4, "{requests:?}");
    assert!(requests.iter().all(|r| r.method == "GET"), "{requests:?}");
    let ws = &doc["workspaces"][0];
    assert_eq!(ws["backend"]["credentials"], "ready", "{doc}");
    assert_eq!(ws["backend"]["partial"], true);
    let hcp = &ws["hcp"];
    assert_eq!(hcp["execution_mode"], "remote");
    assert_eq!(hcp["variables"][0]["name"], "region");
    assert_eq!(hcp["variables"][1]["sensitive"], true);
    assert_eq!(hcp["variable_sets"], serde_json::json!(["shared"]));
    assert_eq!(hcp["run_triggers"], serde_json::json!(["network"]));
    assert_eq!(
        codes(&doc),
        vec![
            "hcp_execution_mode",
            "hcp_run_triggers",
            "hcp_variable_sets",
            "hcp_variables"
        ]
    );
    for f in ws["findings"].as_array().unwrap() {
        assert_eq!(f["severity"], "degraded");
        assert!(
            f["message"]
                .as_str()
                .unwrap()
                .contains("not migrated, move by hand"),
            "{f}"
        );
    }
    assert_no_canary("dynamic", &text(&out));
    for (name, _, body) in bundle(&path) {
        assert_no_canary(&name, &body);
    }
}

/// Import a one-resource state, so oxid holds workspace `default`.
fn import(dir: &Path, env: &[(&str, &str)]) {
    std::fs::write(
        dir.join("s.tfstate"),
        r#"{"version":4,"serial":1,"lineage":"l-assess","outputs":{},"resources":[{"mode":"managed","type":"terraform_data","name":"a","provider":"provider[\"terraform.io/builtin/terraform\"]","instances":[{"schema_version":0,"attributes":{"id":"x","input":null,"output":null,"triggers_replace":null},"sensitive_attributes":[]}]}]}"#,
    )
    .unwrap();
    let out = oxid(dir, &["import", "tfstate", "s.tfstate"], env);
    assert!(out.status.success(), "{}", text(&out));
}

/// The migration record and its event run, on a workspace oxid holds.
fn assessed_record(env: &[(&str, &str)]) {
    let root = tempfile::tempdir().unwrap();
    let dir = fixture("ready", root.path());
    // No workspace: no record, nothing created.
    let (code, doc, _) = report(&dir, &[], env);
    assert_eq!(code, 0, "{doc}");
    assert_eq!(doc["workspaces"][0]["record"], Value::Null);

    import(&dir, env);
    let (_, doc, _) = report(&dir, &[], env);
    let record = doc["workspaces"][0]["record"].clone();
    assert_eq!(record["state"], "assessed", "{doc}");
    // A second assess shows the same record.
    let (_, again, _) = report(&dir, &[], env);
    assert_eq!(again["workspaces"][0]["record"], record);
    // One event run, of operation plan, naming the record.
    let events = block_on(async {
        let db: Box<dyn StateBackend> = match env.iter().find(|(k, _)| *k == "OXID_DATABASE_URL") {
            None => Box::new(
                oxid::state::sqlite::SqliteBackend::open(
                    dir.join(".oxid/oxid.db").to_str().unwrap(),
                )
                .unwrap(),
            ),
            Some((_, url)) => {
                let schema = env
                    .iter()
                    .find(|(k, _)| *k == "OXID_DATABASE_SCHEMA")
                    .unwrap()
                    .1;
                Box::new(
                    oxid::state::postgres::PostgresBackend::connect_with(url, schema, false)
                        .await
                        .unwrap(),
                )
            }
        };
        let ws = db.get_workspace("default").await.unwrap().unwrap();
        db.provenance_runs(&ws.id, "migration_event", 10)
            .await
            .unwrap()
    });
    assert_eq!(events.len(), 1, "{events:?}");
    // The value at the key.
    let (run, event) = &events[0];
    assert_eq!(
        (run.operation.as_str(), run.status.as_str()),
        ("plan", "succeeded")
    );
    assert_eq!(event["id"], record["id"]);
    assert_eq!(event["to"], "assessed");
}

fn block_on<T>(f: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

#[test]
fn assessed_record_on_a_workspace_oxid_holds_sqlite() {
    assessed_record(&[]);
}

#[test]
fn assessed_record_on_a_workspace_oxid_holds_postgres() {
    let Some(url) = common::pg_url() else {
        return;
    };
    let schema = format!("assess_{}", std::process::id());
    let env = [
        ("OXID_DATABASE_URL", url.as_str()),
        ("OXID_DATABASE_SCHEMA", schema.as_str()),
    ];
    assessed_record(&env);
}
