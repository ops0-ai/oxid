//! The built-in `terraform_remote_state` data source, read from local state files as OpenTofu
//! 1.11.5 reads them (values compared with `tofu console` on the same files), from the other
//! readers, and from the oxid workspace that holds the state since its import (design 0009,
//! section 7).

use oxid::executor::builtin_provider::read;
use serde_json::{json, Value};

const STATE: &str = r#"{"version":4,"terraform_version":"1.11.5","serial":1,"lineage":"x","outputs":{
"l":{"value":[1,"a"],"type":["tuple",["number","string"]]},
"m":{"value":{"k":"v"},"type":["map","string"]},
"s":{"value":"hello","type":"string"},
"secret":{"value":"hunter2","type":"string","sensitive":true}},"resources":[]}"#;

/// The `outputs` attribute as written for a dynamic attribute: `[type, value]`.
fn outputs(state: &Value) -> (Value, Value) {
    let typed = state["outputs"]
        .as_object()
        .unwrap()
        .values()
        .next()
        .unwrap();
    (typed[0].clone(), typed[1].clone())
}

#[tokio::test]
async fn test_remote_state_reads_typed_outputs_over_defaults() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("p.tfstate");
    std::fs::write(&path, STATE).unwrap();
    let config = json!({
        "backend": "local",
        "config": {"path": path.to_str().unwrap()},
        "defaults": {"s": "default", "extra": 1},
    });
    let (state, marks) = read("terraform_remote_state", &config, None).await.unwrap();
    let (ty, value) = outputs(&state);
    assert_eq!(
        ty,
        json!(["object", {
            "extra": "number", "l": ["tuple", ["number", "string"]], "m": ["map", "string"],
            "s": "string", "secret": "string"
        }])
    );
    assert_eq!(
        value,
        json!({"extra": 1, "l": [1, "a"], "m": {"k": "v"}, "s": "hello", "secret": "hunter2"})
    );
    assert_eq!(state["backend"], "local");
    // As OpenTofu: a sensitive output is read unmarked, so a plain output may show it.
    assert!(marks.is_empty(), "{marks:?}");
}

#[tokio::test]
async fn test_remote_state_reads_the_workspace_state() {
    let dir = tempfile::tempdir().unwrap();
    let ws = dir.path().join("states/w2");
    std::fs::create_dir_all(&ws).unwrap();
    std::fs::write(
        ws.join("terraform.tfstate"),
        r#"{"version":4,"outputs":{"s":{"value":"from-w2","type":"string"}},"resources":[]}"#,
    )
    .unwrap();
    let config = json!({
        "backend": "local",
        "workspace": "w2",
        "config": {"workspace_dir": dir.path().join("states").to_str().unwrap()},
    });
    let (state, marks) = read("terraform_remote_state", &config, None).await.unwrap();
    assert_eq!(outputs(&state).1, json!({"s": "from-w2"}));
    assert!(marks.is_empty());
}

#[tokio::test]
async fn test_remote_state_refuses_missing_state_and_bad_config() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("none.tfstate");
    let err = |config: Value| async move {
        format!(
            "{:#}",
            read("terraform_remote_state", &config, None)
                .await
                .unwrap_err()
        )
    };
    let e = err(json!({"backend": "local", "config": {"path": missing.to_str().unwrap()}, "defaults": {"a": 1}})).await;
    assert!(e.contains("Unable to find remote state: No stored state was found for the given workspace in the given backend."), "{e}");
    let e = err(json!({"backend": "local", "config": {"pth": "x"}})).await;
    assert!(e.contains("unsupported attribute \"pth\""), "{e}");
    let e = err(json!({"backend": "local", "defaults": "x"})).await;
    assert!(
        e.contains("Defaults must be given in an object value."),
        "{e}"
    );
    let e = err(json!({"backend": "consul", "config": {"path": "p"}})).await;
    assert!(e.contains("the consul backend is not supported yet"), "{e}");
    let e = err(json!({"backend": "s3", "config": {"bucket": "b"}})).await;
    assert!(e.contains("\"key\" is required"), "{e}");
    let e =
        err(json!({"backend": "s3", "config": {"bucket": "b", "key": "k", "access_key": "AKID"}}))
            .await;
    assert!(
        e.contains("s3 backend setting \"access_key\" is not supported yet"),
        "{e}"
    );
    // A role is the s3 backend reader's, as for `init` (here: an STS that is not there).
    let e = err(json!({"backend": "s3", "config": {
        "bucket": "b", "key": "k", "region": "eu-central-1",
        "assume_role": {"role_arn": "arn:aws:iam::111122223333:role/r"},
        "endpoints": {"s3": "http://127.0.0.1:9", "sts": "http://127.0.0.1:9"},
    }}))
    .await;
    assert!(!e.contains("not supported"), "{e}");
}

/// L-11: a backend setting given as an expression is refused before anything is fetched (the
/// parser keeps its source text, which would name the wrong bucket or file).
#[tokio::test]
async fn test_fetch_refuses_non_literal_backend_settings() {
    use oxid::config::types::BackendConfig;
    use oxid::state::remote::fetch_remote_state;
    let s3 = BackendConfig::S3 {
        bucket: "local.b".into(),
        key: "k".into(),
        region: None,
        dynamodb_table: Some("var.t".into()),
        role_arn: Some("var.role".into()),
        endpoint: None,
        profile: None,
        assume_role: None,
        assume_role_with_web_identity: None,
        workspace_key_prefix: None,
        use_path_style: false,
        sts_endpoint: None,
        non_literal: vec!["dynamodb_table".into(), "bucket".into()],
    };
    // `dynamodb_table` is not used to read; `bucket` is, and is refused before the role is.
    let e = fetch_remote_state(&s3).await.unwrap_err().to_string();
    assert_eq!(
        e,
        "backend \"s3\": `bucket` reads `local.b`; oxid does not evaluate backend settings. \
         Import the state yourself: `tofu state pull | oxid import tfstate -`"
    );
    let local = BackendConfig::Local {
        path: Some("var.p".into()),
        non_literal: vec!["path".into()],
    };
    let e = fetch_remote_state(&local).await.unwrap_err().to_string();
    assert!(e.contains("backend \"local\": `path` reads `var.p`"), "{e}");
}

#[path = "common/stub.rs"]
mod stub;

#[allow(dead_code)] // only `CI_VARS`
mod common;

use oxid::executor::builtin_provider::{set_managed_states, set_output_reader, ManagedState};
use oxid::state::models::OutputValue;

/// A gcs source is read through the gcs reader (before 0.11.3: "not supported yet").
#[tokio::test]
async fn test_remote_state_reads_gcs() {
    std::env::set_var("OXID_TEST_PLAIN_HTTP", "1");
    let server = stub::Stub::start(|r| match r.path.as_str() {
        "/storage/v1/b/bkt/o/envs%2Fnet%2Fdefault.tfstate?alt=media"
            if r.header("authorization") == Some("Bearer gtok") =>
        {
            (200, "application/json", STATE.into())
        }
        _ => (404, "application/json", "{}".into()),
    });
    let config = json!({
        "backend": "gcs",
        "config": {
            "bucket": "bkt",
            "prefix": "envs/net",
            "access_token": "gtok",
            "storage_custom_endpoint": format!("{}/storage/v1/", server.url()),
        },
    });
    let (state, _) = read("terraform_remote_state", &config, None).await.unwrap();
    assert_eq!(outputs(&state).1["s"], "hello");
    assert_eq!(server.requests().len(), 1);
}

/// The tests that set the process-wide managed states and output reader run one at a time.
static GLOBALS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The outputs an oxid workspace holds, as `list_outputs` returns them.
fn row(name: &str, value: &str, ty: Option<&str>, sensitive: bool) -> OutputValue {
    OutputValue {
        id: name.into(),
        workspace_id: "ws".into(),
        module_path: String::new(),
        output_name: name.into(),
        output_value: value.into(),
        sensitive,
        output_type: ty.map(str::to_string),
        decrypt_error: None,
    }
}

/// The reader answers for workspace `net` only, with `rows`; every call is counted.
fn reader(rows: Vec<OutputValue>) -> std::sync::Arc<std::sync::atomic::AtomicUsize> {
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = std::sync::Arc::clone(&calls);
    set_output_reader(std::sync::Arc::new(move |name: String| {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let rows = rows.clone();
        Box::pin(async move {
            match name.as_str() {
                "net" => Ok(rows),
                other => anyhow::bail!("there is no oxid workspace \"{other}\""),
            }
        })
    }));
    calls
}

fn managed(
    workspace: &str,
    hash: Option<String>,
    lineage: Option<&str>,
    written: bool,
) -> ManagedState {
    ManagedState {
        workspace: workspace.into(),
        hash,
        lineage: lineage.map(str::to_string),
        written,
    }
}

/// An s3 source no listener answers (port 9): reading it fails.
fn s3_source() -> (Value, String) {
    let settings = json!({
        "bucket": "bkt", "key": "net.tfstate", "region": "eu-central-1",
        "use_path_style": true, "endpoints": {"s3": "http://127.0.0.1:9"},
    });
    let hash = oxid::state::source::settings_hash("s3", settings.as_object().unwrap(), "default");
    (json!({"backend": "s3", "config": settings}), hash)
}

/// A source an oxid workspace was imported from and has written since is read from oxid,
/// with no read of the backend: values and types from the stored outputs (`output_type`
/// when set), a sensitive one included, null ones left out as a state file leaves them.
#[tokio::test]
async fn test_remote_state_reads_the_oxid_workspace_written_since() {
    let _g = GLOBALS.lock().await;
    let (config, hash) = s3_source();
    set_managed_states(vec![managed("net", Some(hash), None, true)]);
    let calls = reader(vec![
        row("ids", r#"["a","b"]"#, Some(r#"["list","string"]"#), false),
        row("n", "3", None, false),
        row("secret", r#""hush""#, Some(r#""string""#), true),
        row("gone", "null", None, false),
    ]);
    let (state, _) = read(
        "terraform_remote_state",
        &config,
        Some("data.terraform_remote_state.net"),
    )
    .await
    .unwrap();
    let (ty, value) = outputs(&state);
    assert_eq!(
        ty,
        json!(["object", {"ids": ["list", "string"], "n": "number", "secret": "string"}])
    );
    assert_eq!(value, json!({"ids": ["a", "b"], "n": 3, "secret": "hush"}));
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
}

/// A sensitive output oxid cannot decrypt (the producer's key not given) refuses the read,
/// naming the producer; so does any reader error (mode `full` without the key).
#[tokio::test]
async fn test_remote_state_refuses_outputs_that_need_the_key() {
    let _g = GLOBALS.lock().await;
    let (config, hash) = s3_source();
    set_managed_states(vec![managed("net", Some(hash.clone()), None, true)]);
    let mut locked = row("secret", "", None, true);
    locked.decrypt_error = Some("cannot decrypt sensitive output \"secret\"".into());
    reader(vec![row("n", "1", None, false), locked]);
    let e = format!(
        "{:#}",
        read("terraform_remote_state", &config, None)
            .await
            .unwrap_err()
    );
    assert!(
        e.contains("reads oxid workspace \"net\", whose outputs need its key: cannot decrypt"),
        "{e}"
    );
    // The reader fails (as `list_outputs` does in mode `full` without the key).
    set_managed_states(vec![managed("other", Some(hash), None, true)]);
    let e = format!(
        "{:#}",
        read("terraform_remote_state", &config, None)
            .await
            .unwrap_err()
    );
    assert!(e.contains("reads oxid workspace \"other\""), "{e}");
}

/// Two owned workspaces imported from one state: which holds its outputs is not known.
#[tokio::test]
async fn test_remote_state_refuses_two_matching_workspaces() {
    let _g = GLOBALS.lock().await;
    let (config, hash) = s3_source();
    set_managed_states(vec![
        managed("net", Some(hash.clone()), None, true),
        managed("net-copy", Some(hash.clone()), None, true),
        // Not written since its import: not a candidate.
        managed("copy", Some(hash), None, false),
    ]);
    let calls = reader(Vec::new());
    let e = format!(
        "{:#}",
        read("terraform_remote_state", &config, None)
            .await
            .unwrap_err()
    );
    assert!(
        e.contains("oxid workspaces \"net\" and \"net-copy\" were each imported"),
        "{e}"
    );
    assert!(!e.contains("\"copy\""), "{e}");
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0);
}

/// A local source is matched by its file's lineage: written since, oxid's outputs; a copy
/// (not written since) or a mirror (not listed) reads the file as before.
#[tokio::test]
async fn test_remote_state_local_matched_by_lineage() {
    let _g = GLOBALS.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("net.tfstate");
    std::fs::write(
        &path,
        STATE.replace(r#""lineage":"x""#, r#""lineage":"net-lineage""#),
    )
    .unwrap();
    let config = json!({"backend": "local", "config": {"path": path.to_str().unwrap()}});
    let calls = reader(vec![row("s", r#""from-oxid""#, None, false)]);
    for (written, want) in [(false, "hello"), (true, "from-oxid")] {
        set_managed_states(vec![managed("net", None, Some("net-lineage"), written)]);
        let (state, _) = read("terraform_remote_state", &config, None).await.unwrap();
        assert_eq!(outputs(&state).1["s"], want, "written: {written}");
    }
    set_managed_states(Vec::new());
    let (state, _) = read("terraform_remote_state", &config, None).await.unwrap();
    assert_eq!(outputs(&state).1["s"], "hello");
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
}

// ─── Two roots on one database, through the CLI ───

/// The oxid binary in `dir` on the state directory `state`, with `env`.
fn oxid_in(
    dir: &std::path::Path,
    state: &std::path::Path,
    args: &[&str],
    env: &[(&str, String)],
) -> std::process::Output {
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_oxid"));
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
        .stdin(std::process::Stdio::null());
    for var in [
        "OXID_DATABASE_URL",
        "OXID_DATABASE_SCHEMA",
        "OXID_WORKSPACE",
        "TF_WORKSPACE",
        "OXID_AGENT_ID",
        "OXID_STATE_ENCRYPTION_KEY",
        "CLAUDECODE",
        "AI_AGENT",
        "AWS_PROFILE",
    ]
    .iter()
    // `apply -take-over` of an s3 state on SQLite is refused under CI (design 0009, 4.6).
    .chain(common::CI_VARS)
    {
        cmd.env_remove(var);
    }
    cmd.envs(env.iter().map(|(k, v)| (*k, v.as_str())));
    cmd.output().unwrap()
}

#[track_caller]
fn ran(o: std::process::Output, ok: bool) -> String {
    let t = format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    assert_eq!(o.status.success(), ok, "{t}");
    t
}

/// A PostgreSQL schema of the test's own, dropped when the test ends (also on a panic).
#[cfg(feature = "postgres")]
struct Schema {
    url: String,
    name: String,
}

#[cfg(feature = "postgres")]
impl Drop for Schema {
    fn drop(&mut self) {
        let (url, name) = (self.url.clone(), self.name.clone());
        let _ = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                use sqlx::Connection;
                if let Ok(mut c) = sqlx::PgConnection::connect(&url).await {
                    let drop = format!("DROP SCHEMA IF EXISTS {name} CASCADE");
                    let _ = sqlx::query(&drop).execute(&mut c).await;
                }
            });
        })
        .join();
    }
}

/// Root `net` imports its s3 state into workspace `default` and applies a new output value;
/// root `app` reads it with `terraform_remote_state` (two data sources) on the same database
/// while the s3 endpoint answers nothing: the new value, read from oxid, noted once, and no
/// request to the endpoint. On PostgreSQL, a sensitive output stored with the producer's key
/// refuses the consumer's plan without it, naming the producer.
fn consumer_reads_the_producer(db: &[(&str, String)], pg: bool) {
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    let mk = |name: &str, tf: &str| {
        let dir = root.path().join(name);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("main.tf"), tf).unwrap();
        dir
    };
    // The Terraform state, as `oxid state export` writes it.
    let resource = "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\n";
    let scratch = mk(
        "scratch",
        &format!("{resource}output \"v\" {{\n  value = \"one\"\n}}\n"),
    );
    let scratch_state = scratch.join(".oxid");
    ran(oxid_in(&scratch, &scratch_state, &["init"], &[]), true);
    ran(
        oxid_in(&scratch, &scratch_state, &["apply", "-auto-approve"], &[]),
        true,
    );
    let o = oxid_in(&scratch, &scratch_state, &["state", "export"], &[]);
    assert!(o.status.success());
    let tfstate = String::from_utf8(o.stdout).unwrap();
    let up = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let serving = std::sync::Arc::clone(&up);
    let s3 = stub::Stub::start(move |r| {
        match serving.load(std::sync::atomic::Ordering::SeqCst) && r.method == "GET" {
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
        }
    });
    let settings = format!(
        "bucket = \"bkt\"\n    key = \"net.tfstate\"\n    region = \"eu-central-1\"\n    use_path_style = true\n    endpoints = {{ s3 = \"{}\" }}",
        s3.url()
    );
    let secret = match pg {
        true => "output \"s\" {\n  value     = \"hush\"\n  sensitive = true\n}\n",
        false => "",
    };
    let net = mk(
        "net",
        &format!(
            "terraform {{\n  backend \"s3\" {{\n    {settings}\n  }}\n}}\n{resource}output \"v\" {{\n  value = \"two\"\n}}\n{secret}"
        ),
    );
    let key = ("OXID_STATE_ENCRYPTION_KEY", "producer-key".to_string());
    let producer: Vec<(&str, String)> = db.iter().cloned().chain(pg.then(|| key.clone())).collect();
    ran(oxid_in(&net, &state, &["init"], &producer), true);
    ran(
        oxid_in(
            &net,
            &state,
            &["apply", "-auto-approve", "-take-over"],
            &producer,
        ),
        true,
    );
    up.store(false, std::sync::atomic::Ordering::SeqCst);
    let before = s3.requests().len();
    let data = |n: &str| {
        format!(
            "data \"terraform_remote_state\" \"{n}\" {{\n  backend = \"s3\"\n  config = {{\n    {settings}\n  }}\n}}\noutput \"seen_{n}\" {{\n  value = data.terraform_remote_state.{n}.outputs.v\n}}\n"
        )
    };
    let app = mk("app", &format!("{}{}", data("a"), data("b")));
    let mut consumer: Vec<(&str, String)> = db.to_vec();
    consumer.push(("OXID_WORKSPACE", "app".into()));
    ran(oxid_in(&app, &state, &["init"], &consumer), true);
    if pg {
        let t = ran(oxid_in(&app, &state, &["plan"], &consumer), false);
        assert!(
            t.contains("reads oxid workspace \"default\", whose outputs need its key"),
            "{t}"
        );
        consumer.push(key);
    }
    let t = ran(oxid_in(&app, &state, &["plan"], &consumer), true);
    assert!(
        t.contains("seen_a = \"two\"") && t.contains("seen_b = \"two\""),
        "{t}"
    );
    assert_eq!(
        t.matches("outputs read from oxid workspace \"default\"")
            .count(),
        1,
        "{t}"
    );
    assert!(!t.contains("frozen"), "{t}");
    assert_eq!(s3.requests().len(), before, "the s3 endpoint was asked");
}

#[test]
fn test_consumer_reads_the_producer_sqlite() {
    consumer_reads_the_producer(&[], false);
}

#[cfg(feature = "postgres")]
#[test]
fn test_consumer_reads_the_producer_postgres() {
    let Ok(url) = std::env::var("OXID_TEST_PG_URL") else {
        let ci = std::env::var("CI").is_ok_and(|v| !v.is_empty() && v != "false");
        assert!(!ci, "OXID_TEST_PG_URL unset under CI");
        eprintln!("skipped: OXID_TEST_PG_URL unset");
        return;
    };
    let schema = Schema {
        url: url.clone(),
        name: format!("oxid_t_{}", uuid::Uuid::new_v4().simple()),
    };
    let db = [
        ("OXID_DATABASE_URL", url),
        ("OXID_DATABASE_SCHEMA", schema.name.clone()),
    ];
    consumer_reads_the_producer(&db, true);
}
