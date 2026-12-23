//! The built-in `terraform_remote_state` data source, read from local state files as OpenTofu
//! 1.11.5 reads them (values compared with `tofu console` on the same files).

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
    let e = err(json!({"backend": "gcs", "config": {"bucket": "b"}})).await;
    assert!(e.contains("the gcs backend is not supported yet"), "{e}");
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
