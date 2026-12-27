//! The remote and cloud readers against a local stub of the HCP Terraform API (design 0008,
//! 3.2 and 5.2.5): GET only, the token only on the configured host, the
//! execution-mode note; and the live auth check, GET only, with the owner's token (D9).

use crate::harness::*;

/// The HCP API paths a read needs, for organization `org`, workspace `ws` (execution mode
/// `mode`), token `tok`.
fn hcp(state: std::sync::Arc<std::sync::Mutex<String>>, mode: &'static str) -> Stub {
    let port = std::sync::Arc::new(std::sync::Mutex::new(0u16));
    let p2 = std::sync::Arc::clone(&port);
    let stub = Stub::start(move |r| {
        // The signed download URL names another host (`localhost`): it gets no token.
        let base = format!("http://localhost:{}", p2.lock().unwrap());
        if r.method != "GET" {
            return (405, "text/plain", "WRITE ATTEMPT".into());
        }
        if r.path == "/_archivist/state" {
            return (200, "application/json", state.lock().unwrap().clone());
        }
        if r.header("authorization") != Some("Bearer tok") {
            return (401, "application/json", "{}".into());
        }
        match r.path.as_str() {
            "/api/v2/organizations/org/workspaces/ws" => (
                200,
                "application/vnd.api+json",
                format!(
                    r#"{{"data":{{"id":"ws-1","attributes":{{"name":"ws","execution-mode":"{mode}"}}}}}}"#
                ),
            ),
            "/api/v2/workspaces/ws-1/current-state-version" => (
                200,
                "application/vnd.api+json",
                format!(
                    r#"{{"data":{{"id":"sv-1","attributes":{{"hosted-state-download-url":"{base}/_archivist/state"}}}}}}"#
                ),
            ),
            _ => (404, "application/json", "{}".into()),
        }
    });
    *port.lock().unwrap() = stub.port;
    stub
}

#[test]
fn cloud_block_reads_hcp_read_only() {
    let root = tempfile::tempdir().unwrap();
    let object = std::sync::Arc::new(std::sync::Mutex::new(tfstate(
        root.path(),
        &["a"],
        "default",
    )));
    let stub = hcp(std::sync::Arc::clone(&object), "remote");
    let host = format!("127.0.0.1:{}", stub.port);
    let tf = format!(
        "terraform {{\n  cloud {{\n    hostname     = \"{host}\"\n    organization = \"org\"\n    workspaces {{\n      name = \"ws\"\n    }}\n  }}\n}}\n{}",
        config(&["a"])
    );
    let (dir, state) = project(root.path(), "app", &tf);
    ok(oxid(&dir, &state, &["validate"], &[]));
    // A host with a port has no TF_TOKEN_ name: the token comes from the CLI configuration.
    let cfg = root.path().join("cli.tfrc");
    std::fs::write(
        &cfg,
        format!("credentials \"{host}\" {{\n  token = \"tok\"\n}}\n"),
    )
    .unwrap();
    let env = [("TF_CLI_CONFIG_FILE", cfg.to_str().unwrap())];
    let t = ok(oxid(&dir, &state, &["init"], &env));
    assert!(t.contains("Imported 1"), "{t}");
    assert!(
        t.contains("will not see oxid's changes"),
        "execution-mode note:\n{t}"
    );
    mirror_flow(&dir, &state, &env, || {
        let mut o = object.lock().unwrap();
        *o = bumped(&o);
    });
    no_changes(&dir, &state, &env);
    let requests = stub.requests();
    assert!(requests.iter().all(|r| r.method == "GET"), "{requests:?}");
    let download = (requests.iter())
        .find(|r| r.path == "/_archivist/state")
        .expect("the state was downloaded");
    assert_eq!(
        download.header("authorization"),
        None,
        "no token to another host"
    );
    assert!(
        (requests.iter())
            .filter(|r| r.path.starts_with("/api/"))
            .all(|r| r.header("authorization") == Some("Bearer tok")),
        "the token on the configured host only"
    );
    // Remote's `workspaces { prefix }` with TF_WORKSPACE, and a wrong token.
    let tf = format!(
        "terraform {{\n  backend \"remote\" {{\n    hostname     = \"{host}\"\n    organization = \"org\"\n    token        = \"nope\"\n    workspaces {{\n      prefix = \"w\"\n    }}\n  }}\n}}\n{}",
        config(&["a"])
    );
    let (dir2, state2) = project(root.path(), "app2", &tf);
    let t = fails(oxid(&dir2, &state2, &["init"], &[("TF_WORKSPACE", "s")]));
    assert!(t.contains("401"), "{t}");
    assert!(!state2.join("oxid.db").exists());
}

/// Live: a token read from the file, GET only, organization metadata only (the
/// token sees no workspaces). `cargo test -- --ignored remote_live`.
#[test]
#[ignore = "live HCP Terraform; needs ~/.config/oxid-test/hcp-token and OXID_TEST_HCP_ORG"]
fn remote_live_auth_and_discovery() {
    let Some(home) = std::env::var_os("HOME") else {
        return;
    };
    let file = std::path::Path::new(&home).join(".config/oxid-test/hcp-token");
    let Ok(token) = std::fs::read_to_string(&file) else {
        eprintln!("skipped: no {}", file.display());
        return;
    };
    let token = token.trim().to_string();
    let Ok(org) = std::env::var("OXID_TEST_HCP_ORG") else {
        eprintln!("skipped: OXID_TEST_HCP_ORG not set");
        return;
    };
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let client = reqwest::Client::new();
        // Discovery and the organizations the token sees: GET only, bodies not printed.
        let disco = client
            .get("https://app.terraform.io/.well-known/terraform.json")
            .send()
            .await
            .unwrap();
        assert!(disco.status().is_success());
        let orgs = client
            .get("https://app.terraform.io/api/v2/organizations")
            .bearer_auth(&token)
            .send()
            .await
            .unwrap();
        assert!(orgs.status().is_success(), "auth: {}", orgs.status());
        let body: serde_json::Value = orgs.json().await.unwrap();
        assert!(body["data"].is_array());
        // The reader's metadata step on a workspace the token cannot see: refused, not read.
        let mut settings = serde_json::Map::new();
        settings.insert("organization".into(), org.into());
        settings.insert("token".into(), token.clone().into());
        settings.insert(
            "workspaces".into(),
            serde_json::json!({ "name": "oxid-live-does-not-exist" }),
        );
        let e = oxid::state::backends::remote::metadata("cloud", &settings, "default")
            .await
            .unwrap_err();
        let text = format!("{e:#}");
        assert!(!text.contains(&token), "the token is never in an error");
        assert!(text.contains("not found") || text.contains("403"), "{text}");
    });
}
