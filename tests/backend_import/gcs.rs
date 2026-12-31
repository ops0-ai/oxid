//! The gcs reader against a local stub (design 0008, 5.2.2): the
//! `<prefix>/<workspace>.tfstate` layout through `storage_custom_endpoint`, a bearer token
//! from `access_token`, 403 refused, a missing object no state and a missing bucket an error.

use crate::harness::*;

#[test]
fn gcs_prefix_layout_and_token() {
    let root = tempfile::tempdir().unwrap();
    let (default, stage) = (
        tfstate(root.path(), &["a"], "default"),
        tfstate(root.path(), &["a"], "stage"),
    );
    let default = std::sync::Arc::new(std::sync::Mutex::new(default));
    let served = std::sync::Arc::clone(&default);
    let stub = Stub::start(move |r| {
        if r.header("authorization") != Some("Bearer gtok") {
            return (403, "application/json", "{}".into());
        }
        match r.path.as_str() {
            "/storage/v1/b/bkt/o/envs%2Fapp%2Fdefault.tfstate?alt=media" => {
                (200, "application/json", served.lock().unwrap().clone())
            }
            "/storage/v1/b/bkt/o/envs%2Fapp%2Fstage.tfstate?alt=media" => {
                (200, "application/json", stage.clone())
            }
            // As GCS answers an object role: no bucket metadata (storage.buckets.get).
            p if !p.contains("/o") => (403, "application/json", "{}".into()),
            p if p.starts_with("/storage/v1/b/gone/") => (
                404,
                "application/json",
                r#"{"error":{"code":404,"message":"The specified bucket does not exist.","errors":[{"message":"The specified bucket does not exist.","domain":"global","reason":"notFound"}]}}"#.into(),
            ),
            // A 404 that does not say the object is missing: failed closed.
            p if p.starts_with("/storage/v1/b/empty/") => (404, "text/plain", String::new()),
            p if p.starts_with("/storage/v1/b/brace/") => (404, "application/json", "{}".into()),
            p if p.ends_with("alt=media") => (
                404,
                "text/html; charset=UTF-8",
                "No such object: bkt/none/default.tfstate".into(),
            ),
            _ => (404, "application/json", "{}".into()),
        }
    });
    let at = |bucket: &str, prefix: &str, token: &str| {
        format!(
            "terraform {{\n  backend \"gcs\" {{\n    bucket = \"{bucket}\"\n    prefix = \"{prefix}\"\n    access_token = \"{token}\"\n    storage_custom_endpoint = \"{}/storage/v1/\"\n  }}\n}}\n{}",
            stub.url(),
            config(&["a"])
        )
    };
    let backend = |token: &str| at("bkt", "envs/app", token);
    let (dir, state) = project(root.path(), "app", &backend("gtok"));
    let t = ok(oxid(&dir, &state, &["init"], &[]));
    assert!(t.contains("gs://bkt/envs/app/default.tfstate"), "{t}");
    mirror_flow(&dir, &state, &[], || {
        let mut d = default.lock().unwrap();
        *d = bumped(&d);
    });
    no_changes(&dir, &state, &[]);
    let stage_env = [("TF_WORKSPACE", "stage")];
    let t = ok(oxid(&dir, &state, &["init"], &stage_env));
    assert!(t.contains("envs/app/stage.tfstate"), "{t}");
    no_changes(&dir, &state, &stage_env);
    // A token without access: refused, nothing created.
    let (dir2, state2) = project(root.path(), "app2", &backend("other"));
    let t = fails(oxid(&dir2, &state2, &["init"], &[]));
    assert!(t.contains("403"), "{t}");
    assert!(!state2.join("oxid.db").exists());
    // No object in the bucket: no state yet. No bucket: refused, nothing created (before, read
    // as no state, and a new workspace oxid owned).
    let (dir3, state3) = project(root.path(), "app3", &at("bkt", "none", "gtok"));
    let t = ok(oxid(&dir3, &state3, &["init"], &[]));
    assert!(t.contains("No Terraform state"), "{t}");
    let (dir4, state4) = project(root.path(), "app4", &at("gone", "x", "gtok"));
    let t = fails(oxid(&dir4, &state4, &["init"], &[]));
    assert!(t.contains("bucket \"gone\" does not exist"), "{t}");
    assert!(!state4.join("oxid.db").exists());
    for bucket in ["empty", "brace"] {
        let (dir5, state5) = project(
            root.path(),
            &format!("app-{bucket}"),
            &at(bucket, "x", "gtok"),
        );
        let t = fails(oxid(&dir5, &state5, &["init"], &[]));
        assert!(
            t.contains("404") && t.contains("without saying the object is missing"),
            "{t}"
        );
        assert!(!state5.join("oxid.db").exists());
    }
}

/// #201 (design 0010, M8.3): a first `init` against gcs whose Google token endpoint never
/// answers ends at the reader deadline, naming the backend, with nothing created; one whose
/// workspace listing never answers still imports and finishes with a warning.
#[test]
fn gcs_first_init_stalls_end_at_a_deadline() {
    let root = tempfile::tempdir().unwrap();
    let state_json = tfstate(root.path(), &["a"], "default");
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let token_uri = format!("http://{}/token", silent.local_addr().unwrap());
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for s in silent.incoming().flatten() {
            held.push(s);
        }
    });
    let stub = Stub::start(move |r| match r.path.as_str() {
        p if p.ends_with("alt=media") => (200, "application/json", state_json.clone()),
        // The workspace listing (`hint_other_workspaces`) stalls.
        _ => {
            std::thread::sleep(std::time::Duration::from_secs(120));
            (500, "text/plain", String::new())
        }
    });
    let backend = |creds: &str| {
        format!(
            "terraform {{\n  backend \"gcs\" {{\n    bucket = \"bkt\"\n    prefix = \"app\"\n{creds}    storage_custom_endpoint = \"{}/storage/v1/\"\n  }}\n}}\n{}",
            stub.url(),
            config(&["a"])
        )
    };
    let deadline = [("OXID_TEST_READER_TIMEOUT_SECS", "2")];
    // gcloud's user credentials, refreshed at a token endpoint that never answers.
    let creds = root.path().join("adc.json");
    std::fs::write(
        &creds,
        serde_json::json!({
            "type": "authorized_user", "client_id": "c", "client_secret": "s",
            "refresh_token": "r", "token_uri": token_uri,
        })
        .to_string(),
    )
    .unwrap();
    // Forward slashes: a Windows path's backslashes are escapes in an HCL string.
    let creds = creds.display().to_string().replace('\\', "/");
    let setting = format!("    credentials = \"{creds}\"\n");
    let (dir, state) = project(root.path(), "stalled-token", &backend(&setting));
    let start = std::time::Instant::now();
    let t = fails(oxid(&dir, &state, &["init"], &deadline));
    assert!(start.elapsed() < std::time::Duration::from_secs(30), "{t}");
    assert!(t.contains("backend \"gcs\": no answer from"), "{t}");
    assert!(!state.join("oxid.db").exists());
    // The state reads; the listing after the import stalls: a warning, and init succeeds.
    let (dir, state) = project(
        root.path(),
        "stalled-listing",
        &backend("    access_token = \"gtok\"\n"),
    );
    let start = std::time::Instant::now();
    let t = ok(oxid(&dir, &state, &["init"], &deadline));
    assert!(start.elapsed() < std::time::Duration::from_secs(30), "{t}");
    assert!(t.contains("Imported 1"), "{t}");
    assert!(
        t.contains("could not list the gcs backend's other workspaces")
            && t.contains("no answer from"),
        "{t}"
    );
}
