//! The http reader against a local server (design 0008, 5.2.4):
//! GitLab's shape, basic auth, `TF_HTTP_*`, `-backend-config`, no workspaces.

use crate::harness::*;

/// A GitLab-style state server holding `state` at `/state/app`, for user `u` password `p`.
fn server(state: String) -> Stub {
    server_of(std::sync::Arc::new(std::sync::Mutex::new(state)))
}

/// [`server`] serving what `state` holds when asked.
fn server_of(state: std::sync::Arc<std::sync::Mutex<String>>) -> Stub {
    Stub::start(move |r| {
        let expected = "Basic dTpzM2NyM3QtcHc="; // u:s3cr3t-pw
        if r.header("authorization") != Some(expected) {
            return (401, "text/plain", "unauthorized".into());
        }
        match (r.method.as_str(), r.path.as_str()) {
            ("GET", "/state/app" | "/state/app?token=qs") => {
                (200, "application/json", state.lock().unwrap().clone())
            }
            ("GET", _) => (204, "text/plain", String::new()),
            _ => (405, "text/plain", "read only".into()),
        }
    })
}

#[test]
fn http_backend_with_tf_http_env() {
    let root = tempfile::tempdir().unwrap();
    let tf = format!(
        "terraform {{\n  backend \"http\" {{}}\n}}\n{}",
        config(&["a", "b"])
    );
    let (dir, state) = project(root.path(), "app", &tf);
    let object = std::sync::Arc::new(std::sync::Mutex::new(tfstate(
        root.path(),
        &["a", "b"],
        "default",
    )));
    let stub = server_of(std::sync::Arc::clone(&object));
    let address = format!("{}/state/app", stub.url());
    // A wrong password: refused naming the backend, and nothing created.
    let bad = [
        ("TF_HTTP_ADDRESS", address.as_str()),
        ("TF_HTTP_USERNAME", "u"),
        ("TF_HTTP_PASSWORD", "wrong"),
    ];
    let t = fails(oxid(&dir, &state, &["init"], &bad));
    assert!(t.contains("http") && t.contains("401"), "{t}");
    assert!(
        !state.join("oxid.db").exists(),
        "a failed read creates no database"
    );
    // GitLab CI's way: an empty block and TF_HTTP_*.
    let env = [
        ("TF_HTTP_ADDRESS", address.as_str()),
        ("TF_HTTP_USERNAME", "u"),
        ("TF_HTTP_PASSWORD", "s3cr3t-pw"),
    ];
    let t = ok(oxid(&dir, &state, &["init"], &env));
    assert!(t.contains("Imported 2"), "{t}");
    assert!(!t.contains("s3cr3t-pw"), "no password in the output:\n{t}");
    let runs = ok(oxid(
        &dir,
        &state,
        &["query", "SELECT provenance_json FROM runs", "-f", "json"],
        &env,
    ));
    assert!(
        runs.contains("state_source") && !runs.contains("s3cr3t-pw"),
        "{runs}"
    );
    mirror_flow(&dir, &state, &env, || {
        let mut o = object.lock().unwrap();
        *o = bumped(&o);
    });
    no_changes(&dir, &state, &env);
    assert!(
        stub.requests().iter().all(|r| r.method == "GET"),
        "read only: {:?}",
        stub.requests()
    );
    // No workspaces: TF_WORKSPACE refused; OXID_WORKSPACE chooses where the one state lands.
    let t = fails(oxid(
        &dir,
        &state,
        &["init"],
        &[env.as_slice(), &[("TF_WORKSPACE", "stage")]].concat(),
    ));
    assert!(t.contains("no workspaces"), "{t}");
    // OXID_WORKSPACE chooses where its one state lands (another database: the same state in
    // two workspaces of one database is refused).
    let other = root.path().join("other-state");
    let net = [env.as_slice(), &[("OXID_WORKSPACE", "net")]].concat();
    let t = ok(oxid(&dir, &other, &["init"], &net));
    assert!(t.contains("Imported 2"), "{t}");
    no_changes(&dir, &other, &net);
}

#[test]
fn http_backend_config_file() {
    let root = tempfile::tempdir().unwrap();
    let tf = format!(
        "terraform {{\n  backend \"http\" {{}}\n}}\n{}",
        config(&["a"])
    );
    let (dir, state) = project(root.path(), "app", &tf);
    let stub = server(tfstate(root.path(), &["a"], "default"));
    std::fs::write(
        dir.join("prod.hcl"),
        format!(
            "address  = \"{}/state/app?token=qs\"\nusername = \"u\"\n",
            stub.url()
        ),
    )
    .unwrap();
    let t = ok(oxid(
        &dir,
        &state,
        &[
            "init",
            "-backend-config=prod.hcl",
            "-backend-config=password=s3cr3t-pw",
        ],
        &[],
    ));
    assert!(t.contains("Imported 1"), "{t}");
    assert!(
        !t.contains("token=qs"),
        "the address is shown without its query:\n{t}"
    );
    no_changes(&dir, &state, &[]);
}
