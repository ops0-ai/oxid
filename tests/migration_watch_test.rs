//! Design 0010 (5.6, M4.2), owned by track M: the source watch after a cut-over from an s3
//! backend (a stub with ETags and version ids): only `HEAD` is sent, a Terraform write moves the
//! record to `source_written` and refuses writes, plan warns, status exits 2, an unreadable or
//! empty source warns and the write goes on, `retire` from `source_written` only once the
//! source is gone, and no credential in the record. SQLite, and PostgreSQL with
//! `OXID_TEST_PG_URL`.

mod common;
#[path = "backend_import/harness.rs"]
mod harness;
#[path = "common/project.rs"]
mod project;
#[path = "common/roots.rs"]
mod roots;

use std::sync::{Arc, Mutex};

use harness::{config, text, tfstate, Request, Stub};
use roots::*;
use serde_json::Value;

type HeadersResponse = (u16, &'static str, String, Vec<(String, String)>);

/// What the s3 stub serves at `/bkt/app.tfstate`: (etag, version id, body), or a status.
#[derive(Clone)]
enum Object {
    At(String, String, String),
    Status(u16),
}

fn s3_stub(object: Arc<Mutex<Object>>) -> Stub {
    Stub::start_with_headers(move |r: &Request| -> HeadersResponse {
        let o = object.lock().unwrap().clone();
        let ours = r.path.starts_with("/bkt/app.tfstate");
        match (o, r.method.as_str(), ours) {
            (Object::At(etag, vid, body), m, true) => {
                let mut h = vec![
                    ("ETag".to_string(), etag),
                    ("x-amz-version-id".to_string(), vid),
                ];
                match m {
                    "GET" => (200, "application/json", body, h),
                    "HEAD" => {
                        // The client reads no body for HEAD: close the connection.
                        h.push(("Connection".into(), "close".into()));
                        (200, "application/json", body, h)
                    }
                    _ => (403, "application/xml", String::new(), Vec::new()),
                }
            }
            (Object::Status(s), "HEAD", true) => (s, "application/xml", String::new(), Vec::new()),
            (Object::Status(s), _, true) => (
                s,
                "application/xml",
                "<Error><Code>NoSuchKey</Code></Error>".into(),
                Vec::new(),
            ),
            _ => (
                404,
                "application/xml",
                "<Error><Code>NoSuchKey</Code></Error>".into(),
                Vec::new(),
            ),
        }
    })
}

fn doc(r: &Root, args: &[&str]) -> (i32, Value) {
    let mut all = vec!["migration"];
    all.extend_from_slice(args);
    all.push("-json");
    let o = r.run(&all, &[]);
    let v = serde_json::from_slice(&o.stdout)
        .unwrap_or_else(|e| panic!("{args:?}: {e}:\n{}", text(&o)));
    (o.status.code().unwrap_or(-1), v)
}

fn state(r: &Root) -> String {
    let active = if r.is_pg() { "active" } else { "active = 1" };
    r.query(&format!(
        "SELECT state FROM migration_records WHERE {active}"
    ))
    .into_iter()
    .next()
    .unwrap_or_else(|| "none".into())
}

fn methods_since(stub: &Stub, from: usize) -> Vec<String> {
    stub.requests()[from..]
        .iter()
        .map(|r| r.method.clone())
        .collect()
}

fn watch(db: bool) {
    let base = tempfile::tempdir().unwrap();
    let body = tfstate(base.path(), &["a"], "default");
    let object = Arc::new(Mutex::new(Object::At(
        "\"e1\"".into(),
        "v1".into(),
        body.clone(),
    )));
    let stub = s3_stub(Arc::clone(&object));
    let backend = format!(
        "terraform {{\n  backend \"s3\" {{\n    bucket = \"bkt\"\n    key = \"app.tfstate\"\n    \
         region = \"eu-central-1\"\n    use_path_style = true\n    endpoints = {{ s3 = \"{}\" }}\n  \
         }}\n}}\n",
        stub.url()
    );
    let mut r = Root::new(
        base.path(),
        "s3",
        &format!("{backend}{}", config(&["a"])),
        db,
    );
    for (k, v) in AWS {
        r.set(k, v);
    }
    let tofu = common::require("tofu", "verify's reference").expect("tofu on PATH");
    r.set("OXID_REFERENCE_BIN", tofu.to_str().unwrap());
    r.set("TF_CLI_CONFIG_FILE", "/dev/null");
    r.set("CHECKPOINT_DISABLE", "1");
    r.set("OXID_SOURCE_WATCH_TIMEOUT", "2s");
    r.ok(&["init"]);
    doc(&r, &["assess"]);
    assert_eq!(doc(&r, &["verify"]).0, 0);
    assert_eq!(doc(&r, &["freeze", "-paused", "ci disabled"]).0, 0);
    let (code, v) = doc(&r, &["cutover"]);
    assert_eq!(code, 0, "{v}");
    assert_eq!(v["migration"]["fingerprint"]["version"]["version_id"], "v1");
    let stored = r.query("SELECT CAST(source_json AS TEXT) FROM migration_records");
    for secret in ["AKIABASE", "\"base\""] {
        assert!(!stored.iter().any(|s| s.contains(secret)), "{stored:?}");
    }

    // Each write reads the source's metadata only.
    let from = stub.requests().len();
    r.ok(&["apply", "-auto-approve"]);
    let sent = methods_since(&stub, from);
    assert!(
        !sent.is_empty() && sent.iter().all(|m| m == "HEAD"),
        "{sent:?}"
    );

    // A Terraform write: another version id.
    *object.lock().unwrap() = Object::At("\"e2\"".into(), "v2".into(), body.clone());
    let o = r.run(&["plan"], &[]);
    assert!(o.status.success(), "{}", text(&o));
    assert!(text(&o).contains("version id v2"), "{}", text(&o));
    assert_eq!(state(&r), "source_written");
    let t = r.fails(&["apply", "-auto-approve"]);
    assert!(t.contains("was written by Terraform or OpenTofu"), "{t}");
    let t = r.fails(&["taint", "terraform_data.a"]);
    assert!(t.contains("source_written"), "{t}");
    let (code, v) = doc(&r, &["status"]);
    assert_eq!(code, 2, "{v}");
    assert_eq!(v["watch"]["result"], "written");
    // A readable source in source_written is not retired.
    let (code, _) = doc(&r, &["retire", "-attest", "gone"]);
    assert_eq!(code, 1);
    // The same body at a new version: reconfirm takes it.
    assert_eq!(doc(&r, &["reconfirm"]).0, 0);
    assert_eq!(state(&r), "oxid_owned");

    // Unreadable (access denied): a warning, and the write goes on.
    *object.lock().unwrap() = Object::Status(403);
    let o = r.run(&["apply", "-auto-approve"], &[]);
    assert!(o.status.success(), "{}", text(&o));
    assert!(text(&o).contains("could not read"), "{}", text(&o));
    assert_eq!(state(&r), "oxid_owned");
    // Gone: source_gone, no edge.
    *object.lock().unwrap() = Object::Status(404);
    let o = r.run(&["apply", "-auto-approve"], &[]);
    assert!(text(&o).contains("source_gone"), "{}", text(&o));
    assert_eq!(state(&r), "oxid_owned");

    // Written, then gone: retire is allowed from source_written.
    *object.lock().unwrap() = Object::At("\"e3\"".into(), "v3".into(), body);
    r.fails(&["apply", "-auto-approve"]);
    assert_eq!(state(&r), "source_written");
    // Access denied proves nothing about the source: not retired.
    *object.lock().unwrap() = Object::Status(403);
    let (code, v) = doc(&r, &["retire", "-attest", "denied"]);
    assert_eq!(code, 1, "{v}");
    assert_eq!(state(&r), "source_written");
    *object.lock().unwrap() = Object::Status(404);
    let (code, v) = doc(&r, &["retire", "-attest", "bucket deleted\u{1b}[2J"]);
    assert_eq!(code, 0, "{v}");
    assert!(!v.to_string().contains('\u{1b}'), "{v}");
    let from = stub.requests().len();
    r.ok(&["apply", "-auto-approve"]);
    assert_eq!(
        stub.requests().len(),
        from,
        "a retired record reads no source"
    );
}

#[test]
fn s3_source_watch_after_cutover() {
    for db in dbs() {
        watch(db);
    }
}
