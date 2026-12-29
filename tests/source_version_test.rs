//! Design 0010, 5.6 and 6.1 (track R): each reader fills `Read.version` from the response it
//! already gets; `backends::version` sends only metadata calls (s3 `HEAD`, the gcs object's
//! metadata, azurerm `HEAD`, HCP's current state version) where the backend has one, within
//! the watch deadline; `backends::probe` never reads a state body. All against local stubs.

mod common;
#[path = "common/stub.rs"]
mod stub;

use std::net::TcpListener;
use std::sync::{Arc, Mutex, Once};
use std::time::{Duration, Instant};

use oxid::state::backends::{self, Probe, Settings};
use oxid::state::source::SourceVersion;
use stub::{HeadersResponse, Request, Stub};

const STATE: &str = r#"{"version":4,"terraform_version":"1.11.5","serial":7,"lineage":"lin-1","outputs":{},"resources":[]}"#;

/// The watch deadline every test here runs with (`OXID_SOURCE_WATCH_TIMEOUT`).
const WATCH_SECS: u64 = 2;

/// The environment every test of this file shares, set once: plain http to the stubs, static
/// AWS test credentials, the watch deadline.
fn env() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        for (k, v) in [
            ("OXID_TEST_PLAIN_HTTP", "1"),
            ("OXID_SOURCE_WATCH_TIMEOUT", "2s"),
            ("AWS_ACCESS_KEY_ID", "AKIAOXIDTEST"),
            ("AWS_SECRET_ACCESS_KEY", "test"),
            ("AWS_REGION", "eu-central-1"),
            ("AWS_EC2_METADATA_DISABLED", "true"),
            ("AWS_CONFIG_FILE", "/dev/null"),
            ("AWS_SHARED_CREDENTIALS_FILE", "/dev/null"),
        ] {
            std::env::set_var(k, v);
        }
        for k in [
            "TF_WORKSPACE",
            "AWS_PROFILE",
            "TF_HTTP_ADDRESS",
            "PG_CONN_STR",
        ] {
            std::env::remove_var(k);
        }
    });
}

fn settings(json: serde_json::Value) -> Settings {
    json.as_object().unwrap().clone()
}

fn block_on<T>(f: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

fn headers(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// The body's version: SHA-256, lineage and serial.
fn body_version(meta: SourceVersion) -> SourceVersion {
    SourceVersion {
        content_sha256: SourceVersion::of_body(STATE).content_sha256,
        lineage: Some("lin-1".into()),
        serial: Some(7),
        ..meta
    }
}

/// The methods and paths a stub was sent.
fn sent(stub: &Stub) -> Vec<String> {
    stub.requests()
        .iter()
        .map(|r| format!("{} {}", r.method, r.path))
        .collect()
}

/// A listener on 127.0.0.1 that accepts connections and never answers.
fn silent_listener() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for stream in listener.incoming().flatten() {
            held.push(stream);
        }
    });
    port
}

// ─── s3 ─────────────────────────────────────────────────────────────────────

fn s3_settings(url: &str) -> Settings {
    settings(serde_json::json!({
        "bucket": "bkt", "key": "app.tfstate", "region": "eu-central-1",
        "use_path_style": true, "endpoints": { "s3": url },
    }))
}

#[test]
fn s3_reads_etag_and_version_id_and_the_watch_sends_only_head() {
    env();
    let object = Arc::new(Mutex::new(Some(("\"e1\"", "v1"))));
    let served = Arc::clone(&object);
    let stub = Stub::start_with_headers(move |r: &Request| -> HeadersResponse {
        let Some((etag, vid)) = *served.lock().unwrap() else {
            return (
                404,
                "application/xml",
                match r.method.as_str() {
                    "HEAD" => String::new(),
                    _ => "<Error><Code>NoSuchKey</Code></Error>".into(),
                },
                Vec::new(),
            );
        };
        let h = headers(&[("ETag", etag), ("x-amz-version-id", vid)]);
        match (r.method.as_str(), r.path.starts_with("/bkt/app.tfstate")) {
            ("GET", true) => (200, "application/json", STATE.into(), h),
            ("HEAD", true) => (200, "application/json", String::new(), h),
            _ => (403, "application/xml", String::new(), Vec::new()),
        }
    });
    let s = s3_settings(&stub.url());
    let read = block_on(backends::read("s3", &s, "default")).unwrap();
    let meta = SourceVersion {
        etag: Some("\"e1\"".into()),
        version_id: Some("v1".into()),
        ..Default::default()
    };
    assert_eq!(read.version, Some(body_version(meta.clone())));
    let before = stub.requests().len();
    let v = block_on(backends::version("s3", &s, "default")).unwrap();
    assert_eq!(v, Some(meta));
    assert_eq!(
        block_on(backends::probe("s3", &s, "default")).unwrap(),
        Probe::Ready
    );
    let watch: Vec<String> = sent(&stub)[before..].to_vec();
    assert!(watch.iter().all(|r| r.starts_with("HEAD ")), "{watch:?}");
    // A Terraform write: another version id.
    *object.lock().unwrap() = Some(("\"e2\"", "v2"));
    let v = block_on(backends::version("s3", &s, "default"))
        .unwrap()
        .unwrap();
    assert_eq!(v.version_id.as_deref(), Some("v2"));
    // Gone: no state, and still ready for a probe (NotFound counts as ready).
    *object.lock().unwrap() = None;
    assert_eq!(
        block_on(backends::version("s3", &s, "default")).unwrap(),
        None
    );
    assert_eq!(
        block_on(backends::probe("s3", &s, "default")).unwrap(),
        Probe::Ready
    );
}

#[test]
fn s3_probe_denied_and_a_silent_endpoint_ends_at_the_watch_deadline() {
    env();
    let stub = Stub::start(|_| (403, "application/xml", String::new()));
    let s = s3_settings(&stub.url());
    assert!(
        matches!(block_on(backends::probe("s3", &s, "default")).unwrap(), Probe::Denied(m) if m.contains("403")),
    );
    let s = s3_settings(&format!("http://127.0.0.1:{}", silent_listener()));
    let start = Instant::now();
    let e = block_on(backends::version("s3", &s, "default")).unwrap_err();
    assert!(start.elapsed() < Duration::from_secs(WATCH_SECS + 5));
    assert!(format!("{e:#}").contains("no answer from"), "{e:#}");
    let start = Instant::now();
    let p = block_on(backends::probe("s3", &s, "default")).unwrap();
    assert!(start.elapsed() < Duration::from_secs(WATCH_SECS + 5));
    assert!(matches!(p, Probe::Unchecked(m) if m.contains("no answer from")));
}

// ─── gcs ────────────────────────────────────────────────────────────────────

fn gcs_settings(url: &str, token: &str) -> Settings {
    settings(serde_json::json!({
        "bucket": "bkt", "prefix": "app", "access_token": token,
        "storage_custom_endpoint": format!("{url}/storage/v1/"),
    }))
}

#[test]
fn gcs_reads_the_generation_and_the_watch_reads_metadata_only() {
    env();
    let stub = Stub::start_with_headers(|r: &Request| -> HeadersResponse {
        if r.header("authorization") != Some("Bearer gtok") {
            return (403, "application/json", "{}".into(), Vec::new());
        }
        match r.path.as_str() {
            "/storage/v1/b/bkt/o/app%2Fdefault.tfstate?alt=media" => (
                200,
                "application/json",
                STATE.into(),
                headers(&[("x-goog-generation", "1700000000000042")]),
            ),
            "/storage/v1/b/bkt/o/app%2Fdefault.tfstate?fields=generation" => (
                200,
                "application/json",
                r#"{"generation":"1700000000000042"}"#.into(),
                Vec::new(),
            ),
            _ => (
                404,
                "application/json",
                "No such object: bkt/app/x.tfstate".into(),
                Vec::new(),
            ),
        }
    });
    let s = gcs_settings(&stub.url(), "gtok");
    let read = block_on(backends::read("gcs", &s, "default")).unwrap();
    let meta = SourceVersion {
        generation: Some("1700000000000042".into()),
        ..Default::default()
    };
    assert_eq!(read.version, Some(body_version(meta.clone())));
    let before = stub.requests().len();
    assert_eq!(
        block_on(backends::version("gcs", &s, "default")).unwrap(),
        Some(meta)
    );
    assert_eq!(
        block_on(backends::version("gcs", &s, "stage")).unwrap(),
        None
    );
    assert_eq!(
        block_on(backends::probe("gcs", &s, "default")).unwrap(),
        Probe::Ready
    );
    let watch: Vec<String> = sent(&stub)[before..].to_vec();
    assert!(watch.iter().all(|r| !r.contains("alt=media")), "{watch:?}");
    // A token without access: denied, the token not in the message.
    let s = gcs_settings(&stub.url(), "gtok-SECRET-0XID");
    let p = block_on(backends::probe("gcs", &s, "default")).unwrap();
    assert!(
        matches!(&p, Probe::Denied(m) if m.contains("403") && !m.contains("SECRET")),
        "{p:?}"
    );
    let e = block_on(backends::version("gcs", &s, "default")).unwrap_err();
    assert!(!format!("{e:#}").contains("SECRET"), "{e:#}");
}

// ─── azurerm ────────────────────────────────────────────────────────────────

/// Azurite's well-known development account key (a test value).
const AZURE_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

#[test]
fn azurerm_etag_from_head_and_lock_metadata_alone_keeps_the_content() {
    env();
    // OpenTofu's lock sets the blob's `terraformlockid` metadata: a new ETag, the same body.
    let etag = Arc::new(Mutex::new("\"0x1\""));
    let served = Arc::clone(&etag);
    let stub = Stub::start_with_headers(move |r: &Request| -> HeadersResponse {
        let h = headers(&[("ETag", *served.lock().unwrap())]);
        match (r.method.as_str(), r.path.as_str()) {
            ("GET", "/devstoreaccount1/tfstate/app.tfstate") => {
                (200, "application/json", STATE.into(), h)
            }
            ("HEAD", "/devstoreaccount1/tfstate/app.tfstate") => {
                (200, "application/json", String::new(), h)
            }
            (_, p) if p.starts_with("/devstoreaccount1/tfstate/") => (
                404,
                "application/xml",
                String::new(),
                headers(&[("x-ms-error-code", "BlobNotFound")]),
            ),
            _ => (
                404,
                "application/xml",
                String::new(),
                headers(&[("x-ms-error-code", "ContainerNotFound")]),
            ),
        }
    });
    std::env::set_var("OXID_TEST_AZURE_BLOB_URL", stub.url());
    let s = settings(serde_json::json!({
        "storage_account_name": "devstoreaccount1", "container_name": "tfstate",
        "key": "app.tfstate", "access_key": AZURE_KEY,
    }));
    let first = block_on(backends::read("azurerm", &s, "default")).unwrap();
    let meta = SourceVersion {
        etag: Some("\"0x1\"".into()),
        ..Default::default()
    };
    assert_eq!(first.version, Some(body_version(meta.clone())));
    let before = stub.requests().len();
    assert_eq!(
        block_on(backends::version("azurerm", &s, "default")).unwrap(),
        Some(meta)
    );
    assert!(sent(&stub)[before..].iter().all(|r| r.starts_with("HEAD ")));
    *etag.lock().unwrap() = "\"0x2\"";
    let now = block_on(backends::version("azurerm", &s, "default"))
        .unwrap()
        .unwrap();
    assert_eq!(now.etag.as_deref(), Some("\"0x2\""));
    // The watch then reads the body: content, lineage and serial unchanged.
    let again = block_on(backends::read("azurerm", &s, "default"))
        .unwrap()
        .version
        .unwrap();
    let first = first.version.unwrap();
    assert_ne!(again.etag, first.etag);
    assert_eq!(
        (again.content_sha256, again.lineage, again.serial),
        (first.content_sha256, first.lineage, first.serial)
    );
    // Another workspace's blob is missing: no state, ready.
    assert_eq!(
        block_on(backends::version("azurerm", &s, "stage")).unwrap(),
        None
    );
    assert_eq!(
        block_on(backends::probe("azurerm", &s, "stage")).unwrap(),
        Probe::Ready
    );
}

// ─── http ───────────────────────────────────────────────────────────────────

#[test]
fn http_etag_when_sent_content_hash_always_and_probe_by_head() {
    env();
    let stub = Stub::start_with_headers(|r: &Request| -> HeadersResponse {
        let etag = headers(&[("ETag", "\"h1\"")]);
        match (r.method.as_str(), r.path.as_str()) {
            ("GET", "/etag") => (200, "application/json", STATE.into(), etag),
            ("GET", "/plain") => (200, "application/json", STATE.into(), Vec::new()),
            ("HEAD", "/etag") => (200, "application/json", String::new(), etag),
            ("HEAD", "/denied") => (401, "text/plain", String::new(), Vec::new()),
            ("HEAD", _) => (405, "text/plain", String::new(), Vec::new()),
            _ => (500, "text/plain", String::new(), Vec::new()),
        }
    });
    let at = |p: &str| settings(serde_json::json!({ "address": format!("{}{p}", stub.url()) }));
    let with_etag = block_on(backends::version("http", &at("/etag"), "default")).unwrap();
    assert_eq!(
        with_etag,
        Some(body_version(SourceVersion {
            etag: Some("\"h1\"".into()),
            ..Default::default()
        }))
    );
    let without = block_on(backends::version("http", &at("/plain"), "default")).unwrap();
    assert_eq!(without, Some(body_version(SourceVersion::default())));
    let before = stub.requests().len();
    assert_eq!(
        block_on(backends::probe("http", &at("/etag"), "default")).unwrap(),
        Probe::Ready
    );
    assert!(matches!(
        block_on(backends::probe("http", &at("/denied"), "default")).unwrap(),
        Probe::Denied(_)
    ));
    assert!(matches!(
        block_on(backends::probe("http", &at("/plain"), "default")).unwrap(),
        Probe::Unchecked(m) if m.contains("does not answer HEAD")
    ));
    assert!(sent(&stub)[before..].iter().all(|r| r.starts_with("HEAD ")));
}

// ─── HCP (remote, cloud) ────────────────────────────────────────────────────

#[test]
fn hcp_state_version_id_and_the_watch_never_downloads() {
    env();
    let port = Arc::new(Mutex::new(0u16));
    let p2 = Arc::clone(&port);
    let stub = Stub::start(move |r| {
        if r.method != "GET" {
            return (405, "text/plain", "WRITE ATTEMPT".into());
        }
        if r.path == "/_archivist/state" {
            return (200, "application/json", STATE.into());
        }
        if r.header("authorization") != Some("Bearer tok") {
            return (401, "application/json", "{}".into());
        }
        let base = format!("http://127.0.0.1:{}", p2.lock().unwrap());
        match r.path.as_str() {
            "/api/v2/organizations/org/workspaces/ws" => (
                200,
                "application/vnd.api+json",
                r#"{"data":{"id":"ws-1","attributes":{"name":"ws","execution-mode":"local"}}}"#
                    .into(),
            ),
            "/api/v2/workspaces/ws-1/current-state-version" => (
                200,
                "application/vnd.api+json",
                format!(
                    r#"{{"data":{{"id":"sv-9","attributes":{{"hosted-state-download-url":"{base}/_archivist/state"}}}}}}"#
                ),
            ),
            _ => (404, "application/json", "{}".into()),
        }
    });
    *port.lock().unwrap() = stub.port;
    let at = |token: &str, ws: &str| {
        settings(serde_json::json!({
            "hostname": format!("127.0.0.1:{}", stub.port), "organization": "org",
            "token": token, "workspaces": { "name": ws },
        }))
    };
    let s = at("tok", "ws");
    let read = block_on(backends::read("cloud", &s, "default")).unwrap();
    let meta = SourceVersion {
        state_version_id: Some("sv-9".into()),
        ..Default::default()
    };
    assert_eq!(read.version, Some(body_version(meta.clone())));
    let before = stub.requests().len();
    assert_eq!(
        block_on(backends::version("cloud", &s, "default")).unwrap(),
        Some(meta)
    );
    assert_eq!(
        block_on(backends::probe("cloud", &s, "default")).unwrap(),
        Probe::Ready
    );
    let watch: Vec<String> = sent(&stub)[before..].to_vec();
    assert!(
        watch
            .iter()
            .all(|r| r.starts_with("GET ") && !r.contains("_archivist")),
        "{watch:?}"
    );
    // A deleted workspace holds no state; a token that cannot see it is denied.
    assert_eq!(
        block_on(backends::version("cloud", &at("tok", "gone"), "default")).unwrap(),
        None
    );
    let p = block_on(backends::probe(
        "cloud",
        &at("tok-SECRET-0XID", "ws"),
        "default",
    ))
    .unwrap();
    assert!(
        matches!(&p, Probe::Denied(m) if m.contains("401") && !m.contains("SECRET")),
        "{p:?}"
    );
}

// ─── local and pg ───────────────────────────────────────────────────────────

#[test]
fn local_content_hash() {
    env();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("terraform.tfstate");
    std::fs::write(&path, STATE).unwrap();
    let s = settings(serde_json::json!({ "path": path.to_str().unwrap() }));
    assert_eq!(
        block_on(backends::version("local", &s, "default")).unwrap(),
        Some(body_version(SourceVersion::default()))
    );
    assert_eq!(
        block_on(backends::probe("local", &s, "default")).unwrap(),
        Probe::Ready
    );
}

#[cfg(feature = "postgres")]
#[test]
fn pg_content_hash_and_select_one_probe() {
    env();
    let Some(url) = common::pg_url() else {
        return;
    };
    let schema = format!("tfstate_{}", uuid::Uuid::new_v4().simple());
    let sep = if url.contains('?') { '&' } else { '?' };
    let conn_str = format!("{url}{sep}sslmode=disable");
    block_on(async {
        use sqlx::Connection;
        let mut c = sqlx::PgConnection::connect(&url).await.unwrap();
        for sql in [
            format!("CREATE SCHEMA \"{schema}\""),
            format!("CREATE TABLE \"{schema}\".states (id bigserial primary key, name text UNIQUE, data text)"),
            format!("INSERT INTO \"{schema}\".states (name, data) VALUES ('default', '{STATE}')"),
        ] {
            sqlx::query(&sql).execute(&mut c).await.unwrap();
        }
    });
    let s = settings(serde_json::json!({ "conn_str": conn_str, "schema_name": schema }));
    assert_eq!(
        block_on(backends::version("pg", &s, "default")).unwrap(),
        Some(body_version(SourceVersion::default()))
    );
    assert_eq!(
        block_on(backends::probe("pg", &s, "default")).unwrap(),
        Probe::Ready
    );
    block_on(async {
        use sqlx::Connection;
        let mut c = sqlx::PgConnection::connect(&url).await.unwrap();
        sqlx::query(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
            .execute(&mut c)
            .await
            .unwrap();
    });
}

#[test]
fn an_unsupported_backend_type_is_an_error() {
    env();
    let s = Settings::new();
    assert!(block_on(backends::probe("consul", &s, "default")).is_err());
    assert!(block_on(backends::version("consul", &s, "default")).is_err());
}
