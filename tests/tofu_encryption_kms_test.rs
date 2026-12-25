//! State OpenTofu encrypted with the `aws_kms`, `gcp_kms`, `openbao` and `external` key
//! providers: imported, exported encrypted for tofu, and used for oxid's own state.
//!
//! Offline, the KMS and OpenBao APIs are local stubs, and the external key provider is
//! `tests/fixtures/encryption/external-key.sh`. The `<kind>.tfstate` fixtures were written by
//! `tofu` 1.11.5 against those same stubs (`OXID_TEST_REGEN_FIXTURES=1` writes them again), and
//! when tofu is installed it reads every export. Against the real services, set
//! `OXID_TEST_AWS_KMS_KEY` (a key in eu-central-1), `OXID_TEST_GCP_KMS_KEY`
//! (`projects/../cryptoKeys/..`, Application Default Credentials), or `OXID_TEST_BAO_ADDR`,
//! `OXID_TEST_BAO_TOKEN` and `OXID_TEST_BAO_KEY` (a transit key); each is skipped without.

mod common;
#[path = "common/project.rs"]
mod project;

use std::path::{Path, PathBuf};

use base64::Engine as _;
use oxid::state::tofu_encryption::{decrypt, parse, Target};
use project::{fails, ok, text, Db, Project};
use serde_json::{json, Value};

const SECRET: &str = "s3cr3t-of-the-fixture";

const MAIN: &str = r#"resource "terraform_data" "a" {
  input = "hello"
}

output "secret" {
  value     = "s3cr3t-of-the-fixture"
  sensitive = true
}
"#;

fn b64() -> base64::engine::GeneralPurpose {
    base64::engine::general_purpose::STANDARD
}

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/encryption")
        .join(name)
}

/// An `encryption` block reading and writing the state with key provider `kind` "k".
fn block(kind: &str, body: &str) -> String {
    format!(
        "terraform {{\n  encryption {{\n    key_provider \"{kind}\" \"k\" {{\n{body}\n    }}\n    \
         method \"aes_gcm\" \"m\" {{\n      keys = key_provider.{kind}.k\n    }}\n    \
         state {{\n      method = method.aes_gcm.m\n    }}\n  }}\n}}\n"
    )
}

// ─── Stubs ───────────────────────────────────────────────────────────────────

/// One request to a stub: its path, `X-Amz-Target`, `X-Vault-Token` and JSON body.
struct Req {
    path: String,
    target: String,
    token: String,
    namespace: String,
    body: Value,
}

/// An HTTP/1.1 server on 127.0.0.1 (keep-alive) answering each request with `handle`'s status
/// and JSON. Returns its URL.
fn stub(content_type: &'static str, handle: fn(&Req) -> (u16, Value)) -> String {
    use std::io::{BufRead, BufReader, Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut out = stream;
                loop {
                    let (mut path, mut target, mut token, mut namespace, mut len) = (
                        String::new(),
                        String::new(),
                        String::new(),
                        String::new(),
                        0usize,
                    );
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        let l = line.trim_end();
                        if l.is_empty() {
                            break;
                        }
                        if let Some(rest) = l.strip_prefix("POST ").or(l.strip_prefix("PUT ")) {
                            path = rest.split(' ').next().unwrap_or("").to_string();
                        }
                        let (name, value) = l.split_once(':').unwrap_or((l, ""));
                        match name.to_ascii_lowercase().as_str() {
                            "x-amz-target" => target = value.trim().to_string(),
                            "x-vault-token" => token = value.trim().to_string(),
                            "x-vault-namespace" => namespace = value.trim().to_string(),
                            "content-length" => len = value.trim().parse().unwrap_or(0),
                            _ => {}
                        }
                    }
                    let mut body = vec![0; len];
                    reader.read_exact(&mut body).unwrap();
                    let req = Req {
                        path,
                        target,
                        token,
                        namespace,
                        body: serde_json::from_slice(&body).unwrap_or_default(),
                    };
                    let (status, resp) = handle(&req);
                    // `{"location": URL}` with 307: a redirect (an OpenBao standby node).
                    let location = match (status, resp["location"].as_str()) {
                        (307, Some(l)) => format!("Location: {l}{}\r\n", req.path),
                        _ => String::new(),
                    };
                    let text = resp.to_string();
                    let _ = write!(
                        out,
                        "HTTP/1.1 {status} X\r\n{location}Content-Type: {content_type}\r\nContent-Length: {}\r\n\r\n{text}",
                        text.len()
                    );
                }
            });
        }
    });
    url
}

fn random_key(len: usize) -> Vec<u8> {
    (0..len.div_ceil(16))
        .flat_map(|_| *uuid::Uuid::new_v4().as_bytes())
        .take(len)
        .collect()
}

const KEY_ARN: &str =
    "arn:aws:kms:eu-central-1:111122223333:key/1111aaaa-0000-4000-8000-000000000001";
const KEY_ALIAS: &str = "alias/oxid-test";
const OTHER_ARN: &str =
    "arn:aws:kms:eu-central-1:111122223333:key/2222bbbb-0000-4000-8000-000000000002";

/// A stub of KMS (awsJson1.1): `GenerateDataKey`, `Encrypt`, `Decrypt` and `DescribeKey`, with
/// key `KEY_ARN` (also named by `KEY_ALIAS` and its alias ARN) and `OTHER_ARN`. A "ciphertext
/// blob" is the key's ARN, the encryption context and the plaintext as JSON; `Decrypt` refuses
/// another key or context, as KMS does.
fn aws_stub() -> String {
    fn arn(id: &Value) -> Option<&'static str> {
        match id.as_str()? {
            KEY_ARN | KEY_ALIAS => Some(KEY_ARN),
            "arn:aws:kms:eu-central-1:111122223333:alias/oxid-test" => Some(KEY_ARN),
            OTHER_ARN => Some(OTHER_ARN),
            _ => None,
        }
    }
    fn handle(r: &Req) -> (u16, Value) {
        let b = &r.body;
        let not_found = json!({"__type": "NotFoundException", "message": "stub: no such key"});
        let op = r.target.rsplit('.').next().unwrap_or_default();
        let Some(key) = arn(&b["KeyId"]) else {
            return (400, not_found);
        };
        let blob = |pt: &[u8]| {
            let blob = json!({"key": key, "ctx": b["EncryptionContext"], "pt": b64().encode(pt)});
            b64().encode(blob.to_string())
        };
        match op {
            "GenerateDataKey" => {
                let len = if b["KeySpec"] == "AES_128" { 16 } else { 32 };
                let pt = random_key(len);
                (
                    200,
                    json!({"Plaintext": b64().encode(&pt), "CiphertextBlob": blob(&pt), "KeyId": key}),
                )
            }
            "Encrypt" => {
                let pt = b64().decode(b["Plaintext"].as_str().unwrap_or("")).unwrap();
                (200, json!({"CiphertextBlob": blob(&pt), "KeyId": key}))
            }
            "Decrypt" => {
                let stored: Value = b64()
                    .decode(b["CiphertextBlob"].as_str().unwrap_or(""))
                    .ok()
                    .and_then(|v| serde_json::from_slice(&v).ok())
                    .unwrap_or_default();
                match stored["key"] == key && stored["ctx"] == b["EncryptionContext"] {
                    true => (200, json!({"Plaintext": stored["pt"], "KeyId": key})),
                    false => (
                        400,
                        json!({"__type": "IncorrectKeyException", "message": "stub: wrong key or context"}),
                    ),
                }
            }
            "DescribeKey" => (
                200,
                json!({"KeyMetadata": {"Arn": key, "KeyId": key.rsplit('/').next(), "AWSAccountId": "111122223333"}}),
            ),
            _ => (400, json!({"__type": "UnknownOperationException"})),
        }
    }
    stub("application/x-amz-json-1.1", handle)
}

const BAO_TOKEN: &str = "stub-bao-token";

/// A stub of OpenBao's transit engine at `/v1/transit`: `datakey/plaintext/<key>` and
/// `decrypt/<key>`, token `BAO_TOKEN` only. A ciphertext is `vault:v1:` and the key name and
/// plaintext as JSON.
fn bao_stub() -> String {
    stub("application/json", bao_handle)
}

/// OpenBao's transit API, as [`bao_stub`] answers it.
fn bao_handle(r: &Req) -> (u16, Value) {
    {
        if r.token != BAO_TOKEN {
            return (403, json!({"errors": ["permission denied"]}));
        }
        let parts: Vec<&str> = r
            .path
            .trim_start_matches("/v1/transit/")
            .split('/')
            .collect();
        // Key `oxid-ns-test` lives in namespace `oxid-ns` only.
        if parts.last() == Some(&"oxid-ns-test") && r.namespace != "oxid-ns" {
            return (
                403,
                json!({"errors": ["permission denied: no such namespace"]}),
            );
        }
        match parts.as_slice() {
            ["datakey", "plaintext", key] => {
                let pt = random_key(r.body["bits"].as_u64().unwrap_or(256) as usize / 8);
                let ct = json!({"key": key, "pt": b64().encode(&pt)});
                (
                    200,
                    json!({"data": {"plaintext": b64().encode(&pt), "ciphertext": format!("vault:v1:{}", b64().encode(ct.to_string()))}}),
                )
            }
            ["decrypt", key] => {
                let ct = r.body["ciphertext"].as_str().unwrap_or("");
                let stored: Value = (ct.strip_prefix("vault:v1:"))
                    .and_then(|c| b64().decode(c).ok())
                    .and_then(|v| serde_json::from_slice(&v).ok())
                    .unwrap_or_default();
                match stored["key"] == *key {
                    true => (200, json!({"data": {"plaintext": stored["pt"]}})),
                    false => (
                        400,
                        json!({"errors": ["cipher: message authentication failed"]}),
                    ),
                }
            }
            _ => (404, json!({"errors": ["no handler"]})),
        }
    }
}

const GCP_KEY: &str = "projects/p/locations/europe-west3/keyRings/r/cryptoKeys/k";

/// A stub of Cloud KMS `cryptoKeys.encrypt` and `decrypt` (`OXID_TEST_GCP_KMS_ENDPOINT`): a
/// ciphertext is the key and plaintext as JSON.
fn gcp_stub() -> String {
    fn handle(r: &Req) -> (u16, Value) {
        let (key, op) = (r.path.strip_prefix("/v1/"))
            .and_then(|p| p.rsplit_once(':'))
            .unwrap_or_default();
        match op {
            "encrypt" => {
                let ct = json!({"key": key, "pt": r.body["plaintext"]});
                (
                    200,
                    json!({"ciphertext": b64().encode(ct.to_string()), "name": key}),
                )
            }
            _ => {
                let stored: Value = b64()
                    .decode(r.body["ciphertext"].as_str().unwrap_or(""))
                    .ok()
                    .and_then(|v| serde_json::from_slice(&v).ok())
                    .unwrap_or_default();
                match stored["key"] == key {
                    true => (200, json!({"plaintext": stored["pt"]})),
                    false => (
                        400,
                        json!({"error": {"message": "stub: Decryption failed"}}),
                    ),
                }
            }
        }
    }
    stub("application/json", handle)
}

/// The environment pointing AWS at the stub at `url` (no real credentials).
fn aws_env(url: &str) -> Vec<(&'static str, String)> {
    vec![
        ("AWS_ENDPOINT_URL_KMS", url.to_string()),
        ("AWS_ACCESS_KEY_ID", "AKIDSTUB".into()),
        ("AWS_SECRET_ACCESS_KEY", "stub".into()),
        ("AWS_EC2_METADATA_DISABLED", "true".into()),
        ("AWS_REGION", "eu-central-1".into()),
    ]
}

fn aws_body(key: &str) -> String {
    format!(
        "      kms_key_id = \"{key}\"\n      region     = \"eu-central-1\"\n      key_spec   = \"AES_256\"\n      \
         skip_credentials_validation = true\n      skip_requesting_account_id  = true"
    )
}

fn external_body() -> String {
    format!(
        "      command = [\"sh\", \"{}\"]",
        fixture_in_hcl("external-key.sh")
    )
}

/// A fixture's path as an HCL string holds it: `/`-separated (a `\\` starts an escape there;
/// Windows takes `/` too, and its runners have Git's `sh`).
fn fixture_in_hcl(name: &str) -> String {
    fixture(name).display().to_string().replace('\\', "/")
}

/// A key provider set up against a stub (or the real service): its `kind`, its block's body
/// and the environment it needs.
struct Setup {
    kind: &'static str,
    body: String,
    env: Vec<(&'static str, String)>,
}

impl Setup {
    fn aws(url: &str) -> Setup {
        Setup {
            kind: "aws_kms",
            body: aws_body(KEY_ALIAS),
            env: aws_env(url),
        }
    }
    fn bao(url: &str) -> Setup {
        Setup {
            kind: "openbao",
            body: "      key_name = \"oxid-test\"".into(),
            env: vec![("BAO_ADDR", url.into()), ("BAO_TOKEN", BAO_TOKEN.into())],
        }
    }
    fn external() -> Setup {
        Setup {
            kind: "external",
            body: external_body(),
            env: Vec::new(),
        }
    }
}

// ─── tofu ────────────────────────────────────────────────────────────────────

/// `tofu` in `dir` with the setup's environment.
fn tofu(tofu: &Path, dir: &Path, args: &[&str], s: &Setup) -> std::process::Output {
    std::process::Command::new(tofu)
        .current_dir(dir)
        .args(args)
        .env("TF_IN_AUTOMATION", "1")
        .env("CHECKPOINT_DISABLE", "1")
        .env("NO_COLOR", "1")
        .env_remove("TF_WORKSPACE")
        .env_remove("TF_ENCRYPTION")
        .envs(s.env.iter().map(|(k, v)| (*k, v.as_str())))
        .stdin(std::process::Stdio::null())
        .output()
        .unwrap()
}

/// The state `tofu apply` writes with the setup's encryption.
fn tofu_writes(t: &Path, s: &Setup) -> String {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), MAIN).unwrap();
    std::fs::write(dir.path().join("enc.tf"), block(s.kind, &s.body)).unwrap();
    ok(tofu(t, dir.path(), &["init", "-input=false"], s));
    ok(tofu(
        t,
        dir.path(),
        &["apply", "-auto-approve", "-input=false"],
        s,
    ));
    std::fs::read_to_string(dir.path().join("terraform.tfstate")).unwrap()
}

/// What tofu reads from `tfstate` (oxid's export) with the setup's encryption: `secret`.
fn tofu_reads(t: &Path, s: &Setup, tfstate: &str) -> String {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), MAIN).unwrap();
    std::fs::write(dir.path().join("enc.tf"), block(s.kind, &s.body)).unwrap();
    std::fs::write(dir.path().join("terraform.tfstate"), tfstate).unwrap();
    ok(tofu(t, dir.path(), &["init", "-input=false"], s));
    let out = tofu(t, dir.path(), &["output", "-raw", "secret"], s);
    assert!(out.status.success(), "{}", text(&out));
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// The tofu-written fixture for the setup (written again with `OXID_TEST_REGEN_FIXTURES=1`).
fn tofu_fixture(s: &Setup) -> String {
    let path = fixture(&format!("{}.tfstate", s.kind));
    if std::env::var_os("OXID_TEST_REGEN_FIXTURES").is_some() {
        let t = project::tofu().expect("OXID_TEST_REGEN_FIXTURES needs tofu");
        std::fs::write(&path, tofu_writes(&t, s)).unwrap();
    }
    std::fs::read_to_string(path).unwrap()
}

// ─── The flow ────────────────────────────────────────────────────────────────

/// `tofu_state` (encrypted by tofu with the setup) imported by oxid on `db`, oxid's own state
/// encrypted by the same key provider, then exported encrypted and read back by tofu (when
/// installed).
fn import_and_export(db: &Db, s: &Setup, tofu_state: &str) {
    let state: Value = serde_json::from_str(tofu_state).unwrap();
    assert!(
        state["meta"][format!("key_provider.{}.k", s.kind)].is_string(),
        "{state}"
    );
    let mut p = Project::new(db, MAIN);
    p.write("enc.tf", &block(s.kind, &s.body));
    for (k, v) in &s.env {
        p.set_env(k, v);
    }
    p.ok(&["init"]);
    std::fs::create_dir(p.join("remote")).unwrap();
    p.write("remote/s.tfstate", tofu_state);
    p.ok(&["import", "tfstate", "remote/s.tfstate"]);
    assert!(p.ok(&["state", "list"]).contains("terraform_data.a"));
    assert_eq!(p.stdout(&["output", "-raw", "secret"]), SECRET);
    // oxid's own state: encrypted with the same key provider, no plain copy of the secret.
    let status: Value =
        serde_json::from_str(&p.stdout(&["state", "encryption", "status", "-json"])).unwrap();
    assert_eq!(status["key_provider"], s.kind, "{status}");
    let plain = p.query("SELECT output_value FROM resource_outputs WHERE output_name = 'secret'");
    assert!(
        plain.iter().flatten().all(|v| !v.contains(SECRET)),
        "{plain:?}"
    );
    ok(p.run(&["plan", "-detailed-exitcode"], &[]));
    // The export is encrypted as tofu writes it, and tofu reads it (imported from a file this
    // configuration does not name: no live state to check, -force).
    p.ok(&["state", "export", "-force", "-out=out.tfstate"]);
    let out = std::fs::read_to_string(p.join("out.tfstate")).unwrap();
    let env: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(env["encryption_version"], "v0", "{out}");
    assert!(
        env.get("resources").is_none() && !out.contains(SECRET),
        "{out}"
    );
    import_and_export_oxid(db, s, &out);
    if let Some(t) = project::tofu() {
        assert_eq!(tofu_reads(&t, s, &out), SECRET);
    }
}

/// On SQLite and PostgreSQL (`OXID_TEST_PG_URL`).
fn each_db(f: impl Fn(&Db)) {
    f(&Db::Sqlite);
    if let Some(db) = Db::pg() {
        f(&db);
    }
}

#[test]
fn imports_and_exports_tofu_state_encrypted_with_aws_kms() {
    let s = Setup::aws(&aws_stub());
    let state = tofu_fixture(&s);
    each_db(|db| import_and_export(db, &s, &state));
}

#[test]
fn imports_and_exports_tofu_state_encrypted_with_openbao() {
    let s = Setup::bao(&bao_stub());
    let state = tofu_fixture(&s);
    each_db(|db| import_and_export(db, &s, &state));
}

#[test]
fn imports_and_exports_tofu_state_encrypted_with_external() {
    let s = Setup::external();
    let state = tofu_fixture(&s);
    each_db(|db| import_and_export(db, &s, &state));
}

/// gcp_kms offline (tofu reaches Cloud KMS over gRPC, which has no stub here): oxid's export,
/// in OpenTofu's format (`{"ciphertext"}` metadata), imported again.
#[test]
fn gcp_kms_export_imports_again() {
    let url = gcp_stub();
    let s = Setup {
        kind: "gcp_kms",
        body: format!(
            "      kms_encryption_key = \"{GCP_KEY}\"\n      key_length = 32\n      access_token = \"stub-token\""
        ),
        env: vec![("OXID_TEST_GCP_KMS_ENDPOINT", url)],
    };
    let mut p = Project::new(&Db::Sqlite, MAIN);
    p.write("enc.tf", &block(s.kind, &s.body));
    for (k, v) in &s.env {
        p.set_env(k, v);
    }
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.ok(&["state", "export", "-out=out.tfstate"]);
    let out = std::fs::read_to_string(p.join("out.tfstate")).unwrap();
    let env: Value = serde_json::from_str(&out).unwrap();
    let meta = b64()
        .decode(env["meta"]["key_provider.gcp_kms.k"].as_str().unwrap())
        .unwrap();
    let meta: Value = serde_json::from_slice(&meta).unwrap();
    assert!(meta["ciphertext"].is_string(), "{meta}");
    each_db(|db| import_and_export_oxid(db, &s, &out));
}

/// [`import_and_export`] without tofu.
fn import_and_export_oxid(db: &Db, s: &Setup, state: &str) {
    let mut p = Project::new(db, MAIN);
    p.write("enc.tf", &block(s.kind, &s.body));
    for (k, v) in &s.env {
        p.set_env(k, v);
    }
    p.ok(&["init"]);
    std::fs::create_dir(p.join("remote")).unwrap();
    p.write("remote/s.tfstate", state);
    p.ok(&["import", "tfstate", "remote/s.tfstate"]);
    assert_eq!(p.stdout(&["output", "-raw", "secret"]), SECRET);
}

/// An alias and the ARN of one AWS key are the same key (QA3 F7): a workspace encrypted with
/// the ARN opens with the alias, another key is still refused, and a rotation from the alias
/// to the ARN is refused as no change.
#[test]
fn an_aws_key_alias_and_its_arn_are_the_same_key() {
    let url = aws_stub();
    let enc = |key: &str| {
        body(
            "aws_kms",
            &format!("kms_key_id = \"{key}\"\nregion = \"eu-central-1\""),
        )
    };
    each_db(|db| {
        let mut p = Project::new(db, MAIN);
        for (k, v) in aws_env(&url) {
            p.set_env(k, &v);
        }
        p.set_env("OXID_STATE_ENCRYPTION", &enc(KEY_ARN));
        p.ok(&["init"]);
        p.ok(&["apply", "-auto-approve"]);
        let by_alias = enc(KEY_ALIAS);
        ok(p.run(
            &["plan", "-detailed-exitcode"],
            &[("OXID_STATE_ENCRYPTION", &by_alias)],
        ));
        let alias_arn = enc("arn:aws:kms:eu-central-1:111122223333:alias/oxid-test");
        ok(p.run(
            &["plan", "-detailed-exitcode"],
            &[("OXID_STATE_ENCRYPTION", &alias_arn)],
        ));
        let out = fails(p.run(&["plan"], &[("OXID_STATE_ENCRYPTION", &enc(OTHER_ARN))]));
        assert!(out.contains("not the configured"), "{out}");
        let out = fails(p.run(
            &["state", "encryption", "rotate-key"],
            &[("OXID_STATE_OLD_ENCRYPTION", &by_alias)],
        ));
        assert!(out.contains("the new key is the current key"), "{out}");
        // A key KMS does not describe: refused (fail closed), saying why.
        let out = fails(p.run(
            &["state", "encryption", "rotate-key"],
            &[("OXID_STATE_OLD_ENCRYPTION", &enc("alias/nope"))],
        ));
        assert!(out.contains("cannot tell whether"), "{out}");
        let out = fails(p.run(&["plan"], &[("OXID_STATE_ENCRYPTION", &enc("alias/nope"))]));
        assert!(
            out.contains("not the configured") && out.contains("NotFoundException"),
            "{out}"
        );
    });
}

/// A key setup oxid cannot honour, on a workspace that already holds plain state: warned
/// about, and the workspace stays plain (as before 0.11.1); `validate` never checks it.
#[test]
fn a_bad_key_setup_on_a_plain_workspace_with_state_is_warned_about() {
    let p = Project::new(&Db::Sqlite, MAIN);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.write(
        "enc.tf",
        &block(
            "aws_kms",
            "      kms_key_id = \"alias/x\"\n      region = \"eu-central-1\"\n      \
             assume_role = { role_arn = \"arn:aws:iam::111122223333:role/r\" }",
        ),
    );
    let out = ok(p.run(&["plan", "-detailed-exitcode"], &[]));
    assert!(out.contains("warning:"), "{out}");
    p.ok(&["init"]);
    let out = ok(p.run(&["validate"], &[("OXID_STATE_ENCRYPTION_MODE", "bogus")]));
    assert!(out.contains("valid"), "{out}");
}

/// A standby OpenBao node that redirects every request to the active one (307), at its own
/// scheme, host and port (`/active/...`): over plain http only such a redirect is followed.
fn bao_standby() -> String {
    static SELF: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    fn handle(r: &Req) -> (u16, Value) {
        match r.path.strip_prefix("/active") {
            Some(path) => bao_handle(&Req {
                path: path.to_string(),
                target: r.target.clone(),
                token: r.token.clone(),
                namespace: r.namespace.clone(),
                body: r.body.clone(),
            }),
            None => (
                307,
                json!({ "location": format!("{}/active", SELF.get().unwrap()) }),
            ),
        }
    }
    SELF.get_or_init(|| stub("application/json", handle))
        .clone()
}

/// OpenBao as OpenTofu's client reaches it: a standby's redirect followed, BAO_NAMESPACE
/// sent, BAO_CACERT and BAO_SKIP_VERIFY read; the TLS settings oxid does not implement are
/// refused by name.
#[test]
fn openbao_redirect_namespace_and_tls_settings() {
    let mut p = Project::new(&Db::Sqlite, MAIN);
    let addr = bao_standby();
    let kp = format!("      key_name = \"oxid-ns-test\"\n      address = \"{addr}\"");
    p.write("enc.tf", &block("openbao", &kp));
    p.set_env("BAO_TOKEN", BAO_TOKEN);
    p.set_env("BAO_NAMESPACE", "oxid-ns");
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    ok(p.run(&["plan", "-detailed-exitcode"], &[]));
    p.unset_env("BAO_NAMESPACE");
    let out = p.fails(&["plan"]);
    assert!(out.contains("no such namespace"), "{out}");
    p.set_env("BAO_NAMESPACE", "oxid-ns");
    let out = fails(p.run(&["plan"], &[("BAO_CACERT", "/nonexistent/ca.pem")]));
    assert!(out.contains("BAO_CACERT"), "{out}");
    let out = fails(p.run(&["plan"], &[("BAO_SKIP_VERIFY", "maybe")]));
    assert!(out.contains("could not parse BAO_SKIP_VERIFY"), "{out}");
    ok(p.run(&["plan"], &[("BAO_SKIP_VERIFY", "true")]));
    let mut fresh = Project::new(&Db::Sqlite, MAIN);
    fresh.write("enc.tf", &block("openbao", "      key_name = \"k\""));
    fresh.set_env("BAO_CLIENT_CERT", "/tmp/client.pem");
    let out = fresh.fails(&["init"]);
    assert!(out.contains("BAO_CLIENT_CERT"), "{out}");
}

/// #168: a standby's redirect to plain http on another host is not followed, so the token is
/// never sent there.
#[test]
fn openbao_redirect_to_another_http_host_is_refused() {
    use std::sync::atomic::{AtomicBool, Ordering};
    static SEEN: AtomicBool = AtomicBool::new(false);
    static SAME_HOST: AtomicBool = AtomicBool::new(false);
    static OTHER: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    fn other(r: &Req) -> (u16, Value) {
        if !r.token.is_empty() {
            SEEN.store(true, Ordering::SeqCst);
        }
        (403, json!({"errors": ["no"]}))
    }
    // To another host, or (the security review's case) to the same host on another port.
    fn standby(_: &Req) -> (u16, Value) {
        let to = OTHER.get_or_init(|| stub("application/json", other));
        let to = match SAME_HOST.load(Ordering::SeqCst) {
            true => to.clone(),
            false => to.replace("127.0.0.1", "localhost"),
        };
        (307, json!({ "location": to }))
    }
    let addr = stub("application/json", standby);
    for same_host in [false, true] {
        SAME_HOST.store(same_host, Ordering::SeqCst);
        let mut p = Project::new(&Db::Sqlite, MAIN);
        let kp = format!("      key_name = \"k\"\n      address = \"{addr}\"");
        p.write("enc.tf", &block("openbao", &kp));
        p.set_env("BAO_TOKEN", BAO_TOKEN);
        p.ok(&["init"]);
        let out = p.fails(&["apply", "-auto-approve"]);
        assert!(out.contains("not followed"), "{same_host}: {out}");
        assert!(!SEEN.load(Ordering::SeqCst), "{same_host}");
    }
}

/// The external command gets the environment providers get: none of oxid's own secrets.
#[test]
fn the_external_command_gets_no_oxid_secrets() {
    let check = format!(
        "      command = [\"sh\", \"-c\", \"test -z \\\"$OXID_STATE_OLD_PASSPHRASE\\\" || exit 9; exec sh {}\"]",
        fixture_in_hcl("external-key.sh")
    );
    let mut p = Project::new(&Db::Sqlite, MAIN);
    p.write("enc.tf", &block("external", &check));
    p.set_env(
        "OXID_STATE_OLD_PASSPHRASE",
        "a-secret-the-command-must-not-see",
    );
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    ok(p.run(&["plan", "-detailed-exitcode"], &[]));
}

/// A wrong key setup fails before anything is downloaded or written (QA3 F9); a key whose
/// value only is missing is not a wrong setup.
#[test]
fn a_bad_key_setup_fails_before_init_downloads_providers() {
    let config = format!(
        "terraform {{\n  required_providers {{\n    random = {{ source = \"hashicorp/random\", version = \"3.6.3\" }}\n  }}\n}}\n{MAIN}"
    );
    let p = Project::new(&Db::Sqlite, &config);
    let assume_role = block(
        "aws_kms",
        "      kms_key_id = \"alias/x\"\n      region = \"eu-central-1\"\n      key_spec = \"AES_256\"\n      \
         assume_role = { role_arn = \"arn:aws:iam::111122223333:role/r\" }",
    );
    p.write("enc.tf", &assume_role);
    let out = p.fails(&["init"]);
    assert!(out.contains("assume_role"), "{out}");
    assert!(
        !p.join(".oxid").exists(),
        "init made .oxid (a database or providers):\n{out}"
    );
    // `passphrase = var.pass` without a value: init goes on (the key is read where needed).
    p.write(
        "enc.tf",
        "variable \"pass\" {\n  type = string\n  default = null\n}\nterraform {\n  encryption {\n    \
         key_provider \"pbkdf2\" \"k\" { passphrase = var.pass }\n    method \"aes_gcm\" \"m\" { keys = key_provider.pbkdf2.k }\n    \
         state { method = method.aes_gcm.m }\n  }\n}\n",
    );
    p.write("main.tf", MAIN);
    p.ok(&["init"]);
}

/// `terraform_remote_state` reads state tofu encrypted with a key provider that is not pbkdf2
/// (its `remote_state_data_sources` target), during a run.
#[test]
fn remote_state_reads_tofu_state_encrypted_with_external() {
    let config = format!(
        "{}terraform {{\n  encryption {{\n    key_provider \"external\" \"k\" {{\n{}\n    }}\n    \
         method \"aes_gcm\" \"m\" {{ keys = key_provider.external.k }}\n    \
         remote_state_data_sources {{\n      default {{ method = method.aes_gcm.m }}\n    }}\n  }}\n}}\n",
        r#"data "terraform_remote_state" "r" {
  backend = "local"
  config  = { path = "remote/s.tfstate" }
}
output "remote_secret" {
  value     = data.terraform_remote_state.r.outputs.secret
  sensitive = true
}
"#,
        external_body()
    );
    let p = Project::new(&Db::Sqlite, &config);
    std::fs::create_dir(p.join("remote")).unwrap();
    std::fs::copy(fixture("external.tfstate"), p.join("remote/s.tfstate")).unwrap();
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    assert_eq!(p.stdout(&["output", "-raw", "remote_secret"]), SECRET);
}

// ─── Without the CLI ─────────────────────────────────────────────────────────

fn no_vars(_: &str) -> anyhow::Result<Option<String>> {
    Ok(None)
}

/// The `encryption` block's body of [`block`].
fn body(kind: &str, kp: &str) -> String {
    format!(
        "key_provider \"{kind}\" \"k\" {{\n{kp}\n}}\nmethod \"aes_gcm\" \"m\" {{ keys = key_provider.{kind}.k }}\n\
         state {{ method = method.aes_gcm.m }}\n"
    )
}

fn decrypt_err(state: &str, body: &str) -> String {
    format!(
        "{:#}",
        decrypt(state, &parse(body).unwrap(), Target::State, &no_vars).unwrap_err()
    )
}

#[test]
fn unsupported_settings_are_refused_naming_the_pull_workaround() {
    let state = std::fs::read_to_string(fixture("external.tfstate")).unwrap();
    let pull = "`tofu state pull | oxid import tfstate -`";
    for (kind, kp, says) in [
        (
            "aws_kms",
            "kms_key_id = \"alias/x\"\nregion = \"eu-central-1\"\nkey_spec = \"AES_256\"\nendpoints {\n  kms = \"http://x\"\n}",
            "oxid does not support the `endpoints` argument",
        ),
        ("azure_vault", "vault_name = \"v\"", "oxid does not support the azure_vault key provider"),
        ("aws_kms", "kms_key_id = \"alias/x\"\nregion = \"eu-central-1\"", "`key_spec` is required"),
        ("openbao", "key_name = \"k\"\nkey_length = 24", "16, 32 or 64 bytes"),
        ("external", "command = []", "the command option is required"),
    ] {
        let e = decrypt_err(&state, &body(kind, kp));
        assert!(e.contains(says) && e.contains(pull), "{kind}: {e}");
    }
    // Another key provider's state: no metadata for this one.
    let e = decrypt_err(&state, &body("openbao", "key_name = \"k\""));
    assert!(
        e.contains("holds no metadata for key_provider.openbao.k"),
        "{e}"
    );
}

#[test]
fn an_external_command_that_fails_is_reported_with_its_stderr() {
    let state = std::fs::read_to_string(fixture("external.tfstate")).unwrap();
    let e = decrypt_err(
        &state,
        &body(
            "external",
            "command = [\"sh\", \"-c\", \"echo no-key-here >&2; exit 3\"]",
        ),
    );
    assert!(
        e.contains("exited with an error") && e.contains("no-key-here"),
        "{e}"
    );
    let e = decrypt_err(
        &state,
        &body("external", "command = [\"sh\", \"-c\", \"cat >/dev/null; echo '{\\\"magic\\\":\\\"x\\\",\\\"version\\\":1}'\"]"),
    );
    assert!(e.contains("invalid magic"), "{e}");
    // The right script decrypts it.
    let plain = decrypt(
        &state,
        &parse(&body("external", &external_body())).unwrap(),
        Target::State,
        &no_vars,
    )
    .unwrap();
    assert!(plain.contains(SECRET), "{plain}");
    // Its output: the first JSON value counts, anything after it is ignored (as Go's
    // json.Decoder reads it); invalid JSON is reported by position only, never quoting it.
    let dir = tempfile::tempdir().unwrap();
    let key = "b3hpZC10ZXN0LWV4dGVybmFsLWtleS0zMmJ5dGVzISE=";
    let header = r#"echo '{"magic":"OpenTofu-External-Key-Provider","version":1}'"#;
    let script = |name: &str, out: &str| {
        let path = dir.path().join(name);
        std::fs::write(&path, format!("cat >/dev/null\n{header}\necho '{out}'\n")).unwrap();
        body(
            "external",
            &format!(
                "command = [\"sh\", \"{}\"]",
                path.display().to_string().replace('\\', "/")
            ),
        )
    };
    let trailing = script(
        "trailing.sh",
        &format!(r#"{{"keys":{{"decryption_key":"{key}"}}}} trailing words"#),
    );
    let plain = decrypt(&state, &parse(&trailing).unwrap(), Target::State, &no_vars).unwrap();
    assert!(plain.contains(SECRET), "{plain}");
    let broken = script(
        "broken.sh",
        r#"{"keys":{"decryption_key":"S3CR3TKEYBYTES","x":tru}}"#,
    );
    let e = decrypt_err(&state, &broken);
    assert!(
        e.contains("invalid JSON response (at line") && !e.contains("S3CR3TKEYBYTES"),
        "{e}"
    );
}

/// `enforced = true` with an `unencrypted` method (a fallback too) is refused, as tofu does.
#[test]
fn enforced_refuses_an_unencrypted_method() {
    let state = std::fs::read_to_string(fixture("external.tfstate")).unwrap();
    let cfg = format!(
        "key_provider \"external\" \"k\" {{\n{}\n}}\nmethod \"aes_gcm\" \"m\" {{ keys = key_provider.external.k }}\n\
         method \"unencrypted\" \"u\" {{}}\nstate {{\n  enforced = true\n  method = method.aes_gcm.m\n  \
         fallback {{ method = method.unencrypted.u }}\n}}\n",
        external_body()
    );
    let e = decrypt_err(&state, &cfg);
    assert!(e.contains("Unencrypted method is forbidden"), "{e}");
    let cfg = parse(&cfg).unwrap();
    let e = oxid::state::tofu_encryption::encrypt("{}", &cfg, &no_vars).unwrap_err();
    assert!(
        e.to_string().contains("Unencrypted method is forbidden"),
        "{e}"
    );
}

// ─── The real services (skipped without their variables) ────────────────────

fn live(s: Setup) {
    let Some(t) = project::tofu() else {
        let ci = std::env::var("CI").is_ok_and(|v| !v.is_empty() && v != "false");
        assert!(
            !ci,
            "a live key provider test is configured under CI, and tofu is missing"
        );
        return;
    };
    let state = tofu_writes(&t, &s);
    each_db(|db| import_and_export(db, &s, &state));
}

#[test]
fn live_aws_kms() {
    let Ok(key) = std::env::var("OXID_TEST_AWS_KMS_KEY") else {
        eprintln!("skipped: OXID_TEST_AWS_KMS_KEY unset");
        return;
    };
    live(Setup {
        kind: "aws_kms",
        body: format!("      kms_key_id = \"{key}\"\n      region     = \"eu-central-1\"\n      key_spec   = \"AES_256\""),
        env: Vec::new(),
    });
}

#[test]
fn live_gcp_kms() {
    let Ok(key) = std::env::var("OXID_TEST_GCP_KMS_KEY") else {
        eprintln!("skipped: OXID_TEST_GCP_KMS_KEY unset");
        return;
    };
    live(Setup {
        kind: "gcp_kms",
        body: format!("      kms_encryption_key = \"{key}\"\n      key_length         = 32"),
        env: Vec::new(),
    });
}

#[test]
fn live_openbao() {
    let (Ok(addr), Ok(token), Ok(key)) = (
        std::env::var("OXID_TEST_BAO_ADDR"),
        std::env::var("OXID_TEST_BAO_TOKEN"),
        std::env::var("OXID_TEST_BAO_KEY"),
    ) else {
        eprintln!("skipped: OXID_TEST_BAO_ADDR, OXID_TEST_BAO_TOKEN or OXID_TEST_BAO_KEY unset");
        return;
    };
    live(Setup {
        kind: "openbao",
        body: format!("      key_name = \"{key}\""),
        env: vec![("BAO_ADDR", addr), ("BAO_TOKEN", token)],
    });
}
