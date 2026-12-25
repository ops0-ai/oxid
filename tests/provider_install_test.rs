//! Provider installation from private registries (service discovery, tokens), network
//! mirrors and a shared plugin cache, and `-lockfile=readonly` (design 0007, sections 5.6 to
//! 5.8). Against local HTTP servers, with the debug-only
//! `OXID_TEST_FAULT=allow-local:providers`; the tests that use `tofu` and the public
//! registries run only where `tofu` is installed.

#[allow(dead_code)]
mod common;

use std::collections::HashMap;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::{Arc, Mutex};

use oxid::provider::lockfile::LockFile;

// ─── Helpers ─────────────────────────────────────────────────────────────────

/// One request a test server saw: its path, and its Authorization header.
#[derive(Clone, Debug)]
struct Seen {
    path: String,
    auth: Option<String>,
}

type Routes = Arc<Mutex<HashMap<String, (u16, Vec<u8>)>>>;

/// A plain HTTP server on 127.0.0.1 answering from its routes (404 otherwise) and recording
/// every request. With `require` set, every request without that bearer token gets a 401.
struct Server {
    port: u16,
    routes: Routes,
    seen: Arc<Mutex<Vec<Seen>>>,
    require: Arc<Mutex<Option<String>>>,
    /// Statuses a path answers first, one per request, before its route.
    failures: Arc<Mutex<HashMap<String, Vec<u16>>>>,
}

impl Server {
    fn start() -> Server {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = Server {
            port,
            routes: Default::default(),
            seen: Default::default(),
            require: Default::default(),
            failures: Default::default(),
        };
        let (routes, seen, require, failures) = (
            server.routes.clone(),
            server.seen.clone(),
            server.require.clone(),
            server.failures.clone(),
        );
        std::thread::spawn(move || {
            for sock in listener.incoming() {
                let Ok(mut sock) = sock else { continue };
                let (routes, seen, require, failures) = (
                    routes.clone(),
                    seen.clone(),
                    require.clone(),
                    failures.clone(),
                );
                std::thread::spawn(move || {
                    let mut req = Vec::new();
                    let mut buf = [0u8; 4096];
                    while !req.windows(4).any(|w| w == b"\r\n\r\n") {
                        match sock.read(&mut buf) {
                            Ok(0) | Err(_) => break,
                            Ok(n) => req.extend_from_slice(&buf[..n]),
                        }
                    }
                    let text = String::from_utf8_lossy(&req).to_string();
                    let path = text.split(' ').nth(1).unwrap_or("").to_string();
                    let auth = text
                        .lines()
                        .find(|l| l.to_ascii_lowercase().starts_with("authorization:"))
                        .map(|l| l["authorization:".len()..].trim().to_string());
                    seen.lock().unwrap().push(Seen {
                        path: path.clone(),
                        auth: auth.clone(),
                    });
                    let key = path.split('?').next().unwrap_or("").to_string();
                    let wanted = require.lock().unwrap().clone();
                    let failure = (failures.lock().unwrap().get_mut(&key))
                        .and_then(|f| (!f.is_empty()).then(|| f.remove(0)));
                    let (status, body) = match wanted {
                        _ if failure.is_some() => (failure.unwrap(), b"try again".to_vec()),
                        Some(t) if auth.as_deref() != Some(&format!("Bearer {t}")) => {
                            (401, b"unauthorized".to_vec())
                        }
                        _ => routes
                            .lock()
                            .unwrap()
                            .get(&key)
                            .cloned()
                            .unwrap_or((404, b"not found".to_vec())),
                    };
                    let head = format!(
                        "HTTP/1.1 {status} X\r\nConnection: close\r\nRetry-After: 0\r\nContent-Length: {}\r\n\r\n",
                        body.len()
                    );
                    let _ = sock.write_all(head.as_bytes());
                    let _ = sock.write_all(&body);
                });
            }
        });
        server
    }

    fn host(&self) -> String {
        format!("127.0.0.1:{}", self.port)
    }

    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.host())
    }

    fn route(&self, path: &str, body: &[u8]) {
        self.routes
            .lock()
            .unwrap()
            .insert(path.to_string(), (200, body.to_vec()));
    }

    /// `path` answers `statuses` first, one per request.
    fn fail_first(&self, path: &str, statuses: &[u16]) {
        (self.failures.lock().unwrap()).insert(path.to_string(), statuses.to_vec());
    }

    fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }

    fn hits(&self, path: &str) -> usize {
        self.seen().iter().filter(|s| s.path == path).count()
    }
}

fn platform() -> (String, String) {
    oxid::provider::registry::detect_platform()
}

fn platform_dir() -> String {
    let (os, arch) = platform();
    format!("{os}_{arch}")
}

/// A provider package for `ty` `version` of this platform: a zip with its "binary".
fn package(ty: &str, version: &str) -> Vec<u8> {
    let mut buf = std::io::Cursor::new(Vec::new());
    {
        let mut zip = zip::ZipWriter::new(&mut buf);
        zip.start_file(
            format!("terraform-provider-{ty}_v{version}"),
            zip::write::SimpleFileOptions::default(),
        )
        .unwrap();
        zip.write_all(format!("#!/bin/sh\n# {ty} {version}\n").as_bytes())
            .unwrap();
        zip.finish().unwrap();
    }
    buf.into_inner()
}

fn h1(zip: &[u8]) -> String {
    oxid::provider::registry::h1_hash(zip).unwrap()
}

mod gpg {
    use pgp::composed::{
        ArmorOptions, DetachedSignature, KeyType, SecretKeyParamsBuilder, SignedPublicKey,
        SignedSecretKey,
    };
    use pgp::crypto::hash::HashAlgorithm;
    use pgp::ser::Serialize;
    use pgp::types::Password;

    pub fn keypair() -> (SignedSecretKey, String) {
        let mut params = SecretKeyParamsBuilder::default();
        params
            .key_type(KeyType::Ed25519Legacy)
            .can_certify(true)
            .can_sign(true)
            .primary_user_id("Test <t@example.com>".into());
        let secret = params
            .build()
            .unwrap()
            .generate(rand::thread_rng())
            .unwrap();
        let public = SignedPublicKey::from(secret.clone())
            .to_armored_string(ArmorOptions::default())
            .unwrap();
        (secret, public)
    }

    pub fn sign(key: &SignedSecretKey, data: &[u8]) -> Vec<u8> {
        DetachedSignature::sign_binary_data(
            rand::thread_rng(),
            &key.primary_key,
            &Password::empty(),
            HashAlgorithm::Sha256,
            data,
        )
        .unwrap()
        .to_bytes()
        .unwrap()
    }
}

/// A test project: a working directory with an isolated HOME and its own CLI configuration.
struct Project {
    dir: tempfile::TempDir,
    env: Vec<(String, String)>,
}

impl Project {
    fn new(main_tf: &str) -> Project {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("main.tf"), main_tf).unwrap();
        Project {
            dir,
            env: Vec::new(),
        }
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn rc(&self) -> PathBuf {
        self.path().join("cli.tfrc")
    }

    /// Write the CLI configuration (`TF_CLI_CONFIG_FILE`).
    fn cli_config(&self, text: &str) {
        std::fs::write(self.rc(), text).unwrap();
    }

    fn env(mut self, k: &str, v: &str) -> Self {
        self.env.push((k.to_string(), v.to_string()));
        self
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
        cmd.current_dir(self.path())
            .args(args)
            .env("NO_COLOR", "1")
            .env("HOME", self.path())
            .env("TF_CLI_CONFIG_FILE", self.rc())
            .env("OXID_TEST_FAULT", "allow-local:providers")
            .env_remove("TF_PLUGIN_CACHE_DIR")
            .env_remove("XDG_DATA_HOME")
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("OXID_DATABASE_URL")
            .stdin(Stdio::null());
        for (k, _) in std::env::vars() {
            if k.starts_with("TF_TOKEN_") {
                cmd.env_remove(k);
            }
        }
        for (k, v) in &self.env {
            cmd.env(k, v);
        }
        cmd
    }

    fn init(&self) -> Output {
        self.command(&["init"]).output().unwrap()
    }

    #[track_caller]
    fn init_ok(&self) -> String {
        let o = self.init();
        let t = text(&o);
        assert!(o.status.success(), "oxid init failed:\n{t}");
        t
    }

    #[track_caller]
    fn init_err(&self) -> String {
        let o = self.init();
        let t = text(&o);
        assert!(!o.status.success(), "oxid init succeeded:\n{t}");
        t
    }

    fn lock(&self) -> LockFile {
        LockFile::load(&self.path().join(".terraform.lock.hcl")).unwrap()
    }
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

fn requires(source: &str, version: &str) -> String {
    format!(
        "terraform {{\n  required_providers {{\n    null = {{ source = \"{source}\", version = \"{version}\" }}\n  }}\n}}\n"
    )
}

/// Every file below `dir`, relative.
fn files(dir: &Path) -> Vec<String> {
    fn walk(base: &Path, dir: &Path, out: &mut Vec<String>) {
        for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(base, &p, out);
            } else {
                // `/`-separated on Windows too.
                let rel = p.strip_prefix(base).unwrap().display().to_string();
                out.push(rel.replace('\\', "/"));
            }
        }
    }
    let mut out = Vec::new();
    walk(dir, dir, &mut out);
    out.sort();
    out
}

// ─── Private registries (5.7) ────────────────────────────────────────────────

/// A private registry serving `acme/null` 1.0.0 with `providers_v1` (relative or absolute),
/// its archive and checksums on a second server (`files`). `signer` signs the checksums;
/// the registry hands out `published` as its key.
struct Registry {
    api: Server,
    files: Server,
    zip: Vec<u8>,
}

impl Registry {
    fn start(absolute: bool, published: &str, signer: &pgp::composed::SignedSecretKey) -> Self {
        let (api, files) = (Server::start(), Server::start());
        let providers_v1 = match absolute {
            true => api.url("/api/providers/"),
            false => "/v1/providers/".to_string(),
        };
        let base = match absolute {
            true => "/api/providers",
            false => "/v1/providers",
        };
        api.route(
            "/.well-known/terraform.json",
            format!(r#"{{"providers.v1":"{providers_v1}"}}"#).as_bytes(),
        );
        let (os, arch) = platform();
        api.route(
            &format!("{base}/acme/null/versions"),
            format!(
                r#"{{"versions":[{{"version":"1.0.0","protocols":["5.0"],"platforms":[{{"os":"{os}","arch":"{arch}"}}]}}]}}"#
            )
            .as_bytes(),
        );
        let zip = package("null", "1.0.0");
        let name = format!("terraform-provider-null_1.0.0_{os}_{arch}.zip");
        let sums = format!("{}  {name}\n", sha256(&zip));
        files.route(&format!("/dl/{name}"), &zip);
        files.route("/dl/SHA256SUMS", sums.as_bytes());
        files.route("/dl/SHA256SUMS.sig", &gpg::sign(signer, sums.as_bytes()));
        let body = serde_json::json!({
            "os": os,
            "arch": arch,
            "filename": name,
            "download_url": files.url(&format!("/dl/{name}")),
            "shasum": sha256(&zip),
            "protocols": ["5.0"],
            "shasums_url": files.url("/dl/SHA256SUMS"),
            "shasums_signature_url": files.url("/dl/SHA256SUMS.sig"),
            "signing_keys": {"gpg_public_keys": [{"ascii_armor": published}]},
        });
        api.route(
            &format!("{base}/acme/null/1.0.0/download/{os}/{arch}"),
            body.to_string().as_bytes(),
        );
        Registry { api, files, zip }
    }

    fn source(&self) -> String {
        format!("{}/acme/null", self.api.host())
    }
}

fn sha256(b: &[u8]) -> String {
    oxid::provider::registry::sha256_hex(b)
}

/// Discovery with a relative `providers.v1`, a token the registry requires (from a
/// `credentials` block), sent to the registry's API only: never to the download host.
#[test]
fn test_private_registry_with_token() {
    let (secret, public) = gpg::keypair();
    let reg = Registry::start(false, &public, &secret);
    *reg.api.require.lock().unwrap() = Some("s3cret-token".into());
    let p = Project::new(&requires(&reg.source(), "1.0.0"));

    // Without the token the registry refuses.
    let out = p.init_err();
    assert!(out.contains("401"), "{out}");

    p.cli_config(&format!(
        "credentials \"{}\" {{\n  token = \"s3cret-token\"\n}}\n",
        reg.api.host()
    ));
    let out = p.init_ok();
    assert!(!out.contains("s3cret"), "{out}");
    let seen = reg.api.seen();
    assert!(seen.iter().any(|s| s.path == "/.well-known/terraform.json"));
    assert!(
        seen.iter()
            .rev()
            .take(3)
            .all(|s| s.auth.as_deref() == Some("Bearer s3cret-token")),
        "{seen:?}"
    );
    let downloads = reg.files.seen();
    assert_eq!(downloads.len(), 3, "{downloads:?}");
    assert!(downloads.iter().all(|s| s.auth.is_none()), "{downloads:?}");

    let lock = p.lock();
    let entry = &lock.providers[&reg.source()];
    assert_eq!(entry.version, "1.0.0");
    assert!(entry.hashes.contains(&format!("zh:{}", sha256(&reg.zip))));
    assert!(entry.hashes.contains(&h1(&reg.zip)));
    assert!(
        !std::fs::read_to_string(p.path().join(".terraform.lock.hcl"))
            .unwrap()
            .contains("s3cret")
    );
}

/// An absolute `providers.v1` URL works the same.
#[test]
fn test_private_registry_absolute_service_url() {
    let (secret, public) = gpg::keypair();
    let reg = Registry::start(true, &public, &secret);
    let p = Project::new(&requires(&reg.source(), "~> 1.0"));
    p.init_ok();
    assert!(reg.api.hits("/api/providers/acme/null/versions") == 1);
    assert_eq!(p.lock().providers[&reg.source()].version, "1.0.0");
}

/// An absolute `providers.v1` on another host gets no token (security requirement 4); the
/// registry host's own discovery request does.
#[test]
fn test_private_registry_token_withheld_from_another_api_host() {
    let (secret, public) = gpg::keypair();
    let reg = Registry::start(true, &public, &secret);
    // The same API, served from a second host the discovery document names.
    let other = Server::start();
    *other.routes.lock().unwrap() = reg.api.routes.lock().unwrap().clone();
    reg.api.route(
        "/.well-known/terraform.json",
        format!(r#"{{"providers.v1":"{}"}}"#, other.url("/api/providers/")).as_bytes(),
    );
    let p = Project::new(&requires(&reg.source(), "1.0.0"));
    p.cli_config(&format!(
        "credentials \"{}\" {{\n  token = \"s3cret-token\"\n}}\n",
        reg.api.host()
    ));
    p.init_ok();
    let disco = reg.api.seen();
    assert!(
        disco
            .iter()
            .all(|s| s.auth.as_deref() == Some("Bearer s3cret-token")),
        "{disco:?}"
    );
    let api = other.seen();
    assert!(api.len() >= 2, "{api:?}");
    assert!(api.iter().all(|s| s.auth.is_none()), "{api:?}");
    assert_eq!(p.lock().providers[&reg.source()].version, "1.0.0");
}

/// Checksums signed by a key other than the registry's are refused, and nothing is locked.
#[test]
fn test_private_registry_bad_signature_is_refused() {
    let (_, public) = gpg::keypair();
    let (other, _) = gpg::keypair();
    let reg = Registry::start(false, &public, &other);
    let p = Project::new(&requires(&reg.source(), "1.0.0"));
    let out = p.init_err();
    assert!(out.contains("bad SHA256SUMS signature"), "{out}");
    assert!(p.lock().providers.is_empty());
}

/// A registry host without `providers.v1` is reported as such.
#[test]
fn test_registry_without_provider_service() {
    let api = Server::start();
    api.route(
        "/.well-known/terraform.json",
        br#"{"modules.v1":"/v1/modules/"}"#,
    );
    let p = Project::new(&requires(&format!("{}/acme/null", api.host()), "1.0.0"));
    let out = p.init_err();
    assert!(
        out.contains("does not offer the providers.v1 service"),
        "{out}"
    );
}

// ─── Network mirrors (5.8) ───────────────────────────────────────────────────

/// A network mirror at `/m/` serving `example.com/acme/null` 1.0.0 and 1.1.0, listing
/// `hashes` for 1.1.0's archive (its real `h1:` when `None`).
fn mirror(hashes: Option<Vec<String>>) -> (Server, Vec<u8>) {
    mirror_of("example.com", hashes)
}

/// [`mirror`] for the provider host `host`.
fn mirror_of(host: &str, hashes: Option<Vec<String>>) -> (Server, Vec<u8>) {
    let m = Server::start();
    m.route(
        &format!("/m/{host}/acme/null/index.json"),
        br#"{"versions":{"1.0.0":{},"1.1.0":{}}}"#,
    );
    let zip = package("null", "1.1.0");
    let hashes = hashes.unwrap_or_else(|| vec![h1(&zip)]);
    let doc = serde_json::json!({"archives": {
        platform_dir(): {"url": "../../../../dl/null-1.1.0.zip", "hashes": hashes},
        "plan9_amd64": {"url": "https://elsewhere.example/x.zip"},
    }});
    m.route(
        &format!("/m/{host}/acme/null/1.1.0.json"),
        doc.to_string().as_bytes(),
    );
    m.route("/dl/null-1.1.0.zip", &zip);
    (m, zip)
}

fn mirror_config(m: &Server, extra: &str) -> String {
    format!(
        "provider_installation {{\n  network_mirror {{\n    url = \"{}\"\n{extra}  }}\n}}\n",
        m.url("/m")
    )
}

/// Index, version document (an archive URL relative to it), download and verification
/// against the mirror's hashes; the lock file records them.
#[test]
fn test_network_mirror_installs_and_locks() {
    let (m, zip) = mirror(None);
    let p = Project::new(&requires("example.com/acme/null", "~> 1.0"));
    p.cli_config(&mirror_config(&m, ""));
    let out = p.init_ok();
    assert!(out.contains("Incomplete lock file information"), "{out}");
    let lock = p.lock();
    let entry = &lock.providers["example.com/acme/null"];
    assert_eq!(entry.version, "1.1.0");
    assert_eq!(entry.hashes, vec![h1(&zip)]);
    assert_eq!(m.hits("/dl/null-1.1.0.zip"), 1);
    // Installed: a second init uses the cache.
    let out = p.init_ok();
    assert!(out.contains("Using cached provider"), "{out}");
    assert_eq!(m.hits("/dl/null-1.1.0.zip"), 1);
}

/// #94: a mirror answering 503, 502 or 429 (`Retry-After`) once or twice is asked again: init
/// succeeds; a request failing 3 times fails init.
#[test]
fn test_transient_failures_are_retried() {
    let (m, _) = mirror(None);
    m.fail_first("/m/example.com/acme/null/index.json", &[502]);
    m.fail_first("/dl/null-1.1.0.zip", &[503, 429]);
    let p = Project::new(&requires("example.com/acme/null", "1.1.0"));
    p.cli_config(&mirror_config(&m, ""));
    p.init_ok();
    assert_eq!(m.hits("/dl/null-1.1.0.zip"), 3);
    assert_eq!(m.hits("/m/example.com/acme/null/index.json"), 2);

    let (m, _) = mirror(None);
    m.fail_first("/dl/null-1.1.0.zip", &[503, 503, 503]);
    let p = Project::new(&requires("example.com/acme/null", "1.1.0"));
    p.cli_config(&mirror_config(&m, ""));
    let out = p.init_err();
    assert!(out.contains("503"), "{out}");
    assert_eq!(m.hits("/dl/null-1.1.0.zip"), 3);
}

/// An archive that matches none of the hashes the mirror lists, or none of the lock file's,
/// is refused (and downloaded once: a mismatch is not retried).
#[test]
fn test_network_mirror_wrong_hash_is_refused() {
    let (m, _) = mirror(Some(vec![format!("h1:{}", "A".repeat(43) + "=")]));
    let p = Project::new(&requires("example.com/acme/null", "1.1.0"));
    p.cli_config(&mirror_config(&m, ""));
    let out = p.init_err();
    assert!(
        out.contains("doesn't match any of the checksums the mirror lists"),
        "{out}"
    );
    assert!(p.lock().providers.is_empty());
    assert_eq!(m.hits("/dl/null-1.1.0.zip"), 1);

    let (m, _) = mirror(None);
    p.cli_config(&mirror_config(&m, ""));
    std::fs::write(
        p.path().join(".terraform.lock.hcl"),
        "provider \"example.com/acme/null\" {\n  version = \"1.1.0\"\n  hashes = [\"h1:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\"]\n}\n",
    )
    .unwrap();
    let out = p.init_err();
    assert!(
        out.contains("doesn't match any of the checksums previously recorded"),
        "{out}"
    );
}

/// `include` and `exclude` decide which providers the mirror serves.
#[test]
fn test_network_mirror_include_exclude() {
    let (m, _) = mirror(None);
    let p = Project::new(&requires("example.com/acme/null", "1.1.0"));
    p.cli_config(&mirror_config(
        &m,
        "    exclude = [\"example.com/acme/null\"]\n",
    ));
    let out = p.init_err();
    assert!(
        out.contains("was not found in any of the search locations"),
        "{out}"
    );
    assert!(m.seen().is_empty(), "{:?}", m.seen());

    p.cli_config(&mirror_config(
        &m,
        "    include = [\"example.com/acme/*\"]\n",
    ));
    p.init_ok();
    assert_eq!(p.lock().providers["example.com/acme/null"].version, "1.1.0");
}

/// A provider host with a port is a path in the mirror, not a URL scheme; a version the
/// mirror has for other platforms only is not available here.
#[test]
fn test_network_mirror_host_with_port_and_other_platforms() {
    let (m, _) = mirror_of("example.com:8443", None);
    let p = Project::new(&requires("example.com:8443/acme/null", "1.1.0"));
    p.cli_config(&mirror_config(&m, ""));
    p.init_ok();
    assert_eq!(
        p.lock().providers["example.com:8443/acme/null"].version,
        "1.1.0"
    );

    // 1.0.0 is in the index, but its version document has no archive for this platform.
    m.route(
        "/m/example.com:8443/acme/null/1.0.0.json",
        br#"{"archives":{"plan9_amd64":{"url":"x.zip"}}}"#,
    );
    let p = Project::new(&requires("example.com:8443/acme/null", "1.0.0"));
    p.cli_config(&mirror_config(&m, ""));
    let out = p.init_err();
    assert!(out.contains("is not available for"), "{out}");
}

/// A mirror URL that is not https is refused (outside the debug-only test fault).
#[test]
fn test_network_mirror_must_be_https() {
    let p = Project::new(&requires("example.com/acme/null", "1.1.0"))
        .env("OXID_TEST_FAULT", "none:none");
    p.cli_config(
        "provider_installation {\n  network_mirror {\n    url = \"http://127.0.0.1:9/m/\"\n  }\n}\n",
    );
    let out = p.init_err();
    assert!(out.contains("must use the https: scheme"), "{out}");
}

// ─── Shared plugin cache (5.8) ───────────────────────────────────────────────

/// Two working directories share one cache in OpenTofu's layout: one download, nothing of
/// oxid's in the package directory, oxid's records in each `.oxid/providers-meta/`.
#[test]
fn test_shared_cache_between_working_directories() {
    let (m, _) = mirror(None);
    let cache = tempfile::tempdir().unwrap();
    let main = requires("example.com/acme/null", "1.1.0");
    let a = Project::new(&main).env("TF_PLUGIN_CACHE_DIR", cache.path().to_str().unwrap());
    a.cli_config(&mirror_config(&m, ""));
    a.init_ok();
    let pkg = format!("example.com/acme/null/1.1.0/{}", platform_dir());
    assert_eq!(
        files(cache.path()),
        vec![format!("{pkg}/terraform-provider-null_v1.1.0")]
    );
    assert!(a
        .path()
        .join(".oxid/providers-meta")
        .join(&pkg)
        .join(".oxid-verified")
        .is_file());
    assert!(!a.path().join(".oxid/providers/example.com").exists());

    // The second directory has the lock file (as a committed one): no download. The cache
    // is named in its CLI configuration this time.
    let b = Project::new(&main);
    std::fs::copy(
        a.path().join(".terraform.lock.hcl"),
        b.path().join(".terraform.lock.hcl"),
    )
    .unwrap();
    b.cli_config(&format!(
        "plugin_cache_dir = \"{}\"\n{}",
        // `/` in an HCL string (a `\` starts an escape there), on Windows too.
        cache.path().display().to_string().replace('\\', "/"),
        mirror_config(&m, "")
    ));
    let out = b.init_ok();
    assert!(out.contains("Using cached provider"), "{out}");
    assert_eq!(m.hits("/dl/null-1.1.0.zip"), 1);
    assert_eq!(files(cache.path()).len(), 1);

    // A package changed in the cache is not used, and not replaced either.
    std::fs::write(
        cache
            .path()
            .join(&pkg)
            .join("terraform-provider-null_v1.1.0"),
        "evil",
    )
    .unwrap();
    let out = b.init_err();
    assert!(out.contains("holds another package"), "{out}");
}

/// #166: a package of a shared cache runs from a link in the working directory's private
/// records (hashed through it), and a cache other users may write is reported.
#[cfg(unix)]
#[test]
fn test_shared_cache_runs_a_private_link_and_reports_open_caches() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let (m, _) = mirror(None);
    let cache = tempfile::tempdir().unwrap();
    let main = requires("example.com/acme/null", "1.1.0");
    let p = Project::new(&main).env("TF_PLUGIN_CACHE_DIR", cache.path().to_str().unwrap());
    p.cli_config(&mirror_config(&m, ""));
    let out = p.init_ok();
    assert!(
        !out.contains("shared provider cache is not private"),
        "{out}"
    );
    let pkg = format!("example.com/acme/null/1.1.0/{}", platform_dir());
    let shared = (cache.path().join(&pkg)).join("terraform-provider-null_v1.1.0");
    // The provider is shown where it is kept, not as its private copy.
    assert!(!out.contains(".oxid-exec-"), "{out}");
    assert!(out.contains(shared.to_str().unwrap()), "{out}");
    let meta = p.path().join(".oxid/providers-meta").join(&pkg);
    // The private copies of this binary: names and inodes.
    let copies = || -> Vec<(String, u64)> {
        (std::fs::read_dir(&meta).unwrap().flatten())
            .filter(|e| e.file_name().to_string_lossy().starts_with(".oxid-exec-"))
            .map(|e| {
                (
                    e.file_name().to_string_lossy().into_owned(),
                    e.metadata().unwrap().ino(),
                )
            })
            .collect()
    };
    let ino = std::fs::metadata(&shared).unwrap().ino();
    let first = copies();
    assert_eq!(first.len(), 1, "{first:?}");
    assert_eq!(first[0].1, ino, "a hard link");
    // One name per package hash (`.oxid-exec-<16 hex>-<binary>`), none per process.
    let (hash, rest) = first[0].0.strip_prefix(".oxid-exec-").unwrap().split_at(16);
    assert!(hash.bytes().all(|b| b.is_ascii_hexdigit()), "{first:?}");
    assert_eq!(rest, "-terraform-provider-null_v1.1.0", "{first:?}");
    // A later run starts the same file: no new one.
    p.init_ok();
    assert_eq!(copies(), first, "reused");

    // M5: two runs at once share the one copy.
    let runs: Vec<_> = (0..2)
        .map(|_| {
            p.command(&["init"])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    for r in runs {
        let o = r.wait_with_output().unwrap();
        assert!(o.status.success(), "{}", text(&o));
    }
    assert_eq!(copies(), first, "shared by concurrent runs");
    // A copy of a package no longer in the cache (another hash) and an old per-process name
    // are swept; the current one is kept.
    std::fs::write(
        meta.join(".oxid-exec-0123456789abcdef-terraform-provider-null_v1.1.0"),
        "x",
    )
    .unwrap();
    std::fs::write(
        meta.join(".oxid-exec-99999-0-terraform-provider-null_v1.1.0"),
        "x",
    )
    .unwrap();
    p.init_ok();
    assert_eq!(copies(), first, "stale copies swept");

    // M6: a binary another user may rewrite in place is copied, not linked.
    std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o757)).unwrap();
    let out = p.init_ok();
    assert!(
        out.contains("shared provider cache is not private"),
        "{out}"
    );
    let now = copies();
    assert_eq!(now.len(), 1, "{now:?}");
    assert_ne!(now[0].1, ino, "a copy, not a link to the shared inode");
    let mode = std::fs::metadata(meta.join(&now[0].0))
        .unwrap()
        .permissions()
        .mode();
    assert_eq!(mode & 0o777, 0o700, "owner-only");
    std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o755)).unwrap();

    std::fs::set_permissions(cache.path(), std::fs::Permissions::from_mode(0o777)).unwrap();
    let out = p.init_ok();
    assert!(
        out.contains("shared provider cache is not private"),
        "{out}"
    );
    assert!(out.contains(&cache.path().display().to_string()), "{out}");
}

/// #160: an install removes the staging directories a killed install left (older than an
/// hour), not a fresh one another install may be using.
#[cfg(unix)]
#[test]
fn test_stale_staging_directories_are_swept() {
    let (m, _) = mirror(None);
    let p = Project::new(&requires("example.com/acme/null", "1.1.0"));
    p.cli_config(&mirror_config(&m, ""));
    let parent = p.path().join(".oxid/providers/example.com/acme/null");
    std::fs::create_dir_all(parent.join(".oxid-tmpOLD/x")).unwrap();
    std::fs::create_dir_all(parent.join(".oxid-tmpNEW")).unwrap();
    let old = std::time::SystemTime::now() - std::time::Duration::from_secs(2 * 3600);
    std::fs::File::open(parent.join(".oxid-tmpOLD"))
        .unwrap()
        .set_modified(old)
        .unwrap();
    p.init_ok();
    assert!(!parent.join(".oxid-tmpOLD").exists());
    assert!(parent.join(".oxid-tmpNEW").exists());
}

/// Packages installed in the working directory's own cache before a shared cache was set
/// are still used.
#[test]
fn test_shared_cache_keeps_the_working_directory_cache() {
    let (m, _) = mirror(None);
    let p = Project::new(&requires("example.com/acme/null", "1.1.0"));
    p.cli_config(&mirror_config(&m, ""));
    p.init_ok();
    let cache = tempfile::tempdir().unwrap();
    let p = p.env("TF_PLUGIN_CACHE_DIR", cache.path().to_str().unwrap());
    let out = p.init_ok();
    assert!(out.contains("Using cached provider"), "{out}");
    assert_eq!(m.hits("/dl/null-1.1.0.zip"), 1);
    assert!(files(cache.path()).is_empty());
}

/// Two `oxid init` at once on one empty cache: both succeed, one package, no leftovers.
#[test]
fn test_shared_cache_concurrent_inits() {
    let (m, _) = mirror(None);
    let cache = tempfile::tempdir().unwrap();
    let main = requires("example.com/acme/null", "1.1.0");
    let projects: Vec<Project> = (0..2)
        .map(|_| {
            let p = Project::new(&main).env("TF_PLUGIN_CACHE_DIR", cache.path().to_str().unwrap());
            p.cli_config(&mirror_config(&m, ""));
            p
        })
        .collect();
    let children: Vec<_> = projects
        .iter()
        .map(|p| {
            p.command(&["init"])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    for c in children {
        let o = c.wait_with_output().unwrap();
        assert!(o.status.success(), "{}", text(&o));
    }
    let pkg = format!("example.com/acme/null/1.1.0/{}", platform_dir());
    assert_eq!(
        files(cache.path()),
        vec![format!("{pkg}/terraform-provider-null_v1.1.0")]
    );
    let entries: Vec<_> = std::fs::read_dir(cache.path().join("example.com/acme/null/1.1.0"))
        .unwrap()
        .flatten()
        .map(|e| e.file_name())
        .collect();
    assert_eq!(entries.len(), 1, "{entries:?}");
}

/// `tofu` on this machine (the public registries must be reachable); `None` skips the test
/// (a failure under CI, see `common::require`).
fn tofu() -> Option<PathBuf> {
    common::require("tofu", "shares a plugin cache with tofu")
}

fn tofu_init(tofu: &Path, dir: &Path, cache: &Path) -> String {
    let o = Command::new(tofu)
        .args(["init", "-no-color", "-input=false"])
        .current_dir(dir)
        .env("HOME", dir)
        .env("TF_CLI_CONFIG_FILE", dir.join("cli.tfrc"))
        .env("TF_PLUGIN_CACHE_DIR", cache)
        .stdin(Stdio::null())
        .output()
        .unwrap();
    let t = text(&o);
    assert!(o.status.success(), "tofu init failed:\n{t}");
    t
}

/// A cache `tofu init` filled is used by oxid (no download), and one oxid filled is used by
/// `tofu init`, which still verifies it against the lock file.
#[test]
fn test_shared_cache_with_tofu() {
    let Some(tofu) = tofu() else { return };
    let cache = tempfile::tempdir().unwrap();
    let main = requires("registry.opentofu.org/hashicorp/null", "3.2.4");

    // tofu fills the cache; oxid uses it.
    let t = Project::new(&main);
    t.cli_config("");
    tofu_init(&tofu, t.path(), cache.path());
    let o = Project::new(&main).env("TF_PLUGIN_CACHE_DIR", cache.path().to_str().unwrap());
    std::fs::copy(
        t.path().join(".terraform.lock.hcl"),
        o.path().join(".terraform.lock.hcl"),
    )
    .unwrap();
    let before = files(cache.path());
    let out = o.init_ok();
    assert!(out.contains("Using cached provider"), "{out}");
    assert_eq!(files(cache.path()), before);

    // oxid fills another cache; tofu uses it and verifies it.
    let cache = tempfile::tempdir().unwrap();
    let o = Project::new(&main).env("TF_PLUGIN_CACHE_DIR", cache.path().to_str().unwrap());
    o.init_ok();
    let t = Project::new(&main);
    std::fs::copy(
        o.path().join(".terraform.lock.hcl"),
        t.path().join(".terraform.lock.hcl"),
    )
    .unwrap();
    t.cli_config("");
    let out = tofu_init(&tofu, t.path(), cache.path());
    assert!(out.contains("from the shared cache directory"), "{out}");
}

// ─── -lockfile=readonly (5.6) ────────────────────────────────────────────────

/// In-process tests read the CLI configuration: none of this machine's.
fn isolate() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        std::env::set_var("TF_CLI_CONFIG_FILE", "/nonexistent/oxid-test.tfrc");
        std::env::remove_var("TF_PLUGIN_CACHE_DIR");
    });
}

/// A filesystem mirror with `example.com/acme/null` 1.0.0 and 1.1.0 (packed).
fn fs_mirror(dir: &Path) -> PathBuf {
    let m = dir.join("mirror/example.com/acme/null");
    std::fs::create_dir_all(&m).unwrap();
    for v in ["1.0.0", "1.1.0"] {
        std::fs::write(
            m.join(format!(
                "terraform-provider-null_{v}_{}.zip",
                platform_dir()
            )),
            package("null", v),
        )
        .unwrap();
    }
    dir.join("mirror")
}

fn readonly_manager(dir: &Path, upgrade: bool) -> oxid::provider::manager::ProviderManager {
    oxid::provider::manager::ProviderManager::new(dir.join(".oxid/providers"))
        .with_lock_file(dir.join(".terraform.lock.hcl"))
        .with_plugin_dirs(vec![dir.join("mirror")])
        .with_upgrade(upgrade)
        .with_readonly_lock(true)
}

/// Readonly: a provider missing from the lock file, or a new version, is refused; an
/// up-to-date lock file is used as it is and never rewritten.
#[tokio::test]
async fn test_readonly_lock_file() {
    isolate();
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    fs_mirror(d);
    let lock_path = d.join(".terraform.lock.hcl");

    let e = readonly_manager(d, false)
        .ensure_provider("example.com/acme/null", "1.0.0")
        .await
        .unwrap_err();
    assert!(
        format!("{e:#}").contains("Provider dependency changes detected"),
        "{e:#}"
    );
    assert!(!lock_path.exists());

    // Locked at 1.0.0 with its hash, written by hand: used, and the file is not rewritten.
    let locked = format!(
        "provider \"example.com/acme/null\" {{\n  version = \"1.0.0\"\n  hashes = [\"{}\"]\n}}\n",
        h1(&package("null", "1.0.0"))
    );
    std::fs::write(&lock_path, &locked).unwrap();
    let p = readonly_manager(d, false)
        .ensure_provider("example.com/acme/null", "~> 1.0")
        .await
        .unwrap();
    assert!(p.binary.is_file());
    assert_eq!(std::fs::read_to_string(&lock_path).unwrap(), locked);

    // -upgrade would move it to 1.1.0: refused.
    let e = readonly_manager(d, true)
        .ensure_provider("example.com/acme/null", "~> 1.0")
        .await
        .unwrap_err();
    assert!(
        format!("{e:#}").contains("Provider dependency changes detected"),
        "{e:#}"
    );
    assert_eq!(std::fs::read_to_string(&lock_path).unwrap(), locked);

    // A locked version without hashes: installed and checked, the new hash not saved.
    let bare = "provider \"example.com/acme/null\" {\n  version = \"1.0.0\"\n  hashes = []\n}\n";
    std::fs::write(&lock_path, bare).unwrap();
    std::fs::remove_dir_all(d.join(".oxid")).unwrap();
    readonly_manager(d, false)
        .ensure_provider("example.com/acme/null", "1.0.0")
        .await
        .unwrap();
    assert_eq!(std::fs::read_to_string(&lock_path).unwrap(), bare);
}
