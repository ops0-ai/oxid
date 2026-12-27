//! The azurerm reader (design 0008, 5.2.3; no live Azure). Against the Azurite emulator in
//! docker: tofu-written states read with an access key and a SAS token, the `<key>env:<ws>`
//! layout, a leased blob read without touching the lease, `sync`, `terraform_remote_state`,
//! a missing container, and the account key listed through Resource Manager. Against a local
//! stub: the Azure AD token requests (client secret, OIDC, workload identity, managed identity,
//! Azure CLI), boolean variables, retries, timeouts, blob listing pages, and the metadata
//! host's https rule. Blobs are reached path style (`OXID_TEST_AZURE_BLOB_URL`, debug builds
//! only) so no `*.localhost` name has to resolve. Without docker or tofu the Azurite test
//! skips, except under CI, where it fails.

use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use crate::harness::*;

/// Azurite's well-known development account.
const ACCOUNT: &str = "devstoreaccount1";
const KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

/// A missing prerequisite: skipped locally, a failure under CI (as `common::pg_url`).
fn skip(why: &str) {
    crate::common::skip(why);
}

/// A metadata host document pointing Azure AD and Resource Manager at `stub` and blobs at
/// `<account>.blob.<storage>`.
fn metadata(stub: &str, storage: &str) -> String {
    serde_json::json!({
        "authentication": {
            "loginEndpoint": stub,
            "audiences": ["https://management.core.windows.net/"],
        },
        "resourceManager": format!("{stub}/"),
        "suffixes": { "storage": storage },
    })
    .to_string()
}

fn backend(metadata_host: &str, extra: &str, tf: &str) -> String {
    format!(
        "terraform {{\n  backend \"azurerm\" {{\n    storage_account_name = \"{ACCOUNT}\"\n    container_name = \"tfstate\"\n    key = \"app.tfstate\"\n    metadata_host = \"{metadata_host}\"\n{extra}  }}\n}}\n{tf}"
    )
}

/// The port a stub request was sent to (its Host header).
fn port_of(r: &Request) -> String {
    let host = r.header("host").unwrap_or("");
    host.rsplit(':').next().unwrap_or("").to_string()
}

// ─── Azurite ────────────────────────────────────────────────────────────────

/// The OS of the containers the Docker daemon runs (`linux`, `windows`), or `None` when it
/// does not answer (`docker info` hangs while it is down: 10s at most).
fn docker_os() -> Option<String> {
    use std::io::Read;
    let mut c = Command::new("docker")
        .args(["info", "--format", "{{.OSType}}"])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .ok()?;
    for _ in 0..100 {
        if let Ok(Some(s)) = c.try_wait() {
            let mut os = String::new();
            c.stdout.take()?.read_to_string(&mut os).ok()?;
            return s.success().then(|| os.trim().to_string());
        }
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
    let _ = c.kill();
    let _ = c.wait();
    None
}

/// An Azurite blob service container, removed on drop.
struct Azurite {
    name: String,
    port: u16,
}

impl Drop for Azurite {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "-f", &self.name])
            .output();
    }
}

impl Azurite {
    fn start() -> Option<Azurite> {
        match docker_os().as_deref() {
            Some("linux") => {}
            // Azurite's image is Linux only: off Linux (no Docker, or a Windows-containers
            // daemon) not a missing prerequisite.
            _ => {
                crate::common::skip_without_linux_containers("Azurite needs Linux containers");
                return None;
            }
        }
        let name = format!(
            "oxid-test-azurite-{}",
            &uuid::Uuid::new_v4().simple().to_string()[..12]
        );
        let o = Command::new("docker")
            .args(["run", "-d", "--name", &name, "-p", "127.0.0.1::10000"])
            .args(["mcr.microsoft.com/azure-storage/azurite", "azurite-blob"])
            .args(["--blobHost", "0.0.0.0"])
            .output()
            .unwrap();
        let mut az = Azurite { name, port: 0 };
        assert!(o.status.success(), "docker run: {}", text(&o));
        let o = Command::new("docker")
            .args(["port", &az.name, "10000/tcp"])
            .output()
            .unwrap();
        az.port = String::from_utf8_lossy(&o.stdout)
            .lines()
            .next()
            .and_then(|l| l.rsplit(':').next()?.trim().parse().ok())
            .expect("the mapped port");
        for _ in 0..150 {
            if az.send("GET", "", "?comp=list", &[], "").is_ok() {
                return Some(az);
            }
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
        panic!("Azurite did not start");
    }

    /// The blob service base URL the reader is pointed at (path style).
    fn base(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    /// `method` on `path` (`<container>/<blob>`) with Shared Key, signed by oxid's signer
    /// (Azurite checks the signature).
    fn send(
        &self,
        method: &str,
        path: &str,
        query: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> Result<reqwest::blocking::Response, String> {
        let url = format!("{}/{ACCOUNT}/{path}{query}", self.base());
        let url = reqwest::Url::parse(&url).unwrap();
        let date = chrono::Utc::now()
            .format("%a, %d %b %Y %H:%M:%S GMT")
            .to_string();
        let mut ms = vec![("x-ms-date", date.as_str()), ("x-ms-version", "2021-12-02")];
        ms.extend_from_slice(headers);
        let auth = oxid::cloud_auth::azure::shared_key(ACCOUNT, KEY, method, &url, &ms, body.len())
            .unwrap();
        let client = reqwest::blocking::Client::new();
        let mut req = client
            .request(method.parse().unwrap(), url)
            .header("Authorization", auth)
            .body(body.to_string());
        for (k, v) in &ms {
            req = req.header(*k, *v);
        }
        let resp = req.send().map_err(|e| e.to_string())?;
        match resp.status().is_success() {
            true => Ok(resp),
            false => Err(format!("{method} {path}{query}: {}", resp.status())),
        }
    }

    fn put_blob(&self, name: &str, body: &str) {
        let path = format!("tfstate/{name}");
        let headers = [("x-ms-blob-type", "BlockBlob")];
        self.send("PUT", &path, "", &headers, body).unwrap();
    }
}

/// A state OpenTofu wrote: `main.tf` applied in `default` and in `stage` (local backend).
fn tofu_states(root: &Path, tf: &str) -> Option<(String, String)> {
    let dir = root.join("tofu");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("main.tf"), tf).unwrap();
    let tofu = |args: &[&str]| {
        Command::new("tofu")
            .current_dir(&dir)
            .args(args)
            .env("TF_IN_AUTOMATION", "1")
            .env_remove("TF_WORKSPACE")
            .output()
    };
    match tofu(&["init", "-input=false"]) {
        Ok(o) => assert!(o.status.success(), "tofu init: {}", text(&o)),
        Err(_) => {
            skip("tofu unavailable");
            return None;
        }
    }
    for args in [
        &["apply", "-auto-approve", "-input=false"][..],
        &["workspace", "new", "stage"],
        &["apply", "-auto-approve", "-input=false"],
    ] {
        let o = tofu(args).unwrap();
        assert!(o.status.success(), "tofu {args:?}: {}", text(&o));
    }
    let read = |p: &str| std::fs::read_to_string(dir.join(p)).unwrap();
    Some((
        read("terraform.tfstate"),
        read("terraform.tfstate.d/stage/terraform.tfstate"),
    ))
}

/// An account SAS for blobs (list and read), signed with the account key, and its signature.
fn account_sas() -> (String, String) {
    use base64::Engine as _;
    use hmac::Mac;
    let (sp, ss, srt, se, spr, sv) = (
        "rl",
        "b",
        "sco",
        "2099-01-01T00:00:00Z",
        "https,http",
        "2021-12-02",
    );
    let sts = format!("{ACCOUNT}\n{sp}\n{ss}\n{srt}\n\n{se}\n\n{spr}\n{sv}\n\n");
    let b64 = base64::engine::general_purpose::STANDARD;
    let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(&b64.decode(KEY).unwrap()).unwrap();
    mac.update(sts.as_bytes());
    let sig = b64.encode(mac.finalize().into_bytes());
    let mut q = reqwest::Url::parse("http://x/").unwrap();
    q.query_pairs_mut()
        .extend_pairs([("sv", sv), ("ss", ss), ("srt", srt), ("sp", sp), ("se", se)])
        .extend_pairs([("spr", spr), ("sig", sig.as_str())]);
    (format!("?{}", q.query().unwrap()), sig)
}

#[test]
fn azurerm_azurite_key_sas_workspaces_sync_and_remote_state() {
    let root = tempfile::tempdir().unwrap();
    let tf = "resource \"terraform_data\" \"a\" {\n  input = terraform.workspace\n}\noutput \"ws\" {\n  value = terraform.workspace\n}\n";
    let Some((default, stage)) = tofu_states(root.path(), tf) else {
        return;
    };
    let Some(az) = Azurite::start() else {
        return;
    };
    az.send("PUT", "tfstate", "?restype=container", &[], "")
        .unwrap();
    az.put_blob("app.tfstate", &default);
    az.put_blob("app.tfstateenv:stage", &stage);
    // tofu holds a lease while it writes: a read neither needs nor breaks it.
    let lease = [
        ("x-ms-lease-action", "acquire"),
        ("x-ms-lease-duration", "-1"),
    ];
    az.send("PUT", "tfstate/app.tfstate", "?comp=lease", &lease, "")
        .unwrap();
    // Azure AD and Resource Manager at a stub (the listKeys case); blobs at Azurite.
    let stub = Stub::start(move |r| {
        let doc = metadata(&format!("http://127.0.0.1:{}", port_of(r)), "unused.test");
        match (r.method.as_str(), r.path.as_str()) {
            ("GET", p) if p.starts_with("/metadata/endpoints?api-version=2023-11-01") => {
                (200, "application/json", doc)
            }
            ("POST", "/tid/oauth2/v2.0/token")
                if r.body.contains("client_secret=sec")
                    && r.body.contains("scope=https%3A%2F%2Fmanagement.core.windows.net%2F.default") =>
            {
                (200, "application/json", r#"{"access_token":"armtok"}"#.into())
            }
            ("POST", "/subscriptions/sub/resourceGroups/rg/providers/Microsoft.Storage/storageAccounts/devstoreaccount1/listKeys?api-version=2023-05-01")
                if r.header("authorization") == Some("Bearer armtok") =>
            {
                (200, "application/json", format!(r#"{{"keys":[{{"keyName":"key1","value":"{KEY}"}}]}}"#))
            }
            _ => (401, "application/json", r#"{"error":"invalid_client"}"#.into()),
        }
    });
    let host = format!("127.0.0.1:{}", stub.port);
    let blob = az.base();
    let with = |more: &[(&'static str, &str)]| {
        let mut env = vec![("OXID_TEST_AZURE_BLOB_URL", blob.clone())];
        env.extend(more.iter().map(|(k, v)| (*k, v.to_string())));
        env
    };
    let run = |dir: &Path, state: &Path, args: &[&str], env: &[(&'static str, String)]| {
        let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (*k, v.as_str())).collect();
        oxid(dir, state, args, &env)
    };
    let key = with(&[("ARM_ACCESS_KEY", KEY)]);

    // Access key, default workspace; the hint names the other workspace.
    let (dir, state) = project(root.path(), "app", &backend(&host, "", tf));
    let t = ok(run(&dir, &state, &["init"], &key));
    assert!(t.contains("/devstoreaccount1/tfstate/app.tfstate"), "{t}");
    assert!(t.contains("Imported 1"), "{t}");
    assert!(
        t.contains("Terraform workspace \"stage\" has state too"),
        "{t}"
    );
    let plain: Vec<(&str, &str)> = key.iter().map(|(k, v)| (*k, v.as_str())).collect();
    mirror_flow(&dir, &state, &plain, || {
        // As tofu writes it: the lease broken, the blob written, a lease taken again.
        let broken = [
            ("x-ms-lease-action", "break"),
            ("x-ms-lease-break-period", "0"),
        ];
        az.send("PUT", "tfstate/app.tfstate", "?comp=lease", &broken, "")
            .unwrap();
        az.put_blob("app.tfstate", &bumped(&default));
        az.send("PUT", "tfstate/app.tfstate", "?comp=lease", &lease, "")
            .unwrap();
    });
    no_changes(&dir, &state, &plain);
    let props = az.send("HEAD", "tfstate/app.tfstate", "", &[], "").unwrap();
    assert_eq!(props.headers()["x-ms-lease-state"], "leased");
    assert_eq!(props.headers()["x-ms-lease-status"], "locked");

    // The stage workspace: `<key>env:stage`.
    let stage_env = with(&[("ARM_ACCESS_KEY", KEY), ("TF_WORKSPACE", "stage")]);
    let t = ok(run(&dir, &state, &["init"], &stage_env));
    assert!(t.contains("app.tfstateenv:stage"), "{t}");
    let plain: Vec<(&str, &str)> = stage_env.iter().map(|(k, v)| (*k, v.as_str())).collect();
    no_changes(&dir, &state, &plain);

    // A SAS token (ARM_SAS_TOKEN), never printed.
    let (sas, sig) = account_sas();
    let (dir2, state2) = project(root.path(), "sas", &backend(&host, "", tf));
    let t = ok(run(
        &dir2,
        &state2,
        &["init"],
        &with(&[("ARM_SAS_TOKEN", sas.as_str())]),
    ));
    assert!(t.contains("Imported 1"), "{t}");
    assert!(!t.contains("sig=") && !t.contains(&sig), "{t}");
    // A SAS token with a wrong signature: refused, and not printed either.
    let bad_sig = "AAAA".repeat(11);
    let bad_sas = sas.replace(&percent(&sig), &percent(&bad_sig));
    assert_ne!(bad_sas, sas);
    let (dir2b, state2b) = project(root.path(), "badsas", &backend(&host, "", tf));
    let o = run(
        &dir2b,
        &state2b,
        &["init"],
        &with(&[("ARM_SAS_TOKEN", bad_sas.as_str())]),
    );
    let t = fails(o);
    assert!(t.contains("403"), "{t}");
    assert!(!t.contains("sig=") && !t.contains(&bad_sig), "{t}");
    assert!(!state2b.join("oxid.db").exists());

    // A wrong key: refused, not printed, nothing created.
    let (dir3, state3) = project(root.path(), "wrong", &backend(&host, "", tf));
    let o = run(
        &dir3,
        &state3,
        &["init"],
        &with(&[("ARM_ACCESS_KEY", "d3Jvbmc=")]),
    );
    let t = fails(o);
    assert!(t.contains("403"), "{t}");
    assert!(!t.contains("d3Jvbmc="), "{t}");
    assert!(!state3.join("oxid.db").exists());

    // A missing container is an error, not "no state".
    let missing = backend(&host, "", tf).replace("\"tfstate\"", "\"missing\"");
    let (dir3b, state3b) = project(root.path(), "nocontainer", &missing);
    let t = fails(run(&dir3b, &state3b, &["init"], &key));
    assert!(t.contains("ContainerNotFound"), "{t}");
    assert!(!state3b.join("oxid.db").exists());

    // `sync` reads the backend (Terraform workspace stage) into a mirror.
    let (dir4, state4) = project(root.path(), "sync", &backend(&host, "", tf));
    let net = with(&[
        ("ARM_ACCESS_KEY", KEY),
        ("TF_WORKSPACE", "stage"),
        ("OXID_WORKSPACE", "net"),
    ]);
    ok(run(&dir4, &state4, &["sync"], &net));
    let plain: Vec<(&str, &str)> = net.iter().map(|(k, v)| (*k, v.as_str())).collect();
    assert_eq!(addresses(&dir4, &state4, &plain), ["terraform_data.a"]);

    // The account key listed through Resource Manager with a client secret, as tofu does when
    // neither a key nor a SAS token is set.
    let extra = "    resource_group_name = \"rg\"\n    subscription_id = \"sub\"\n    tenant_id = \"tid\"\n    client_id = \"cid\"\n";
    let (dir5, state5) = project(root.path(), "listkeys", &backend(&host, extra, tf));
    let o = run(
        &dir5,
        &state5,
        &["init"],
        &with(&[("ARM_CLIENT_SECRET", "sec")]),
    );
    let t = ok(o);
    assert!(t.contains("Imported 1"), "{t}");

    // terraform_remote_state with backend = "azurerm".
    let remote = format!(
        "data \"terraform_remote_state\" \"net\" {{\n  backend = \"azurerm\"\n  workspace = \"stage\"\n  config = {{\n    storage_account_name = \"{ACCOUNT}\"\n    container_name = \"tfstate\"\n    key = \"app.tfstate\"\n    metadata_host = \"{host}\"\n  }}\n}}\noutput \"from\" {{\n  value = data.terraform_remote_state.net.outputs.ws\n}}\n"
    );
    let (dir6, state6) = project(root.path(), "remote", &remote);
    ok(run(&dir6, &state6, &["init"], &key));
    let t = ok(run(&dir6, &state6, &["plan"], &key));
    assert!(t.contains("from = \"stage\""), "{t}");
}

/// `s` as a query value encodes it.
fn percent(s: &str) -> String {
    let mut u = reqwest::Url::parse("http://x/").unwrap();
    u.query_pairs_mut().append_pair("v", s);
    u.query().unwrap()[2..].to_string()
}

// ─── Azure AD token requests and the Blob service protocol (stub) ───────────

#[test]
fn azurerm_azure_ad_credentials() {
    let root = tempfile::tempdir().unwrap();
    let tfstate = tfstate(root.path(), &["a"], "default");
    let blob_gets = Arc::new(AtomicUsize::new(0));
    let gets = Arc::clone(&blob_gets);
    let stub = Stub::start(move |r| {
        let port = port_of(r);
        let body = &r.body;
        let storage = body.contains("scope=https%3A%2F%2Fstorage.azure.com%2F.default");
        let token = |t: &str| storage.then(|| format!(r#"{{"access_token":"{t}"}}"#));
        let bearer = r.header("authorization").unwrap_or("");
        let path = r.path.as_str();
        let reply = match r.method.as_str() {
            "GET" if path.starts_with("/metadata/endpoints") => Some(metadata(
                &format!("http://127.0.0.1:{port}"),
                &format!("localhost:{port}"),
            )),
            // Login and Resource Manager in plain http elsewhere than this host: refused.
            "GET" if path.starts_with("/bad/metadata/endpoints") => {
                Some(metadata("http://login.example.test", "localhost:1"))
            }
            // A secret, or an assertion from a federated credential.
            "POST" if path == "/tid/oauth2/v2.0/token"
                && body.contains("grant_type=client_credentials")
                && body.contains("client_id=cid")
                && (!body.contains("client_assertion=")
                    || body.contains("client_assertion_type=urn%3Aietf%3Aparams%3Aoauth%3Aclient-assertion-type%3Ajwt-bearer")) =>
            {
                match () {
                    _ if body.contains("client_secret=sec&") => token("stortok"),
                    _ if body.contains("client_secret=loop&") => token("looptok"),
                    _ if body.contains("client_secret=slow&") => token("slowtok"),
                    _ if body.contains("client_assertion=idtok") => token("stortok"),
                    _ if body.contains("client_assertion=wltok") => token("stortok"),
                    _ => None,
                }
            }
            "GET" if path == "/oidc?audience=api%3A%2F%2FAzureADTokenExchange"
                && bearer == "Bearer reqtok" =>
            {
                Some(r#"{"value":"idtok"}"#.into())
            }
            "GET" if path
                == "/metadata/identity/oauth2/token?resource=https%3A%2F%2Fstorage.azure.com%2F&client_id=cid&api-version=2018-02-01"
                && r.header("metadata") == Some("true") =>
            {
                Some(r#"{"access_token":"stortok"}"#.into())
            }
            "GET" if path == "/blob/devstoreaccount1/tfstate/app.tfstate"
                && ["Bearer stortok", "Bearer looptok", "Bearer slowtok"].contains(&bearer)
                && r.header("x-ms-version").is_some() =>
            {
                if bearer == "Bearer slowtok" {
                    std::thread::sleep(std::time::Duration::from_secs(4));
                }
                // The first read is throttled once: retried.
                match gets.fetch_add(1, Ordering::SeqCst) {
                    0 => return (503, "application/xml", "<Error/>".into()),
                    _ => Some(tfstate.clone()),
                }
            }
            // Two pages of workspaces, the second name encoded; `looptok` repeats its marker.
            "GET" if path.starts_with("/blob/devstoreaccount1/tfstate?restype=container&comp=list&prefix=app.tfstateenv%3A") => {
                let list = |names: &str, next: &str| {
                    format!("<?xml version=\"1.0\"?><EnumerationResults><Blobs>{names}</Blobs><NextMarker>{next}</NextMarker></EnumerationResults>")
                };
                match (bearer, path.contains("&marker=m1")) {
                    ("Bearer looptok", _) => Some(list("", "m1")),
                    (_, false) => Some(list("<Blob><Name>app.tfstateenv:one</Name></Blob>", "m1")),
                    (_, true) => Some(list(
                        "<Blob><Name Encoded=\"true\">app.tfstateenv%3Atw%C3%B6</Name></Blob>",
                        "",
                    )),
                }
            }
            _ => None,
        };
        match reply {
            Some(body) => (200, "application/json", body),
            None => (
                401,
                "application/json",
                r#"{"error":"invalid_client"}"#.into(),
            ),
        }
    });
    let host = format!("127.0.0.1:{}", stub.port);
    let blob = format!("{}/blob", stub.url());
    let common = "    tenant_id = \"tid\"\n    client_id = \"cid\"\n";
    let azuread = "    use_azuread_auth = true\n";
    let run = |name: &str, extra: &str, env: &[(&str, &str)]| {
        let tf = backend(&host, &format!("{common}{extra}"), &config(&["a"]));
        let (dir, state) = project(root.path(), name, &tf);
        let mut env = env.to_vec();
        env.push(("OXID_TEST_AZURE_BLOB_URL", blob.as_str()));
        let o = oxid(&dir, &state, &["init"], &env);
        (text(&o), o.status.success(), state)
    };
    let imported = |(t, ok, _): (String, bool, std::path::PathBuf)| {
        assert!(ok && t.contains("Imported 1"), "{t}");
        t
    };
    let refused = |(t, ok, state): (String, bool, std::path::PathBuf)| {
        assert!(!ok, "succeeded:\n{t}");
        assert!(!state.join("oxid.db").exists());
        t
    };
    // Client secret (ARM_CLIENT_SECRET), Azure AD for the blob from ARM_USE_AZUREAD=1 (a Go
    // boolean). The first read was throttled (503) and retried; both listing pages were read.
    let t = imported(run(
        "secret",
        "",
        &[("ARM_CLIENT_SECRET", "sec"), ("ARM_USE_AZUREAD", "1")],
    ));
    assert!(blob_gets.load(Ordering::SeqCst) >= 2);
    assert!(
        t.contains("Terraform workspace \"one\" has state too"),
        "{t}"
    );
    assert!(
        t.contains("Terraform workspace \"twö\" has state too"),
        "{t}"
    );
    // A listing that repeats its page marker ends (the hint is left out), it does not loop.
    let t = imported(run("loop", azuread, &[("ARM_CLIENT_SECRET", "loop")]));
    assert!(!t.contains("has state too"), "{t}");
    // timeout_seconds (ARM_TIMEOUT_SECONDS) bounds a blob read; a non-number is refused.
    let slow = [("ARM_CLIENT_SECRET", "slow"), ("ARM_TIMEOUT_SECONDS", "1")];
    refused(run("slow", azuread, &slow));
    let t = refused(run("badtimeout", azuread, &[("ARM_TIMEOUT_SECONDS", "x")]));
    assert!(t.contains("timeout_seconds"), "{t}");
    // A boolean variable that is not a Go boolean is refused, not read as false.
    let t = refused(run("badbool", azuread, &[("ARM_USE_MSI", "yes")]));
    assert!(t.contains("`use_msi` must be true or false"), "{t}");
    // OIDC through a GitHub-style request URL.
    let oidc = format!("{}/oidc", stub.url());
    imported(run(
        "oidc",
        &format!("{azuread}    use_oidc = true\n"),
        &[
            ("ACTIONS_ID_TOKEN_REQUEST_URL", oidc.as_str()),
            ("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "reqtok"),
        ],
    ));
    // AKS workload identity: the federated token file, sent to the cloud's login endpoint
    // (AZURE_AUTHORITY_HOST does not override it).
    let file = root.path().join("federated");
    std::fs::write(&file, "wltok\n").unwrap();
    imported(run(
        "workload",
        &format!("{azuread}    use_aks_workload_identity = true\n"),
        &[
            ("AZURE_FEDERATED_TOKEN_FILE", file.to_str().unwrap()),
            ("AZURE_AUTHORITY_HOST", "http://elsewhere.invalid"),
        ],
    ));
    // A managed identity from the instance metadata service.
    imported(run(
        "msi",
        &format!("{azuread}    use_msi = true\n"),
        &[("AZURE_POD_IDENTITY_AUTHORITY_HOST", stub.url().as_str())],
    ));
    // The Azure CLI: a stand-in `az` on PATH records how it was asked.
    let bin = root.path().join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let args_log = root.path().join("az-args");
    // On Windows the CLI is `az.cmd`, as Microsoft installs it.
    #[cfg(windows)]
    std::fs::write(
        bin.join("az.cmd"),
        format!(
            "@echo off\r\necho %*>> \"{}\"\r\necho {{\"accessToken\":\"stortok\"}}\r\n",
            args_log.display()
        ),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let script = format!(
            "#!/bin/sh\necho \"$@\" >> '{}'\necho '{{\"accessToken\":\"stortok\"}}'\n",
            args_log.display()
        );
        std::fs::write(bin.join("az"), script).unwrap();
        std::fs::set_permissions(bin.join("az"), std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let path = std::env::join_paths(std::iter::once(bin.clone()).chain(std::env::split_paths(
        &std::env::var_os("PATH").unwrap_or_default(),
    )))
    .unwrap();
    let path = path.to_string_lossy().into_owned();
    imported(run("cli", azuread, &[("PATH", path.as_str())]));
    let args = std::fs::read_to_string(&args_log).unwrap();
    assert!(
        args.contains("account get-access-token --output json --resource https://storage.azure.com/ --tenant tid"),
        "{args}"
    );
    // No credential at all: refused, nothing created.
    let t = refused(run("none", &format!("{azuread}    use_cli = false\n"), &[]));
    assert!(t.contains("no Azure credentials found"), "{t}");
    // A client certificate is refused by name.
    let cert = format!("{azuread}    client_certificate_path = \"/x.pfx\"\n");
    assert!(refused(run("cert", &cert, &[])).contains("client certificate"));
    // A metadata host naming plain-http endpoints off this machine: refused.
    let tf = backend(&format!("{host}/bad"), azuread, &config(&["a"]));
    let (dir, state) = project(root.path(), "plainmeta", &tf);
    let t = fails(oxid(
        &dir,
        &state,
        &["init"],
        &[("ARM_CLIENT_SECRET", "sec")],
    ));
    assert!(t.contains("is not https"), "{t}");
    // Without the test override, blobs are at `<account>.blob.<suffix>` (whether or not
    // `*.localhost` resolves here, the URL is named).
    let tf = backend(&host, &format!("{common}{azuread}"), &config(&["a"]));
    let (dir, state) = project(root.path(), "hoststyle", &tf);
    let o = oxid(&dir, &state, &["init"], &[("ARM_CLIENT_SECRET", "sec")]);
    let t = text(&o);
    let url = format!(
        "http://devstoreaccount1.blob.localhost:{}/tfstate/app.tfstate",
        stub.port
    );
    assert!(t.contains(&url), "{t}");
    // terraform_remote_state refuses a setting OpenTofu's azurerm backend does not have.
    let remote = format!(
        "data \"terraform_remote_state\" \"r\" {{\n  backend = \"azurerm\"\n  config = {{\n    storage_account_name = \"{ACCOUNT}\"\n    container_name = \"tfstate\"\n    key = \"app.tfstate\"\n    nope = \"x\"\n  }}\n}}\n"
    );
    let (dir, state) = project(root.path(), "remotebad", &remote);
    ok(oxid(&dir, &state, &["init"], &[]));
    let t = fails(oxid(&dir, &state, &["plan"], &[]));
    assert!(t.contains("unsupported attribute \"nope\""), "{t}");
}
