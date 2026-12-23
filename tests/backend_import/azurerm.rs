//! The azurerm reader (design 0008, 5.2.3; no live Azure). Against the Azurite emulator in
//! docker: tofu-written states read with an access key and a SAS token, the `<key>env:<ws>`
//! layout, a leased blob read without touching the lease, `sync`, `terraform_remote_state`,
//! and the account key listed through Resource Manager. Against a local stub: the Azure AD
//! token requests (client secret, OIDC, workload identity, managed identity, Azure CLI).
//! Each skips when what it needs (docker, tofu, `*.localhost` names) is missing.

use std::net::ToSocketAddrs;
use std::path::Path;
use std::process::Command;

use crate::harness::*;

/// Azurite's well-known development account.
const ACCOUNT: &str = "devstoreaccount1";
const KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";

/// Blobs are at `<account>.blob.<suffix>`: the tests need `*.localhost` to resolve locally.
fn localhost_names() -> bool {
    let ok = ("devstoreaccount1.blob.localhost", 1)
        .to_socket_addrs()
        .is_ok_and(|mut a| a.any(|a| a.ip().is_loopback()));
    if !ok {
        eprintln!("skipped: *.localhost does not resolve to loopback here");
    }
    ok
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

// ─── Azurite ────────────────────────────────────────────────────────────────

/// Whether the Docker daemon answers (`docker info` hangs while it is down: 10s at most).
fn docker_up() -> bool {
    Command::new("docker")
        .args(["info", "--format", "{{.ServerVersion}}"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .is_ok_and(|mut c| {
            for _ in 0..100 {
                if let Ok(Some(s)) = c.try_wait() {
                    return s.success();
                }
                std::thread::sleep(std::time::Duration::from_millis(100));
            }
            let _ = c.kill();
            let _ = c.wait();
            false
        })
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
        if !docker_up() {
            eprintln!("skipped: docker unavailable");
            return None;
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
        let port = az.port;
        for _ in 0..100 {
            if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok()
                && az.send("GET", "", "?comp=list", &[], "").is_ok()
            {
                return Some(az);
            }
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
        panic!("Azurite did not start");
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
        let url = reqwest::Url::parse(&format!(
            "http://{ACCOUNT}.blob.localhost:{}/{path}{query}",
            self.port
        ))
        .unwrap();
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
            eprintln!("skipped: tofu unavailable");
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

/// An account SAS for blobs (list and read), signed with the account key.
fn account_sas() -> String {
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
    format!("?{}", q.query().unwrap())
}

#[test]
fn azurerm_azurite_key_sas_workspaces_sync_and_remote_state() {
    if !localhost_names() {
        return;
    }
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
    let storage = format!("localhost:{}", az.port);
    let stub = Stub::start({
        let storage = storage.clone();
        move |r| {
            let doc = metadata(
                &format!(
                    "http://127.0.0.1:{}",
                    r.header("host")
                        .unwrap_or("")
                        .rsplit(':')
                        .next()
                        .unwrap_or("")
                ),
                &storage,
            );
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
        }
    });
    let host = format!("127.0.0.1:{}", stub.port);
    let key = [("ARM_ACCESS_KEY", KEY)];

    // Access key, default workspace; the hint names the other workspace.
    let (dir, state) = project(root.path(), "app", &backend(&host, "", tf));
    let t = ok(oxid(&dir, &state, &["init"], &key));
    assert!(t.contains("/tfstate/app.tfstate"), "{t}");
    assert!(t.contains("Imported 1"), "{t}");
    assert!(
        t.contains("Terraform workspace \"stage\" has state too"),
        "{t}"
    );
    no_changes(&dir, &state, &key);
    let props = az.send("HEAD", "tfstate/app.tfstate", "", &[], "").unwrap();
    assert_eq!(props.headers()["x-ms-lease-state"], "leased");
    assert_eq!(props.headers()["x-ms-lease-status"], "locked");

    // The stage workspace: `<key>env:stage`.
    let stage_env = [("ARM_ACCESS_KEY", KEY), ("TF_WORKSPACE", "stage")];
    let t = ok(oxid(&dir, &state, &["init"], &stage_env));
    assert!(t.contains("app.tfstateenv:stage"), "{t}");
    no_changes(&dir, &state, &stage_env);

    // A SAS token (ARM_SAS_TOKEN), never printed.
    let sas = account_sas();
    let (dir2, state2) = project(root.path(), "sas", &backend(&host, "", tf));
    let t = ok(oxid(&dir2, &state2, &["init"], &[("ARM_SAS_TOKEN", &sas)]));
    assert!(t.contains("Imported 1"), "{t}");
    assert!(!t.contains("sig="), "{t}");

    // A wrong key: refused, nothing created.
    let (dir3, state3) = project(root.path(), "wrong", &backend(&host, "", tf));
    let bad = [("ARM_ACCESS_KEY", "d3Jvbmc=")];
    let t = fails(oxid(&dir3, &state3, &["init"], &bad));
    assert!(t.contains("403"), "{t}");
    assert!(!state3.join("oxid.db").exists());

    // `sync` reads the backend (Terraform workspace stage) into a mirror.
    let (dir4, state4) = project(root.path(), "sync", &backend(&host, "", tf));
    let net = [
        ("ARM_ACCESS_KEY", KEY),
        ("TF_WORKSPACE", "stage"),
        ("OXID_WORKSPACE", "net"),
    ];
    ok(oxid(&dir4, &state4, &["sync"], &net));
    assert_eq!(addresses(&dir4, &state4, &net), ["terraform_data.a"]);

    // The account key listed through Resource Manager with a client secret, as tofu does when
    // neither a key nor a SAS token is set.
    let extra = "    resource_group_name = \"rg\"\n    subscription_id = \"sub\"\n    tenant_id = \"tid\"\n    client_id = \"cid\"\n";
    let (dir5, state5) = project(root.path(), "listkeys", &backend(&host, extra, tf));
    let t = ok(oxid(
        &dir5,
        &state5,
        &["init"],
        &[("ARM_CLIENT_SECRET", "sec")],
    ));
    assert!(t.contains("Imported 1"), "{t}");

    // terraform_remote_state with backend = "azurerm".
    let remote = format!(
        "data \"terraform_remote_state\" \"net\" {{\n  backend = \"azurerm\"\n  workspace = \"stage\"\n  config = {{\n    storage_account_name = \"{ACCOUNT}\"\n    container_name = \"tfstate\"\n    key = \"app.tfstate\"\n    metadata_host = \"{host}\"\n  }}\n}}\noutput \"from\" {{\n  value = data.terraform_remote_state.net.outputs.ws\n}}\n"
    );
    let (dir6, state6) = project(root.path(), "remote", &remote);
    ok(oxid(&dir6, &state6, &["init"], &key));
    let t = ok(oxid(&dir6, &state6, &["plan"], &key));
    assert!(t.contains("from = \"stage\""), "{t}");
}

// ─── Azure AD token requests (stub) ─────────────────────────────────────────

#[test]
fn azurerm_azure_ad_credentials() {
    if !localhost_names() {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let tfstate = tfstate(root.path(), &["a"], "default");
    let stub = Stub::start(move |r| {
        let port = r
            .header("host")
            .unwrap_or("")
            .rsplit(':')
            .next()
            .unwrap_or("")
            .to_string();
        let storage_token = (r
            .body
            .contains("scope=https%3A%2F%2Fstorage.azure.com%2F.default"))
        .then_some(r#"{"access_token":"stortok"}"#.to_string());
        let path = r.path.as_str();
        let reply = match r.method.as_str() {
            "GET" if path.starts_with("/metadata/endpoints") => Some(metadata(
                &format!("http://127.0.0.1:{port}"),
                &format!("localhost:{port}"),
            )),
            // A secret, or an assertion from a federated credential.
            "POST" if path == "/tid/oauth2/v2.0/token"
                && r.body.contains("grant_type=client_credentials")
                && r.body.contains("client_id=cid")
                && (r.body.contains("client_secret=sec")
                    || r.body.contains("client_assertion=idtok")
                    || r.body.contains("client_assertion=wltok"))
                && (!r.body.contains("client_assertion=")
                    || r.body.contains("client_assertion_type=urn%3Aietf%3Aparams%3Aoauth%3Aclient-assertion-type%3Ajwt-bearer")) =>
            {
                storage_token
            }
            "GET" if path == "/oidc?audience=api%3A%2F%2FAzureADTokenExchange"
                && r.header("authorization") == Some("Bearer reqtok") =>
            {
                Some(r#"{"value":"idtok"}"#.into())
            }
            "GET" if path
                == "/metadata/identity/oauth2/token?resource=https%3A%2F%2Fstorage.azure.com%2F&client_id=cid&api-version=2018-02-01"
                && r.header("metadata") == Some("true") =>
            {
                Some(r#"{"access_token":"stortok"}"#.into())
            }
            "GET" if path == "/tfstate/app.tfstate"
                && r.header("authorization") == Some("Bearer stortok")
                && r.header("x-ms-version").is_some()
                && r.header("host").is_some_and(|h| h.starts_with("devstoreaccount1.blob.localhost")) =>
            {
                Some(tfstate.clone())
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
    let common = "    use_azuread_auth = true\n    tenant_id = \"tid\"\n    client_id = \"cid\"\n";
    let run = |name: &str, extra: &str, env: &[(&str, &str)]| {
        let tf = backend(&host, &format!("{common}{extra}"), &config(&["a"]));
        let (dir, state) = project(root.path(), name, &tf);
        let o = oxid(&dir, &state, &["init"], env);
        (o, state)
    };
    let imported = |(o, _): (std::process::Output, std::path::PathBuf)| {
        let t = ok(o);
        assert!(t.contains("Imported 1"), "{t}");
    };
    // Client secret (ARM_CLIENT_SECRET).
    imported(run("secret", "", &[("ARM_CLIENT_SECRET", "sec")]));
    // OIDC through a GitHub-style request URL.
    let oidc = format!("{}/oidc", stub.url());
    imported(run(
        "oidc",
        "    use_oidc = true\n",
        &[
            ("ACTIONS_ID_TOKEN_REQUEST_URL", &oidc),
            ("ACTIONS_ID_TOKEN_REQUEST_TOKEN", "reqtok"),
        ],
    ));
    // AKS workload identity: the federated token file.
    let file = root.path().join("federated");
    std::fs::write(&file, "wltok\n").unwrap();
    imported(run(
        "workload",
        "    use_aks_workload_identity = true\n",
        &[
            ("AZURE_FEDERATED_TOKEN_FILE", file.to_str().unwrap()),
            ("AZURE_AUTHORITY_HOST", &stub.url()),
        ],
    ));
    // A managed identity from the instance metadata service.
    imported(run(
        "msi",
        "    use_msi = true\n",
        &[("AZURE_POD_IDENTITY_AUTHORITY_HOST", &stub.url())],
    ));
    // The Azure CLI: a stand-in `az` on PATH records how it was asked.
    let bin = root.path().join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let args_log = root.path().join("az-args");
    let script = format!(
        "#!/bin/sh\necho \"$@\" >> '{}'\necho '{{\"accessToken\":\"stortok\"}}'\n",
        args_log.display()
    );
    std::fs::write(bin.join("az"), script).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(bin.join("az"), std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let path = format!(
        "{}:{}",
        bin.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    imported(run("cli", "", &[("PATH", &path)]));
    let args = std::fs::read_to_string(&args_log).unwrap();
    assert!(
        args.contains("account get-access-token --output json --resource https://storage.azure.com/ --tenant tid"),
        "{args}"
    );
    // No credential at all: refused, nothing created.
    let (o, state) = run("none", "    use_cli = false\n", &[]);
    let t = fails(o);
    assert!(t.contains("no Azure credentials found"), "{t}");
    assert!(!state.join("oxid.db").exists());
    // A client certificate is refused by name.
    let (o, _) = run("cert", "    client_certificate_path = \"/x.pfx\"\n", &[]);
    assert!(fails(o).contains("client certificate"));
}
