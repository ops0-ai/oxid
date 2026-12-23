//! Shared by the backend import tests: the oxid binary in temp directories, Terraform state made
//! by oxid itself (`state export` of an applied `terraform_data` configuration), and a tiny HTTP
//! stub server whose requests are logged.

#![allow(dead_code)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::{Arc, Mutex};

pub fn oxid(dir: &Path, state: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    oxid_stdin(dir, state, args, env, None)
}

pub fn oxid_stdin(
    dir: &Path,
    state: &Path,
    args: &[&str],
    env: &[(&str, &str)],
    stdin: Option<&str>,
) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .args(["-c", ".", "-w", state.to_str().unwrap()])
        .args(args)
        .env("NO_COLOR", "1")
        .env("OXID_AGENT_DETECT", "0")
        .env("OXID_TEST_PLAIN_HTTP", "1")
        .env("GIT_CEILING_DIRECTORIES", dir.parent().unwrap());
    for var in [
        "OXID_DATABASE_URL",
        "OXID_DATABASE_SCHEMA",
        "OXID_WORKSPACE",
        "TF_WORKSPACE",
        "OXID_AGENT_ID",
        "CLAUDECODE",
        "AI_AGENT",
        "TF_HTTP_ADDRESS",
        "TF_HTTP_USERNAME",
        "TF_HTTP_PASSWORD",
        "PG_CONN_STR",
        "PG_SCHEMA_NAME",
        "TF_CLOUD_ORGANIZATION",
        "TF_CLOUD_HOSTNAME",
        "TF_CLI_CONFIG_FILE",
        "GOOGLE_APPLICATION_CREDENTIALS",
        "AWS_PROFILE",
        "ARM_ACCESS_KEY",
        "ARM_SAS_TOKEN",
        "ARM_ENVIRONMENT",
        "ARM_METADATA_HOST",
        "ARM_SUBSCRIPTION_ID",
        "ARM_TENANT_ID",
        "ARM_CLIENT_ID",
        "ARM_CLIENT_SECRET",
        "ARM_USE_MSI",
        "ARM_USE_OIDC",
        "ARM_USE_AZUREAD",
        "ARM_USE_CLI",
        "ARM_OIDC_TOKEN",
        "ACTIONS_ID_TOKEN_REQUEST_URL",
        "ACTIONS_ID_TOKEN_REQUEST_TOKEN",
        "AZURE_TENANT_ID",
        "AZURE_CLIENT_ID",
        "AZURE_FEDERATED_TOKEN_FILE",
        "AZURE_AUTHORITY_HOST",
        "IDENTITY_ENDPOINT",
        "IDENTITY_HEADER",
        "MSI_ENDPOINT",
    ] {
        cmd.env_remove(var);
    }
    for (k, v) in env {
        cmd.env(k, v);
    }
    let out = match stdin {
        None => cmd.stdin(Stdio::null()).output().unwrap(),
        Some(text) => {
            let mut child = cmd
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            child
                .stdin
                .take()
                .unwrap()
                .write_all(text.as_bytes())
                .unwrap();
            child.wait_with_output().unwrap()
        }
    };
    out
}

pub fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

#[track_caller]
pub fn ok(o: Output) -> String {
    let t = text(&o);
    assert!(o.status.success(), "command failed:\n{t}");
    t
}

#[track_caller]
pub fn fails(o: Output) -> String {
    let t = text(&o);
    assert!(!o.status.success(), "command succeeded:\n{t}");
    t
}

/// `terraform_data` blocks named `names`, each with `input = <workspace name>`.
pub fn config(names: &[&str]) -> String {
    names
        .iter()
        .map(|n| {
            format!("resource \"terraform_data\" \"{n}\" {{\n  input = terraform.workspace\n}}\n")
        })
        .collect()
}

/// Terraform state of `names` applied in workspace `workspace`, as `oxid state export` writes
/// it (OpenTofu's format), made in a scratch directory under `root`.
pub fn tfstate(root: &Path, names: &[&str], workspace: &str) -> String {
    let dir = root.join(format!("make-{}-{}", workspace, names.join("-")));
    let state = dir.join("state");
    std::fs::create_dir_all(&state).unwrap();
    std::fs::write(dir.join("main.tf"), config(names)).unwrap();
    let env = [("OXID_WORKSPACE", workspace)];
    ok(oxid(&dir, &state, &["init"], &env));
    ok(oxid(&dir, &state, &["apply", "-auto-approve"], &env));
    let o = oxid(&dir, &state, &["state", "export"], &env);
    assert!(o.status.success(), "export:\n{}", text(&o));
    String::from_utf8(o.stdout).unwrap()
}

/// A project directory `name` under `root` with `main.tf` = `tf`, and its state directory.
pub fn project(root: &Path, name: &str, tf: &str) -> (PathBuf, PathBuf) {
    let dir = root.join(name);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("main.tf"), tf).unwrap();
    (dir.clone(), dir.join(".oxid"))
}

/// A request a stub received: method, path with query, headers (lower-case names), body.
#[derive(Debug, Clone)]
pub struct Request {
    pub method: String,
    pub path: String,
    pub headers: Vec<(String, String)>,
    pub body: String,
}

impl Request {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }
}

/// A response: status, content type, body.
pub type Response = (u16, &'static str, String);

/// An HTTP/1.1 stub on 127.0.0.1 answering each request with `handler`, logging every one.
pub struct Stub {
    pub port: u16,
    pub log: Arc<Mutex<Vec<Request>>>,
}

impl Stub {
    pub fn start(handler: impl Fn(&Request) -> Response + Send + Sync + 'static) -> Stub {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let log = Arc::new(Mutex::new(Vec::new()));
        let (log2, handler) = (Arc::clone(&log), Arc::new(handler));
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let (log, handler) = (Arc::clone(&log2), Arc::clone(&handler));
                std::thread::spawn(move || {
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 {
                            return;
                        }
                        let mut parts = line.split_whitespace();
                        let (method, path) = (
                            parts.next().unwrap_or("").to_string(),
                            parts.next().unwrap_or("").to_string(),
                        );
                        let mut headers = Vec::new();
                        loop {
                            let mut h = String::new();
                            reader.read_line(&mut h).unwrap();
                            let h = h.trim_end();
                            if h.is_empty() {
                                break;
                            }
                            if let Some((k, v)) = h.split_once(':') {
                                headers.push((k.trim().to_ascii_lowercase(), v.trim().to_string()));
                            }
                        }
                        let len: usize = headers
                            .iter()
                            .find(|(k, _)| k == "content-length")
                            .and_then(|(_, v)| v.parse().ok())
                            .unwrap_or(0);
                        let mut body = vec![0; len];
                        reader.read_exact(&mut body).unwrap();
                        let req = Request {
                            method,
                            path,
                            headers,
                            body: String::from_utf8_lossy(&body).into_owned(),
                        };
                        let (status, ctype, body) = handler(&req);
                        log.lock().unwrap().push(req);
                        let mut out = stream.try_clone().unwrap();
                        let _ = write!(
                            out,
                            "HTTP/1.1 {status} X\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = out.flush();
                    }
                });
            }
        });
        Stub { port, log }
    }

    pub fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    pub fn requests(&self) -> Vec<Request> {
        self.log.lock().unwrap().clone()
    }
}

/// A query on PostgreSQL at `url` with `search_path` = `schema`, its rows as JSON.
#[cfg(feature = "postgres")]
pub fn pg_rows(url: &str, sql: &str) -> Vec<serde_json::Value> {
    let (url, sql) = (
        url.to_string(),
        format!("SELECT to_jsonb(t) FROM ({sql}) AS t"),
    );
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async move {
            use sqlx::Connection;
            let mut c = sqlx::PgConnection::connect(&url).await.unwrap();
            sqlx::query_scalar(&sql).fetch_all(&mut c).await.unwrap()
        })
}

/// Run statements on PostgreSQL at `url`.
#[cfg(feature = "postgres")]
pub fn pg_exec(url: &str, statements: &[String]) {
    let (url, statements) = (url.to_string(), statements.to_vec());
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async move {
            use sqlx::Connection;
            let mut c = sqlx::PgConnection::connect(&url).await.unwrap();
            for s in statements {
                sqlx::query(&s).execute(&mut c).await.unwrap();
            }
        })
}

/// The addresses in the workspace `env` selects (`OXID_WORKSPACE`, `TF_WORKSPACE`, else
/// `default`), through `oxid query`.
pub fn addresses(dir: &Path, state: &Path, env: &[(&str, &str)]) -> Vec<String> {
    let ws = ["OXID_WORKSPACE", "TF_WORKSPACE"]
        .iter()
        .find_map(|k| env.iter().find(|(n, _)| n == k).map(|(_, v)| *v))
        .unwrap_or("default");
    let sql = format!(
        "SELECT r.address FROM resources r JOIN workspaces w ON w.id = r.workspace_id \
         WHERE w.name = '{ws}' ORDER BY r.address"
    );
    let o = oxid(dir, state, &["query", &sql, "-f", "json"], env);
    assert!(o.status.success(), "query:\n{}", text(&o));
    let t = String::from_utf8_lossy(&o.stdout).to_string();
    let start = t.find('[').unwrap_or(0);
    let end = t.rfind(']').map_or(t.len(), |e| e + 1);
    let rows: Vec<serde_json::Value> = serde_json::from_str(&t[start..end]).unwrap_or_default();
    rows.iter()
        .map(|r| r["address"].as_str().unwrap().to_string())
        .collect()
}

/// `plan -detailed-exitcode` exits 0 (no changes).
#[track_caller]
pub fn no_changes(dir: &Path, state: &Path, env: &[(&str, &str)]) {
    let o = oxid(dir, state, &["plan", "-detailed-exitcode"], env);
    assert_eq!(o.status.code(), Some(0), "plan:\n{}", text(&o));
}
