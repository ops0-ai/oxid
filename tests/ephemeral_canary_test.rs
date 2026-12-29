//! Canary secrets through an ephemeral run (design 0007, section 10.4; extends design 0006's
//! canary test in `tests/provenance_cli_test.rs`). The oxid binary under an empty environment
//! plus what each test sets, on SQLite and, with `OXID_TEST_PG_URL`, on PostgreSQL (each test in
//! its own schema).
//!
//! Three canaries, one per source: an ephemeral variable, a value gated on
//! `terraform.applying`, and a sensitive `local-exec` environment variable. The gated and the
//! sensitive values are read from files, so no variable, plan file or configuration expression
//! holds them. The `local-exec` commands print nothing, except `terraform_data.f`'s, which
//! prints every canary: its configuration is sensitive and ephemeral, so oxid must suppress
//! that output (section 4.2), and the test checks it does. The commands are for `/bin/sh -c`,
//! or `cmd /C` on Windows (`local-exec`'s default interpreter there).

#[allow(dead_code)]
mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The prefix every canary shares: none of its bytes may be found anywhere checked.
const CANARY: &str = "CANARY-e9c41b27";
const EPHEMERAL: &str = "CANARY-e9c41b27-ephemeral-variable";
const GATED: &str = "CANARY-e9c41b27-gated-on-applying";
const SENSITIVE: &str = "CANARY-e9c41b27-sensitive-environment";

// ─── Backends (as tests/provenance_cli_test.rs) ──────────────────────────────

/// Where the state lives: a test's SQLite file, or its own PostgreSQL schema (dropped when the
/// test ends, also on failure).
enum Db {
    Sqlite,
    #[cfg(feature = "postgres")]
    Pg {
        url: String,
        schema: String,
    },
}

impl Db {
    fn env(&self) -> Vec<(&'static str, String)> {
        match self {
            Db::Sqlite => Vec::new(),
            #[cfg(feature = "postgres")]
            Db::Pg { url, schema } => vec![
                ("OXID_DATABASE_URL", url.clone()),
                ("OXID_DATABASE_SCHEMA", schema.clone()),
            ],
        }
    }

    #[cfg_attr(not(unix), allow(dead_code))] // only the Unix part uses it
    fn is_pg(&self) -> bool {
        !matches!(self, Db::Sqlite)
    }

    /// Every byte the state holds: the SQLite files (with `-wal`), or every table of the schema
    /// as text (`runs`, `resource_outputs` and `resource_history` included).
    fn dump(&self, dir: &Path) -> Vec<u8> {
        match self {
            Db::Sqlite => {
                let mut all = Vec::new();
                for e in std::fs::read_dir(dir.join(".oxid")).unwrap().flatten() {
                    let name = e.file_name().to_string_lossy().into_owned();
                    if name.starts_with("oxid.db") {
                        // The plan key directory (`oxid.db.plan-keys`) holds no state.
                        if e.path().is_file() {
                            all.extend(std::fs::read(e.path()).unwrap());
                        }
                    }
                }
                all
            }
            #[cfg(feature = "postgres")]
            Db::Pg { url, schema } => pg(async {
                let pool = sqlx::PgPool::connect(url).await.unwrap();
                let tables: Vec<String> = sqlx::query_scalar(
                    "SELECT table_name::text FROM information_schema.tables
                     WHERE table_schema = $1 AND table_type = 'BASE TABLE'",
                )
                .bind(schema)
                .fetch_all(&pool)
                .await
                .unwrap();
                for t in ["runs", "resource_outputs", "resource_history"] {
                    assert!(tables.iter().any(|n| n == t), "no {t} in {tables:?}");
                }
                let mut all = Vec::new();
                for t in tables {
                    let rows: Vec<String> =
                        sqlx::query_scalar(&format!("SELECT t::text FROM {schema}.\"{t}\" t"))
                            .fetch_all(&pool)
                            .await
                            .unwrap();
                    for r in rows {
                        all.extend(r.into_bytes());
                        all.push(b'\n');
                    }
                }
                all
            }),
        }
    }

    /// Every `runs.error_message`, one per line.
    fn error_messages(&self, dir: &Path) -> String {
        const SQL: &str = "SELECT error_message FROM runs WHERE error_message IS NOT NULL";
        match self {
            Db::Sqlite => {
                let conn = rusqlite::Connection::open(dir.join(".oxid/oxid.db")).unwrap();
                let mut stmt = conn.prepare(SQL).unwrap();
                let rows = stmt.query_map([], |r| r.get::<_, String>(0)).unwrap();
                rows.map(Result::unwrap).collect::<Vec<_>>().join("\n")
            }
            #[cfg(feature = "postgres")]
            Db::Pg { url, schema } => pg(async {
                let pool = sqlx::PgPool::connect(url).await.unwrap();
                let sql = SQL.replace("FROM runs", &format!("FROM {schema}.runs"));
                let rows: Vec<String> = sqlx::query_scalar(&sql).fetch_all(&pool).await.unwrap();
                rows.join("\n")
            }),
        }
    }
}

#[cfg(feature = "postgres")]
impl Drop for Db {
    fn drop(&mut self) {
        if let Db::Pg { url, schema } = self {
            let (url, schema) = (url.clone(), schema.clone());
            pg(async move {
                // Never a panic here: this may run while a failed test unwinds.
                if let Ok(pool) = sqlx::PgPool::connect(&url).await {
                    let _ = sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
                        .execute(&pool)
                        .await;
                }
            });
        }
    }
}

#[cfg(feature = "postgres")]
fn pg<T>(f: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f)
}

/// A SQLite test, and its PostgreSQL twin in a schema of its own, both with `attrs`.
macro_rules! both {
    ($(#[$attr:meta])* $scenario:ident, $sqlite:ident, $postgres:ident) => {
        $(#[$attr])*
        #[test]
        fn $sqlite() {
            $scenario(&Db::Sqlite);
        }

        #[cfg(feature = "postgres")]
        $(#[$attr])*
        #[test]
        fn $postgres() {
            let Some(url) = common::pg_url() else {
                return;
            };
            let schema = format!("oxid_t_{}", uuid::Uuid::new_v4().simple());
            $scenario(&Db::Pg { url, schema });
        }
    };
}

// ─── Running oxid ────────────────────────────────────────────────────────────

/// A directory with `config` as main.tf and the canary files, initialized against `db`.
fn project(db: &Db, config: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    std::fs::write(d.join("main.tf"), config).unwrap();
    std::fs::write(d.join("gated.txt"), GATED).unwrap();
    std::fs::write(d.join("sensitive.txt"), SENSITIVE).unwrap();
    let o = oxid(db, d, &["init"], &[]);
    assert!(o.status.success(), "init:\n{}", text(&o));
    dir
}

/// `oxid -c . -w .oxid <args>` with only `HOME`, `PATH`, `NO_COLOR`, the backend's variables,
/// (Windows) the system's variables and `env` set.
fn oxid(db: &Db, dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .env_clear()
        .env("HOME", dir)
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("NO_COLOR", "1")
        .envs(db.env())
        .envs(common::system_env())
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .stdin(Stdio::null());
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd.output().unwrap()
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

/// `o` exited with `code`; its output.
#[track_caller]
fn exits(o: &Output, code: i32, what: &str) -> String {
    let t = text(o);
    assert_eq!(o.status.code(), Some(code), "{what}:\n{t}");
    t
}

fn refs<'a>(env: &'a [(&'static str, String)]) -> Vec<(&'static str, &'a str)> {
    env.iter().map(|(k, v)| (*k, v.as_str())).collect()
}

/// No canary in `bytes`, which `name` describes: as text, hex (PostgreSQL's `bytea` text) or
/// base64 (the errored file's private data).
#[track_caller]
fn clean(name: &str, bytes: &[u8]) {
    use base64::Engine;
    let mut needles = vec![CANARY.to_string(), hex::encode(CANARY)];
    // At each of the three alignments: the characters that depend on the canary alone.
    for canary in [EPHEMERAL, GATED, SENSITIVE] {
        for pad in 0..3 {
            let encoded = base64::engine::general_purpose::STANDARD
                .encode(format!("{}{canary}", "x".repeat(pad)));
            let skip = [0, 2, 3][pad];
            needles.push(encoded[skip..encoded.len() - 4].to_string());
        }
    }
    for needle in needles {
        let found = bytes.windows(needle.len()).any(|w| w == needle.as_bytes());
        assert!(!found, "a canary ({needle}) is in {name}");
    }
}

/// The `errored-<run_id>.json` files in the working directory.
fn errored_files(dir: &Path) -> Vec<std::path::PathBuf> {
    std::fs::read_dir(dir.join(".oxid"))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            let name = p.file_name().unwrap().to_string_lossy();
            name.starts_with("errored-") && name.ends_with(".json")
        })
        .collect()
}

// ─── 10.4 Canary secrets ─────────────────────────────────────────────────────

/// `a`'s command: every canary reached it, the gated one as at apply. On Windows without
/// quotes: `cmd /C` does not undo the escaping Rust gives quotes in an argument.
const CHECK: &str = if cfg!(windows) {
    "(if not defined TOKEN exit 1) & (if %GATED%==planning exit 1) & (if not defined PASSWORD exit 1)"
} else {
    r#"test -n \"$TOKEN\" && test \"$GATED\" != planning && test -n \"$PASSWORD\""#
};
/// `f`'s command: every canary to stderr, then a failure.
const PRINT: &str = if cfg!(windows) {
    "echo %TOKEN% %GATED% %PASSWORD% 1>&2 & exit 3"
} else {
    r#"echo \"$TOKEN $GATED $PASSWORD\" >&2; exit 3"#
};
/// `w`'s command.
const HAS_TOKEN: &str = if cfg!(windows) {
    "if not defined TOKEN exit 1"
} else {
    r#"test -n \"$TOKEN\""#
};

/// [`CONFIG`] with the commands of this platform.
fn config() -> String {
    (CONFIG.replace("@CHECK@", CHECK))
        .replace("@PRINT@", PRINT)
        .replace("@HAS_TOKEN@", HAS_TOKEN)
}

/// No input on `terraform_data`: on PostgreSQL a dynamic-typed value cannot be stored yet. `f`
/// fails its provisioner, and `w` is what the failed state writes are planted on.
const CONFIG: &str = r#"
variable "token" {
  type      = string
  ephemeral = true
}
variable "fail" {
  type    = bool
  default = false
}
variable "writes" {
  type    = list(string)
  default = []
}
locals {
  env = {
    TOKEN    = var.token
    GATED    = terraform.applying ? file("${path.module}/gated.txt") : "planning"
    PASSWORD = sensitive(file("${path.module}/sensitive.txt"))
  }
}
resource "terraform_data" "a" {
  provisioner "local-exec" {
    command     = "@CHECK@"
    environment = local.env
  }
}
resource "terraform_data" "f" {
  count = var.fail ? 1 : 0
  provisioner "local-exec" {
    # Its output must be suppressed (section 4.2): it prints every canary.
    command     = "@PRINT@"
    environment = local.env
  }
}
resource "terraform_data" "w" {
  for_each = toset(var.writes)
  provisioner "local-exec" {
    command     = "@HAS_TOKEN@"
    environment = local.env
  }
}
output "planned" {
  value = terraform_data.a.id
}
"#;

/// Plan, `plan -out`, `show --json`, the saved plan's apply, a refresh-only apply, a failing
/// provisioner, a failed state write and (on PostgreSQL only, whose state is not in the working
/// directory as SQLite's is) one whose errored file cannot be written either: no canary in the
/// state, the plan
/// file, the errored file, the stderr fallback, `--log-file`, `TF_LOG_PATH`, OTEL, the output
/// or `runs.error_message`.
fn canaries(db: &Db) {
    let dir = project(db, &config());
    let d = dir.path();
    let collector = Collector::start();
    let log = d.join("oxid.log");
    let tf_log = d.join("tf.log");
    let mut env = collector.env();
    env.push(("TF_LOG", "TRACE".to_string()));
    env.push(("TF_LOG_PATH", tf_log.display().to_string()));
    let env = refs(&env);
    let token = format!("token={EPHEMERAL}");
    let log_file = format!("--log-file={}", log.display());
    let run = |args: &[&str], extra: &[(&str, &str)], code: i32| {
        let mut args = args.to_vec();
        args.push(&log_file);
        let env: Vec<(&str, &str)> = env.iter().chain(extra).copied().collect();
        exits(&oxid(db, d, &args, &env), code, &args.join(" "))
    };
    let mut outputs = vec![
        run(&["plan", "-var", &token], &[], 0),
        run(&["plan", "-out", "p.bin", "-var", &token], &[], 0),
        run(&["show", "--json", "p.bin"], &[], 0),
    ];
    let plan_file = std::fs::read(d.join("p.bin")).unwrap();
    // Not stored: the saved plan is applied with the value given again.
    outputs.push(run(&["apply", "-var", &token, "p.bin"], &[], 0));
    outputs.push(run(
        &["apply", "-refresh-only", "-auto-approve", "-var", &token],
        &[],
        0,
    ));
    let failed = run(
        &[
            "apply",
            "-auto-approve",
            "-var",
            &token,
            "-var",
            "fail=true",
        ],
        &[],
        1,
    );
    assert!(failed.contains("local-exec"), "{failed}");
    outputs.push(failed);

    let fault = [("OXID_TEST_FAULT", "fail-save:terraform_data.w[\"one\"]")];
    let writes = ["-var", &token, "-var", "writes=[\"one\"]"];
    let unsaved = run(
        &[&["apply", "-auto-approve"][..], &writes].concat(),
        &fault,
        1,
    );
    assert!(unsaved.contains("errored-"), "{unsaved}");
    outputs.push(unsaved);
    let errored = errored_files(d);
    assert_eq!(errored.len(), 1, "{errored:?}");
    for file in &errored {
        clean("the errored file", &std::fs::read(file).unwrap());
    }

    // Unix only: a read-only directory is a mode there, an ACL on Windows.
    #[cfg(unix)]
    if db.is_pg() {
        use std::os::unix::fs::PermissionsExt;
        // The errored file cannot be created in .oxid: its objects go to an owner-only file in
        // the temp directory, which must be as clean as the rest.
        let fault = [("OXID_TEST_FAULT", "fail-save:terraform_data.w[\"two\"]")];
        let writes = ["-var", &token, "-var", "writes=[\"two\"]"];
        let work = d.join(".oxid");
        let mode = |m| std::fs::set_permissions(&work, std::fs::Permissions::from_mode(m));
        mode(0o500).unwrap();
        let o = oxid(
            db,
            d,
            &[&["apply", "-auto-approve", &log_file][..], &writes].concat(),
            &[env.as_slice(), &fault].concat(),
        );
        mode(0o700).unwrap();
        let printed = exits(&o, 1, "apply with an unwritable errored file");
        let temp = (printed.split("the objects were written to ").nth(1))
            .and_then(|rest| rest.split(" instead.").next())
            .unwrap_or_else(|| panic!("no temp errored file named: {printed}"));
        let temp = std::path::Path::new(temp);
        assert!(temp.starts_with(std::env::temp_dir()), "{printed}");
        clean("the temp errored file", &std::fs::read(temp).unwrap());
        std::fs::remove_file(temp).unwrap();
        outputs.push(printed);
    }

    clean("the state", &db.dump(d));
    clean("runs.error_message", db.error_messages(d).as_bytes());
    clean("the plan file", &plan_file);
    clean("the log file", &std::fs::read(&log).unwrap());
    clean("TF_LOG_PATH", &std::fs::read(&tf_log).unwrap());
    clean("the output", outputs.concat().as_bytes());
    let bodies: Vec<u8> = collector
        .requests()
        .into_iter()
        .flat_map(|(_, b)| b)
        .collect();
    assert!(!bodies.is_empty(), "nothing exported");
    clean("the exported telemetry", &bodies);
}
both!(
    canaries,
    test_ephemeral_canaries_reach_nothing_sqlite,
    test_ephemeral_canaries_reach_nothing_postgres
);

/// No offline provider has a write-only attribute (null, random, local 2.9.1 and time checked
/// with `tofu providers schema -json`), so no ephemeral value can reach a configuration sent to
/// a provider. The echoed value is the sensitive canary instead, which the run notes with its
/// secrets as it notes ephemeral ones; the apply fails, so the object is never stored. So this
/// checks the masking path of echoed provider errors, not that ephemeral values are noted
/// (`canaries` covers that through the `local-exec` output).
const ECHO_CONFIG: &str = r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "= 3.2.4" }
  }
}
resource "null_resource" "e" {
  triggers = {
    k = sensitive(file("${path.module}/sensitive.txt"))
  }
}
"#;

/// `OXID_TEST_FAULT=echo-config:null_resource` makes ApplyResourceChange answer with an error
/// whose detail is the configuration sent: the canary is masked in the error shown,
/// `runs.error_message`, the log file and OTEL.
fn echoed_config(db: &Db) {
    let dir = project(db, ECHO_CONFIG);
    let d = dir.path();
    let collector = Collector::start();
    let log = d.join("oxid.log");
    let log_file = format!("--log-file={}", log.display());
    let mut env = collector.env();
    env.push(("OXID_TEST_FAULT", "echo-config:null_resource".to_string()));
    let o = oxid(db, d, &["apply", "-auto-approve", &log_file], &refs(&env));
    let shown = exits(&o, 1, "apply");
    // The echo happened: the attribute is named, its value masked.
    assert!(shown.contains("triggers"), "{shown}");
    clean("the error shown", shown.as_bytes());
    let messages = db.error_messages(d);
    assert!(messages.contains("triggers"), "{messages}");
    clean("runs.error_message", messages.as_bytes());
    clean("the log file", &std::fs::read(&log).unwrap());
    let bodies: Vec<u8> = collector
        .requests()
        .into_iter()
        .flat_map(|(_, b)| b)
        .collect();
    assert!(!bodies.is_empty(), "nothing exported");
    clean("the exported telemetry", &bodies);
}
both!(
    echoed_config,
    test_echoed_config_is_masked_sqlite,
    test_echoed_config_is_masked_postgres
);

// ─── Test collector (a copy of tests/provenance_cli_test.rs's) ───────────────

type Requests = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

struct Collector {
    port: u16,
    requests: Requests,
}

impl Collector {
    fn start() -> Collector {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let collector = Collector {
            port: listener.local_addr().unwrap().port(),
            requests: Arc::default(),
        };
        let requests = Arc::clone(&collector.requests);
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let requests = Arc::clone(&requests);
                std::thread::spawn(move || serve(stream, &requests));
            }
        });
        collector
    }

    fn env(&self) -> Vec<(&'static str, String)> {
        vec![
            ("OTEL_TRACES_EXPORTER", "otlp".to_string()),
            ("OTEL_LOGS_EXPORTER", "otlp".to_string()),
            (
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                format!("http://127.0.0.1:{}", self.port),
            ),
        ]
    }

    /// Every request body received so far, and its path.
    fn requests(&self) -> Vec<(String, Vec<u8>)> {
        self.requests.lock().unwrap().clone()
    }
}

/// HTTP/1.1 with `Content-Length` bodies, keep-alive; every request answered 200.
fn serve(stream: TcpStream, requests: &Mutex<Vec<(String, Vec<u8>)>>) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(60)));
    let mut writer = stream.try_clone().unwrap();
    let mut reader = BufReader::new(stream);
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let path = line
            .split_whitespace()
            .nth(1)
            .unwrap_or_default()
            .to_string();
        let mut length = 0;
        loop {
            let mut header = String::new();
            if reader.read_line(&mut header).unwrap_or(0) == 0 {
                return;
            }
            if header == "\r\n" {
                break;
            }
            if let Some((name, value)) = header.split_once(':') {
                if name.eq_ignore_ascii_case("content-length") {
                    length = value.trim().parse().unwrap_or(0);
                }
            }
        }
        let mut body = vec![0; length];
        if reader.read_exact(&mut body).is_err() {
            return;
        }
        requests.lock().unwrap().push((path, body));
        let reply = "HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n";
        if writer.write_all(reply.as_bytes()).is_err() {
            return;
        }
    }
}
