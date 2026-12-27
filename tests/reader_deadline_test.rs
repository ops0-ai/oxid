//! Track S of 0.11.3 (design 0009, sections 5.2, 6, 9.2 and 9.4), through the real binary on
//! SQLite and PostgreSQL (`OXID_TEST_PG_URL`, own schema): the environment-free source hash; a
//! deadline on every Terraform backend reader; reader errors without credentials; a deadline on
//! every PostgreSQL state read; and a dead same-host lock holder reaped only once it missed a
//! renewal.

mod common;
#[path = "common/project.rs"]
mod project;
#[path = "common/stub.rs"]
mod stub;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use oxid::state::backends::Settings;
use oxid::state::source::{config_hash, env_supplied, settings_hash};
use project::{Db, Project};

/// The reader deadline the CLI tests set (debug `OXID_TEST_READER_TIMEOUT_SECS`).
const READER_SECS: u64 = 2;

/// Tests that change this process's environment take it.
static ENV: Mutex<()> = Mutex::new(());

fn settings(json: serde_json::Value) -> Settings {
    json.as_object().unwrap().clone()
}

/// `cmd` run, killed after `limit`; its output and how long it took.
fn run_within(cmd: &mut Command, limit: Duration) -> (Output, Duration) {
    let start = Instant::now();
    let mut child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    while child.try_wait().unwrap().is_none() && start.elapsed() < limit {
        std::thread::sleep(Duration::from_millis(100));
    }
    let _ = child.kill();
    let o = child.wait_with_output().unwrap();
    (o, start.elapsed())
}

/// A listener on 127.0.0.1 that accepts connections and never answers (nor closes them).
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

/// A port nothing listens on.
fn closed_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// An s3 reader with static test credentials and no instance metadata lookups.
const AWS: &[(&str, &str)] = &[
    ("AWS_ACCESS_KEY_ID", "AKIAOXIDTEST"),
    ("AWS_SECRET_ACCESS_KEY", "test"),
    ("AWS_REGION", "eu-central-1"),
    ("AWS_EC2_METADATA_DISABLED", "true"),
    ("AWS_CONFIG_FILE", "/dev/null"),
    ("AWS_SHARED_CREDENTIALS_FILE", "/dev/null"),
];

// ─── The environment-free source hash (design 0009, 5.2) ────────────────────

/// `config_hash` covers only what the configuration and `-backend-config` say: an environment
/// variable that fills a setting, or a URL query (a rotated `?token=`), keeps it; the full
/// `settings_hash` changes. `env_supplied` says when a compared setting came from the
/// environment or holds a query. Before (the interface stubs), `config_hash` was
/// `settings_hash` and `env_supplied` always true.
#[test]
fn test_config_hash_ignores_the_environment_and_url_queries() {
    let _env = ENV.lock().unwrap_or_else(|e| e.into_inner());
    let http = |address: &str| settings(serde_json::json!({ "address": address }));
    let (a, b) = (
        http("https://state.example/x?token=old#f"),
        http("https://state.example/x?token=rotated"),
    );
    assert_eq!(
        config_hash("http", &a, "default"),
        config_hash("http", &b, "default")
    );
    assert_ne!(
        settings_hash("http", &a, "default"),
        settings_hash("http", &b, "default")
    );
    assert_ne!(
        config_hash("http", &a, "default"),
        config_hash("http", &http("https://state.example/y"), "default"),
        "the path still counts"
    );
    // A query in a nested URL (s3 `endpoints.s3`) is dropped too.
    let s3 = |endpoint: &str| {
        settings(serde_json::json!({
            "bucket": "b", "key": "k", "region": "eu-central-1",
            "endpoints": { "s3": endpoint },
        }))
    };
    assert_eq!(
        config_hash("s3", &s3("https://s3.example/?sig=1"), "default"),
        config_hash("s3", &s3("https://s3.example/?sig=2"), "default")
    );
    assert!(!env_supplied("s3", &s3("https://s3.example/")));
    assert!(env_supplied("s3", &s3("https://s3.example/?sig=1")));

    // The environment: TF_HTTP_ADDRESS fills an unset `address`.
    let none = Settings::new();
    std::env::remove_var("TF_HTTP_ADDRESS");
    let (config_unset, full_unset) = (
        config_hash("http", &none, "default"),
        settings_hash("http", &none, "default"),
    );
    assert!(!env_supplied("http", &none));
    assert!(!env_supplied("http", &http("https://state.example/x")));
    assert!(env_supplied("http", &a), "a query");
    std::env::set_var("TF_HTTP_ADDRESS", "https://ci-only.example/state");
    let config_set = config_hash("http", &none, "default");
    let full_set = settings_hash("http", &none, "default");
    let supplied = env_supplied("http", &none);
    // The block's own address wins over the variable: nothing from the environment.
    let block = env_supplied("http", &http("https://state.example/x"));
    std::env::remove_var("TF_HTTP_ADDRESS");
    assert_eq!(config_set, config_unset, "the environment is not applied");
    assert_ne!(full_set, full_unset, "settings_hash applies it");
    assert!(supplied, "address came from TF_HTTP_ADDRESS");
    assert!(!block);
}

// ─── Reader deadlines (design 0009, 6) ─────────────────────────────────────

/// `init` against an s3 endpoint that accepts and never answers exits 1 within the reader
/// deadline (the SDK's retries included), naming the backend and its endpoint, and creates
/// nothing: no SQLite database; on PostgreSQL no workspace and no run. Before, it waited on
/// the SDK, with no deadline.
#[test]
fn test_s3_reader_that_never_answers_times_out() {
    let port = silent_listener();
    let config = format!(
        "terraform {{\n  backend \"s3\" {{\n    bucket = \"bkt\"\n    key = \"app.tfstate\"\n    \
         region = \"eu-central-1\"\n    use_path_style = true\n    endpoints = {{ s3 = \
         \"http://127.0.0.1:{port}\" }}\n  }}\n}}\n"
    );
    for db in [Some(Db::Sqlite), Db::pg()].into_iter().flatten() {
        let p = Project::new(&db, &config);
        let (o, took) = init_within(&p, AWS);
        let out = project::text(&o);
        assert_eq!(o.status.code(), Some(1), "{out}");
        assert!(
            took < Duration::from_secs(READER_SECS + 20),
            "{took:?}: {out}"
        );
        assert!(
            out.contains(&format!(
                "backend \"s3\": no answer from http://127.0.0.1:{port}/ within {READER_SECS}s"
            )),
            "{out}"
        );
        nothing_created(&p, &db);
    }
}

/// The same for a pg backend whose `conn_str` names such a listener: the connect is bounded,
/// and the message names the server without its user or password.
#[test]
fn test_pg_reader_that_never_answers_times_out() {
    let port = silent_listener();
    let config = format!(
        "terraform {{\n  backend \"pg\" {{\n    conn_str = \
         \"postgres://reader:pw-never-shown@127.0.0.1:{port}/tfstate?sslmode=disable\"\n  }}\n}}\n"
    );
    for db in [Some(Db::Sqlite), Db::pg()].into_iter().flatten() {
        let p = Project::new(&db, &config);
        let (o, took) = init_within(&p, &[]);
        let out = project::text(&o);
        assert_eq!(o.status.code(), Some(1), "{out}");
        assert!(
            took < Duration::from_secs(READER_SECS + 20),
            "{took:?}: {out}"
        );
        assert!(
            out.contains(&format!(
                "backend \"pg\": no answer from 127.0.0.1:{port}/tfstate within {READER_SECS}s"
            )),
            "{out}"
        );
        assert!(
            !out.contains("pw-never-shown") && !out.contains("reader:"),
            "{out}"
        );
        nothing_created(&p, &db);
    }
}

/// `OXID_BACKEND_READ_TIMEOUT=500ms` is said as 500ms. Before, "within 0s".
#[test]
fn test_a_reader_timeout_under_a_second_is_said_as_it_is() {
    let port = silent_listener();
    let config = format!(
        "terraform {{\n  backend \"pg\" {{\n    conn_str = \
         \"postgres://127.0.0.1:{port}/tfstate?sslmode=disable\"\n  }}\n}}\n"
    );
    let p = Project::new(&Db::Sqlite, &config);
    let cmd = &mut p.cmd(&["init"], &[("OXID_BACKEND_READ_TIMEOUT", "500ms")]);
    let (o, _) = run_within(cmd, Duration::from_secs(60));
    let out = project::text(&o);
    assert!(
        out.contains(&format!(
            "backend \"pg\": no answer from 127.0.0.1:{port}/tfstate within 500ms"
        )),
        "{out}"
    );
}

/// An http reader whose server never answers, with a deadline past a minute: the deadline's
/// message, naming the backend, its endpoint and the time. Before, the HTTP client's own 60 s
/// timeout fired first ("error sending request", "operation timed out").
#[test]
fn test_http_reader_stall_past_a_minute_names_the_deadline() {
    let port = silent_listener();
    let config = format!(
        "terraform {{\n  backend \"http\" {{\n    address = \"http://127.0.0.1:{port}/state\"\n  }}\n}}\n"
    );
    let p = Project::new(&Db::Sqlite, &config);
    let cmd = &mut p.cmd(&["init"], &[("OXID_BACKEND_READ_TIMEOUT", "61s")]);
    let (o, _) = run_within(cmd, Duration::from_secs(120));
    let out = project::text(&o);
    assert!(
        out.contains(&format!(
            "backend \"http\": no answer from http://127.0.0.1:{port}/state within 61s"
        )),
        "{out}"
    );
}

fn init_within(p: &Project, env: &[(&str, &str)]) -> (Output, Duration) {
    let secs = READER_SECS.to_string();
    let mut env = env.to_vec();
    env.push(("OXID_TEST_READER_TIMEOUT_SECS", &secs));
    run_within(&mut p.cmd(&["init"], &env), Duration::from_secs(60))
}

/// SQLite: no database file. PostgreSQL (whose schema `init` makes before it reads): no
/// workspace and no run.
fn nothing_created(p: &Project, db: &Db) {
    match db.is_pg() {
        false => assert!(!p.join(".oxid/oxid.db").exists(), "a database was created"),
        true => {
            for table in ["workspaces", "runs"] {
                let n = p.query(&format!("SELECT CAST(count(*) AS TEXT) FROM {table}"));
                assert_eq!(n, [Some("0".to_string())], "{table}");
            }
        }
    }
}

// ─── Reader errors hold no credentials (design 0009, 6) ────────────────────

/// What the output, the `--log-file` and every run's `provenance_json` must not hold.
fn assert_no_secrets(p: &Project, out: &str, secrets: &[&str]) {
    let log = std::fs::read_to_string(p.join("oxid.log")).unwrap_or_default();
    assert!(!log.is_empty(), "no --log-file written:\n{out}");
    let runs = match p.join(".oxid/oxid.db").exists() {
        true => p
            .query("SELECT provenance_json FROM runs")
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
            .join("\n"),
        false => String::new(),
    };
    for (i, secret) in secrets.iter().enumerate() {
        for (what, text) in [("output", out), ("log file", &log), ("runs", &runs)] {
            assert!(!text.contains(secret), "secret {i} in the {what}");
        }
    }
}

/// The http reader: user and password in the address, and a `?token=` in its query, are in
/// neither the error, the log file nor the run record. A regression test: 0.11.2 already
/// passes it.
#[test]
fn test_http_reader_errors_and_records_hold_no_credentials() {
    let secrets = ["alice-user", "pw-in-the-url", "t0ken-in-the-query"];
    let address = |port: u16| {
        format!("http://alice-user:pw-in-the-url@127.0.0.1:{port}/state?token=t0ken-in-the-query")
    };
    // Refused (nothing listens): an error.
    let p = Project::new(
        &Db::Sqlite,
        &format!(
            "terraform {{\n  backend \"http\" {{\n    address = \"{}\"\n  }}\n}}\n",
            address(closed_port())
        ),
    );
    let o = p.run(&["-v", "--log-file", "oxid.log", "init"], &[]);
    let out = project::fails(o);
    assert!(
        out.contains("backend \"http\": GET http://127.0.0.1:"),
        "{out}"
    );
    assert_no_secrets(&p, &out, &secrets);

    // Read: the run records where it read, without them.
    let state = r#"{"version":4,"terraform_version":"1.9.0","serial":3,"lineage":"l-http","outputs":{"o":{"value":"v","type":"string"}},"resources":[]}"#;
    let stub = stub::Stub::start(move |_| (200, "application/json", state.to_string()));
    let p = Project::new(
        &Db::Sqlite,
        &format!(
            "terraform {{\n  backend \"http\" {{\n    address = \"{}\"\n  }}\n}}\n",
            address(stub.port)
        ),
    );
    let out = project::ok(p.run(&["-v", "--log-file", "oxid.log", "init"], &[]));
    assert!(
        !p.query("SELECT provenance_json FROM runs").is_empty(),
        "{out}"
    );
    assert_no_secrets(&p, &out, &secrets);
}

/// The pg reader: a refused login (a password in `conn_str`, in `PGPASSWORD`, or
/// percent-encoded) fails with fixed text naming the server and the class of failure, never
/// sqlx's message: neither the user nor the password is in the error or the log file. Before,
/// sqlx's "password authentication failed for user ..." was printed.
#[test]
fn test_pg_reader_errors_hold_no_credentials() {
    let Some(url) = common::pg_url() else {
        return;
    };
    let (options, _) = oxid::state::backends::pg::connect_options(&settings(
        serde_json::json!({ "conn_str": url }),
    ))
    .unwrap();
    let (host, port) = (options.get_host().to_string(), options.get_port());
    let user = "s_reader_nobody";
    // (conn_str, its password, PGPASSWORD)
    let forms = [
        (
            format!("postgres://{user}:pw-in-conn-str@{host}:{port}/oxid?sslmode=disable"),
            "pw-in-conn-str",
            None,
        ),
        (
            format!("postgres://{user}@{host}:{port}/oxid?sslmode=disable"),
            "pw-in-the-env",
            Some("pw-in-the-env"),
        ),
        (
            format!("postgres://{user}:pw%40encoded@{host}:{port}/oxid?sslmode=disable"),
            "pw%40encoded",
            None,
        ),
    ];
    for (conn_str, password, pgpassword) in forms {
        let p = Project::new(
            &Db::Sqlite,
            &format!(
                "terraform {{\n  backend \"pg\" {{\n    conn_str = \"{conn_str}\"\n  }}\n}}\n"
            ),
        );
        let env: Vec<(&str, &str)> = pgpassword.map(|v| ("PGPASSWORD", v)).into_iter().collect();
        let out = project::fails(p.run(&["-v", "--log-file", "oxid.log", "init"], &env));
        assert!(
            out.contains(&format!(
                "backend \"pg\": cannot connect to {host}:{port}/oxid (authentication failed)"
            )),
            "{out}"
        );
        let decoded = password.replace("%40", "@");
        let secrets = [password, decoded.as_str(), user];
        assert_no_secrets(&p, &out, &secrets);
    }
}

// ─── PostgreSQL state reads have a deadline (#91, design 0009, 9.2) ─────────

/// When a [`Proxy`] connection stops forwarding answers.
#[derive(Clone, Copy)]
enum Mute {
    /// At a client message holding this text (a statement's SQL is sent once per connection).
    Containing(&'static str),
    /// At the first read (a `SELECT` of no `oxid_` function) bound on any connection after a
    /// row write (`oxid_commit`) was bound: a read that comes after the run wrote.
    ReadAfterCommit,
}

/// A TCP proxy to `target` that forwards both ways until `mute` says; from then on that
/// connection's answers are read and dropped (a database gone silent mid-run).
struct Proxy {
    port: u16,
}

impl Proxy {
    fn start(target: String, mute: Mute) -> Proxy {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let committed = Arc::new(AtomicBool::new(false));
        std::thread::spawn(move || {
            for client in listener.incoming().flatten() {
                let Ok(server) = TcpStream::connect(&target) else {
                    continue;
                };
                let muted = Arc::new(AtomicBool::new(false));
                let (mut c_in, mut s_out) =
                    (client.try_clone().unwrap(), server.try_clone().unwrap());
                let (flag, committed) = (Arc::clone(&muted), Arc::clone(&committed));
                std::thread::spawn(move || {
                    let mut reader = Messages::default();
                    let mut buf = [0u8; 65536];
                    while let Ok(n @ 1..) = c_in.read(&mut buf) {
                        let mute_now = match mute {
                            Mute::Containing(text) => {
                                String::from_utf8_lossy(&buf[..n]).contains(text)
                            }
                            Mute::ReadAfterCommit => reader.feed(&buf[..n], &committed),
                        };
                        if mute_now {
                            flag.store(true, Ordering::SeqCst);
                        }
                        if s_out.write_all(&buf[..n]).is_err() {
                            return;
                        }
                    }
                });
                let (mut s_in, mut c_out) = (server, client);
                std::thread::spawn(move || {
                    let mut buf = [0u8; 65536];
                    while let Ok(n @ 1..) = s_in.read(&mut buf) {
                        if !muted.load(Ordering::SeqCst) && c_out.write_all(&buf[..n]).is_err() {
                            return;
                        }
                    }
                });
            }
        });
        Proxy { port }
    }
}

/// The PostgreSQL messages a client sends, as far as [`Mute::ReadAfterCommit`] needs: each
/// prepared statement's SQL, and which statement each `Bind` runs.
#[derive(Default)]
struct Messages {
    pending: Vec<u8>,
    started: bool,
    statements: std::collections::HashMap<String, String>,
}

impl Messages {
    /// Take `bytes`; whether a read bound after a commit was among them.
    fn feed(&mut self, bytes: &[u8], committed: &AtomicBool) -> bool {
        self.pending.extend_from_slice(bytes);
        let mut mute = false;
        loop {
            // The startup (and SSL) request has no type byte.
            let head = if self.started { 1 } else { 0 };
            if self.pending.len() < head + 4 {
                return mute;
            }
            let len = u32::from_be_bytes(self.pending[head..head + 4].try_into().unwrap()) as usize;
            if self.pending.len() < head + len {
                return mute;
            }
            let message: Vec<u8> = self.pending.drain(..head + len).collect();
            if !self.started {
                // An SSL request (code 80877103) is followed by the real startup message.
                self.started = message.get(4..8) != Some(&[4, 210, 22, 47][..]);
                continue;
            }
            let mut fields = message[5..].split(|b| *b == 0);
            let mut text = || String::from_utf8_lossy(fields.next().unwrap_or(&[])).into_owned();
            match message[0] {
                b'P' => {
                    let (name, sql) = (text(), text());
                    self.statements.insert(name, sql);
                }
                b'B' => {
                    let (_portal, name) = (text(), text());
                    let sql = self.statements.get(&name).cloned().unwrap_or_default();
                    if sql.contains("oxid_commit") {
                        committed.store(true, Ordering::SeqCst);
                    } else if committed.load(Ordering::SeqCst)
                        && sql.trim_start().starts_with("SELECT")
                        && !sql.contains("oxid_")
                    {
                        mute = true;
                    }
                }
                _ => {}
            }
        }
    }
}

/// `plan`, `state list` and `apply` through a proxy that stops answering at a resource read
/// exit non-zero within the read deadline (here 2 s of pool wait plus a 5 s statement
/// timeout) plus 10 s, naming it. Before, each waited for an answer that never came.
#[test]
fn test_pg_state_read_that_never_answers_times_out() {
    let Some(db) = Db::pg() else {
        return;
    };
    let Db::Pg { url, schema } = &db else {
        unreachable!()
    };
    let mut p = Project::new(&db, "resource \"terraform_data\" \"a\" {}\n");
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.write(
        "main.tf",
        "resource \"terraform_data\" \"a\" {}\nresource \"terraform_data\" \"b\" {}\n",
    );
    let (options, _) = oxid::state::backends::pg::connect_options(&settings(
        serde_json::json!({ "conn_str": url }),
    ))
    .unwrap();
    let target = format!("{}:{}", options.get_host(), options.get_port());
    // The resource rows' columns: only `get_resource` and `list_resources` read them.
    let proxy = Proxy::start(
        target.clone(),
        Mute::Containing("resource_mode, provider_source, index_key"),
    );
    let proxied = proxied_url(url, &target, proxy.port);
    p.set_env("OXID_DATABASE_URL", &proxied);
    p.set_env("OXID_DATABASE_SCHEMA", schema);
    let env = [
        ("OXID_TEST_PG_STATEMENT_TIMEOUT", "5"),
        ("OXID_PG_ACQUIRE_TIMEOUT_SECS", "2"),
    ];
    for args in [
        &["plan"][..],
        &["state", "list"],
        &["apply", "-auto-approve"],
    ] {
        let (o, took) = run_within(&mut p.cmd(args, &env), Duration::from_secs(60));
        let out = project::text(&o);
        assert!(!o.status.success(), "{args:?}: {out}");
        assert!(
            took < Duration::from_secs(7 + 10),
            "{args:?}: {took:?}\n{out}"
        );
        assert!(
            out.contains("the state database did not answer a read within 7s"),
            "{args:?}: {out}"
        );
    }
}

/// An apply whose read times out after it wrote (the database goes silent at the first read
/// after a row commit) stops, naming the deadline, within it plus 10 s; what it wrote stays.
/// Before, it waited for the answer.
#[test]
fn test_pg_state_read_after_a_write_times_out() {
    let Some(db) = Db::pg() else {
        return;
    };
    let Db::Pg { url, schema } = &db else {
        unreachable!()
    };
    let mut p = Project::new(&db, "resource \"terraform_data\" \"u\" { input = \"u\" }\n");
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    // `c` reads the unchanged `u` (checked before it is applied) and waits for `a`.
    p.write(
        "main.tf",
        "resource \"terraform_data\" \"u\" { input = \"u\" }\n\
         resource \"terraform_data\" \"a\" {}\n\
         resource \"terraform_data\" \"c\" {\n  input = \"${terraform_data.u.output}-${terraform_data.a.id}\"\n}\n",
    );
    let (options, _) = oxid::state::backends::pg::connect_options(&settings(
        serde_json::json!({ "conn_str": url }),
    ))
    .unwrap();
    let target = format!("{}:{}", options.get_host(), options.get_port());
    let proxy = Proxy::start(target.clone(), Mute::ReadAfterCommit);
    p.set_env("OXID_DATABASE_URL", &proxied_url(url, &target, proxy.port));
    let env = [
        ("OXID_TEST_PG_STATEMENT_TIMEOUT", "5"),
        ("OXID_PG_ACQUIRE_TIMEOUT_SECS", "2"),
    ];
    let (o, took) = run_within(
        &mut p.cmd(&["apply", "-auto-approve"], &env),
        Duration::from_secs(60),
    );
    let out = project::text(&o);
    assert!(!o.status.success(), "{out}");
    assert!(took < Duration::from_secs(7 + 10), "{took:?}\n{out}");
    assert!(
        out.contains("the state database did not answer a read within 7s"),
        "{out}"
    );
    p.set_env("OXID_DATABASE_URL", url);
    p.set_env("OXID_DATABASE_SCHEMA", schema);
    // `a` was saved before the read; `c` was never sent to its provider: nothing is left
    // unsaved, so there is no errored-objects file to write.
    let rows = p.query("SELECT address FROM resources ORDER BY address");
    assert_eq!(
        rows,
        [
            Some("terraform_data.a".to_string()),
            Some("terraform_data.u".to_string())
        ]
    );
    assert!(out.contains("terraform_data.c: FAILED"), "{out}");
    let errored = std::fs::read_dir(p.join(".oxid"))
        .unwrap()
        .flatten()
        .any(|e| e.file_name().to_string_lossy().starts_with("errored-"));
    assert!(!errored, "{out}");
}

/// `url` with its host and port replaced by the proxy's, TLS off (the proxy reads the
/// messages).
fn proxied_url(url: &str, target: &str, port: u16) -> String {
    let url = url.replace(target, &format!("127.0.0.1:{port}"));
    let url = url.replace(
        &target.replace("127.0.0.1", "localhost"),
        &format!("127.0.0.1:{port}"),
    );
    match url.contains('?') {
        true => format!("{url}&sslmode=disable"),
        false => format!("{url}?sslmode=disable"),
    }
}

/// `oxid query` sets its own statement timeout (`OXID_QUERY_TIMEOUT`), which may be longer
/// than the session's: the read deadline does not cut it (bounded by the larger one).
#[test]
fn test_a_long_query_timeout_is_not_cut_by_the_read_deadline() {
    let Some(db) = Db::pg() else {
        return;
    };
    let Db::Pg { url, schema } = &db else {
        unreachable!()
    };
    let p = Project::new(&db, "resource \"terraform_data\" \"a\" {}\n");
    p.ok(&["init"]);
    p.ok(&["state", "setup-query-role"]);
    let role = project::pg_run(
        url,
        None,
        &format!("SELECT rolname::text FROM pg_roles WHERE rolname LIKE '%{schema}'"),
    )
    .unwrap()[0]
        .clone()
        .unwrap();
    let _role = DropRole(url.clone(), role, schema.clone());
    let env = [
        ("OXID_TEST_PG_STATEMENT_TIMEOUT", "1"),
        ("OXID_PG_ACQUIRE_TIMEOUT_SECS", "1"),
        ("OXID_QUERY_TIMEOUT", "20"),
    ];
    // About 4 s of work: longer than the session's timeout plus the pool wait (2 s).
    let sql = "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 16000000) \
               SELECT count(*) AS n FROM t";
    let start = Instant::now();
    let out = project::ok(p.run(&["query", sql], &env));
    assert!(out.contains("16000000"), "{out}");
    assert!(
        start.elapsed() > Duration::from_secs(2),
        "the query was too quick to tell"
    );
}

/// Drops the query role a test made and the `<schema>_redacted` views schema it reads, also
/// on a panic.
struct DropRole(String, String, String);

impl Drop for DropRole {
    fn drop(&mut self) {
        let (url, role, schema) = (&self.0, &self.1, &self.2);
        let sql = format!(
            "DROP SCHEMA IF EXISTS {schema}_redacted CASCADE; DROP OWNED BY {role}; DROP ROLE {role}"
        );
        let _ = project::pg_run(url, None, &sql);
    }
}

// ─── Same-host lock reaping (#122, design 0009, 9.4) ───────────────────────

/// A holder string of a process of this host (its host id) that is gone (no such pid).
#[cfg_attr(not(unix), allow(dead_code))] // used by the Unix-only reaping tests
fn dead_holder_here(id: &str) -> String {
    let me = oxid::state::lock::process_holder();
    let host = me
        .split_whitespace()
        .find(|t| t.starts_with("host="))
        .unwrap();
    format!("tester@clone pid=999999999 {host} id={id}")
}

/// SQL for a time `secs` from now (negative: ago), by the clock that stamps the rows: the
/// database's on PostgreSQL, this machine's (RFC 3339 text) on SQLite.
#[cfg_attr(not(unix), allow(dead_code))] // used by the Unix-only reaping tests
fn at(db: &Db, secs: i64) -> String {
    match db.is_pg() {
        true => format!("clock_timestamp() + make_interval(secs => {secs})"),
        false => format!(
            "'{}'",
            (chrono::Utc::now() + chrono::Duration::seconds(secs)).to_rfc3339()
        ),
    }
}

/// A workspace lock of `holder` whose lease (600 s) was last renewed `ago` seconds ago.
#[cfg_attr(not(unix), allow(dead_code))] // used by the Unix-only reaping tests
fn put_lock(p: &Project, db: &Db, ws: &str, holder: &str, ago: i64) {
    p.exec("DELETE FROM resource_locks");
    p.exec(&format!(
        "INSERT INTO resource_locks (resource_address, workspace_id, locked_at, locked_by, \
         lock_id, operation, expires_at) VALUES ('__workspace__', '{ws}', {}, '{holder}', \
         '{}', 'run', {})",
        at(db, -ago),
        uuid::Uuid::new_v4(),
        at(db, 600 - ago),
    ));
}

#[cfg_attr(not(unix), allow(dead_code))] // used by the Unix-only reaping tests
fn workspace_id(p: &Project) -> String {
    p.query("SELECT id FROM workspaces WHERE name = 'default'")[0]
        .clone()
        .unwrap()
}

/// A dead holder on this host (a cloned machine's live run looks the same) whose lock was
/// renewed 10 s ago is not reaped: the apply waits for it and gives up. Renewed more than
/// three tenths of the TTL ago (180 s of 600), it is reaped and the apply goes through. On
/// PostgreSQL the comparison is the database's: a client clock an hour behind changes nothing.
/// Before, any such holder was reaped at once.
// Unix only: same-host reaping of a dead holder is Unix-only (Windows waits out the lease).
#[cfg(unix)]
#[test]
fn test_a_dead_holder_here_is_reaped_only_once_it_missed_a_renewal() {
    for db in [Some(Db::Sqlite), Db::pg()].into_iter().flatten() {
        let p = Project::new(&db, "resource \"terraform_data\" \"a\" {}\n");
        p.ok(&["init"]);
        let ws = workspace_id(&p);
        let holder = dead_holder_here("cloned");
        let skews: &[&str] = match db.is_pg() {
            true => &["0", "-3600"],
            false => &["0"],
        };
        for (n, skew) in skews.iter().enumerate() {
            let env = [("OXID_TEST_CLOCK_OFFSET_SECS", *skew)];
            // A change, so the apply takes locks.
            p.write(
                "main.tf",
                &format!("resource \"terraform_data\" \"a\" {{ input = \"{n}\" }}\n"),
            );
            put_lock(&p, &db, &ws, &holder, 10);
            let out = project::fails(p.run(&["apply", "-auto-approve"], &env));
            assert!(
                out.contains("is locked by tester@clone"),
                "skew {skew}: {out}"
            );
            assert!(!out.contains("is gone"), "skew {skew}: {out}");

            put_lock(&p, &db, &ws, &holder, 200);
            let out = project::ok(p.run(&["apply", "-auto-approve"], &env));
            assert!(
                out.contains("is gone (killed or crashed)"),
                "skew {skew}: {out}"
            );
        }
        assert_eq!(
            p.query("SELECT CAST(count(*) AS TEXT) FROM resource_locks"),
            [Some("0".to_string())]
        );
    }
}

/// A dead holder on this host that holds no lock (a live run still waiting for its locks
/// renews nothing) is reaped only once its `running` run is older than the TTL (debug
/// `OXID_TEST_LOCK_TTL_SECS`, 60 s here): a run started 10 s ago stays running after a plan;
/// one started 120 s ago is marked crashed. Before, it was marked crashed at once.
// Unix only: same-host reaping of a dead holder is Unix-only (Windows waits out the lease).
#[cfg(unix)]
#[test]
fn test_a_lockless_dead_holder_here_waits_for_the_ttl() {
    for db in [Some(Db::Sqlite), Db::pg()].into_iter().flatten() {
        let p = Project::new(&db, "resource \"terraform_data\" \"a\" {}\n");
        p.ok(&["init"]);
        let ws = workspace_id(&p);
        let holder = dead_holder_here("waiting");
        p.exec(&format!(
            "INSERT INTO runs (id, workspace_id, started_at, status, operation, holder) \
             VALUES ('r-waiting', '{ws}', {}, 'running', 'apply', '{holder}')",
            at(&db, -10)
        ));
        let env = [("OXID_TEST_LOCK_TTL_SECS", "60")];
        let status = || p.query("SELECT status FROM runs WHERE id = 'r-waiting'");
        project::ok(p.run(&["plan"], &env));
        assert_eq!(status(), [Some("running".to_string())]);
        p.exec(&format!(
            "UPDATE runs SET started_at = {} WHERE id = 'r-waiting'",
            at(&db, -120)
        ));
        project::ok(p.run(&["plan"], &env));
        assert_eq!(status(), [Some("crashed".to_string())]);
    }
}

// ─── The newest recorded root identity (design 0009, 5.2) ──────────────────

/// `workspace_root_identity` is the `root_identity` of the newest state-writing run that has
/// one: runs without it, plans, exports (non-writing operations) and failed runs that wrote
/// nothing are skipped. On SQLite, and on PostgreSQL through the read deadline wrapper.
/// Before (the interface stub), it was always none.
#[test]
fn test_workspace_root_identity_is_the_newest_written_one() {
    // The schema is dropped outside the runtime (its drop runs one of its own).
    let pg = Db::pg();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(root_identity_cases(&pg));
}

async fn root_identity_cases(pg: &Option<Db>) {
    use oxid::state::backend::StateBackend;
    let mut backends: Vec<Box<dyn StateBackend>> = vec![Box::new(
        oxid::state::sqlite::SqliteBackend::open_memory().unwrap(),
    )];
    if let Some(Db::Pg { url, schema }) = pg {
        let b = oxid::state::postgres::PostgresBackend::connect(url, schema)
            .await
            .unwrap();
        backends.push(oxid::state::bounded::wrap(Box::new(b)));
    }
    for b in backends {
        b.initialize().await.unwrap();
        let ws = b.create_workspace("default").await.unwrap();
        assert_eq!(b.workspace_root_identity(&ws).await.unwrap(), None);
        let id = |path: &str| serde_json::json!({ "repo": "url:github.com/o/r", "path": path });
        let run = |op: &'static str, path: Option<&'static str>, status: &'static str| {
            let (b, ws) = (&b, ws.clone());
            async move {
                let prov = oxid::state::models::RunProvenance {
                    holder: "tester".into(),
                    details: path.map(|p| serde_json::json!({ "root_identity": id(p) })),
                    ..Default::default()
                };
                let run = b.start_run(&ws, op, 0, &prov).await.unwrap();
                b.complete_run(&run, status, 0, 0, None, None)
                    .await
                    .unwrap();
            }
        };
        run("apply", Some("net"), "succeeded").await;
        assert_eq!(
            b.workspace_root_identity(&ws).await.unwrap(),
            Some(id("net"))
        );
        run("apply", None, "succeeded").await; // a 0.11.2 run, or outside git
        run("state export", Some("export"), "succeeded").await; // not a write
        run("apply", Some("failed"), "failed").await; // wrote nothing
        let prov = oxid::state::models::RunProvenance {
            holder: "tester".into(),
            details: Some(serde_json::json!({ "root_identity": id("plan") })),
            ..Default::default()
        };
        b.record_plan_run(&ws, &prov, 0).await.unwrap();
        assert_eq!(
            b.workspace_root_identity(&ws).await.unwrap(),
            Some(id("net"))
        );
        run("import", Some("app"), "succeeded").await;
        assert_eq!(
            b.workspace_root_identity(&ws).await.unwrap(),
            Some(id("app"))
        );
    }
}
