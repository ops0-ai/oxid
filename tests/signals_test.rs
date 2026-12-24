//! Signals, lock waits and child processes around a run (0.11.2 hardening): an interrupt while
//! waiting for a lock, SIGHUP as SIGTERM, a closed stderr, interrupted runs in history, a failed
//! release after an interrupt, `kill -9` with a `local-exec` running, a reap that frees
//! nothing, refusals at another run's unfinished operation, and the errored file when the
//! working directory is read-only. `terraform_data` is built in (no download). Faults are
//! injected with `OXID_TEST_FAULT` (debug builds, see `executor::test_fault`).

#![cfg(unix)]

mod common;

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use oxid::state::backend::StateBackend;
use oxid::state::sqlite::SqliteBackend;

fn oxid_cmd(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .env("NO_COLOR", "1")
        .env_remove("OXID_DATABASE_URL")
        .env_remove("OXID_WORKSPACE")
        .env_remove("TF_WORKSPACE")
        .env_remove("OXID_TEST_FAULT")
        .stdin(Stdio::null());
    std::os::unix::process::CommandExt::process_group(&mut cmd, 0);
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd
}

fn oxid(dir: &Path, args: &[&str]) -> Output {
    oxid_cmd(dir, args, &[]).output().unwrap()
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

#[track_caller]
fn ok(o: Output) -> String {
    let t = text(&o);
    assert!(o.status.success(), "command failed:\n{t}");
    t
}

fn project(config: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), config).unwrap();
    ok(oxid(dir.path(), &["init"]));
    dir
}

fn query(dir: &Path, sql: &str) -> Vec<serde_json::Value> {
    let o = oxid(dir, &["query", sql, "-f", "json"]);
    let stdout = String::from_utf8_lossy(&o.stdout).to_string();
    ok(o);
    match stdout.find('[') {
        Some(start) => serde_json::from_str(stdout[start..].trim()).unwrap(),
        None => Vec::new(),
    }
}

/// A unique word in the `local-exec` shell's command line, to find it with `pgrep -f`.
fn marker() -> String {
    format!("h112mark{}", uuid::Uuid::new_v4().simple())
}

/// `terraform_data.a` whose `local-exec` runs `sleep 40` in a shell named by `marker`.
fn slow_exec(marker: &str) -> String {
    format!(
        r#"resource "terraform_data" "a" {{
  provisioner "local-exec" {{
    command = "echo started; sleep 40; echo {marker}"
  }}
}}
"#
    )
}

fn alive(marker: &str) -> bool {
    Command::new("pgrep")
        .args(["-f", marker])
        .output()
        .unwrap()
        .status
        .success()
}

/// Wait up to `secs` for `f`.
fn eventually(secs: u64, mut f: impl FnMut() -> bool) -> bool {
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(secs) {
        if f() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    false
}

type Collected = std::thread::JoinHandle<String>;

/// Start `apply -auto-approve` and return once its `local-exec` printed "started" (the run
/// holds its locks and has its run row), with stdout's remaining lines and stderr collected
/// in the background (stderr left in `Child` with `keep_stderr`).
fn start_apply(
    dir: &Path,
    env: &[(&str, &str)],
    keep_stderr: bool,
) -> (Child, Collected, Option<Collected>) {
    let mut child = oxid_cmd(dir, &["apply", "-auto-approve"], env)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let errors = (!keep_stderr).then(|| {
        let mut stderr = child.stderr.take().unwrap();
        std::thread::spawn(move || {
            let mut all = String::new();
            let _ = std::io::Read::read_to_string(&mut stderr, &mut all);
            all
        })
    });
    let (tx, rx) = std::sync::mpsc::channel();
    let stdout = child.stdout.take().unwrap();
    let reader = std::thread::spawn(move || {
        let mut all = String::new();
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if line.contains("(local-exec): started") {
                let _ = tx.send(());
            }
            all.push_str(&line);
            all.push('\n');
        }
        all
    });
    rx.recv_timeout(Duration::from_secs(120))
        .expect("the local-exec never started");
    (child, reader, errors)
}

fn signal(child: &Child, sig: i32) {
    // SAFETY: signals the oxid process this test started.
    unsafe { libc::kill(child.id() as libc::pid_t, sig) };
}

/// Wait for `child` for up to `secs`; killed (and the test failed) past that.
#[track_caller]
fn exit_within(child: &mut Child, secs: u64) -> std::process::ExitStatus {
    let start = Instant::now();
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if start.elapsed() > Duration::from_secs(secs) {
            let _ = child.kill();
            panic!("still running {secs}s later");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn lock_count(dir: &Path) -> serde_json::Value {
    query(dir, "SELECT COUNT(*) AS n FROM resource_locks")[0]["n"].clone()
}

/// SIGHUP (a closed terminal or SSH session) and SIGTERM during an apply: the run stops as on
/// Ctrl-C (exit 130), is recorded as interrupted, releases its locks, and its `local-exec`
/// command is gone. Before, SIGHUP killed oxid at once (run left `running`, lock held, the
/// command orphaned), and SIGTERM recorded the run as `apply_failed`.
#[test]
fn sighup_and_sigterm_stop_a_run_as_an_interrupt() {
    for sig in [libc::SIGHUP, libc::SIGTERM] {
        let m = marker();
        let dir = project(&slow_exec(&m));
        let (mut child, reader, errors) = start_apply(dir.path(), &[], false);
        signal(&child, sig);
        let status = exit_within(&mut child, 30);
        let out = reader.join().unwrap() + &errors.unwrap().join().unwrap();
        assert_eq!(status.code(), Some(130), "signal {sig}: {out}");
        assert_eq!(lock_count(dir.path()), 0, "signal {sig}: {out}");
        let runs = query(dir.path(), "SELECT status, error_code FROM runs");
        assert_eq!(runs.len(), 1, "{runs:?}");
        assert_eq!(runs[0]["status"], "failed", "signal {sig}: {runs:?}");
        assert_eq!(
            runs[0]["error_code"], "interrupted",
            "signal {sig}: {runs:?}"
        );
        assert!(
            eventually(5, || !alive(&m)),
            "signal {sig}: local-exec left running"
        );
    }
}

/// A closed stderr (a log forwarder gone) does not turn an interrupt into a crash: exit 130,
/// the run finished, its locks released. Before, the interrupt's own message to stderr
/// panicked (exit 101) with the run left `running` and its lock held.
#[test]
fn interrupt_with_stderr_closed() {
    let m = marker();
    let dir = project(&slow_exec(&m));
    let (mut child, reader, _) = start_apply(dir.path(), &[], true);
    // Close stderr's read end: every later write to it fails with EPIPE.
    drop(child.stderr.take());
    signal(&child, libc::SIGTERM);
    let status = exit_within(&mut child, 30);
    let out = reader.join().unwrap();
    assert_eq!(status.code(), Some(130), "{out}");
    assert_eq!(lock_count(dir.path()), 0, "{out}");
    let runs = query(dir.path(), "SELECT status FROM runs");
    assert_eq!(runs[0]["status"], "failed", "{runs:?}");
}

/// An interrupt whose lock release then fails says so, with the unlock command, instead of
/// "State locks were released" (before, it always said they were).
#[test]
fn interrupt_with_a_failed_release_does_not_claim_release() {
    let m = marker();
    let dir = project(&slow_exec(&m));
    let (mut child, reader, errors) = start_apply(
        dir.path(),
        &[("OXID_TEST_FAULT", "fail-release:run")],
        false,
    );
    signal(&child, libc::SIGINT);
    let status = exit_within(&mut child, 30);
    let out = reader.join().unwrap() + &errors.unwrap().join().unwrap();
    assert_eq!(status.code(), Some(130), "{out}");
    assert!(out.contains("failed to release state locks"), "{out}");
    assert!(!out.contains("State locks were released"), "{out}");
    assert!(out.contains("oxid state unlock --run"), "{out}");
}

/// Ctrl-C or SIGTERM while waiting for a lock (`-lock-timeout`) stops at once with exit 130,
/// no lock taken and no run left `running`. Before, both were ignored until the wait ended.
#[tokio::test]
async fn interrupt_while_waiting_for_a_lock() {
    let dir = project("resource \"terraform_data\" \"a\" {}\n");
    let b = SqliteBackend::open(dir.path().join(".oxid/oxid.db").to_str().unwrap()).unwrap();
    b.initialize().await.unwrap();
    let ws = b.get_workspace("default").await.unwrap().unwrap().id;
    // A live run of another host holds it (never reclaimed early).
    b.acquire_locks(
        &ws,
        &["terraform_data.a".to_string()],
        "someone@elsewhere",
        600,
    )
    .await
    .unwrap();
    for sig in [libc::SIGTERM, libc::SIGINT] {
        let barrier = dir.path().join(format!("barrier-{sig}"));
        let mut child = oxid_cmd(
            dir.path(),
            &["apply", "-auto-approve", "-lock-timeout=60s"],
            &[("OXID_TEST_BARRIER", barrier.to_str().unwrap())],
        )
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
        // Just before it takes the locks: let it go, then into the wait.
        let ready = |d: &Path| {
            std::fs::read_dir(d).unwrap().flatten().any(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with(&format!("barrier-{sig}.ready"))
            })
        };
        assert!(
            eventually(120, || ready(dir.path())),
            "never reached the locks"
        );
        std::fs::write(&barrier, "").unwrap();
        std::thread::sleep(Duration::from_millis(1500));
        signal(&child, sig);
        let status = exit_within(&mut child, 2);
        let mut err = String::new();
        std::io::Read::read_to_string(child.stderr.as_mut().unwrap(), &mut err).unwrap();
        assert_eq!(status.code(), Some(130), "signal {sig}: {err}");
        let holders = query(dir.path(), "SELECT locked_by FROM resource_locks");
        assert_eq!(holders.len(), 1, "{holders:?}");
        assert_eq!(holders[0]["locked_by"], "someone@elsewhere");
        let running = query(dir.path(), "SELECT id FROM runs WHERE status = 'running'");
        assert!(running.is_empty(), "{running:?}");
    }
}

/// `kill -9` of oxid while a `local-exec` command runs leaves no orphan: its watchdog kills
/// the command's process group (before, `sleep` kept running). Then the dead holder's lock:
/// a reap that releases nothing (a login that may not, injected) backs off and honours
/// `-lock-timeout` (before, it retried in a hot loop until the lease ran out).
#[test]
fn kill_9_leaves_no_local_exec_and_a_fruitless_reap_backs_off() {
    let m = marker();
    let dir = project(&slow_exec(&m));
    let (mut child, _reader, _errors) = start_apply(dir.path(), &[], false);
    assert!(alive(&m));
    signal(&child, libc::SIGKILL);
    let _ = child.wait();
    assert!(eventually(10, || !alive(&m)), "local-exec outlived oxid");

    let start = Instant::now();
    let o = oxid_cmd(
        dir.path(),
        &["apply", "-auto-approve", "-lock-timeout=2s"],
        &[("OXID_TEST_FAULT", "reap-nothing:run")],
    )
    .output()
    .unwrap();
    let out = text(&o);
    assert!(!o.status.success(), "{out}");
    assert!(start.elapsed() < Duration::from_secs(60), "{out}");
    assert!(out.contains("Error acquiring the state lock"), "{out}");
    // Retried with backoff (1s, then the rest of the 2s): a handful of reaps, not thousands.
    let reaps = out.matches("is gone (killed or crashed)").count();
    assert!((1..=10).contains(&reaps), "{reaps} reaps\n{out}");
}

/// A run's unfinished update, delete or replace-destroy whose run is still marked `running`
/// (its lease expired: it may be asleep, with the provider call in flight) blocks any change
/// at that address, in apply and destroy, with `pending_operations` naming the run (a plan
/// reports it, as it reports a crashed run's create). Once the run is marked crashed, an
/// update is reported, not refused, as before. Before, only creates were ever refused.
#[test]
fn unfinished_operations_of_a_running_run_block_changes() {
    for action in ["update", "delete", "replace-destroy"] {
        let dir = project("resource \"terraform_data\" \"a\" { input = \"1\" }\n");
        ok(oxid(dir.path(), &["apply", "-auto-approve"]));
        let db = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
        db.execute(
            "INSERT INTO runs (id, workspace_id, started_at, status, operation, resources_planned) \
             SELECT 'r-asleep', id, '2026-12-24T00:00:00Z', 'running', 'apply', 1 FROM workspaces",
            [],
        )
        .unwrap();
        db.execute(
            "INSERT INTO pending_ops (id, workspace_id, run_id, address, action, created_at) \
             SELECT 'p1', id, 'r-asleep', 'terraform_data.a', ?1, '2026-12-24T00:00:00Z' \
             FROM workspaces",
            [action],
        )
        .unwrap();
        std::fs::write(
            dir.path().join("main.tf"),
            "resource \"terraform_data\" \"a\" { input = \"2\" }\n",
        )
        .unwrap();
        let out = ok(oxid(dir.path(), &["plan"]));
        assert!(out.contains(&format!("{action}, run r-asleep")), "{out}");
        for args in [
            &["apply", "-auto-approve"][..],
            &["destroy", "-auto-approve"],
        ] {
            let o = oxid(dir.path(), args);
            let out = text(&o);
            assert!(!o.status.success(), "{action} {args:?}: {out}");
            assert!(out.contains("Refusing to change terraform_data.a"), "{out}");
            assert!(out.contains("oxid state unlock --run r-asleep"), "{out}");
        }
        let refused = query(
            dir.path(),
            "SELECT error_code FROM runs WHERE status = 'refused'",
        );
        assert!(
            refused
                .iter()
                .all(|r| r["error_code"] == "pending_operations")
                && !refused.is_empty(),
            "{refused:?}"
        );
        if action == "update" {
            // Known dead: reported, the change goes ahead (today's path).
            db.execute(
                "UPDATE runs SET status = 'crashed' WHERE id = 'r-asleep'",
                [],
            )
            .unwrap();
            let out = ok(oxid(dir.path(), &["plan"]));
            assert!(out.contains("update, run r-asleep"), "{out}");
        }
    }
}

/// A failed state write with the working directory read-only and no key: the objects go to an
/// owner-only file in the temp directory and stderr names it; the state is never printed
/// (before, the whole unsaved state, secrets included, went to stderr). PostgreSQL only (the
/// SQLite database lives in the working directory), with `OXID_TEST_PG_URL`.
#[tokio::test]
async fn errored_file_with_a_read_only_working_dir() {
    let Some(url) = common::pg_url() else {
        return;
    };
    let schema = format!("h112_b_locks_{}", uuid::Uuid::new_v4().simple());
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("main.tf"),
        "resource \"terraform_data\" \"a\" { input = \"unsaved-value-h112\" }\n",
    )
    .unwrap();
    let pg = [
        ("OXID_DATABASE_URL", url.as_str()),
        ("OXID_DATABASE_SCHEMA", schema.as_str()),
    ];
    let mut init = oxid_cmd(dir.path(), &["init"], &pg);
    ok(init.output().unwrap());
    let wd = dir.path().join(".oxid");
    std::fs::create_dir_all(&wd).unwrap();
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(&wd, std::fs::Permissions::from_mode(0o555)).unwrap();
    let env = [
        pg[0],
        pg[1],
        ("OXID_TEST_FAULT", "fail-save:terraform_data.a"),
    ];
    let o = oxid_cmd(dir.path(), &["apply", "-auto-approve"], &env)
        .output()
        .unwrap();
    std::fs::set_permissions(&wd, std::fs::Permissions::from_mode(0o755)).unwrap();
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
    let stderr = String::from_utf8_lossy(&o.stderr).to_string();
    assert!(!o.status.success(), "{stderr}");
    let temp = stderr
        .split_whitespace()
        .find(|w| w.contains("oxid-errored-"))
        .map(|w| w.trim_end_matches(['.', ',', ';']).to_string())
        .unwrap_or_else(|| panic!("no temp file named: {stderr}"));
    let saved = std::fs::read_to_string(&temp).unwrap();
    let mode = std::fs::metadata(&temp).unwrap().permissions().mode() & 0o777;
    std::fs::remove_file(&temp).unwrap();
    assert!(saved.contains("unsaved-value-h112"), "{saved}");
    assert_eq!(mode, 0o600);
    assert!(!stderr.contains("\"objects\""), "{stderr}");
}

/// A TCP proxy to `target` that, once `frozen` is set, holds every byte (the database looks
/// alive but never answers, as a frozen pooler or a silent partition does).
fn freezable_proxy(target: String) -> (u16, std::sync::Arc<std::sync::atomic::AtomicBool>) {
    use std::io::{Read, Write};
    use std::sync::atomic::Ordering;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let frozen = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let f = std::sync::Arc::clone(&frozen);
    std::thread::spawn(move || {
        for client in listener.incoming().flatten() {
            let Ok(server) = std::net::TcpStream::connect(&target) else {
                continue;
            };
            let pairs = [
                (client.try_clone().unwrap(), server.try_clone().unwrap()),
                (server, client),
            ];
            for (mut from, mut to) in pairs {
                let f = std::sync::Arc::clone(&f);
                std::thread::spawn(move || {
                    let mut buf = [0u8; 16384];
                    while let Ok(n @ 1..) = from.read(&mut buf) {
                        while f.load(Ordering::SeqCst) {
                            std::thread::sleep(Duration::from_millis(50));
                        }
                        if to.write_all(&buf[..n]).is_err() {
                            break;
                        }
                    }
                });
            }
        }
    });
    (port, frozen)
}

/// PostgreSQL gone silent mid-apply with 10 outcomes in flight: the run stops within about one
/// pool acquire timeout per remaining call, not one per write, and its errored file exists as
/// soon as the first write fails (so also if the process is stopped then). Before, each write
/// waited 30 s in turn (about 5 minutes for 10) and the file came only at the end. With
/// `OXID_TEST_PG_URL` only.
#[tokio::test]
async fn pg_frozen_database_stops_fast() {
    let Some(url) = common::pg_url() else {
        return;
    };
    // postgres://user:pw@host:port/db?... -> the proxy's port.
    let (head, rest) = url.split_once('@').unwrap();
    let (hostport, tail) = rest.split_once('/').unwrap();
    let (port, frozen) = freezable_proxy(hostport.to_string());
    let proxied = format!("{head}@127.0.0.1:{port}/{tail}");
    let schema = format!("h112_b_locks_{}", uuid::Uuid::new_v4().simple());
    let config: String = (0..10)
        .map(|i| {
            format!(
                "resource \"terraform_data\" \"r{i}\" {{\n  provisioner \"local-exec\" {{\n    \
                 command = \"echo started; sleep 3\"\n  }}\n}}\n"
            )
        })
        .collect();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), config).unwrap();
    // A 10 s pool wait (the default is 30 s): the first failure comes after one of them, every
    // later write fails at once.
    let pg = [
        ("OXID_DATABASE_URL", proxied.as_str()),
        ("OXID_DATABASE_SCHEMA", schema.as_str()),
        ("OXID_PG_ACQUIRE_TIMEOUT_SECS", "10"),
    ];
    ok(oxid_cmd(dir.path(), &["init"], &pg).output().unwrap());
    let mut child = oxid_cmd(dir.path(), &["apply", "-auto-approve"], &pg)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let errors = std::thread::spawn(move || {
        let mut all = String::new();
        let _ = std::io::Read::read_to_string(&mut stderr, &mut all);
        all
    });
    let (tx, rx) = std::sync::mpsc::channel();
    let stdout = child.stdout.take().unwrap();
    let reader = std::thread::spawn(move || {
        let mut all = String::new();
        let mut started = 0;
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if line.contains("(local-exec): started") {
                started += 1;
                if started == 10 {
                    let _ = tx.send(());
                }
            }
            all.push_str(&line);
            all.push('\n');
        }
        all
    });
    rx.recv_timeout(Duration::from_secs(120))
        .expect("the 10 local-exec commands never started");
    frozen.store(true, std::sync::atomic::Ordering::SeqCst);
    let froze = Instant::now();
    let errored = |d: &Path| {
        std::fs::read_dir(d.join(".oxid"))
            .unwrap()
            .flatten()
            .find(|e| e.file_name().to_string_lossy().starts_with("errored-"))
    };
    let first_file = eventually(40, || errored(dir.path()).is_some()).then(|| froze.elapsed());
    // Not `exit_within`: the schema is dropped before any assertion fails.
    let status = eventually(150, || child.try_wait().unwrap().is_some())
        .then(|| child.try_wait().unwrap())
        .flatten();
    let _ = child.kill();
    let took = froze.elapsed();
    frozen.store(false, std::sync::atomic::Ordering::SeqCst);
    let out = reader.join().unwrap() + &errors.join().unwrap();
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
    let status = status.unwrap_or_else(|| panic!("still running 150s after the freeze: {out}"));
    assert!(!status.success(), "{out}");
    let first_file =
        first_file.unwrap_or_else(|| panic!("no errored file 40s after the freeze: {out}"));
    assert!(
        first_file < Duration::from_secs(30),
        "{first_file:?}: {out}"
    );
    assert!(
        took < Duration::from_secs(120),
        "stopped {took:?} after the freeze: {out}"
    );
    let file = errored(dir.path()).unwrap().path();
    let saved: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
    assert_eq!(saved["objects"].as_array().unwrap().len(), 10, "{out}");
}
