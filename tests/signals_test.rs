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
        let runs = query(
            dir.path(),
            "SELECT status, error_code FROM runs WHERE operation = 'apply'",
        );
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
        // None were taken: none said released.
        assert!(!err.contains("State locks were released"), "{err}");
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
/// `-lock-timeout` (before, it retried in a hot loop until the lease ran out). The lease is
/// 10 s here, so the dead holder is reapable once it missed a renewal, after 3 s (#122).
#[test]
fn kill_9_leaves_no_local_exec_and_a_fruitless_reap_backs_off() {
    let m = marker();
    let dir = project(&slow_exec(&m));
    let ttl = ("OXID_TEST_LOCK_TTL_SECS", "10");
    let (mut child, _reader, _errors) = start_apply(dir.path(), &[ttl], false);
    assert!(alive(&m));
    signal(&child, libc::SIGKILL);
    let _ = child.wait();
    let killed = Instant::now();
    assert!(eventually(10, || !alive(&m)), "local-exec outlived oxid");
    std::thread::sleep(Duration::from_millis(3500).saturating_sub(killed.elapsed()));

    let start = Instant::now();
    let o = oxid_cmd(
        dir.path(),
        &["apply", "-auto-approve", "-lock-timeout=2s"],
        &[("OXID_TEST_FAULT", "reap-nothing:run"), ttl],
    )
    .output()
    .unwrap();
    let out = text(&o);
    assert!(!o.status.success(), "{out}");
    assert!(start.elapsed() < Duration::from_secs(60), "{out}");
    assert!(out.contains("Error acquiring the state lock"), "{out}");
    // Retried with backoff (1s, then the rest of the 2s), not in a hot loop; and since nothing
    // was released, said once, naming who may release it (not "released its 0 lock(s)").
    let reaps = out.matches("is gone (killed or crashed)").count();
    assert_eq!(reaps, 1, "{out}");
    assert!(out.contains("must run `oxid state unlock --run"), "{out}");
    assert!(!out.contains("released its 0"), "{out}");
}

/// `kill -9` of oxid while the encryption block's external key command runs leaves no orphan:
/// it is started as `local-exec` is, with the watchdog that kills its process group (before,
/// the command kept running).
#[test]
fn kill_9_leaves_no_external_key_command() {
    let m = marker();
    let dir = project("resource \"terraform_data\" \"a\" {}\n");
    std::fs::write(
        dir.path().join("enc.tf"),
        format!(
            "terraform {{\n  encryption {{\n    key_provider \"external\" \"k\" {{\n      command = \
             [\"sh\", \"-c\", \"sleep 40; echo {m}\"]\n    }}\n    method \"aes_gcm\" \"m\" {{\n      \
             keys = key_provider.external.k\n    }}\n    state {{\n      method = method.aes_gcm.m\n    \
             }}\n  }}\n}}\n"
        ),
    )
    .unwrap();
    // The apply makes the workspace's key, which runs the command.
    let mut child = oxid_cmd(dir.path(), &["apply", "-auto-approve"], &[])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    assert!(
        eventually(60, || alive(&m)),
        "the key command never started"
    );
    signal(&child, libc::SIGKILL);
    let _ = child.wait();
    assert!(
        eventually(10, || !alive(&m)),
        "the key command outlived oxid"
    );
}

/// The YAML runner's `terraform_binary` runs in its own process group (stdin null): a run
/// dropped midway (here at a timeout) takes the command and what it started with it (before,
/// the command kept running).
#[tokio::test]
async fn a_dropped_yaml_terraform_run_takes_its_process_group() {
    use std::os::unix::fs::PermissionsExt;
    let m = marker();
    let dir = tempfile::tempdir().unwrap();
    let bin = dir.path().join(format!("{m}-terraform"));
    std::fs::write(&bin, "#!/bin/sh\nsleep 30\n").unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let settings = oxid::config::types::YamlSettings {
        terraform_binary: bin.display().to_string(),
        ..Default::default()
    };
    let run = oxid::executor::terraform::terraform_init(&settings, dir.path());
    let ran = tokio::time::timeout(Duration::from_secs(3), run).await;
    assert!(ran.is_err(), "the command finished early");
    assert!(
        eventually(10, || !alive(&m)),
        "the command outlived its run"
    );
}

/// A run's unfinished update, delete or replace-destroy, whose locks really expired (its
/// process may be asleep, with the provider call in flight) blocks any change at that address,
/// in apply and destroy, with `pending_operations` naming the run, also after an unrelated
/// command took locks (which marks that run crashed with `lease_expired`). A plan reports it.
/// `oxid state unlock --run` (its process is gone) ends it: an update is then quarantined
/// (0.11.4), no longer refused as in flight, until `oxid state pending reconcile`. Before, only creates were refused, and (with the lease-expiry marking) not
/// even those once any other command had taken a lock.
#[tokio::test]
async fn unfinished_operations_of_an_expired_run_block_changes() {
    for action in ["update", "delete", "replace-destroy"] {
        let dir = project("resource \"terraform_data\" \"a\" { input = \"1\" }\n");
        ok(oxid(dir.path(), &["apply", "-auto-approve"]));
        // Another host's run: its row, a real 1 s lock on the address, an unfinished operation.
        let holder = "someone@elsewhere pid=1 host=zzz id=asleep";
        let db = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
        db.execute(
            "INSERT INTO runs (id, workspace_id, started_at, status, operation, resources_planned, \
             holder) SELECT 'r-asleep', id, '2026-12-24T00:00:00Z', 'running', 'apply', 1, ?1 \
             FROM workspaces",
            [holder],
        )
        .unwrap();
        let b = SqliteBackend::open(dir.path().join(".oxid/oxid.db").to_str().unwrap()).unwrap();
        let ws = b.get_workspace("default").await.unwrap().unwrap().id;
        b.acquire_locks(&ws, &["terraform_data.a".to_string()], holder, 1)
            .await
            .unwrap();
        db.execute(
            "INSERT INTO pending_ops (id, workspace_id, run_id, address, action, created_at) \
             SELECT 'p1', id, 'r-asleep', 'terraform_data.a', ?1, '2026-12-24T00:00:00Z' \
             FROM workspaces",
            [action],
        )
        .unwrap();
        std::thread::sleep(Duration::from_millis(1500));
        // An unrelated command takes (and releases) a lock after the lease ran out.
        ok(oxid(
            dir.path(),
            &["state", "pending", "clear", "terraform_data.other"],
        ));
        let marked = query(
            dir.path(),
            "SELECT status, error_code FROM runs WHERE id = 'r-asleep'",
        );
        assert_eq!(marked[0]["status"], "crashed", "{marked:?}");
        assert_eq!(marked[0]["error_code"], "lease_expired", "{marked:?}");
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
            assert!(
                out.contains("oxid state pending reconcile terraform_data.a"),
                "{out}"
            );
        }
        let refused = query(
            dir.path(),
            "SELECT error_code FROM runs WHERE status = 'refused'",
        );
        assert!(
            refused.len() == 2
                && refused
                    .iter()
                    .all(|r| r["error_code"] == "pending_operations"),
            "{refused:?}"
        );
        if action == "update" {
            // Its process is gone: unlocked, then quarantined as any crashed run's, and
            // reconciled.
            ok(oxid(dir.path(), &["state", "unlock", "--run", "r-asleep"]));
            assert_quarantined_then_reconciled(dir.path(), "r-asleep");
        }
    }
}

/// A terminal hung up (SSH dropped): writes to it fail with EIO, not EPIPE. SIGHUP during the
/// run still stops it as an interrupt: exit 130, the run finished, its locks released. Before,
/// the interrupt's own message panicked (exit 101) with the run left `running`.
#[test]
fn sighup_after_the_terminal_hung_up() {
    use std::io::Read;
    use std::os::fd::{FromRawFd, OwnedFd};
    let m = marker();
    let dir = project(&slow_exec(&m));
    let (mut master, mut slave) = (0, 0);
    // SAFETY: openpty fills two new descriptors, owned below.
    let rc = unsafe {
        libc::openpty(
            &mut master,
            &mut slave,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    assert_eq!(rc, 0, "openpty: {}", std::io::Error::last_os_error());
    // Not inherited by oxid: the terminal must really close when this test drops the master.
    // SAFETY: fcntl on the two descriptors just opened.
    unsafe {
        libc::fcntl(master, libc::F_SETFD, libc::FD_CLOEXEC);
        libc::fcntl(slave, libc::F_SETFD, libc::FD_CLOEXEC);
    }
    // SAFETY: both descriptors were just opened and are owned once each.
    let (mut master, slave) = unsafe {
        (
            std::fs::File::from_raw_fd(master),
            OwnedFd::from_raw_fd(slave),
        )
    };
    let mut child = oxid_cmd(dir.path(), &["apply", "-auto-approve"], &[])
        .stdin(Stdio::from(slave.try_clone().unwrap()))
        .stdout(Stdio::from(slave.try_clone().unwrap()))
        .stderr(Stdio::from(slave))
        .spawn()
        .unwrap();
    let mut seen = Vec::new();
    let mut buf = [0u8; 4096];
    while !String::from_utf8_lossy(&seen).contains("(local-exec): started") {
        let n = master.read(&mut buf).unwrap();
        assert!(n > 0, "{}", String::from_utf8_lossy(&seen));
        seen.extend_from_slice(&buf[..n]);
    }
    // The terminal goes away, then the hangup arrives.
    drop(master);
    signal(&child, libc::SIGHUP);
    let status = exit_within(&mut child, 30);
    assert_eq!(status.code(), Some(130));
    assert_eq!(lock_count(dir.path()), 0);
    let runs = query(
        dir.path(),
        "SELECT status, error_code FROM runs WHERE operation = 'apply'",
    );
    assert_eq!(runs[0]["status"], "failed", "{runs:?}");
    assert_eq!(runs[0]["error_code"], "interrupted", "{runs:?}");
    assert!(eventually(5, || !alive(&m)), "local-exec left running");
}

/// `nohup oxid apply &`: started with SIGHUP ignored, oxid leaves it ignored, so a hangup
/// (logging out) does not interrupt the run. Before, listening for SIGHUP replaced that.
#[test]
fn an_ignored_sighup_stays_ignored() {
    use std::os::unix::process::CommandExt;
    let dir = project(
        r#"resource "terraform_data" "a" {
  provisioner "local-exec" {
    command = "echo started; sleep 3"
  }
}
"#,
    );
    let mut cmd = oxid_cmd(dir.path(), &["apply", "-auto-approve"], &[]);
    // SAFETY: only signal(2), async-signal-safe, between fork and exec.
    unsafe {
        cmd.pre_exec(|| {
            libc::signal(libc::SIGHUP, libc::SIG_IGN);
            Ok(())
        });
    }
    let mut child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut lines = BufReader::new(stdout).lines().map_while(Result::ok);
    assert!(lines.any(|l| l.contains("(local-exec): started")));
    signal(&child, libc::SIGHUP);
    let rest: Vec<String> = lines.collect();
    let status = exit_within(&mut child, 60);
    assert_eq!(status.code(), Some(0), "{rest:?}");
    let runs = query(dir.path(), "SELECT status FROM runs");
    assert_eq!(runs[0]["status"], "succeeded", "{runs:?}");
}

/// Root outputs whose compare-and-set loses to another run's commit are evaluated again and
/// stored on the second try (before, they were skipped at once). Losing twice skips them with
/// the warning, and `-json` then reports no outputs it did not store.
#[test]
fn outputs_are_retried_once_after_another_runs_commit() {
    let config = "resource \"terraform_data\" \"a\" { input = \"v\" }\noutput \"o\" { value = terraform_data.a.output }\n";
    let dir = project(config);
    let o = oxid_cmd(
        dir.path(),
        &["apply", "-auto-approve"],
        &[("OXID_TEST_FAULT", "outputs-raced-once:run")],
    )
    .output()
    .unwrap();
    let out = ok(o);
    assert!(!out.contains("were not stored"), "{out}");
    assert_eq!(query(dir.path(), "SELECT 1 FROM resource_outputs").len(), 1);

    std::fs::write(dir.path().join("main.tf"), config.replace("\"v\"", "\"w\"")).unwrap();
    let o = oxid_cmd(
        dir.path(),
        &["apply", "-auto-approve", "-json"],
        &[("OXID_TEST_FAULT", "outputs-raced:run")],
    )
    .output()
    .unwrap();
    let out = text(&o);
    assert!(out.contains("were not stored"), "{out}");
    let reported: Vec<serde_json::Value> = (String::from_utf8_lossy(&o.stdout).lines())
        .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
        .filter(|v| v["type"] == "outputs")
        .collect();
    // The last is the apply's (the first, the plan's changes).
    let last = reported.last().unwrap_or_else(|| panic!("{out}"));
    assert!(
        last["outputs"].as_object().is_some_and(|m| m.is_empty()),
        "{reported:?}"
    );
    let stored = query(dir.path(), "SELECT output_value FROM resource_outputs");
    assert!(
        stored[0]["output_value"].to_string().contains('v'),
        "{stored:?}"
    );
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

/// Insert an unfinished `update` of run `run` at `terraform_data.a` (SQLite project `dir`).
/// The next apply refuses `terraform_data.a`'s unfinished update of `run` as quarantined (not
/// as in flight, naming `oxid state unlock --run`); reconcile reads it back and the apply goes.
fn assert_quarantined_then_reconciled(dir: &Path, run: &str) {
    let o = oxid(dir, &["apply", "-auto-approve"]);
    let out = text(&o);
    assert!(
        !o.status.success()
            && out.contains("never saved its outcome")
            && out.contains(&format!("update, run {run}"))
            && !out.contains("oxid state unlock --run"),
        "{out}"
    );
    let human = [("OXID_AGENT_DETECT", "0")];
    let reconcile = [
        "state",
        "pending",
        "reconcile",
        "terraform_data.a",
        "-accept-read",
    ];
    ok(oxid_cmd(dir, &reconcile, &human).output().unwrap());
    ok(oxid(dir, &["apply", "-auto-approve"]));
}

fn pending_update_of(dir: &Path, run: &str) {
    let db = rusqlite::Connection::open(dir.join(".oxid/oxid.db")).unwrap();
    db.execute(
        "INSERT INTO pending_ops (id, workspace_id, run_id, address, action, created_at) \
         SELECT 'p-left', id, ?1, 'terraform_data.a', 'update', '2026-12-24T00:00:00Z' \
         FROM workspaces",
        [run],
    )
    .unwrap();
}

/// A second interrupt stops at once, dropping the work before it finishes its run: the run is
/// still recorded as finished (interrupted), not left `running` with no lock, where nothing
/// would reap it and its operations would block their addresses for good. Before, the row
/// stayed `running` and the next apply was refused there.
#[test]
fn a_second_interrupt_still_finishes_the_run() {
    let config = "resource \"terraform_data\" \"a\" { input = \"1\" }\noutput \"o\" { value = terraform_data.a.output }\n";
    let dir = project(config);
    let never = dir.path().join("never");
    let mut child = oxid_cmd(
        dir.path(),
        &["apply", "-auto-approve"],
        &[
            ("OXID_TEST_FAULT", "pause-before-outputs:run"),
            ("OXID_TEST_PAUSE_FILE", never.to_str().unwrap()),
        ],
    )
    .stdout(Stdio::null())
    .stderr(Stdio::piped())
    .spawn()
    .unwrap();
    // Paused before its outputs: its changes saved, its run still open.
    let paused = "SELECT 1 FROM runs r WHERE r.status = 'running' AND EXISTS \
                  (SELECT 1 FROM run_resources x WHERE x.run_id = r.id)";
    assert!(eventually(120, || !query(dir.path(), paused).is_empty()));
    // As a CI cancel: SIGINT, then SIGTERM.
    signal(&child, libc::SIGINT);
    std::thread::sleep(Duration::from_millis(500));
    signal(&child, libc::SIGTERM);
    let status = exit_within(&mut child, 30);
    let mut err = String::new();
    std::io::Read::read_to_string(child.stderr.as_mut().unwrap(), &mut err).unwrap();
    assert_eq!(status.code(), Some(130), "{err}");
    let runs = query(dir.path(), "SELECT id, status, error_code FROM runs");
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0]["status"], "failed", "{runs:?}");
    assert_eq!(runs[0]["error_code"], "interrupted", "{runs:?}");
    assert_eq!(lock_count(dir.path()), 0);
    // Its leftover operation is quarantined (0.11.4), not refused as in flight.
    pending_update_of(dir.path(), runs[0]["id"].as_str().unwrap());
    std::fs::write(dir.path().join("main.tf"), config.replace("\"1\"", "\"2\"")).unwrap();
    assert_quarantined_then_reconciled(dir.path(), runs[0]["id"].as_str().unwrap());
}

/// This machine slept past its lease: another command marked its run crashed (`lease_expired`)
/// while it was stopped. Once it goes on and ends, its run is not left `lease_expired`
/// (refused by a database that finishes only running runs, it is released, `unlocked`), and a
/// process killed while stopped is cleared by the next command on the same host. Either way the
/// next apply is not refused at an address naming that dead run. SQLite here, PostgreSQL with
/// `OXID_TEST_PG_URL` (`pg_a_slept_run_is_not_left_lease_expired`).
#[test]
fn a_slept_run_is_not_left_lease_expired() {
    slept_run(None);
}

#[tokio::test]
async fn pg_a_slept_run_is_not_left_lease_expired() {
    let Some(url) = common::pg_url() else {
        return;
    };
    let schema = format!("h112_b_locks_{}", uuid::Uuid::new_v4().simple());
    let (u, sc) = (url.clone(), schema.clone());
    let done = tokio::task::spawn_blocking(move || {
        std::panic::catch_unwind(|| slept_run(Some((u.as_str(), sc.as_str()))))
    })
    .await
    .unwrap();
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
    if let Err(e) = done {
        std::panic::resume_unwind(e);
    }
}

/// Runs `sql` (one text column per row, as strings) on the project's database.
fn rows_of(dir: &Path, pg: Option<(&str, &str)>, sql: &str) -> Vec<Vec<Option<String>>> {
    match pg {
        None => {
            let db = rusqlite::Connection::open(dir.join(".oxid/oxid.db")).unwrap();
            let mut stmt = db.prepare(sql).unwrap();
            let n = stmt.column_count();
            stmt.query_map([], |r| {
                (0..n).map(|i| r.get::<_, Option<String>>(i)).collect()
            })
            .unwrap()
            .map(Result::unwrap)
            .collect()
        }
        Some((url, schema)) => {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                use sqlx::Row;
                let pool = sqlx::PgPool::connect(url).await.unwrap();
                let sql = sql.replace("FROM ", &format!("FROM {schema}."));
                let rows = sqlx::query(&sql).fetch_all(&pool).await.unwrap();
                (rows.iter())
                    .map(|r| {
                        (0..r.len())
                            .map(|i| r.get::<Option<String>, _>(i))
                            .collect()
                    })
                    .collect()
            })
        }
    }
}

fn slept_run(pg: Option<(&str, &str)>) {
    for end in ["continue", "kill"] {
        let m = marker();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("main.tf"),
            format!(
                "resource \"terraform_data\" \"a\" {{\n  provisioner \"local-exec\" {{\n    \
                 command = \"echo started; sleep 8; echo {m}\"\n  }}\n}}\n"
            ),
        )
        .unwrap();
        let mut env: Vec<(&str, &str)> = vec![("OXID_TEST_LOCK_TTL_SECS", "4")];
        if let Some((url, schema)) = pg {
            env.extend([("OXID_DATABASE_URL", url), ("OXID_DATABASE_SCHEMA", schema)]);
        }
        // Each case its own state: drop what the previous one left (PostgreSQL shares it).
        if let Some((url, schema)) = pg {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let pool = sqlx::PgPool::connect(url).await.unwrap();
                sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
                    .execute(&pool)
                    .await
                    .unwrap();
            });
        }
        ok(oxid_cmd(dir.path(), &["init"], &env).output().unwrap());
        let mut child = oxid_cmd(dir.path(), &["apply", "-auto-approve"], &env)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let mut lines = BufReader::new(stdout).lines().map_while(Result::ok);
        assert!(lines.any(|l| l.contains("(local-exec): started")));
        std::thread::spawn(move || lines.for_each(drop));
        let mut stderr = child.stderr.take().unwrap();
        let errors = std::thread::spawn(move || {
            let mut all = String::new();
            let _ = std::io::Read::read_to_string(&mut stderr, &mut all);
            all
        });
        // Asleep past its 4 s lease; another command then takes a lock and marks it.
        signal(&child, libc::SIGSTOP);
        std::thread::sleep(Duration::from_secs(6));
        let other = ["state", "pending", "clear", "terraform_data.other"];
        ok(oxid_cmd(dir.path(), &other, &env).output().unwrap());
        let marked = rows_of(
            dir.path(),
            pg,
            "SELECT status, error_code FROM runs WHERE operation = 'apply'",
        );
        assert_eq!(
            marked,
            [[
                Some("crashed".to_string()),
                Some("lease_expired".to_string())
            ]],
            "{end}"
        );
        match end {
            "continue" => signal(&child, libc::SIGCONT),
            _ => signal(&child, libc::SIGKILL),
        }
        let _ = exit_within(&mut child, 60);
        let err = errors.join().unwrap();
        // Stopped past its lease: said so, not "timed out" as for a slow database.
        if end == "continue" {
            assert!(!err.contains("renewing them timed out"), "{err}");
        }
        let run = rows_of(
            dir.path(),
            pg,
            "SELECT id FROM runs WHERE operation = 'apply'",
        )[0][0]
            .clone()
            .unwrap();
        // The killed one: cleared by the next command on this host.
        if end == "kill" {
            ok(oxid_cmd(dir.path(), &other, &env).output().unwrap());
        }
        let now = rows_of(
            dir.path(),
            pg,
            "SELECT error_code FROM runs WHERE operation = 'apply'",
        );
        assert_ne!(now[0][0].as_deref(), Some("lease_expired"), "{end}: {err}");
        // Its leftover operation is quarantined, not refused as in flight.
        let ws = rows_of(dir.path(), pg, "SELECT id FROM workspaces")[0][0]
            .clone()
            .unwrap();
        let insert = format!(
            "INSERT INTO pending_ops (id, workspace_id, run_id, address, action, created_at) \
             VALUES ('p-left', '{ws}', '{run}', 'terraform_data.a', 'update', \
             '2026-12-24T00:00:00Z')"
        );
        match pg {
            None => {
                let db = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
                db.execute(&insert, []).unwrap();
            }
            Some((url, schema)) => {
                let insert = insert.replace("INTO ", &format!("INTO {schema}."));
                let rt = tokio::runtime::Runtime::new().unwrap();
                rt.block_on(async {
                    let pool = sqlx::PgPool::connect(url).await.unwrap();
                    sqlx::query(&insert).execute(&pool).await.unwrap();
                });
            }
        }
        std::fs::write(
            dir.path().join("main.tf"),
            "resource \"terraform_data\" \"a\" { input = \"2\" }\n",
        )
        .unwrap();
        let o = oxid_cmd(dir.path(), &["apply", "-auto-approve"], &env)
            .output()
            .unwrap();
        let out = text(&o);
        // Quarantined (0.11.4), not refused as in flight naming `oxid state unlock --run`.
        assert!(
            !o.status.success()
                && out.contains("never saved its outcome")
                && !out.contains("oxid state unlock --run"),
            "{end}: {out}"
        );
        let human: Vec<(&str, &str)> = env
            .iter()
            .copied()
            .chain([("OXID_AGENT_DETECT", "0")])
            .collect();
        let reconcile = [
            "state",
            "pending",
            "reconcile",
            "terraform_data.a",
            "-accept-read",
        ];
        ok(oxid_cmd(dir.path(), &reconcile, &human).output().unwrap());
        ok(oxid_cmd(dir.path(), &["apply", "-auto-approve"], &env)
            .output()
            .unwrap());
        assert!(
            eventually(10, || !alive(&m)),
            "{end}: local-exec left running"
        );
    }
}

/// `state unlock --run` that releases nothing of a run that still blocks (another scoped
/// login's run; injected here) says so and fails, instead of "Released 0 lock(s)" and exit 0.
#[test]
fn unlock_of_a_run_this_login_may_not_release_fails() {
    let dir = project("resource \"terraform_data\" \"a\" {}\n");
    let db = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
    db.execute(
        "INSERT INTO runs (id, workspace_id, started_at, status, operation, resources_planned, \
         holder) SELECT 'r-other', id, '2026-12-24T00:00:00Z', 'running', 'apply', 1, \
         'someone@elsewhere pid=1 host=zzz id=x' FROM workspaces",
        [],
    )
    .unwrap();
    let o = oxid_cmd(
        dir.path(),
        &["state", "unlock", "--run", "r-other"],
        &[("OXID_TEST_FAULT", "unlock-nothing:run")],
    )
    .output()
    .unwrap();
    let out = text(&o);
    assert!(!o.status.success(), "{out}");
    assert!(out.contains("Run r-other is still running"), "{out}");
    assert!(!out.contains("Released 0 lock(s)"), "{out}");
}

/// PostgreSQL gone silent, then a second Ctrl-C: "stop now" stops within a few seconds (the
/// lock release and the run's record wait at most 2 s each, the database being unreachable),
/// and a third signal exits at once. Before, each waited the whole pool timeout (about a
/// minute in all) and a third signal was ignored. With `OXID_TEST_PG_URL` only.
#[tokio::test]
async fn pg_second_interrupt_with_a_frozen_database_exits_fast() {
    let Some(url) = common::pg_url() else {
        return;
    };
    let (head, rest) = url.split_once('@').unwrap();
    let (hostport, tail) = rest.split_once('/').unwrap();
    for third in [false, true] {
        let (port, frozen) = freezable_proxy(hostport.to_string());
        let proxied = format!("{head}@127.0.0.1:{port}/{tail}");
        let schema = format!("h112_b_locks_{}", uuid::Uuid::new_v4().simple());
        let config: String = (0..2)
            .map(|i| {
                format!(
                    "resource \"terraform_data\" \"r{i}\" {{\n  provisioner \"local-exec\" {{\n    \
                     command = \"echo started; sleep 2\"\n  }}\n}}\n"
                )
            })
            .collect();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("main.tf"), config).unwrap();
        // The default 30 s pool wait.
        let pg = [
            ("OXID_DATABASE_URL", proxied.as_str()),
            ("OXID_DATABASE_SCHEMA", schema.as_str()),
        ];
        ok(oxid_cmd(dir.path(), &["init"], &pg).output().unwrap());
        let mut child = oxid_cmd(dir.path(), &["apply", "-auto-approve"], &pg)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let mut lines = BufReader::new(stdout).lines().map_while(Result::ok);
        assert!(lines.any(|l| l.contains("(local-exec): started")));
        std::thread::spawn(move || lines.for_each(drop));
        frozen.store(true, std::sync::atomic::Ordering::SeqCst);
        std::thread::sleep(Duration::from_secs(3));
        signal(&child, libc::SIGINT);
        std::thread::sleep(Duration::from_secs(1));
        signal(&child, libc::SIGINT);
        let second = Instant::now();
        if third {
            std::thread::sleep(Duration::from_millis(300));
            signal(&child, libc::SIGTERM);
        }
        let ended = eventually(60, || child.try_wait().unwrap().is_some());
        let took = second.elapsed();
        let status = child.try_wait().unwrap();
        let _ = child.kill();
        frozen.store(false, std::sync::atomic::Ordering::SeqCst);
        let pool = sqlx::PgPool::connect(&url).await.unwrap();
        sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            ended,
            "third={third}: still running 60s after the second Ctrl-C"
        );
        assert_eq!(status.and_then(|s| s.code()), Some(130), "third={third}");
        let limit = if third { 2 } else { 6 };
        assert!(
            took < Duration::from_secs(limit),
            "third={third}: exited {took:?} after the second Ctrl-C"
        );
    }
}

/// A plan file applied against another state whose workspace has the same name says so,
/// with both workspace ids. Before: `tfp is a plan for workspace "default", but workspace
/// "default" is selected`.
#[test]
fn a_plan_of_another_state_says_so() {
    let config = "resource \"terraform_data\" \"a\" {}\n";
    let first = project(config);
    ok(oxid(first.path(), &["plan", "-out", "tfp"]));
    let second = project(config);
    std::fs::copy(first.path().join("tfp"), second.path().join("tfp")).unwrap();
    let o = oxid(second.path(), &["apply", "tfp"]);
    let out = text(&o);
    assert!(!o.status.success(), "{out}");
    assert!(out.contains("of another state (workspace id"), "{out}");
}
