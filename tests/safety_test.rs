//! Crash safety against the real hashicorp/null and time providers (downloaded on first use,
//! so these tests need network access): failed state writes, partial provider state, the
//! intent journal, dead-process locks, per-process workspaces and lock contention. Faults are
//! injected with `OXID_TEST_FAULT`, honoured by debug builds only (see `executor::test_fault`).

use std::path::Path;
use std::process::{Command, Output, Stdio};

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
    #[cfg(unix)]
    std::os::unix::process::CommandExt::process_group(&mut cmd, 0);
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd
}

fn oxid_env(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    oxid_cmd(dir, args, env).output().unwrap()
}

fn oxid(dir: &Path, args: &[&str]) -> Output {
    oxid_env(dir, args, &[])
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

#[track_caller]
fn fails(o: Output) -> String {
    let t = text(&o);
    assert!(!o.status.success(), "command succeeded:\n{t}");
    t
}

fn project(config: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("main.tf"), config).unwrap();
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

fn state_addresses(dir: &Path) -> Vec<String> {
    query(dir, "SELECT address FROM resources ORDER BY address")
        .iter()
        .map(|r| r["address"].as_str().unwrap().to_string())
        .collect()
}

fn count(dir: &Path, table: &str) -> i64 {
    query(dir, &format!("SELECT COUNT(*) AS n FROM {table}"))[0]["n"]
        .as_i64()
        .unwrap()
}

/// Provider processes of a killed oxid outlive it (it never stopped them): end its group.
#[cfg(unix)]
fn kill_group(pid: u32) {
    unsafe { libc::kill(-(pid as i32), libc::SIGKILL) };
}

const PROVIDERS: &str = r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
    time = { source = "hashicorp/time", version = "0.13.1" }
  }
}
"#;

/// Item 1: A state write that fails stops the run: nothing new starts, what is in flight finishes,
/// the unsaved objects go to `.oxid/errored-<run>.json`, locks are released, the run is
/// failed, and `oxid state recover` puts the objects into state.
#[test]
fn failed_state_write_stops_the_run_and_saves_objects_to_a_file() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "null_resource" "a" {{}}
resource "time_sleep" "slow" {{ create_duration = "3s" }}
resource "null_resource" "after" {{
  count    = 3
  triggers = {{ t = time_sleep.slow.id }}
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let o = oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("OXID_TEST_FAULT", "fail-save:null_resource.a")],
    );
    let out = fails(o);
    // In flight when the write failed: finished and saved. Not yet started: never started.
    assert_eq!(state_addresses(dir.path()), ["time_sleep.slow"], "{out}");
    assert!(!out.contains("null_resource.after[0]: Creating"), "{out}");

    let files: Vec<_> = std::fs::read_dir(dir.path().join(".oxid"))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("errored-")
        })
        .collect();
    assert_eq!(files.len(), 1, "{out}");
    let file = &files[0];
    assert!(
        out.contains(&*file.file_name().unwrap().to_string_lossy()),
        "{out}"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(file).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
    assert_eq!(saved["format_version"], 1);
    let objects = saved["objects"].as_array().unwrap();
    assert_eq!(objects.len(), 1, "{saved:#}");
    assert_eq!(objects[0]["address"], "null_resource.a");
    assert_eq!(objects[0]["write"], "upsert");
    assert!(objects[0]["attributes"]["id"].is_string());

    assert_eq!(count(dir.path(), "resource_locks"), 0, "locks left behind");
    let runs = query(dir.path(), "SELECT status FROM runs");
    assert_eq!(runs[0]["status"], "failed");

    let file = file.to_string_lossy().to_string();
    ok(oxid(dir.path(), &["state", "recover", &file]));
    assert_eq!(
        state_addresses(dir.path()),
        ["null_resource.a", "time_sleep.slow"]
    );
    assert_eq!(count(dir.path(), "pending_ops"), 0);
    // Recovering twice is harmless (the object is already there).
    ok(oxid(dir.path(), &["state", "recover", &file]));
    let out = ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    assert!(out.contains("3 added"), "{out}");
}

/// A COMMIT that fails may have saved its writes: they are not written again (no duplicate
/// history, no false stale error), every one of them fails the run, and recovering the
/// errored file is harmless.
#[test]
fn failed_commit_is_not_replayed() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "null_resource" "n" {{ count = 30 }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let out = fails(oxid_env(
        dir.path(),
        &["apply", "--auto-approve", "--parallelism", "30"],
        &[("OXID_TEST_FAULT", "fail-commit:null_resource.n[5]")],
    ));
    let saved = state_addresses(dir.path());
    assert!(saved.contains(&"null_resource.n[5]".to_string()), "{out}");
    assert_eq!(count(dir.path(), "resource_history") as usize, saved.len());
    // A journal row committed in the failed batch is answered as failed, so its operation
    // never ran: the row is removed again. Every other one ended with its operation.
    assert_eq!(count(dir.path(), "pending_ops"), 0, "{out}");
    let errored: Vec<_> = std::fs::read_dir(dir.path().join(".oxid"))
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("errored-"))
        .collect();
    assert_eq!(errored.len(), 1, "{out}");
    let file = errored[0].path().to_string_lossy().to_string();
    let objects: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    for o in objects["objects"].as_array().unwrap() {
        assert!(saved.contains(&o["address"].as_str().unwrap().to_string()));
    }
    ok(oxid(dir.path(), &["state", "recover", &file]));
    assert_eq!(state_addresses(dir.path()), saved);
    assert_eq!(count(dir.path(), "resource_history") as usize, saved.len());
}

/// Writes saved together (one transaction per batch) when one of them fails: only that one
/// is unsaved, every other object the provider created is in state with its history, its
/// journal row ended.
#[test]
fn failed_write_in_a_batch_loses_nothing_else() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "null_resource" "n" {{ count = 30 }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let out = fails(oxid_env(
        dir.path(),
        &["apply", "--auto-approve", "--parallelism", "30"],
        &[("OXID_TEST_FAULT", "fail-save:null_resource.n[5]")],
    ));
    let saved = state_addresses(dir.path());
    assert!(!saved.contains(&"null_resource.n[5]".to_string()), "{out}");
    // Every object a provider created is in state or the errored file, not lost.
    for i in (0..30).filter(|&i| i != 5) {
        let address = format!("null_resource.n[{i}]");
        if out.contains(&format!("{address}: Creation complete")) {
            assert!(saved.contains(&address), "{address} lost:\n{out}");
        }
    }
    assert!(saved.len() > 1, "{out}");
    // Row and history together; the only journal row left is the unsaved create's.
    assert_eq!(count(dir.path(), "resource_history") as usize, saved.len());
    let pending = query(dir.path(), "SELECT address FROM pending_ops");
    assert_eq!(pending.len(), 1, "{pending:?}");
    assert_eq!(pending[0]["address"], "null_resource.n[5]");
    let errored: Vec<_> = std::fs::read_dir(dir.path().join(".oxid"))
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("errored-"))
        .collect();
    assert_eq!(errored.len(), 1, "{out}");
    let file: serde_json::Value =
        serde_json::from_slice(&std::fs::read(errored[0].path()).unwrap()).unwrap();
    let objects = file["objects"].as_array().unwrap();
    assert_eq!(objects.len(), 1, "{file:#}");
    assert_eq!(objects[0]["address"], "null_resource.n[5]");
}

/// Item 2: A provider error that comes with a new state keeps the object: saved tainted, and
/// replaced by the next apply.
#[test]
fn partial_state_from_a_failed_create_is_saved_tainted_and_replaced() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "null_resource" "a" {{}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let out = fails(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("OXID_TEST_FAULT", "apply-diagnostic:null_resource")],
    ));
    assert!(out.contains("injected apply error"), "{out}");
    let rows = query(
        dir.path(),
        "SELECT address, status, attributes_json FROM resources",
    );
    assert_eq!(rows.len(), 1, "the partial object is kept\n{out}");
    assert_eq!(rows[0]["status"], "tainted");
    let id = rows[0]["attributes_json"]["id"].clone();
    assert_eq!(count(dir.path(), "pending_ops"), 0);

    let plan = ok(oxid(dir.path(), &["plan"]));
    assert!(
        plan.contains("null_resource.a is tainted, so it must be replaced"),
        "{plan}"
    );
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let rows = query(dir.path(), "SELECT status, attributes_json FROM resources");
    assert_eq!(rows[0]["status"], "created");
    assert_ne!(rows[0]["attributes_json"]["id"], id, "replaced");
}

/// The lock lease of the kill tests (debug `OXID_TEST_LOCK_TTL_SECS`): a dead holder on this
/// host is reaped once its locks missed a renewal, three tenths of it (#122).
#[cfg(unix)]
const LOCK_TTL: (&str, &str) = ("OXID_TEST_LOCK_TTL_SECS", "10");

/// `oxid` with the kill tests' lease, [`LOCK_TTL`].
#[cfg(unix)]
fn oxid_ttl(dir: &Path, args: &[&str]) -> Output {
    oxid_env(dir, args, &[LOCK_TTL])
}

/// Start an apply (lease [`LOCK_TTL`]) that SIGKILLs itself right after the provider created
/// `address`; returns the output once its locks missed a renewal (3 s), so the next command
/// may reap them.
#[cfg(unix)]
fn apply_killed_after(dir: &Path, address: &str) -> String {
    use std::os::unix::process::ExitStatusExt;
    let fault = format!("kill-after-apply:{address}");
    let child = oxid_cmd(
        dir,
        &["apply", "--auto-approve"],
        &[("OXID_TEST_FAULT", &fault), LOCK_TTL],
    )
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .unwrap();
    let pid = child.id();
    let o = child.wait_with_output().unwrap();
    kill_group(pid);
    assert_eq!(o.status.signal(), Some(libc::SIGKILL), "{}", text(&o));
    std::thread::sleep(std::time::Duration::from_millis(3500));
    text(&o)
}

/// An in-place update is journaled like a create: killed after the provider applied it but
/// before its outcome was saved, the next run reports it (before, nothing recorded it, and
/// state silently kept the old attributes). Unix only: the kill faults are SIGKILL.
#[cfg(unix)]
#[test]
fn kill_9_after_an_update_is_reported() {
    let config = |d: &str| {
        format!("{PROVIDERS}\nresource \"time_sleep\" \"s\" {{ destroy_duration = \"{d}\" }}\n")
    };
    let dir = project(&config("1s"));
    ok(oxid_ttl(dir.path(), &["init"]));
    ok(oxid_ttl(dir.path(), &["apply", "--auto-approve"]));
    std::fs::write(dir.path().join("main.tf"), config("2s")).unwrap();
    let plan = ok(oxid_ttl(dir.path(), &["plan"]));
    assert!(plan.contains("will be updated in-place"), "{plan}");

    apply_killed_after(dir.path(), "time_sleep.s");
    let pending = query(dir.path(), "SELECT action FROM pending_ops");
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0]["action"], "update");
    let plan = fails(oxid_ttl(dir.path(), &["plan"]));
    assert!(
        plan.contains("time_sleep.s (update, run")
            && plan.contains("oxid state pending reconcile time_sleep.s"),
        "{plan}"
    );
    // Cleared by hand (`pending clear` skips the read-back), the update is applied again.
    ok(oxid_ttl(
        dir.path(),
        &["state", "pending", "clear", "time_sleep.s"],
    ));
    ok(oxid_ttl(dir.path(), &["apply", "--auto-approve"]));
    assert_eq!(count(dir.path(), "pending_ops"), 0);
}

/// Items 3 and 4: after kill -9 right after a create: the next run reports the object that may
/// exist but is not in state and refuses to create it again until the pending row is cleared
/// (or the object imported); the dead run's locks are reclaimed and the run marked crashed;
/// `oxid state unlock --run` releases a run's locks.
#[cfg(unix)]
#[test]
fn kill_9_after_create_is_journaled_and_its_locks_reclaimed() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "null_resource" "a" {{}}
resource "null_resource" "b" {{ triggers = {{ a = null_resource.a.id }} }}
"#
    ));
    ok(oxid_ttl(dir.path(), &["init"]));

    // The killed run leaves its locks; `state unlock --run` releases all of them.
    apply_killed_after(dir.path(), "null_resource.a");
    assert!(count(dir.path(), "resource_locks") > 0);
    // Read-only commands report the dead run and the journaled create, and change nothing.
    for args in [
        &["state", "list"][..],
        &["query", "SELECT COUNT(*) AS n FROM resources"],
    ] {
        let out = ok(oxid_ttl(dir.path(), args));
        assert!(
            out.contains("is still marked running, but its process")
                && out.contains("may exist in reality but is not in state"),
            "{out}"
        );
    }
    assert!(count(dir.path(), "resource_locks") > 0);
    assert_eq!(
        query(dir.path(), "SELECT status FROM runs")[0]["status"],
        "running"
    );
    let run = query(dir.path(), "SELECT id FROM runs")[0]["id"]
        .as_str()
        .unwrap()
        .to_string();
    let out = ok(oxid_ttl(dir.path(), &["state", "unlock", "--run", &run]));
    assert!(out.contains("Released 2 lock"), "{out}");
    assert_eq!(count(dir.path(), "resource_locks"), 0);
    let runs = query(dir.path(), "SELECT status, completed_at FROM runs");
    assert_eq!(runs[0]["status"], "crashed");
    // It never completed: when it was noticed is not when it stopped.
    assert!(runs[0]["completed_at"].is_null(), "{runs:?}");

    // The create is journaled: reported, and blocked until cleared.
    let plan = fails(oxid_ttl(dir.path(), &["plan"]));
    assert!(
        plan.contains("may exist in reality but is not in state")
            && plan.contains("null_resource.a")
            && plan.contains("oxid import resource null_resource.a")
            && plan.contains("oxid state pending reconcile null_resource.a -absent"),
        "{plan}"
    );
    let out = fails(oxid_ttl(dir.path(), &["apply", "--auto-approve"]));
    assert!(out.contains("null_resource.a"), "{out}");
    assert!(state_addresses(dir.path()).is_empty());
    ok(oxid_ttl(
        dir.path(),
        &["state", "pending", "clear", "null_resource.a"],
    ));
    assert_eq!(count(dir.path(), "pending_ops"), 0);

    // Killed again (after b): the next run reclaims the dead process's locks by itself.
    apply_killed_after(dir.path(), "null_resource.b");
    assert!(count(dir.path(), "resource_locks") > 0);
    let plan = fails(oxid_ttl(dir.path(), &["plan"]));
    assert!(plan.contains("crashed"), "{plan}");
    assert_eq!(count(dir.path(), "resource_locks"), 0);
    let runs = query(
        dir.path(),
        "SELECT status FROM runs WHERE status = 'running'",
    );
    assert!(runs.is_empty(), "the dead run is closed out");
    assert!(plan.contains("null_resource.b"), "{plan}");
    ok(oxid_ttl(
        dir.path(),
        &["state", "pending", "clear", "null_resource.b"],
    ));
    ok(oxid_ttl(dir.path(), &["apply", "--auto-approve"]));
    assert_eq!(
        state_addresses(dir.path()),
        ["null_resource.a", "null_resource.b"]
    );
}

/// Item 5: `OXID_WORKSPACE` (or `TF_WORKSPACE`) selects the workspace for one process, validated
/// like `workspace select`, and `workspace select`/`new` refuse while it is set (as OpenTofu).
#[test]
fn workspace_env_overrides_the_selected_workspace() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "null_resource" "a" {{}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["workspace", "new", "w1"]));
    ok(oxid(dir.path(), &["workspace", "select", "default"]));

    for var in ["OXID_WORKSPACE", "TF_WORKSPACE"] {
        let out = ok(oxid_env(dir.path(), &["workspace", "list"], &[(var, "w1")]));
        assert!(out.contains("* w1"), "{out}");
        let out = fails(oxid_env(
            dir.path(),
            &["workspace", "select", "default"],
            &[(var, "w1")],
        ));
        assert!(out.contains("overridden"), "{out}");
        let out = fails(oxid_env(dir.path(), &["plan"], &[(var, "a/b")]));
        assert!(out.contains("Invalid workspace name"), "{out}");
    }
    // OXID_WORKSPACE wins over TF_WORKSPACE; both over the file.
    ok(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("OXID_WORKSPACE", "w1"), ("TF_WORKSPACE", "default")],
    ));
    let rows = query(
        dir.path(),
        "SELECT w.name FROM resources r JOIN workspaces w ON w.id = r.workspace_id",
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["name"], "w1");
    let out = ok(oxid(dir.path(), &["workspace", "list"]));
    assert!(out.contains("* default"), "the file is unchanged\n{out}");
}

/// Item 6: `-lock-timeout` retries a held lock until the timeout (and names the holder when it
/// gives up); `-input=false` without `-auto-approve` fails before asking anything.
#[test]
fn lock_timeout_waits_for_the_holder_and_input_false_never_prompts() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "null_resource" "a" {{}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));

    let out = fails(oxid(dir.path(), &["apply", "-input=false"]));
    assert!(
        out.contains("cannot ask for interactive approval when -input=false is set"),
        "{out}"
    );
    assert!(!out.contains("Enter a value"), "{out}");
    assert!(state_addresses(dir.path()).is_empty());

    // Someone else (another host) holds the lock.
    let db = dir.path().join(".oxid/oxid.db");
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (backend, ws, lock) = rt.block_on(async {
        use oxid::state::backend::StateBackend;
        let b = oxid::state::sqlite::SqliteBackend::open(db.to_str().unwrap()).unwrap();
        let ws = b.get_workspace("default").await.unwrap().unwrap().id;
        let held = b
            .acquire_locks(
                &ws,
                &["null_resource.a".into()],
                "carol@elsewhere pid=1",
                600,
            )
            .await
            .unwrap();
        (b, ws, held)
    });
    let _ = ws;

    let started = std::time::Instant::now();
    let out = fails(oxid(
        dir.path(),
        &["apply", "-auto-approve", "-lock-timeout=2s"],
    ));
    assert!(
        started.elapsed() >= std::time::Duration::from_secs(2),
        "{out}"
    );
    assert!(out.contains("carol@elsewhere"), "{out}");

    // Released while a run waits: it goes ahead.
    let ids: Vec<String> = lock.iter().map(|l| l.lock_id.clone()).collect();
    let waiter = std::thread::spawn({
        let dir = dir.path().to_path_buf();
        move || oxid(&dir, &["apply", "--auto-approve", "--lock-timeout", "30s"])
    });
    std::thread::sleep(std::time::Duration::from_secs(2));
    rt.block_on(async {
        use oxid::state::backend::StateBackend;
        backend.release_locks(&ids).await.unwrap();
    });
    ok(waiter.join().unwrap());
    assert_eq!(state_addresses(dir.path()), ["null_resource.a"]);
}

#[test]
fn lock_timeouts_parse_as_go_durations() {
    use oxid::state::lock::parse_duration;
    use std::time::Duration;
    assert_eq!(parse_duration("0").unwrap(), Duration::ZERO);
    assert_eq!(parse_duration("0s").unwrap(), Duration::ZERO);
    assert_eq!(parse_duration("500ms").unwrap(), Duration::from_millis(500));
    assert_eq!(parse_duration("1m30s").unwrap(), Duration::from_secs(90));
    assert_eq!(parse_duration("1.5h").unwrap(), Duration::from_secs(5400));
    for bad in ["", "5", "s", "1x", "-1s", "1.2.3s"] {
        assert!(parse_duration(bad).is_err(), "{bad:?}");
    }
}

#[test]
fn only_dead_holders_of_this_host_are_reclaimable() {
    use oxid::state::lock::{holder_is_dead_here, process_holder};
    let me = process_holder();
    assert!(!holder_is_dead_here(me), "this process is alive");
    let host = me
        .split_whitespace()
        .find(|t| t.starts_with("host="))
        .unwrap();
    // A PID that cannot exist: dead, on this host. Windows takes no lock over early (no
    // reliable boot identifier there; see `host_id`): its locks wait for their lease.
    assert_eq!(
        holder_is_dead_here(&format!("u@h pid=999999999 {host} id=x")),
        cfg!(unix)
    );
    // Another host, an older oxid's holder (no host id), a live process: never.
    assert!(!holder_is_dead_here(
        "u@h pid=999999999 host=000000000000 id=x"
    ));
    assert!(!holder_is_dead_here("u pid=999999999"));
    assert!(!holder_is_dead_here(&format!("u@h pid=1 {host} id=x")));
    // An earlier process that had this process's PID is gone.
    let pid = std::process::id();
    assert!(holder_is_dead_here(&format!("u@h pid={pid} {host} id=old")));
}

/// Recover writes over the row the failed write was checked against: here the old object of
/// a create_before_destroy replacement, still current when saving the replacement failed.
#[test]
fn recover_replaces_the_row_the_failed_write_expected() {
    let config = |v: &str| {
        format!(
            r#"{PROVIDERS}
resource "null_resource" "a" {{
  triggers = {{ v = "{v}" }}
  lifecycle {{ create_before_destroy = true }}
}}
"#
        )
    };
    let dir = project(&config("1"));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let old = query(dir.path(), "SELECT attributes_json FROM resources")[0]["attributes_json"]
        ["id"]
        .clone();
    std::fs::write(dir.path().join("main.tf"), config("2")).unwrap();
    let out = fails(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("OXID_TEST_FAULT", "fail-save:null_resource.a")],
    ));
    let file = std::fs::read_dir(dir.path().join(".oxid"))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.to_string_lossy().contains("errored-"))
        .unwrap_or_else(|| panic!("no errored file\n{out}"));
    let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    let new = saved["objects"][0]["attributes"]["id"].clone();
    assert_ne!(new, old);
    ok(oxid(
        dir.path(),
        &["state", "recover", &file.to_string_lossy()],
    ));
    let rows = query(dir.path(), "SELECT attributes_json FROM resources");
    assert_eq!(
        rows[0]["attributes_json"]["id"], new,
        "the replacement is in state"
    );
}

/// A journaled create hidden behind another run's lock when apply planned is still caught
/// once apply holds the lock itself (the other run died and its lock was released): the
/// address is quarantined (0.11.4) and nothing is created.
#[test]
fn pending_creates_are_rechecked_under_the_locks() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "null_resource" "a" {{}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let db = dir.path().join(".oxid/oxid.db");
    let rt = tokio::runtime::Runtime::new().unwrap();
    let (backend, held) = rt.block_on(async {
        use oxid::state::backend::StateBackend;
        let b = oxid::state::sqlite::SqliteBackend::open(db.to_str().unwrap()).unwrap();
        let ws = b.get_workspace("default").await.unwrap().unwrap().id;
        b.journal(&oxid::state::models::PendingOp {
            id: "op1".into(),
            workspace_id: ws.clone(),
            run_id: Some("other".into()),
            address: "null_resource.a".into(),
            action: "create".into(),
            planned_json: None,
            created_at: chrono::Utc::now().to_rfc3339(),
        })
        .await
        .unwrap();
        let held = b
            .acquire_locks(
                &ws,
                &["null_resource.a".into()],
                "carol@elsewhere pid=1",
                600,
            )
            .await
            .unwrap();
        (b, held)
    });
    let waiter = std::thread::spawn({
        let dir = dir.path().to_path_buf();
        move || oxid(&dir, &["apply", "--auto-approve", "--lock-timeout", "30s"])
    });
    std::thread::sleep(std::time::Duration::from_secs(3));
    rt.block_on(async {
        use oxid::state::backend::StateBackend;
        let ids: Vec<String> = held.iter().map(|l| l.lock_id.clone()).collect();
        backend.release_locks(&ids).await.unwrap();
    });
    let out = fails(waiter.join().unwrap());
    assert!(
        out.contains("Refusing to change null_resource.a")
            && out.contains("oxid state pending reconcile null_resource.a"),
        "{out}"
    );
    assert!(state_addresses(dir.path()).is_empty());
}

/// History that records an object no state row tracks (a create_before_destroy replacement's
/// old object, `deposed`) is a state write like any other: if it fails, the run fails and the
/// old object goes to the errored file.
#[test]
fn a_failed_deposed_history_write_is_fatal_and_saved_to_the_errored_file() {
    let config = |v: &str| {
        format!(
            r#"{PROVIDERS}
resource "null_resource" "a" {{
  triggers = {{ v = "{v}" }}
  lifecycle {{ create_before_destroy = true }}
}}
"#
        )
    };
    let dir = project(&config("1"));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let old = query(dir.path(), "SELECT attributes_json FROM resources")[0]["attributes_json"]
        ["id"]
        .clone();
    std::fs::write(dir.path().join("main.tf"), config("2")).unwrap();
    // The replacement is created in part (provider error with state): the old object is
    // recorded as deposed, and that write fails.
    let out = fails(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[(
            "OXID_TEST_FAULT",
            "apply-diagnostic:null_resource,fail-history:null_resource.a",
        )],
    ));
    let file = std::fs::read_dir(dir.path().join(".oxid"))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.to_string_lossy().contains("errored-"))
        .unwrap_or_else(|| panic!("no errored file\n{out}"));
    let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    let objects = saved["objects"].as_array().unwrap();
    assert!(
        objects
            .iter()
            .any(|o| o["action"] == "deposed" && o["old_object"]["id"] == old),
        "{saved:#}"
    );
}

/// `workspace delete` counts journaled operations as content: they may be real objects.
#[test]
fn workspace_delete_refuses_a_workspace_with_pending_operations() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "null_resource" "a" {{}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["workspace", "new", "w1"]));
    ok(oxid(dir.path(), &["workspace", "select", "default"]));
    let db = dir.path().join(".oxid/oxid.db");
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        use oxid::state::backend::StateBackend;
        let b = oxid::state::sqlite::SqliteBackend::open(db.to_str().unwrap()).unwrap();
        let ws = b.get_workspace("w1").await.unwrap().unwrap().id;
        b.journal(&oxid::state::models::PendingOp {
            id: "op1".into(),
            workspace_id: ws,
            run_id: None,
            address: "null_resource.a".into(),
            action: "create".into(),
            planned_json: None,
            created_at: chrono::Utc::now().to_rfc3339(),
        })
        .await
        .unwrap();
    });
    let out = fails(oxid(dir.path(), &["workspace", "delete", "w1"]));
    assert!(out.contains("null_resource.a"), "{out}");
    ok(oxid(dir.path(), &["workspace", "delete", "w1", "-force"]));
}

/// A run that is interrupted after a failed state write still names the errored file.
#[cfg(unix)]
#[test]
fn an_interrupted_run_still_names_the_errored_file() {
    use std::io::{BufRead, BufReader};
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "time_sleep" "short" {{ create_duration = "1s" }}
resource "null_resource" "a" {{
  depends_on = [time_sleep.short]
}}
resource "time_sleep" "slow" {{ create_duration = "8s" }}
"#
    ));
    // `slow` is sent at once; `a`'s save fails a second later, while `slow` is in flight (nothing
    // new is sent after it), and the interrupt then comes during `slow`.
    ok(oxid(dir.path(), &["init"]));
    let mut child = oxid_cmd(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("OXID_TEST_FAULT", "fail-save:null_resource.a")],
    )
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .unwrap();
    let stdout = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut all = String::new();
        for line in BufReader::new(stdout).lines() {
            let line = line.unwrap();
            if line.contains("null_resource.a: FAILED") {
                let _ = tx.send(());
            }
            all.push_str(&line);
            all.push('\n');
        }
        all
    });
    rx.recv_timeout(std::time::Duration::from_secs(60))
        .expect("the save never failed");
    unsafe { libc::kill(-(child.id() as i32), libc::SIGINT) };
    let o = child.wait_with_output().unwrap();
    let out = format!(
        "{}{}",
        reader.join().unwrap(),
        String::from_utf8_lossy(&o.stderr)
    );
    assert_eq!(o.status.code(), Some(130), "{out}");
    assert!(out.contains(".oxid/errored-"), "{out}");
}

/// Wait (up to a minute) until `sql`, a `SELECT COUNT(*) AS n`, counts something.
fn wait_for(dir: &Path, sql: &str) {
    for _ in 0..300 {
        if query(dir, sql)[0]["n"].as_i64().unwrap() > 0 {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
    panic!("timed out waiting for {sql}");
}

/// Two runs: one replaces `d` (its new row commits only when the slow create returns); the
/// other changes `r`, which reads `d` but does not change it, so does not lock it. Its
/// version checks see only the old, committed `d`; the other run's lock on it refuses.
#[test]
fn a_read_resource_another_run_is_replacing_is_refused() {
    let dir = project(&format!(
        r#"{PROVIDERS}
variable "x" {{ default = "1" }}
variable "wait" {{ default = "0s" }}
variable "y" {{ default = "1" }}
resource "time_sleep" "d" {{
  create_duration = var.wait
  triggers        = {{ x = var.x }}
  lifecycle {{ create_before_destroy = true }}
}}
resource "null_resource" "r" {{
  triggers   = {{ y = var.y }}
  depends_on = [time_sleep.d]
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let replacing = [("TF_VAR_x", "2"), ("TF_VAR_wait", "20s")];
    let other = oxid_cmd(dir.path(), &["apply", "--auto-approve"], &replacing)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // The replacement is journaled: its create is with the provider.
    wait_for(
        dir.path(),
        "SELECT COUNT(*) AS n FROM pending_ops WHERE address = 'time_sleep.d'",
    );
    let out = fails(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("TF_VAR_y", "2")],
    ));
    assert!(
        out.contains("time_sleep.d (read by this apply) is being changed by another run"),
        "{out}"
    );
    assert!(!out.contains("null_resource.r: Creating"), "{out}");
    let run = query(
        dir.path(),
        "SELECT status, error_code FROM runs WHERE status IN ('refused', 'failed')",
    );
    assert_eq!(run[0]["status"], "refused", "{run:?}");
    assert_eq!(run[0]["error_code"], "lock_held", "{run:?}");
    ok(other.wait_with_output().unwrap());
    // Once that run is done, the change applies.
    let out = ok(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[replacing[0], replacing[1], ("TF_VAR_y", "2")],
    ));
    let r = query(
        dir.path(),
        "SELECT attributes_json FROM resources WHERE address = 'null_resource.r'",
    );
    assert_eq!(r[0]["attributes_json"]["triggers"]["y"], "2", "{out}");
}

/// The same check just before each change: a read resource another run starts changing
/// while this apply runs stops it before that change is sent.
#[test]
fn a_read_resource_locked_by_another_run_mid_apply_stops_the_change() {
    let dir = project(&format!(
        r#"{PROVIDERS}
variable "wait" {{ default = "0s" }}
variable "y" {{ default = "1" }}
resource "time_sleep" "d" {{ create_duration = "0s" }}
resource "time_sleep" "wait" {{
  create_duration = var.wait
  triggers        = {{ y = var.y }}
}}
resource "null_resource" "r" {{
  triggers   = {{ y = var.y }}
  depends_on = [time_sleep.d, time_sleep.wait]
}}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    let run = oxid_cmd(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("TF_VAR_y", "2"), ("TF_VAR_wait", "15s")],
    )
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .unwrap();
    // `wait` is being created (15s); meanwhile another run locks `d`, which `r` reads.
    wait_for(
        dir.path(),
        "SELECT COUNT(*) AS n FROM pending_ops WHERE address = 'time_sleep.wait' \
         AND action LIKE '%create'",
    );
    let db = dir.path().join(".oxid/oxid.db");
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        use oxid::state::backend::StateBackend;
        let b = oxid::state::sqlite::SqliteBackend::open(db.to_str().unwrap()).unwrap();
        let ws = b.get_workspace("default").await.unwrap().unwrap().id;
        b.acquire_locks(&ws, &["time_sleep.d".into()], "carol@elsewhere pid=1", 600)
            .await
            .unwrap();
    });
    let out = fails(run.wait_with_output().unwrap());
    assert!(
        out.contains("time_sleep.d (read by null_resource.r) is being changed by another run"),
        "{out}"
    );
    // `r`'s old object went first (it depends on `wait`, replaced); its new one was not made.
    let created = query(
        dir.path(),
        "SELECT action FROM resource_history WHERE address = 'null_resource.r' \
         AND action = 'replace-create'",
    );
    assert!(created.is_empty(), "{created:?}\n{out}");
    assert!(!out.contains("null_resource.r: Creation complete"), "{out}");
}

/// The selected workspace is read once per command: another terminal's `workspace select`
/// meanwhile (`reselect:default` selects `default` right after the first read) cannot give the
/// configuration one workspace's name and the state another's.
#[test]
fn the_selected_workspace_is_read_once() {
    let dir = project("resource \"terraform_data\" \"w\" {\n  input = terraform.workspace\n}\n");
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["workspace", "new", "other"]));
    ok(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("OXID_TEST_FAULT", "reselect:default")],
    ));
    let rows = query(
        dir.path(),
        "SELECT w.name, r.attributes_json FROM resources r JOIN workspaces w ON w.id = r.workspace_id",
    );
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["name"], "other", "{rows:?}");
    let input = &rows[0]["attributes_json"]["input"];
    assert_eq!(input, "other", "{rows:?}");
}

/// A write before the walk (an `import` block's object) goes through the run's state writer: a
/// failed one is the run's state write failure, its object in the errored file, which
/// `state recover` saves.
#[test]
fn a_failed_import_block_write_goes_to_the_errored_file() {
    let dir = project(
        "import {\n  to = terraform_data.x\n  id = \"abc\"\n}\nresource \"terraform_data\" \"x\" {}\n",
    );
    ok(oxid(dir.path(), &["init"]));
    let out = fails(oxid_env(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("OXID_TEST_FAULT", "fail-save:terraform_data.x")],
    ));
    assert!(out.contains("oxid state recover"), "{out}");
    let runs = query(
        dir.path(),
        "SELECT error_code FROM runs WHERE operation = 'apply'",
    );
    assert_eq!(runs[0]["error_code"], "state_write_failed", "{out}");
    let file = std::fs::read_dir(dir.path().join(".oxid"))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.to_string_lossy().contains("errored-"))
        .unwrap_or_else(|| panic!("no errored file\n{out}"));
    let saved: serde_json::Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    assert_eq!(
        saved["objects"][0]["address"], "terraform_data.x",
        "{saved:#}"
    );
    assert!(state_addresses(dir.path()).is_empty());
    ok(oxid(
        dir.path(),
        &["state", "recover", &file.to_string_lossy()],
    ));
    assert_eq!(state_addresses(dir.path()), ["terraform_data.x"]);
}

/// The lock holder these tests write as: every state write is fenced by its holder's locks.
#[allow(dead_code)]
const H: &str = "test-writer";

/// Writes that set a test up: each under a lock `H` takes on the address for it (none when it
/// cannot, e.g. `H` holds the workspace's), at the row's current version.
#[allow(dead_code)]
#[async_trait::async_trait]
trait TestWrites {
    async fn upsert(&self, r: &oxid::state::models::ResourceState) -> anyhow::Result<()>;
    async fn delete(&self, ws: &str, address: &str) -> anyhow::Result<()>;
    async fn journal(&self, op: &oxid::state::models::PendingOp) -> anyhow::Result<()>;
    /// `H` takes the workspace's lock, with no expiry.
    async fn lock_all(&self, ws: &str);
}

#[async_trait::async_trait]
impl<T: oxid::state::backend::StateBackend + ?Sized> TestWrites for T {
    async fn upsert(&self, r: &oxid::state::models::ResourceState) -> anyhow::Result<()> {
        let address = std::slice::from_ref(&r.address);
        let lock = self
            .acquire_locks(&r.workspace_id, address, H, 60)
            .await
            .ok();
        let version = self.get_resource_versions(&r.workspace_id, address).await?;
        let done = (self.upsert_resource_checked(r, version.get(&r.address).copied(), H)).await;
        if let Some(lock) = lock {
            let ids: Vec<String> = lock.into_iter().map(|l| l.lock_id).collect();
            self.release_locks(&ids).await?;
        }
        done.map(drop)
    }

    async fn delete(&self, ws: &str, address: &str) -> anyhow::Result<()> {
        let addresses = [address.to_string()];
        let lock = self.acquire_locks(ws, &addresses, H, 60).await.ok();
        let version = self.get_resource_versions(ws, &addresses).await?;
        let done = match version.get(address) {
            Some(&v) => self.delete_resource_checked(ws, address, v, H).await,
            None => Ok(()),
        };
        if let Some(lock) = lock {
            let ids: Vec<String> = lock.into_iter().map(|l| l.lock_id).collect();
            self.release_locks(&ids).await?;
        }
        done
    }

    async fn journal(&self, op: &oxid::state::models::PendingOp) -> anyhow::Result<()> {
        let address = std::slice::from_ref(&op.address);
        let lock = self
            .acquire_locks(&op.workspace_id, address, H, 60)
            .await
            .ok();
        let done = self.add_pending_op(op, H).await;
        if let Some(lock) = lock {
            let ids: Vec<String> = lock.into_iter().map(|l| l.lock_id).collect();
            self.release_locks(&ids).await?;
        }
        done
    }

    async fn lock_all(&self, ws: &str) {
        let all = [oxid::state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
        self.acquire_locks(ws, &all, H, 0).await.unwrap();
    }
}
