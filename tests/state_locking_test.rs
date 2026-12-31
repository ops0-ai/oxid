//! State safety between processes: commands that write rows they did not plan (`sync`,
//! `import tfstate`) take the workspace lock and write all or nothing, a run writes nothing
//! once its locks are gone (fencing), and the rest of the lock protocol. Faults are injected
//! with `OXID_TEST_FAULT`, honoured by debug builds only (see `executor::test_fault`).

mod common;

use std::path::Path;
use std::process::{Command, Output, Stdio};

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

/// Every row as `address=id`, sorted.
fn rows(dir: &Path) -> Vec<String> {
    query(
        dir,
        "SELECT address, attributes_json FROM resources ORDER BY address",
    )
    .iter()
    .map(|r| {
        format!(
            "{}={}",
            r["address"].as_str().unwrap(),
            r["attributes_json"]["id"]
        )
    })
    .collect()
}

fn serial(dir: &Path) -> i64 {
    query(dir, "SELECT serial FROM workspaces WHERE name = 'default'")[0]["serial"]
        .as_i64()
        .unwrap()
}

/// A Terraform state holding `null_resource.<name>` with id `<id>` for each pair.
fn tfstate(rows: &[(&str, &str)]) -> String {
    let resources: Vec<String> = rows
        .iter()
        .map(|(name, id)| {
            format!(
                r#"{{"mode":"managed","type":"null_resource","name":"{name}","provider":"provider[\"registry.terraform.io/hashicorp/null\"]","instances":[{{"attributes":{{"id":"{id}"}}}}]}}"#
            )
        })
        .collect();
    format!(
        r#"{{"version":4,"serial":1,"lineage":"x","outputs":{{}},"resources":[{}]}}"#,
        resources.join(",")
    )
}

/// The project's state database, opened as another process would.
async fn backend(dir: &Path) -> (SqliteBackend, String) {
    let b = SqliteBackend::open(dir.join(".oxid/oxid.db").to_str().unwrap()).unwrap();
    b.initialize().await.unwrap();
    let ws = b.get_workspace("default").await.unwrap().unwrap().id;
    (b, ws)
}

/// A live run of another host holds a lock on `address` (never reclaimed early).
async fn hold_lock(dir: &Path, address: &str) -> Vec<String> {
    let (b, ws) = backend(dir).await;
    let locks = b
        .acquire_locks(&ws, &[address.to_string()], "someone@elsewhere", 600)
        .await
        .unwrap();
    locks.into_iter().map(|l| l.lock_id).collect()
}

/// `oxid sync` overwrites and removes rows: it is refused while another run holds a lock in
/// the workspace (before, it ran unlocked and could delete a row an apply had just created).
#[tokio::test]
async fn sync_and_import_wait_for_the_workspace_lock() {
    let dir = project("");
    ok(oxid(dir.path(), &["init"]));
    std::fs::write(dir.path().join("s.tfstate"), tfstate(&[("a", "1")])).unwrap();
    let ids = hold_lock(dir.path(), "null_resource.other").await;

    let out = fails(oxid(dir.path(), &["sync", "--state-file", "s.tfstate"]));
    assert!(
        out.contains("null_resource.other is locked by someone@elsewhere"),
        "{out}"
    );
    let out = fails(oxid(dir.path(), &["import", "tfstate", "s.tfstate"]));
    assert!(
        out.contains("null_resource.other is locked by someone@elsewhere"),
        "{out}"
    );
    assert!(rows(dir.path()).is_empty());

    let (b, _) = backend(dir.path()).await;
    b.release_locks(&ids).await.unwrap();
    ok(oxid(dir.path(), &["sync", "--state-file", "s.tfstate"]));
    assert_eq!(rows(dir.path()), [r#"null_resource.a="1""#]);
    // Its own lock is released.
    assert!(query(dir.path(), "SELECT * FROM resource_locks").is_empty());
}

/// A row that fails to write fails `sync` (non-zero), which then writes nothing: no row, no
/// removal, no serial bump (before, the error was logged and the sync reported success, so
/// the next apply planned a duplicate create).
#[test]
fn a_failed_row_fails_the_sync_and_writes_nothing() {
    let dir = project("");
    ok(oxid(dir.path(), &["init"]));
    let s = dir.path().join("s.tfstate");
    std::fs::write(&s, tfstate(&[("a", "1"), ("gone", "9")])).unwrap();
    ok(oxid(dir.path(), &["sync", "--state-file", "s.tfstate"]));
    let before = (rows(dir.path()), serial(dir.path()));

    std::fs::write(&s, tfstate(&[("a", "2"), ("b", "3"), ("c", "4")])).unwrap();
    let fault = [("OXID_TEST_FAULT", "fail-tfstate-row:null_resource.b")];
    let out = fails(oxid_env(
        dir.path(),
        &["sync", "--state-file", "s.tfstate"],
        &fault,
    ));
    assert!(
        out.contains("null_resource.b: injected state write failure"),
        "{out}"
    );
    assert_eq!((rows(dir.path()), serial(dir.path())), before, "{out}");
    // A failed removal too.
    let fault = [("OXID_TEST_FAULT", "fail-tfstate-row:null_resource.gone")];
    fails(oxid_env(
        dir.path(),
        &["sync", "--state-file", "s.tfstate"],
        &fault,
    ));
    assert_eq!((rows(dir.path()), serial(dir.path())), before);
    let runs = query(
        dir.path(),
        "SELECT status FROM runs WHERE operation = 'sync'",
    );
    assert_eq!(runs.len(), 3, "{runs:?}");

    ok(oxid(dir.path(), &["sync", "--state-file", "s.tfstate"]));
    assert_eq!(
        rows(dir.path()),
        [
            r#"null_resource.a="2""#,
            r#"null_resource.b="3""#,
            r#"null_resource.c="4""#
        ]
    );
}

/// A row that fails to import fails `import tfstate` and `init`, which then import nothing
/// and do not record the import (which would turn off the guard against planning every
/// resource as new).
#[test]
fn a_failed_row_fails_the_import_and_records_nothing() {
    let dir = project("");
    std::fs::write(
        dir.path().join("s.tfstate"),
        tfstate(&[("a", "1"), ("b", "2")]),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("terraform.tfstate"),
        tfstate(&[("a", "1"), ("b", "2")]),
    )
    .unwrap();
    let fault = [("OXID_TEST_FAULT", "fail-tfstate-row:null_resource.b")];
    let out = fails(oxid_env(dir.path(), &["init"], &fault));
    assert!(
        out.contains("null_resource.b: injected state write failure"),
        "{out}"
    );
    let out = fails(oxid_env(
        dir.path(),
        &["import", "tfstate", "s.tfstate"],
        &fault,
    ));
    assert!(
        out.contains("null_resource.b: injected state write failure"),
        "{out}"
    );
    assert!(rows(dir.path()).is_empty());
    // Each import ran in a run of its own, recorded refused (it wrote nothing): no run that
    // would mark the workspace imported.
    assert!(query(dir.path(), "SELECT * FROM runs WHERE status <> 'refused'").is_empty());
    assert_eq!(
        query(dir.path(), "SELECT error_code FROM runs").len(),
        2,
        "one refused run per failed import"
    );
    assert_eq!(serial(dir.path()), 0);

    ok(oxid(dir.path(), &["import", "tfstate", "s.tfstate"]));
    assert_eq!(
        rows(dir.path()),
        [r#"null_resource.a="1""#, r#"null_resource.b="2""#]
    );
}

const PROVIDERS: &str = r#"
terraform {
  required_providers {
    null = { source = "hashicorp/null", version = "3.2.4" }
    time = { source = "hashicorp/time", version = "0.13.1" }
  }
}
"#;

/// Wait until `sql` returns a row (another process got there), for up to 60s.
fn wait_for(dir: &Path, sql: &str) {
    let start = std::time::Instant::now();
    while query(dir, sql).is_empty() {
        assert!(
            start.elapsed().as_secs() < 60,
            "timed out waiting for {sql}"
        );
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}

fn errored_files(dir: &Path) -> Vec<std::path::PathBuf> {
    std::fs::read_dir(dir.join(".oxid"))
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("errored-")
        })
        .collect()
}

/// Fencing: a run whose lock was unlocked (`oxid state unlock`) while its create was in flight
/// saves nothing more. The object it created goes to the errored file instead of over a row
/// the next lock holder may be writing (before, the run saved it, as only versions were
/// checked).
#[test]
fn an_unlocked_run_saves_nothing_more() {
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "time_sleep" "slow" {{ create_duration = "4s" }}
"#
    ));
    ok(oxid(dir.path(), &["init"]));
    let apply = oxid_cmd(dir.path(), &["apply", "--auto-approve"], &[])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    // Journaled: the create is in flight.
    wait_for(dir.path(), "SELECT 1 FROM pending_ops");
    let out = ok(oxid(dir.path(), &["state", "unlock", "time_sleep.slow"]));
    assert!(out.contains("Released lock on time_sleep.slow"), "{out}");

    let out = fails(apply.wait_with_output().unwrap());
    assert!(
        out.contains("the state lock on time_sleep.slow is gone"),
        "{out}"
    );
    assert!(rows(dir.path()).is_empty(), "{out}");
    let files = errored_files(dir.path());
    assert_eq!(files.len(), 1, "{out}");
    let saved = std::fs::read_to_string(&files[0]).unwrap();
    assert!(saved.contains("time_sleep.slow"), "{saved}");
}

/// Lock renewal that fails (the database refuses, or hangs past the next renewal) stops the
/// run as a first Ctrl-C does: nothing new starts, providers are sent Stop for what is in
/// flight (another run may soon take the locks and change the same objects), and the command
/// fails saying state may need reconciling. Before, a failed renewal was only logged and a
/// hung one never ended; then (0.11.1) the run stopped but let the 20s create run to its end.
/// The time provider cancels its sleep on Stop, so the run ends well before the 20s.
#[test]
fn a_failed_lock_renewal_stops_the_run() {
    for (fault, says) in [
        ("fail-renew:run", "injected renewal failure"),
        ("hang-renew:run", "renewing them timed out"),
    ] {
        let dir = project(&format!(
            r#"{PROVIDERS}
resource "time_sleep" "slow" {{ create_duration = "20s" }}
resource "null_resource" "after" {{ triggers = {{ t = time_sleep.slow.id }} }}
"#
        ));
        ok(oxid(dir.path(), &["init"]));
        let log = dir.path().join("oxid.log");
        // Renewed every 2s: the first renewal fails while time_sleep.slow is in flight.
        let env = [("OXID_TEST_LOCK_TTL_SECS", "8"), ("OXID_TEST_FAULT", fault)];
        let start = std::time::Instant::now();
        let args = [
            "apply",
            "--auto-approve",
            "--log-file",
            log.to_str().unwrap(),
        ];
        let out = fails(oxid_env(dir.path(), &args, &env));
        assert!(
            start.elapsed() < std::time::Duration::from_secs(18),
            "{fault}: the create was not stopped: {out}"
        );
        assert!(
            out.contains("could not be renewed") && out.contains(says),
            "{fault}: {out}"
        );
        assert!(out.contains("providers are asked to stop"), "{out}");
        assert!(out.contains("oxid state pending inspect"), "{out}");
        // Stopped, not complete.
        assert!(
            out.contains("Apply interrupted.") && !out.contains("Apply complete!"),
            "{fault}: {out}"
        );
        let logged = std::fs::read_to_string(&log).unwrap();
        assert!(
            logged.contains("sending Stop to the provider"),
            "{fault}: {logged}"
        );
        // In flight: cancelled (nothing to save) or, if it answered first, kept in state or for
        // `oxid state recover`. Not started: never started.
        let saved = rows(dir.path()).len() + errored_files(dir.path()).len();
        assert!(saved <= 1, "{fault}: {out}");
        assert!(
            !out.contains("null_resource.after: Creating"),
            "{fault}: {out}"
        );
    }
}

/// PostgreSQL: lock expiry follows the database's clock. A host whose clock runs 15 minutes
/// behind holds a lock another host must not take (before, its expiry was its own clock plus
/// 10 minutes, already past for every other host, so its live lock was reclaimed). Runs only
/// with `OXID_TEST_PG_URL`, in a schema of its own.
#[tokio::test]
async fn pg_lock_expiry_follows_the_database_clock() {
    let Some(url) = common::pg_url() else {
        return;
    };
    let schema = format!("oxid_t_{}", uuid::Uuid::new_v4().simple());
    let dir = project(&format!(
        r#"{PROVIDERS}
resource "time_sleep" "slow" {{ create_duration = "6s" }}
"#
    ));
    let pg = [
        ("OXID_DATABASE_URL", url.as_str()),
        ("OXID_DATABASE_SCHEMA", schema.as_str()),
    ];
    ok(oxid_env(dir.path(), &["init"], &pg));
    let skewed = [pg[0], pg[1], ("OXID_TEST_CLOCK_OFFSET_SECS", "-900")];
    let apply = oxid_cmd(dir.path(), &["apply", "--auto-approve"], &skewed)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let locked = format!("SELECT count(*) FROM {schema}.pending_ops");
    let start = std::time::Instant::now();
    while sqlx::query_scalar::<_, i64>(&locked)
        .fetch_one(&pool)
        .await
        .unwrap_or(0)
        == 0
    {
        assert!(start.elapsed().as_secs() < 60, "the apply never started");
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }

    let out = fails(oxid_env(
        dir.path(),
        &["state", "pending", "clear", "time_sleep.slow"],
        &pg,
    ));
    assert!(out.contains("time_sleep.slow is locked by"), "{out}");
    let applied = apply.wait_with_output().unwrap();
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
    ok(applied);
}

/// `workspace delete` is refused while a live run holds locks in the workspace, even with
/// `-force` (before, a run whose first creates were in flight had no rows yet and its journal
/// was hidden as live, so the workspace, its locks and journal were deleted under it). Locks
/// that expired do not count.
#[tokio::test]
async fn workspace_delete_waits_for_live_runs() {
    let dir = project("");
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["workspace", "new", "dev"]));
    ok(oxid(dir.path(), &["workspace", "select", "default"]));
    let (b, _) = backend(dir.path()).await;
    let dev = b.get_workspace("dev").await.unwrap().unwrap().id;
    let live = b
        .acquire_locks(
            &dev,
            &["null_resource.a".to_string()],
            "someone@elsewhere",
            600,
        )
        .await
        .unwrap();
    b.add_pending_op(
        &oxid::state::models::PendingOp {
            id: "op1".into(),
            workspace_id: dev.clone(),
            run_id: None,
            address: "null_resource.a".into(),
            action: "create".into(),
            planned_json: None,
            created_at: chrono::Utc::now().to_rfc3339(),
        },
        // The live run journals it under its lock.
        "someone@elsewhere",
    )
    .await
    .unwrap();
    for args in [
        &["workspace", "delete", "dev"][..],
        &["workspace", "delete", "-force", "dev"],
    ] {
        let out = fails(oxid(dir.path(), args));
        assert!(
            out.contains("cannot be deleted (even with -force)")
                && out.contains("null_resource.a is locked by someone@elsewhere"),
            "{out}"
        );
    }
    assert!(b.get_workspace("dev").await.unwrap().is_some());

    // The run ended (its lock expired): only the left-behind journal row stays, which
    // `-force` may forget.
    b.release_locks(&[live[0].lock_id.clone()]).await.unwrap();
    b.acquire_locks(
        &dev,
        &["null_resource.a".to_string()],
        "someone@elsewhere",
        1,
    )
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
    let out = fails(oxid(dir.path(), &["workspace", "delete", "dev"]));
    assert!(
        out.contains("null_resource.a (pending create: may exist)"),
        "{out}"
    );
    ok(oxid(dir.path(), &["workspace", "delete", "-force", "dev"]));
    assert!(b.get_workspace("dev").await.unwrap().is_none());
}

/// `oxid import resource` takes the address's lock, so it never clears the journal row of a
/// run creating that address right now (before, it cleared every row of the address, and if
/// that run then died its object was left untracked with no record).
#[tokio::test]
async fn import_resource_leaves_a_live_runs_journal_alone() {
    let dir = project(&format!(
        "{PROVIDERS}\nresource \"time_static\" \"a\" {{}}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    let (b, ws) = backend(dir.path()).await;
    let live = b
        .acquire_locks(
            &ws,
            &["time_static.a".to_string()],
            "someone@elsewhere",
            600,
        )
        .await
        .unwrap();
    b.add_pending_op(
        &oxid::state::models::PendingOp {
            id: "op1".into(),
            workspace_id: ws.clone(),
            run_id: None,
            address: "time_static.a".into(),
            action: "create".into(),
            planned_json: None,
            created_at: chrono::Utc::now().to_rfc3339(),
        },
        // The live run journals it under its lock.
        "someone@elsewhere",
    )
    .await
    .unwrap();
    let import = [
        "import",
        "resource",
        "time_static.a",
        "2020-02-12T06:36:13Z",
    ];
    let out = fails(oxid(dir.path(), &import));
    assert!(
        out.contains("time_static.a is locked by someone@elsewhere"),
        "{out}"
    );
    assert_eq!(query(dir.path(), "SELECT id FROM pending_ops").len(), 1);
    assert!(rows(dir.path()).is_empty());

    // Once that run is done, the import resolves the address (its row cleared).
    b.release_locks(&[live[0].lock_id.clone()]).await.unwrap();
    ok(oxid(dir.path(), &import));
    assert_eq!(
        rows(dir.path()),
        [r#"time_static.a="2020-02-12T06:36:13Z""#]
    );
    assert!(query(dir.path(), "SELECT id FROM pending_ops").is_empty());
}

/// Apply stores outputs while it still holds its locks (before, it released them first, so
/// another run could change the resources in between and the outputs were stored from a state
/// that was no longer current, or race another apply's).
#[test]
fn outputs_are_stored_under_the_runs_locks() {
    let dir = project(&format!(
        "{PROVIDERS}\nresource \"null_resource\" \"a\" {{}}\noutput \"id\" {{ value = null_resource.a.id }}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    let apply = oxid_cmd(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("OXID_TEST_FAULT", "pause-before-outputs:run")],
    )
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .unwrap();
    // The run's changes are saved; its outputs are not stored yet (the run ends after them).
    wait_for(
        dir.path(),
        "SELECT 1 FROM runs r WHERE r.status = 'running' AND r.operation = 'apply' AND EXISTS (SELECT 1 FROM run_resources x WHERE x.run_id = r.id)",
    );
    assert!(query(dir.path(), "SELECT 1 FROM resource_outputs").is_empty());
    let locks = query(dir.path(), "SELECT resource_address FROM resource_locks");
    assert_eq!(
        locks.len(),
        1,
        "the run's lock is held while it stores outputs"
    );
    assert_eq!(locks[0]["resource_address"], "null_resource.a");

    ok(apply.wait_with_output().unwrap());
    assert_eq!(query(dir.path(), "SELECT 1 FROM resource_outputs").len(), 1);
    assert!(query(dir.path(), "SELECT 1 FROM resource_locks").is_empty());

    // Unlocked while it is about to store them: it stores none (they are fenced on its locks).
    std::fs::write(
        dir.path().join("main.tf"),
        format!(
            "{PROVIDERS}\nresource \"null_resource\" \"a\" {{ triggers = {{ v = \"2\" }} }}\noutput \"id\" {{ value = null_resource.a.id }}\noutput \"more\" {{ value = 1 }}\n"
        ),
    )
    .unwrap();
    let apply = oxid_cmd(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("OXID_TEST_FAULT", "pause-before-outputs:run")],
    )
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .unwrap();
    wait_for(
        dir.path(),
        "SELECT 1 FROM runs r WHERE r.status = 'running' AND r.operation = 'apply' AND EXISTS (SELECT 1 FROM run_resources x WHERE x.run_id = r.id)",
    );
    ok(oxid(dir.path(), &["state", "unlock", "null_resource.a"]));
    let out = fails(apply.wait_with_output().unwrap());
    assert!(
        out.contains("the state lock on the workspace's outputs is gone"),
        "{out}"
    );
    let names = query(dir.path(), "SELECT output_name FROM resource_outputs");
    assert_eq!(names.len(), 1, "{names:?}");
}

/// SQLite "database is locked" (another process writing past the busy timeout) while taking
/// locks is retried, like a lock another run holds: for a few seconds even at the default
/// `-lock-timeout=0s`, then up to `-lock-timeout` (before, the command failed at once).
#[test]
fn a_busy_sqlite_database_is_retried() {
    let dir = project("");
    ok(oxid(dir.path(), &["init"]));
    let clear = |fault: &str, timeout: &str| {
        oxid_env(
            dir.path(),
            &["state", "pending", "clear", "null_resource.x", timeout],
            &[("OXID_TEST_FAULT", fault)],
        )
    };
    // Busy once: retried within the grace period, whatever the lock timeout.
    let out = ok(clear("busy-once:locks", "-lock-timeout=0s"));
    assert!(out.contains("nothing to clear"), "{out}");
    // Busy for good: given up after the grace period, naming the cause.
    let started = std::time::Instant::now();
    let out = fails(clear("busy-always:locks", "-lock-timeout=0s"));
    assert!(
        out.contains("stayed locked by another oxid process") && out.contains("database is locked"),
        "{out}"
    );
    assert!(started.elapsed().as_secs() >= 4, "{out}");
}

/// A change saved without a provider call (new marks, or an upgraded schema) is fenced like
/// any other: unlocked just before it saves, the run writes nothing (before, it was saved
/// straight to the row).
#[tokio::test]
async fn a_marks_only_save_is_fenced() {
    let dir = project(&format!(
        "{PROVIDERS}\nvariable \"secret\" {{\n  sensitive = true\n  default   = \"s3cr3t\"\n}}\nresource \"null_resource\" \"s\" {{ triggers = {{ v = var.secret, w = \"plain\" }} }}\n"
    ));
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(dir.path(), &["apply", "--auto-approve"]));
    // As if the value had become sensitive since: the next apply saves its mark as a
    // marks-only update (marks only made precise are saved with upgraded states instead).
    let conn = rusqlite::Connection::open(dir.path().join(".oxid/oxid.db")).unwrap();
    conn.execute("UPDATE resources SET sensitive_attrs = '[]'", [])
        .unwrap();
    let apply = oxid_cmd(
        dir.path(),
        &["apply", "--auto-approve"],
        &[("OXID_TEST_FAULT", "pause-before-save:null_resource.s")],
    )
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .unwrap();
    wait_for(dir.path(), "SELECT 1 FROM runs WHERE status = 'running'");
    ok(oxid(dir.path(), &["state", "unlock", "null_resource.s"]));
    let out = fails(apply.wait_with_output().unwrap());
    assert!(
        out.contains("the state lock on null_resource.s is gone"),
        "{out}"
    );
    let marks: String = conn
        .query_row("SELECT sensitive_attrs FROM resources", [], |r| r.get(0))
        .unwrap();
    assert_eq!(marks, "[]");
}

/// A targeted destroy also locks what depends on its targets in the configuration, when not in
/// state yet: an apply creating `terraform_data.subnet` from the target (holding its lock) makes
/// the destroy of `terraform_data.vpc` wait, so state never records the subnet depending on a
/// destroyed object.
#[tokio::test]
async fn targeted_destroy_locks_the_dependents_an_apply_creates() {
    let dir = project(
        "resource \"terraform_data\" \"vpc\" {}\n\
         resource \"terraform_data\" \"subnet\" {\n  input = terraform_data.vpc.id\n}\n",
    );
    ok(oxid(dir.path(), &["init"]));
    ok(oxid(
        dir.path(),
        &["apply", "-auto-approve", "-target=terraform_data.vpc"],
    ));
    let creating = hold_lock(dir.path(), "terraform_data.subnet").await;
    let out = fails(oxid(
        dir.path(),
        &["destroy", "-auto-approve", "-target=terraform_data.vpc"],
    ));
    assert!(out.contains("terraform_data.subnet"), "{out}");
    assert_eq!(rows(dir.path()).len(), 1, "{out}");
    let (b, _) = backend(dir.path()).await;
    b.release_locks(&creating).await.unwrap();
    ok(oxid(
        dir.path(),
        &["destroy", "-auto-approve", "-target=terraform_data.vpc"],
    ));
    assert!(rows(dir.path()).is_empty());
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
