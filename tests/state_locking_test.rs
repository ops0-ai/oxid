//! State safety between processes: commands that write rows they did not plan (`sync`,
//! `import tfstate`) take the workspace lock and write all or nothing, a run writes nothing
//! once its locks are gone (fencing), and the rest of the lock protocol. Faults are injected
//! with `OXID_TEST_FAULT`, honoured by debug builds only (see `executor::test_fault`).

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
    assert!(query(dir.path(), "SELECT * FROM runs").is_empty());
    assert_eq!(serial(dir.path()), 0);

    ok(oxid(dir.path(), &["import", "tfstate", "s.tfstate"]));
    assert_eq!(
        rows(dir.path()),
        [r#"null_resource.a="1""#, r#"null_resource.b="2""#]
    );
}
