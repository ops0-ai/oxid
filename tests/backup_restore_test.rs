//! Design 0010 (4.4, 10.6), owned by track S3: backup and restore round trips (`VACUUM INTO`,
//! `pg_dump`) and the SQLite integrity check: a damaged file is refused `state_corrupt` with
//! the restore hint, and the check runs once per run that ended uncleanly.

mod common;
#[path = "common/project.rs"]
mod project;

use std::process::Command;

use project::{Db, Project};

const ONE: &str = "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\n";
const TWO: &str = "resource \"terraform_data\" \"a\" {\n  input = \"x\"\n}\nresource \"terraform_data\" \"b\" {}\n";
const DAMAGED: &str = "is damaged";

fn db_file(p: &Project) -> std::path::PathBuf {
    p.join(".oxid/oxid.db")
}

/// The documented SQLite backup (`VACUUM INTO`), restored over a later state: the plan of the
/// configuration backed up changes nothing.
#[test]
fn sqlite_backup_restores() {
    let p = Project::new(&Db::Sqlite, ONE);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let backup = p.join("backup.db");
    rusqlite::Connection::open(db_file(&p))
        .unwrap()
        .execute("VACUUM INTO ?1", [backup.to_str().unwrap()])
        .unwrap();
    p.write("main.tf", TWO);
    p.ok(&["apply", "-auto-approve"]);
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", db_file(&p).display()));
    }
    std::fs::copy(&backup, db_file(&p)).unwrap();
    p.write("main.tf", ONE);
    assert!(p.ok(&["plan"]).contains("No changes"));
}

/// The runbook's `pg_dump` of both schemas and `pg_restore --clean`, over a later state.
#[test]
fn pg_dump_restores() {
    let Some(db) = Db::pg() else { return };
    let (Some(dump), Some(restore)) = (
        common::require("pg_dump", "the runbook's backup"),
        common::require("pg_restore", "the runbook's restore"),
    ) else {
        return;
    };
    let Db::Pg { url, schema } = &db else {
        unreachable!()
    };
    let p = Project::new(&db, ONE);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.ok(&["state", "setup-query-role"]);
    let file = p.join("state.dump");
    let views = format!("--schema={schema}_redacted");
    let o = Command::new(dump)
        .args(["--format=custom", &format!("--schema={schema}"), &views])
        .arg(format!("--file={}", file.display()))
        .arg(url)
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", project::text(&o));
    p.write("main.tf", TWO);
    p.ok(&["apply", "-auto-approve"]);
    let o = Command::new(restore)
        .args(["--clean", "--if-exists", "--no-owner"])
        .arg(format!("--dbname={url}"))
        .arg(&file)
        .output()
        .unwrap();
    assert!(o.status.success(), "{}", project::text(&o));
    p.write("main.tf", ONE);
    assert!(p.ok(&["plan"]).contains("No changes"));
    assert!(p
        .ok(&["query", "SELECT address FROM resources"])
        .contains("terraform_data.a"));
}

/// A file that is not a database any more is refused with the restore hint, by every command.
#[test]
fn damaged_file_is_refused() {
    let p = Project::new(&Db::Sqlite, ONE);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let path = db_file(&p);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[..16].copy_from_slice(b"not a database!\0");
    std::fs::write(&path, bytes).unwrap();
    for args in [
        &["plan"][..],
        &["state", "list"],
        &["apply", "-auto-approve"],
    ] {
        let t = p.fails(args);
        assert!(
            t.contains(DAMAGED) && t.contains("VACUUM INTO"),
            "{args:?}: {t}"
        );
    }
    let t = p.fails(&["plan", "-json"]);
    assert!(t.contains(r#""code":"state_corrupt""#), "{t}");
}

/// A run left `running` by a process gone on another machine (no lock left): the next open
/// checks the file once for that run, and refuses it when the check finds damage.
#[test]
fn integrity_check_after_an_unclean_run() {
    let p = Project::new(&Db::Sqlite, ONE);
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    let crashed = |id: &str| {
        p.exec(&format!(
            "INSERT INTO runs (id, workspace_id, started_at, status, operation, resources_planned, \
             resources_succeeded, resources_failed, holder) SELECT '{id}', id, '2026-01-01T00:00:00Z', \
             'running', 'apply', 1, 0, 0, 'ci@runner-7 pid=42 host=0000000000 id=gone' FROM workspaces"
        ))
    };
    let record = p.join(".oxid/oxid.db.integrity-checked");
    crashed("run-1");
    p.ok(&["plan"]);
    assert_eq!(std::fs::read_to_string(&record).unwrap(), "run-1\n");
    p.ok(&["plan"]);
    assert_eq!(std::fs::read_to_string(&record).unwrap(), "run-1\n");
    // An index that no longer matches its table: reads work, the check does not.
    p.exec(
        "CREATE INDEX oxid_test_damage ON runs(id); PRAGMA writable_schema = ON; \
         UPDATE sqlite_master SET sql = 'CREATE INDEX oxid_test_damage ON runs(status)' \
         WHERE name = 'oxid_test_damage'",
    );
    p.ok(&["plan"]); // run-1 was checked on this machine
    crashed("run-2");
    let t = p.fails(&["plan"]);
    assert!(t.contains(DAMAGED) && t.contains("integrity_check"), "{t}");
    assert!(t.contains("pre-0.11"), "{t}");
    assert_eq!(std::fs::read_to_string(&record).unwrap(), "run-1\n");
}

/// The common crash: killed mid-apply on this host, its locks unexpired at the next open, then
/// reaped (`crashed`) by that command; the open after that checks the file for it.
#[cfg(unix)] // same-host reaping (tests/WINDOWS.md)
#[test]
fn integrity_check_after_a_reaped_crash() {
    let mut p = Project::new(&Db::Sqlite, ONE);
    // A short lease (debug builds), unexpired at the next open, as crash_points_test takes.
    p.set_env("OXID_TEST_LOCK_TTL_SECS", "10");
    p.ok(&["init"]);
    p.ok(&["apply", "-auto-approve"]);
    p.write("main.tf", TWO);
    let o = p.run(
        &["apply", "-auto-approve"],
        &[("OXID_TEST_FAULT", "kill-at:apply:begun")],
    );
    assert!(!o.status.success(), "{}", project::text(&o));
    let run = p.query("SELECT id FROM runs WHERE status = 'running'");
    let run = run[0].clone().expect("the killed run");
    // As crash_points_test waits: a holder is reaped once it also missed a renewal.
    std::thread::sleep(std::time::Duration::from_millis(3500));
    p.ok(&["apply", "-auto-approve"]);
    assert_eq!(
        p.query(&format!("SELECT status FROM runs WHERE id = '{run}'")),
        [Some("crashed".into())]
    );
    p.ok(&["plan"]);
    let record = std::fs::read_to_string(p.join(".oxid/oxid.db.integrity-checked")).unwrap();
    assert!(record.lines().any(|l| l == run), "{record}");
}

/// A damaged file met by a commit whose outcome is unknown stays unknown (no replay), and is
/// refused `state_corrupt`.
#[test]
fn corrupt_commit_stays_unknown() {
    use oxid::state::error::CommitUnknown;
    let damaged = rusqlite::Error::SqliteFailure(rusqlite::ffi::Error::new(11), None);
    let e = anyhow::Error::from(damaged).context(CommitUnknown);
    let e = oxid::state::sqlite_integrity::refuse_corrupt(e, Some(".oxid/oxid.db"));
    assert!(e.downcast_ref::<CommitUnknown>().is_some(), "{e:#}");
    assert_eq!(oxid::agent::codes::resolve(&e), "state_corrupt");
    assert!(format!("{e:#}").contains(DAMAGED), "{e:#}");
    let plain = anyhow::Error::from(rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(26),
        None,
    ));
    let e = oxid::state::sqlite_integrity::refuse_corrupt(plain, None);
    assert!(e.downcast_ref::<CommitUnknown>().is_none());
    assert_eq!(oxid::agent::codes::resolve(&e), "state_corrupt");
}
