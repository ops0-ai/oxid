//! Clock skew between runners (#83). `OXID_TEST_CLOCK_OFFSET_SECS` (debug builds) moves a
//! process's client clock on PostgreSQL; two processes 10 minutes ahead and behind take turns,
//! and what the database records must follow the database's clock: run start and end, history
//! order, lock expiry. SQLite judges locks by the one host's clock, in UTC whatever the time
//! zone. Each PostgreSQL test has its own schema, `h112_g1_clk_*`, dropped at the end.

mod common;
#[path = "common/project.rs"]
mod project;

use project::{Db, Project};

const AHEAD: &str = "600";
const BEHIND: &str = "-600";

fn pg() -> Option<Db> {
    let url = common::pg_url()?;
    let id = &uuid::Uuid::new_v4().simple().to_string()[..12];
    Some(Db::Pg {
        url,
        schema: format!("h112_g1_clk_{id}"),
    })
}

fn config(rev: u32) -> String {
    format!("resource \"terraform_data\" \"t\" {{\n  input = \"r{rev}\"\n}}\n")
}

/// A resource whose create runs `sleep secs` (a run holding its locks that long).
#[cfg_attr(not(unix), allow(dead_code))] // only Unix tests use it
fn slow_config(secs: u32) -> String {
    format!(
        "resource \"terraform_data\" \"slow\" {{\n  provisioner \"local-exec\" {{\n    command = \"sleep {secs}\"\n  }}\n}}\n"
    )
}

/// Seconds since the epoch, as the database's clock reads them now.
fn db_now(p: &Project) -> f64 {
    let t = p.query("SELECT CAST(extract(epoch from clock_timestamp()) AS TEXT)");
    t[0].as_deref().unwrap().parse().unwrap()
}

fn epochs(p: &Project, sql: &str) -> Vec<f64> {
    (p.query(sql).into_iter())
        .map(|t| t.unwrap().parse().unwrap())
        .collect()
}

/// Three applies by runners 10 minutes ahead, behind and ahead: their runs start and end, and
/// their history rows are stamped, within the database time each apply ran in, in order.
#[test]
fn pg_run_and_history_times_follow_the_database_clock() {
    let Some(db) = pg() else { return };
    let mut p = Project::new(&db, &config(0));
    p.ok(&["init"]);
    let mut windows = Vec::new();
    for (i, offset) in [AHEAD, BEHIND, AHEAD].into_iter().enumerate() {
        p.write("main.tf", &config(i as u32 + 1));
        p.set_env("OXID_TEST_CLOCK_OFFSET_SECS", offset);
        let before = db_now(&p);
        p.ok(&["apply", "-auto-approve"]);
        windows.push((before - 1.0, db_now(&p) + 1.0));
    }
    let runs = epochs(
        &p,
        "SELECT CAST(extract(epoch from started_at) AS TEXT) FROM runs
         WHERE operation = 'apply' ORDER BY started_at",
    );
    let ends = epochs(
        &p,
        "SELECT CAST(extract(epoch from completed_at) AS TEXT) FROM runs
         WHERE operation = 'apply' ORDER BY started_at",
    );
    let history = epochs(
        &p,
        "SELECT CAST(extract(epoch from captured_at) AS TEXT) FROM resource_history
         ORDER BY captured_at",
    );
    assert_eq!((runs.len(), history.len()), (3, 3), "{runs:?} {history:?}");
    for (i, (from, to)) in windows.iter().enumerate() {
        for (what, t) in [
            ("start", runs[i]),
            ("end", ends[i]),
            ("history", history[i]),
        ] {
            assert!(
                (*from..=*to).contains(&t),
                "apply {i} ({what}) at {t}, outside {from}..{to}"
            );
        }
    }
}

/// A runner 10 minutes ahead holds a lock: its expiry is the run lock TTL from the database's
/// now (not 20 minutes, nor already past for a runner behind), and a runner 10 minutes behind
/// is refused it while the run lasts.
#[cfg(unix)]
#[test]
fn pg_lock_of_a_runner_ahead_expires_by_the_database_clock() {
    let Some(db) = pg() else { return };
    let p = Project::new(&db, &slow_config(6));
    p.ok(&["init"]);
    let apply = p
        .cmd(
            &["apply", "-auto-approve"],
            &[("OXID_TEST_CLOCK_OFFSET_SECS", AHEAD)],
        )
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let left = "SELECT CAST(extract(epoch from expires_at - clock_timestamp()) AS TEXT)
                FROM resource_locks";
    let start = std::time::Instant::now();
    let remaining = loop {
        if let Some(Some(t)) = p.query(left).into_iter().next() {
            break t.parse::<f64>().unwrap();
        }
        assert!(start.elapsed().as_secs() < 60, "the apply never locked");
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    let ttl = oxid::state::lock::RUN_LOCK_TTL_SECS as f64;
    assert!(
        (ttl - 30.0..=ttl).contains(&remaining),
        "{remaining} s left of a {ttl} s lease"
    );
    let out = project::fails(p.run(
        &["apply", "-auto-approve"],
        &[("OXID_TEST_CLOCK_OFFSET_SECS", BEHIND)],
    ));
    assert!(out.contains("is locked by"), "{out}");
    project::ok(apply.wait_with_output().unwrap());
}

/// SQLite: a run in a time zone 14 hours ahead of UTC holds its lock against one 11 hours
/// behind; the expiry is stored in UTC, so string order is time order for every process.
#[cfg(unix)]
#[test]
fn sqlite_lock_expiry_is_utc_in_every_time_zone() {
    let p = Project::new(&Db::Sqlite, &slow_config(6));
    p.ok(&["init"]);
    let apply = p
        .cmd(&["apply", "-auto-approve"], &[("TZ", "Pacific/Kiritimati")])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let start = std::time::Instant::now();
    let expires = loop {
        if let Some(Some(t)) = p
            .query("SELECT expires_at FROM resource_locks")
            .into_iter()
            .next()
        {
            break t;
        }
        assert!(start.elapsed().as_secs() < 60, "the apply never locked");
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    assert!(expires.ends_with("+00:00"), "{expires}");
    let out = project::fails(p.run(&["apply", "-auto-approve"], &[("TZ", "Pacific/Pago_Pago")]));
    assert!(out.contains("is locked by"), "{out}");
    project::ok(apply.wait_with_output().unwrap());
}

/// PostgreSQL stores a row's `updated_at` as the writing client's clock gives it. The stale
/// guard's newer-writer check compares commit times with it (`revision::Item::last_write`), so
/// a runner 10 minutes ahead makes the next 10 minutes of commits look older than its write
/// (refused `newer_writer` in a shallow clone), and its rows sort as the newest. Run times were
/// moved to the database's clock (#66); this time was not.
#[test]
#[ignore = "open (#83): resources.updated_at is the client's clock on PostgreSQL"]
fn pg_row_write_time_follows_the_database_clock() {
    use oxid::state::backend::StateBackend;
    let Some(db) = pg() else { return };
    let Db::Pg { url, schema } = &db else {
        unreachable!()
    };
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let b = oxid::state::postgres::PostgresBackend::connect(url, schema)
            .await
            .unwrap();
        b.initialize().await.unwrap();
        let ws = b.create_workspace("ws").await.unwrap();
        let holder = "runner-ahead";
        let address = ["terraform_data.t".to_string()];
        b.acquire_locks(&ws, &address, holder, 60).await.unwrap();
        // As a runner whose clock is 10 minutes ahead writes it (`engine`: `Utc::now()`).
        let mut row =
            oxid::state::models::ResourceState::new(&ws, "terraform_data", "t", &address[0]);
        let ahead = chrono::Utc::now() + chrono::Duration::seconds(600);
        row.updated_at = ahead.to_rfc3339();
        row.created_at = row.updated_at.clone();
        b.upsert_resource_checked(&row, None, holder).await.unwrap();
    });
    drop(rt);
    let p = Project::new(&db, "");
    let skew: f64 = p.query(
        "SELECT CAST(extract(epoch from updated_at - clock_timestamp()) AS TEXT) FROM resources",
    )[0]
    .as_deref()
    .unwrap()
    .parse()
    .unwrap();
    assert!(
        skew.abs() < 60.0,
        "updated_at is {skew} s from the database's now"
    );
}

/// Two VMs restored from one snapshot share the boot id and hostname that make the host id, so
/// one takes the other's live run for a dead process of its own (its PID is not running here)
/// and reaps its locks at once.
#[cfg(unix)]
#[test]
#[ignore = "open (#83): a holder on a VM restored from the same snapshot is taken for dead here"]
fn holder_of_a_cloned_host_is_not_reaped() {
    let me = oxid::state::lock::process_holder();
    let host = (me.split_whitespace())
        .find_map(|t| t.strip_prefix("host="))
        .unwrap();
    // A PID no process here has (the other VM's run).
    // SAFETY: signal 0 only checks whether the process exists.
    let pid = (40_000..4_000_000)
        .find(|p| unsafe { libc::kill(*p, 0) } != 0)
        .unwrap();
    let other = format!("someone@clone pid={pid} host={host} id=0badc0de");
    assert!(!oxid::state::lock::holder_is_dead_here(&other), "{other}");
}
