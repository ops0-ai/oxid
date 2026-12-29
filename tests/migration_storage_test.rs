//! Migration records as stored (design 0010, 5.1, 5.3): compare and set, state changes as
//! `migration::record::allowed` says, and SQLite's commit guard. PostgreSQL stores records
//! through its write functions (`oxid_put_migration_record`, `oxid_migration_record`); here
//! its client side: a database without them reads as "no record", and a record decodes.

mod common;

use oxid::migration::record::{allowed, MigrationState};
use oxid::state::backend::StateBackend;
use oxid::state::error::Refused;
use oxid::state::models::{MigrationRecordRow, PendingOp, Pin, RunProvenance};
use oxid::state::postgres::PostgresBackend;
use oxid::state::sqlite::SqliteBackend;

const STATES: [MigrationState; 12] = [
    MigrationState::Assessed,
    MigrationState::Snapshotted,
    MigrationState::ShadowVerified,
    MigrationState::SourceFrozen,
    MigrationState::FinalSync,
    MigrationState::CutoverVerified,
    MigrationState::OxidOwned,
    MigrationState::SourceWritten,
    MigrationState::HandBackPending,
    MigrationState::SourceOwned,
    MigrationState::Aborted,
    MigrationState::Retired,
];

fn name(s: MigrationState) -> String {
    serde_json::to_value(s)
        .unwrap()
        .as_str()
        .unwrap()
        .to_string()
}

async fn sqlite() -> (tempfile::TempDir, std::path::PathBuf, SqliteBackend) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("oxid.db");
    let b = SqliteBackend::open(path.to_str().unwrap()).unwrap();
    b.initialize().await.unwrap();
    (dir, path, b)
}

fn record(id: &str, ws: &str, state: &str, active: bool) -> MigrationRecordRow {
    MigrationRecordRow {
        id: id.to_string(),
        workspace_id: ws.to_string(),
        state: state.to_string(),
        active,
        source_json: r#"{"snapshotted":{"serial":1}}"#.to_string(),
        attestation_json: None,
        verify_json: None,
        last_event_run_id: None,
        last_event_at: String::new(),
        created_at: String::new(),
        updated_at: String::new(),
        state_changed_at: String::new(),
        version: 0,
    }
}

fn code(e: &anyhow::Error) -> Option<&'static str> {
    e.downcast_ref::<Refused>().map(|r| r.code)
}

fn details(e: &anyhow::Error) -> serde_json::Value {
    e.downcast_ref::<Refused>()
        .and_then(|r| r.details.clone())
        .unwrap_or_default()
}

#[tokio::test]
async fn sqlite_record_compare_and_set() {
    let (_dir, path, b) = sqlite().await;
    let ws = b.create_workspace("prod").await.unwrap();
    assert_eq!(b.migration_record(&ws).await.unwrap(), None);

    let mut r = record("m1", &ws, "assessed", true);
    assert_eq!(b.put_migration_record(&r, None).await.unwrap(), 1);
    let stored = b.migration_record(&ws).await.unwrap().unwrap();
    assert_eq!((stored.version, stored.state.as_str()), (1, "assessed"));
    assert_eq!(stored.source_json, r.source_json);
    assert!(!stored.state_changed_at.is_empty());
    assert_eq!(stored.created_at, stored.state_changed_at);

    // A put that keeps the state is always allowed and leaves the guard's cut-off alone.
    r.verify_json = Some(r#"{"result":"equal"}"#.to_string());
    r.last_event_run_id = Some("run-1".to_string());
    assert_eq!(b.put_migration_record(&r, Some(1)).await.unwrap(), 2);
    let again = b.migration_record(&ws).await.unwrap().unwrap();
    assert_eq!(again.version, 2);
    assert_eq!(again.verify_json, r.verify_json);
    assert_eq!(again.last_event_run_id.as_deref(), Some("run-1"));
    assert_eq!(again.state_changed_at, stored.state_changed_at);
    assert_eq!(again.created_at, stored.created_at);
    assert!(again.updated_at > stored.updated_at);
    assert!(again.last_event_at > stored.last_event_at);

    // Two writers read version 2; the second loses.
    assert_eq!(b.put_migration_record(&r, Some(2)).await.unwrap(), 3);
    let err = b.put_migration_record(&r, Some(2)).await.unwrap_err();
    assert_eq!(code(&err), Some("record_changed"));
    assert_eq!(details(&err)["found"], 3);
    // A second record while one is active, or one id twice: the caller reads the stored one.
    let err = b
        .put_migration_record(&record("m2", &ws, "assessed", true), None)
        .await
        .unwrap_err();
    assert_eq!(code(&err), Some("record_changed"));
    let err = b.put_migration_record(&r, None).await.unwrap_err();
    assert_eq!(code(&err), Some("record_changed"));
    // No such record to update.
    let err = b
        .put_migration_record(&record("m9", &ws, "assessed", true), Some(1))
        .await
        .unwrap_err();
    assert_eq!(code(&err), Some("record_changed"));
    let err = b
        .put_migration_record(&record("m3", &ws, "not_a_state", false), None)
        .await
        .unwrap_err();
    assert!(format!("{err:#}").contains("not_a_state"), "{err:#}");

    // Records are not runs: deleting runs leaves them.
    b.start_run(&ws, "plan", 0, &RunProvenance::default())
        .await
        .unwrap();
    let c = rusqlite::Connection::open(&path).unwrap();
    c.execute("DELETE FROM runs", []).unwrap();
    assert_eq!(b.migration_record(&ws).await.unwrap().unwrap().version, 3);

    // Ended: no active record, and a new migration may start.
    r.active = false;
    assert_eq!(b.put_migration_record(&r, Some(3)).await.unwrap(), 4);
    assert_eq!(b.migration_record(&ws).await.unwrap(), None);
    b.put_migration_record(&record("m2", &ws, "assessed", true), None)
        .await
        .unwrap();
    assert_eq!(b.migration_record(&ws).await.unwrap().unwrap().id, "m2");
}

#[tokio::test]
async fn sqlite_state_changes_follow_allowed() {
    let (_dir, path, b) = sqlite().await;
    let ws = b.create_workspace("prod").await.unwrap();
    let c = rusqlite::Connection::open(&path).unwrap();
    let changed_at = |id: &str| -> String {
        c.query_row(
            "SELECT state_changed_at FROM migration_records WHERE id = ?1",
            [id],
            |r| r.get(0),
        )
        .unwrap()
    };
    let mut n = 0;
    for from in STATES {
        for to in STATES {
            n += 1;
            let id = format!("m{n}");
            // Inactive, so every pair can have its own record in one workspace.
            let mut r = record(&id, &ws, &name(from), false);
            b.put_migration_record(&r, None).await.unwrap();
            let before = changed_at(&id);
            r.state = name(to);
            let put = b.put_migration_record(&r, Some(1)).await;
            if from == to || allowed(from, to) {
                assert_eq!(put.unwrap(), 2, "{from:?} -> {to:?}");
                // Only a real change moves the guard's cut-off.
                assert_eq!(changed_at(&id) == before, from == to, "{from:?} -> {to:?}");
            } else {
                let err = put.unwrap_err();
                assert_eq!(
                    code(&err),
                    Some("migration_precondition"),
                    "{from:?} -> {to:?}"
                );
                assert_eq!(
                    details(&err),
                    serde_json::json!({"precondition": "transition", "from": name(from), "to": name(to)})
                );
            }
        }
    }
}

// ─── SQLite's commit guard (design 0010, 5.3) ───────────────────────────────

fn prov(holder: &str) -> RunProvenance {
    RunProvenance {
        holder: holder.to_string(),
        ..Default::default()
    }
}

fn op(ws: &str, run: Option<&str>, address: &str) -> PendingOp {
    PendingOp {
        id: uuid::Uuid::new_v4().to_string(),
        workspace_id: ws.to_string(),
        run_id: run.map(str::to_string),
        address: address.to_string(),
        action: "create".to_string(),
        planned_json: None,
        created_at: chrono::Utc::now().to_rfc3339(),
    }
}

/// A run of `operation` by `holder`, holding a lock on `address`.
async fn run_with_lock(
    b: &SqliteBackend,
    ws: &str,
    holder: &str,
    operation: &str,
    address: &str,
) -> String {
    let run = b.start_run(ws, operation, 1, &prov(holder)).await.unwrap();
    b.acquire_locks(ws, &[address.to_string()], holder, 300)
        .await
        .unwrap();
    run
}

#[tokio::test]
async fn guard_refuses_runs_that_locked_after_the_move() {
    for state in ["hand_back_pending", "source_written"] {
        let (_dir, _path, b) = sqlite().await;
        let ws = b.create_workspace("prod").await.unwrap();
        let early = run_with_lock(&b, &ws, "early", "apply", "x.a").await;
        b.put_migration_record(&record("m1", &ws, state, true), None)
            .await
            .unwrap();
        // Its locks predate the move: the run finishes its commits.
        b.add_pending_op(&op(&ws, Some(&early), "x.a"), "early")
            .await
            .unwrap();

        let late = run_with_lock(&b, &ws, "late", "apply", "x.b").await;
        let err = b
            .add_pending_op(&op(&ws, Some(&late), "x.b"), "late")
            .await
            .unwrap_err();
        assert_eq!(
            code(&err),
            Some("migration_in_progress"),
            "{state}: {err:#}"
        );
        assert_eq!(details(&err)["state"], state);
        assert!(err.to_string().contains("m1"), "{err}");
        // Nothing written.
        assert_eq!(b.all_pending_ops(&ws).await.unwrap().len(), 1);

        // The sync that ends a handback, and an export's serial bump, pass in both states.
        for exempt in ["sync", "state export"] {
            let holder = format!("ex-{exempt}");
            let address = format!("x.{}", exempt.replace(' ', "_"));
            let run = run_with_lock(&b, &ws, &holder, exempt, &address).await;
            b.add_pending_op(&op(&ws, Some(&run), &address), &holder)
                .await
                .unwrap();
        }
        // Recovery passes in source_written only.
        let run = run_with_lock(&b, &ws, "rec", "state recover", "x.r").await;
        let recovered = b.add_pending_op(&op(&ws, Some(&run), "x.r"), "rec").await;
        match state {
            "source_written" => recovered.unwrap(),
            _ => assert_eq!(code(&recovered.unwrap_err()), Some("migration_in_progress")),
        }
    }
}

#[tokio::test]
async fn guard_without_a_run_id_takes_the_holders_single_running_run() {
    let (_dir, _path, b) = sqlite().await;
    let ws = b.create_workspace("prod").await.unwrap();
    // A workspace lock taken before the move, with no run: a pin change has none, so it is
    // refused (as `oxid_set_pin` is on PostgreSQL).
    b.acquire_locks(&ws, &["__workspace__".to_string()], "pinner", 300)
        .await
        .unwrap();
    b.put_migration_record(&record("m1", &ws, "source_written", true), None)
        .await
        .unwrap();
    let pin = Pin {
        commit: "abc".to_string(),
        tree: None,
        advance: false,
    };
    let err = b
        .set_workspace_pin(&ws, Some(&pin), None, "pinner")
        .await
        .unwrap_err();
    assert_eq!(code(&err), Some("migration_in_progress"), "{err:#}");
    // With exactly one running run of that holder, the run is that one.
    let run = b.start_run(&ws, "apply", 0, &prov("pinner")).await.unwrap();
    assert!(b
        .set_workspace_pin(&ws, Some(&pin), None, "pinner")
        .await
        .unwrap());
    // Two: it cannot be told which.
    b.start_run(&ws, "apply", 0, &prov("pinner")).await.unwrap();
    let err = b
        .set_workspace_pin(&ws, None, None, "pinner")
        .await
        .unwrap_err();
    assert_eq!(code(&err), Some("migration_in_progress"));
    b.complete_run(&run, "succeeded", 0, 0, None, None)
        .await
        .unwrap();
    assert!(b
        .set_workspace_pin(&ws, None, None, "pinner")
        .await
        .unwrap());
}

#[tokio::test]
async fn guard_ignores_other_states_and_workspaces() {
    let (_dir, _path, b) = sqlite().await;
    let ws = b.create_workspace("prod").await.unwrap();
    let other = b.create_workspace("other").await.unwrap();
    let mut n = 0;
    for state in ["assessed", "source_frozen", "oxid_owned", "aborted"] {
        n += 1;
        let active = state != "aborted";
        let mut r = record(&format!("m{n}"), &ws, state, active);
        b.put_migration_record(&r, None).await.unwrap();
        let holder = format!("h{n}");
        let address = format!("x.n{n}");
        let run = run_with_lock(&b, &ws, &holder, "apply", &address).await;
        b.add_pending_op(&op(&ws, Some(&run), &address), &holder)
            .await
            .unwrap();
        if active {
            r.active = false;
            b.put_migration_record(&r, Some(1)).await.unwrap();
        }
    }
    // An inactive record in a guarded state, and another workspace's active one, refuse nothing.
    b.put_migration_record(&record("old", &ws, "source_written", false), None)
        .await
        .unwrap();
    b.put_migration_record(&record("theirs", &other, "hand_back_pending", true), None)
        .await
        .unwrap();
    let run = run_with_lock(&b, &ws, "late", "apply", "x.late").await;
    b.add_pending_op(&op(&ws, Some(&run), "x.late"), "late")
        .await
        .unwrap();
}

// ─── PostgreSQL's client side ───────────────────────────────────────────────

/// A PostgreSQL schema of this test, dropped when this goes out of scope, a panic included.
struct PgSchema {
    url: String,
    name: String,
}

impl Drop for PgSchema {
    fn drop(&mut self) {
        let (url, name) = (self.url.clone(), self.name.clone());
        let dropped = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async move {
                    use sqlx::Connection;
                    let mut c = sqlx::PgConnection::connect(&url).await?;
                    for s in [format!("{name}_redacted"), name] {
                        sqlx::query(&format!("DROP SCHEMA IF EXISTS {s} CASCADE"))
                            .execute(&mut c)
                            .await?;
                    }
                    Ok::<_, sqlx::Error>(())
                })
        })
        .join();
        if !matches!(dropped, Ok(Ok(()))) {
            eprintln!("warning: schema {} was not dropped: {dropped:?}", self.name);
        }
    }
}

async fn pg(url: &str, tag: &str) -> (PgSchema, PostgresBackend, sqlx::PgPool) {
    let id = &uuid::Uuid::new_v4().simple().to_string()[..10];
    let schema = PgSchema {
        url: url.to_string(),
        name: format!("mrec_{tag}_{id}"),
    };
    let b = PostgresBackend::connect(url, &schema.name).await.unwrap();
    b.initialize().await.unwrap();
    let sep = if url.contains('?') { "&" } else { "?" };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&format!(
            "{url}{sep}options=-c search_path%3D{}",
            schema.name
        ))
        .await
        .unwrap();
    (schema, b, pool)
}

#[tokio::test]
async fn pg_without_record_functions_reads_no_record() {
    let Some(url) = common::pg_url() else { return };
    let (_schema, b, pool) = pg(&url, "nofn").await;
    let ws = b.create_workspace("prod").await.unwrap();
    for f in [
        "oxid_migration_record(text)",
        "oxid_put_migration_record(text, jsonb, bigint)",
    ] {
        sqlx::query(&format!("DROP FUNCTION IF EXISTS {f}"))
            .execute(&pool)
            .await
            .unwrap();
    }
    // A database no 0.11.4 writer opened: every hook passes as in 0.11.3.
    assert_eq!(b.migration_record(&ws).await.unwrap(), None);
    let err = b
        .put_migration_record(&record("m1", &ws, "assessed", true), None)
        .await
        .unwrap_err();
    assert_eq!(code(&err), Some("migration_required"), "{err:#}");
    // Nor the table.
    sqlx::query("DROP TABLE migration_records")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(b.migration_record(&ws).await.unwrap(), None);
}

#[tokio::test]
async fn pg_record_decodes_from_the_functions_json() {
    let Some(url) = common::pg_url() else { return };
    let (_schema, b, pool) = pg(&url, "decode").await;
    let ws = b.create_workspace("prod").await.unwrap();
    // The read's contract: `to_jsonb` of the active row (track S2 owns the real function).
    sqlx::query(
        "CREATE OR REPLACE FUNCTION oxid_migration_record(ws text) RETURNS jsonb
         LANGUAGE sql AS $$
            SELECT to_jsonb(r) FROM migration_records r WHERE workspace_id = ws AND active
         $$",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(b.migration_record(&ws).await.unwrap(), None);
    sqlx::query(
        "INSERT INTO migration_records (id, workspace_id, state, active, source_json,
            attestation_json, last_event_run_id, last_event_at, created_at, updated_at,
            state_changed_at, version)
         VALUES ('m1', $1, 'source_frozen', true, '{\"owned\": {\"serial\": 42}}',
            '{\"by\": \"alice\"}', 'run-9', now(), now(), now(),
            '2026-12-27T10:02:00Z', 7)",
    )
    .bind(&ws)
    .execute(&pool)
    .await
    .unwrap();
    let r = b.migration_record(&ws).await.unwrap().unwrap();
    assert_eq!(
        (r.id.as_str(), r.state.as_str(), r.active, r.version),
        ("m1", "source_frozen", true, 7)
    );
    let json = |s: &str| serde_json::from_str::<serde_json::Value>(s).unwrap();
    assert_eq!(
        json(&r.source_json),
        serde_json::json!({"owned": {"serial": 42}})
    );
    assert_eq!(
        r.attestation_json.as_deref().map(json),
        Some(serde_json::json!({"by": "alice"}))
    );
    assert_eq!(r.verify_json, None);
    assert_eq!(r.last_event_run_id.as_deref(), Some("run-9"));
    assert_eq!(r.state_changed_at, "2026-12-27T10:02:00+00:00");
}
