//! oxid's side tables (design 0010, 5.1) and the queries over runs, the journal and locks that
//! the migration and recovery commands read (5.5, 10.1, 12.1), on SQLite and, with
//! `OXID_TEST_PG_URL`, a PostgreSQL schema of each test.

mod common;

use std::sync::Arc;

use oxid::state::backend::StateBackend;
use oxid::state::error::Refused;
use oxid::state::models::{PendingOp, RunProvenance};
use oxid::state::postgres::PostgresBackend;
use oxid::state::side_tables::SIDE_TABLES;
use oxid::state::sqlite::SqliteBackend;

/// One backend under test, with raw SQL access for what the API does not do (ages, expiry).
struct Db {
    b: Arc<dyn StateBackend>,
    raw: Raw,
    _dir: Option<tempfile::TempDir>,
    _schema: Option<PgSchema>,
}

enum Raw {
    Sqlite(std::path::PathBuf),
    Pg(sqlx::PgPool),
}

impl Db {
    async fn sqlite() -> Db {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("oxid.db");
        let b = SqliteBackend::open(path.to_str().unwrap()).unwrap();
        b.initialize().await.unwrap();
        Db {
            b: Arc::new(b),
            raw: Raw::Sqlite(path),
            _dir: Some(dir),
            _schema: None,
        }
    }

    async fn pg(url: &str, tag: &str) -> Db {
        let schema = PgSchema::new(url, tag);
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
        Db {
            b: Arc::new(b),
            raw: Raw::Pg(pool),
            _dir: None,
            _schema: Some(schema),
        }
    }

    /// Every backend this run tests.
    async fn all(tag: &str) -> Vec<Db> {
        let mut dbs = vec![Db::sqlite().await];
        if let Some(url) = common::pg_url() {
            dbs.push(Db::pg(&url, tag).await);
        }
        dbs
    }

    fn name(&self) -> &'static str {
        match self.raw {
            Raw::Sqlite(_) => "sqlite",
            Raw::Pg(_) => "postgres",
        }
    }

    /// Run `sqlite` or `pg`, whichever this backend speaks; `Err` is the database's message.
    async fn exec(&self, sqlite: &str, pg: &str) -> Result<u64, String> {
        match &self.raw {
            Raw::Sqlite(path) => {
                let c = rusqlite::Connection::open(path).map_err(|e| e.to_string())?;
                c.execute_batch("PRAGMA foreign_keys=ON")
                    .map_err(|e| e.to_string())?;
                c.execute(sqlite, [])
                    .map(|n| n as u64)
                    .map_err(|e| e.to_string())
            }
            Raw::Pg(pool) => sqlx::query(pg)
                .execute(pool)
                .await
                .map(|r| r.rows_affected())
                .map_err(|e| e.to_string()),
        }
    }

    /// One text column of one row.
    async fn scalar(&self, sqlite: &str, pg: &str) -> Option<String> {
        match &self.raw {
            Raw::Sqlite(path) => {
                let c = rusqlite::Connection::open(path).unwrap();
                c.query_row(sqlite, [], |r| r.get::<_, Option<String>>(0))
                    .unwrap()
            }
            Raw::Pg(pool) => sqlx::query_scalar::<_, Option<String>>(pg)
                .fetch_one(pool)
                .await
                .unwrap(),
        }
    }
}

/// A PostgreSQL schema of this test, dropped when this goes out of scope, a panic included.
struct PgSchema {
    url: String,
    name: String,
}

impl PgSchema {
    fn new(url: &str, tag: &str) -> PgSchema {
        let id = &uuid::Uuid::new_v4().simple().to_string()[..10];
        PgSchema {
            url: url.to_string(),
            name: format!("side_{tag}_{id}"),
        }
    }
}

impl Drop for PgSchema {
    fn drop(&mut self) {
        let (url, name) = (self.url.clone(), self.name.clone());
        // Its own thread and runtime: this may run inside the test's runtime.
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

fn provenance(holder: &str, version: &str, host: &str) -> RunProvenance {
    RunProvenance {
        holder: holder.to_string(),
        oxid_version: Some(version.to_string()),
        hostname: Some(host.to_string()),
        ..Default::default()
    }
}

fn with_details(details: serde_json::Value) -> RunProvenance {
    RunProvenance {
        holder: "h".to_string(),
        details: Some(details),
        ..Default::default()
    }
}

fn op(ws: &str, run: &str, address: &str) -> PendingOp {
    PendingOp {
        id: uuid::Uuid::new_v4().to_string(),
        workspace_id: ws.to_string(),
        run_id: Some(run.to_string()),
        address: address.to_string(),
        action: "create".to_string(),
        planned_json: None,
        created_at: chrono::Utc::now().to_rfc3339(),
    }
}

fn refusal_code(e: &anyhow::Error) -> Option<&'static str> {
    e.downcast_ref::<Refused>().map(|r| r.code)
}

#[tokio::test]
async fn sqlite_has_only_the_record_table() {
    let db = Db::sqlite().await;
    // A second open finds them made.
    db.b.initialize().await.unwrap();
    let tables = db
        .scalar(
            "SELECT group_concat(name, ',') FROM (SELECT name FROM sqlite_master
             WHERE name IN ('migration_records', 'plan_keys', 'client_sightings',
                            'idx_migration_records_active') ORDER BY name)",
            "",
        )
        .await;
    // Plan keys are owner-only files on SQLite (design 0010, 12.4): no table `oxid query`
    // could copy.
    assert_eq!(
        tables.as_deref(),
        Some("idx_migration_records_active,migration_records")
    );
    assert_eq!(
        SIDE_TABLES,
        ["migration_records", "plan_keys", "client_sightings"]
    );
}

#[tokio::test]
async fn record_restricts_workspace_delete_and_the_rest_cascade() {
    for db in Db::all("fk").await {
        let ws = db.b.create_workspace("prod").await.unwrap();
        let now = chrono::Utc::now().to_rfc3339();
        let insert = |active: &str| {
            format!(
                "INSERT INTO migration_records (id, workspace_id, state, active, source_json,
                    last_event_at, created_at, updated_at, state_changed_at)
                 VALUES ('m1', '{ws}', 'aborted', {active}, '{{}}', '{now}', '{now}', '{now}',
                    '{now}')"
            )
        };
        // Inactive records restrict the delete too: 0.11.3's delete must fail, deleting nothing.
        db.exec(&insert("0"), &insert("false")).await.unwrap();
        let del = format!("DELETE FROM workspaces WHERE id = '{ws}'");
        let err = db.exec(&del, &del).await.unwrap_err();
        assert!(
            match db.raw {
                // The trigger says why before the foreign key refuses.
                Raw::Sqlite(_) => err.contains("workspace has an oxid migration record"),
                Raw::Pg(_) => err.contains("migration_records_workspace_fk"),
            },
            "{}: {err}",
            db.name()
        );
        assert!(db.b.get_workspace("prod").await.unwrap().is_some());

        let rm = "DELETE FROM migration_records";
        db.exec(rm, rm).await.unwrap();
        if let Raw::Pg(_) = db.raw {
            for sql in [
                format!("INSERT INTO plan_keys VALUES ('{ws}', '\\x00'::bytea, now())"),
                format!("INSERT INTO client_sightings VALUES ('{ws}', 'ci', '', now())"),
            ] {
                db.exec("", &sql).await.unwrap();
            }
        }
        assert_eq!(db.exec(&del, &del).await, Ok(1), "{}", db.name());
        if let Raw::Pg(_) = db.raw {
            let left = db
                .scalar(
                    "",
                    "SELECT ((SELECT count(*) FROM plan_keys)
                        + (SELECT count(*) FROM client_sightings))::text",
                )
                .await;
            assert_eq!(left.as_deref(), Some("0"));
        }
    }
}

#[tokio::test]
async fn pg_side_tables_rules() {
    let Some(url) = common::pg_url() else { return };
    let db = Db::pg(&url, "rules").await;
    let rules = db
        .scalar(
            "",
            "SELECT string_agg(tc.table_name || ':' || rc.delete_rule, ',' ORDER BY tc.table_name)
             FROM information_schema.table_constraints tc
             JOIN information_schema.referential_constraints rc
               ON rc.constraint_name = tc.constraint_name
              AND rc.constraint_schema = tc.constraint_schema
             WHERE tc.constraint_schema = current_schema()
               AND tc.table_name IN ('migration_records', 'plan_keys', 'client_sightings')",
        )
        .await;
    assert_eq!(
        rules.as_deref(),
        Some("client_sightings:CASCADE,migration_records:RESTRICT,plan_keys:CASCADE")
    );
    // One active record per workspace: the second `assess` meets the partial unique index.
    let ws = db.b.create_workspace("prod").await.unwrap();
    let insert = |id: &str, active: bool| {
        format!(
            "INSERT INTO migration_records (id, workspace_id, state, active, source_json,
                last_event_at, created_at, updated_at, state_changed_at)
             VALUES ('{id}', '{ws}', 'assessed', {active}, '{{}}', now(), now(), now(), now())"
        )
    };
    db.exec("", &insert("a", true)).await.unwrap();
    db.exec("", &insert("b", false)).await.unwrap();
    let err = db.exec("", &insert("c", true)).await.unwrap_err();
    assert!(err.contains("idx_migration_records_active"), "{err}");
    // No query view of any side table (design 0010, 23, D4).
    let views = db
        .scalar(
            "",
            "SELECT count(*)::text FROM information_schema.views
             WHERE table_name IN ('migration_records', 'plan_keys', 'client_sightings')",
        )
        .await;
    assert_eq!(views.as_deref(), Some("0"));
}

#[tokio::test]
async fn recent_runners_groups_by_version_and_host() {
    for db in Db::all("runners").await {
        let ws = db.b.create_workspace("prod").await.unwrap();
        for (holder, version, host) in [
            ("ci-7:1", "0.11.3", "ci-7"),
            ("ci-7:2", "0.11.3", "ci-7"),
            ("dev:1", "0.11.4", "laptop"),
            ("old:1", "0.11.2", "old"),
        ] {
            db.b.start_run(&ws, "apply", 0, &provenance(holder, version, host))
                .await
                .unwrap();
        }
        // Eight days ago: outside the window.
        db.exec(
            "UPDATE runs SET started_at = '2000-01-01T00:00:00+00:00' WHERE hostname = 'old'",
            "UPDATE runs SET started_at = now() - interval '8 days' WHERE hostname = 'old'",
        )
        .await
        .unwrap();
        let mut seen = db.b.recent_runners(&ws, 7 * 86400).await.unwrap();
        seen.sort_by(|a, b| a.hostname.cmp(&b.hostname));
        let got: Vec<_> = seen
            .iter()
            .map(|r| {
                (
                    r.oxid_version.as_deref(),
                    r.hostname.as_deref(),
                    r.holder.as_deref(),
                    r.runs,
                )
            })
            .collect();
        assert_eq!(
            got,
            [
                (Some("0.11.3"), Some("ci-7"), Some("ci-7:2"), 2),
                (Some("0.11.4"), Some("laptop"), Some("dev:1"), 1),
            ],
            "{}",
            db.name()
        );
        assert!(seen.iter().all(|r| !r.last_started_at.is_empty()));
        let other = db.b.create_workspace("other").await.unwrap();
        assert!(db
            .b
            .recent_runners(&other, 7 * 86400)
            .await
            .unwrap()
            .is_empty());
    }
}

#[tokio::test]
async fn older_client_sightings() {
    let sqlite = Db::sqlite().await;
    let ws = sqlite.b.create_workspace("prod").await.unwrap();
    assert!(sqlite
        .b
        .older_client_seen(&ws, 604800)
        .await
        .unwrap()
        .is_empty());

    let Some(url) = common::pg_url() else { return };
    let db = Db::pg(&url, "sightings").await;
    let ws = db.b.create_workspace("prod").await.unwrap();
    // A database whose functions predate version 4 has no sightings read: nothing seen.
    assert!(db
        .b
        .older_client_seen(&ws, 604800)
        .await
        .unwrap()
        .is_empty());
    // The read's contract (track S2 owns the real one, a definer: the table is private).
    db.exec(
        "",
        "CREATE OR REPLACE FUNCTION oxid_older_client_seen(ws text, since_secs double precision)
         RETURNS TABLE (db_user text, client text, last_seen timestamptz)
         LANGUAGE sql AS $$
            SELECT s.db_user, s.client, s.last_seen FROM client_sightings s
            WHERE s.workspace_id = ws
              AND s.last_seen >= clock_timestamp() - make_interval(secs => since_secs)
         $$",
    )
    .await
    .unwrap();
    for (user, client, age) in [
        ("ci", "", "1 hour"),
        ("dev", "0.11.3", "2 days"),
        ("gone", "", "8 days"),
    ] {
        db.exec(
            "",
            &format!(
                "INSERT INTO client_sightings VALUES ('{ws}', '{user}', '{client}',
                    now() - interval '{age}')"
            ),
        )
        .await
        .unwrap();
    }
    let seen = db.b.older_client_seen(&ws, 604800).await.unwrap();
    let got: Vec<_> = seen
        .iter()
        .map(|s| (s.db_user.as_str(), s.client.as_deref()))
        .collect();
    assert_eq!(got, [("ci", None), ("dev", Some("0.11.3"))]);
    // A database no 0.11.4 writer opened has no table: nothing seen.
    db.exec("", "DROP TABLE client_sightings CASCADE")
        .await
        .unwrap();
    assert!(db
        .b
        .older_client_seen(&ws, 604800)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn provenance_runs_newest_first_with_the_entry() {
    for db in Db::all("prov").await {
        let ws = db.b.create_workspace("prod").await.unwrap();
        let mut ids = Vec::new();
        for (n, operation) in ["plan", "apply", "plan"].iter().enumerate() {
            let p = with_details(serde_json::json!({"migration_event": {"n": n}, "kid": "k"}));
            ids.push(db.b.start_run(&ws, operation, 0, &p).await.unwrap());
        }
        db.b.start_run(
            &ws,
            "plan",
            0,
            &with_details(serde_json::json!({"kid": "k"})),
        )
        .await
        .unwrap();
        db.b.start_run(&ws, "plan", 0, &RunProvenance::default())
            .await
            .unwrap();
        let runs =
            db.b.provenance_runs(&ws, "migration_event", 10)
                .await
                .unwrap();
        let got: Vec<_> = runs
            .iter()
            .map(|(r, e)| (r.id.as_str(), e["n"].as_i64()))
            .collect();
        assert_eq!(
            got,
            [
                (ids[2].as_str(), Some(2)),
                (ids[1].as_str(), Some(1)),
                (ids[0].as_str(), Some(0))
            ],
            "{}",
            db.name()
        );
        assert_eq!(runs[1].0.operation, "apply");
        let two =
            db.b.provenance_runs(&ws, "migration_event", 2)
                .await
                .unwrap();
        assert_eq!(two.len(), 2);
        assert!(db
            .b
            .provenance_runs(&ws, "nothing", 10)
            .await
            .unwrap()
            .is_empty());
    }
}

#[tokio::test]
async fn all_pending_ops_and_locks_of_see_every_holder() {
    for db in Db::all("journal").await {
        let ws = db.b.create_workspace("prod").await.unwrap();
        let run =
            db.b.start_run(&ws, "apply", 1, &provenance("a", "0.11.4", "h"))
                .await
                .unwrap();
        db.b.acquire_locks(&ws, &["x.a".to_string()], "a", 300)
            .await
            .unwrap();
        db.b.acquire_locks(&ws, &["x.b".to_string()], "b", 300)
            .await
            .unwrap();
        db.b.add_pending_op(&op(&ws, &run, "x.a"), "a")
            .await
            .unwrap();
        // Another holder's live run hides its rows from list_pending_ops, not from inspect.
        assert!(db.b.list_pending_ops(&ws, "b").await.unwrap().is_empty());
        let all = db.b.all_pending_ops(&ws).await.unwrap();
        assert_eq!(all.len(), 1, "{}", db.name());
        assert_eq!(all[0].address, "x.a");
        assert_eq!(all[0].run_id.as_deref(), Some(run.as_str()));

        let locks = db.b.locks_of(&ws).await.unwrap();
        let got: Vec<_> = locks
            .iter()
            .map(|l| (l.locked_by.as_str(), l.resource_address.as_str()))
            .collect();
        assert_eq!(got, [("a", "x.a"), ("b", "x.b")], "{}", db.name());
        assert!(locks
            .iter()
            .all(|l| l.expires_at.is_some() && !l.locked_at.is_empty()));
        // An expired lease is no lock.
        db.exec(
            "UPDATE resource_locks SET expires_at = '2000-01-01T00:00:00+00:00' WHERE locked_by = 'b'",
            "UPDATE resource_locks SET expires_at = now() - interval '1 minute' WHERE locked_by = 'b'",
        )
        .await
        .unwrap();
        assert_eq!(db.b.locks_of(&ws).await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn latest_encryption_event_is_the_newest_succeeded() {
    for db in Db::all("enc").await {
        let ws = db.b.create_workspace("prod").await.unwrap();
        assert_eq!(db.b.latest_encryption_event(&ws).await.unwrap(), None);
        let event = |kind: &str, kid: &str| {
            with_details(
                serde_json::json!({"encryption_event": {"kind": kind, "kid": kid, "status": "succeeded"}}),
            )
        };
        let enable =
            db.b.start_run(&ws, "plan", 0, &event("enable", "k1"))
                .await
                .unwrap();
        db.b.complete_run(&enable, "succeeded", 0, 0, None, None)
            .await
            .unwrap();
        let e = db.b.latest_encryption_event(&ws).await.unwrap().unwrap();
        assert_eq!(
            (e.kind.as_str(), e.kid.as_deref(), e.run_id.as_str()),
            ("enable", Some("k1"), enable.as_str()),
            "{}",
            db.name()
        );
        // A failed rekey and an ordinary plan are no events.
        let failed =
            db.b.start_run(&ws, "plan", 0, &event("rekey", "k2"))
                .await
                .unwrap();
        db.b.complete_run(&failed, "failed", 0, 0, None, None)
            .await
            .unwrap();
        // Nor is an event its own status calls failed (in a run that succeeded).
        let unfinished = with_details(
            serde_json::json!({"encryption_event": {"kind": "rekey", "kid": "k3", "status": "failed"}}),
        );
        let unfinished = db.b.start_run(&ws, "plan", 0, &unfinished).await.unwrap();
        db.b.complete_run(&unfinished, "succeeded", 0, 0, None, None)
            .await
            .unwrap();
        let plain =
            db.b.start_run(
                &ws,
                "plan",
                0,
                &with_details(serde_json::json!({"kid": "k1"})),
            )
            .await
            .unwrap();
        db.b.complete_run(&plain, "succeeded", 0, 0, None, None)
            .await
            .unwrap();
        assert_eq!(
            db.b.latest_encryption_event(&ws)
                .await
                .unwrap()
                .unwrap()
                .run_id,
            enable
        );
        let disable =
            db.b.start_run(
                &ws,
                "encryption disable",
                0,
                &with_details(serde_json::json!({"kid": "k1"})),
            )
            .await
            .unwrap();
        db.b.complete_run(&disable, "succeeded", 0, 0, None, None)
            .await
            .unwrap();
        let e = db.b.latest_encryption_event(&ws).await.unwrap().unwrap();
        assert_eq!(
            (e.kind.as_str(), e.kid.as_deref(), e.run_id.as_str()),
            ("encryption disable", Some("k1"), disable.as_str()),
            "{}",
            db.name()
        );
    }
}

#[tokio::test]
async fn plan_key_storage() {
    let sqlite = Db::sqlite().await;
    let ws = sqlite.b.create_workspace("prod").await.unwrap();
    // SQLite keeps the key in a file (design 0010, 12.4), never in the database.
    assert_eq!(sqlite.b.plan_key(&ws).await.unwrap(), None);

    let Some(url) = common::pg_url() else { return };
    let db = Db::pg(&url, "plankey").await;
    let ws = db.b.create_workspace("prod").await.unwrap();
    // Functions older than version 4 have no `oxid_plan_key`: `plan -out` is told to migrate.
    db.exec("", "DROP FUNCTION IF EXISTS oxid_plan_key(text, boolean)")
        .await
        .unwrap();
    let err = db.b.plan_key(&ws).await.unwrap_err();
    assert_eq!(refusal_code(&err), Some("migration_required"), "{err:#}");
}

/// Making a plan key is a write: refused on a database a newer oxid allows this one only to
/// read (design 0010, 4.2). Passes once track S3's marker rows (4.1) open such a database.
#[tokio::test]
async fn pg_plan_key_refused_on_a_read_only_database() {
    let Some(url) = common::pg_url() else { return };
    let db = Db::pg(&url, "plankeyro").await;
    let ws = db.b.create_workspace("prod").await.unwrap();
    let core = env!("CARGO_PKG_VERSION").split('-').next().unwrap();
    let (minor, patch) = core.rsplit_once('.').unwrap();
    let next = format!("{minor}.{}", patch.parse::<u64>().unwrap() + 1);
    let marker = serde_json::json!({
        "oxid_compat": 1, "min_read": core, "min_write": next, "note": "test",
    });
    db.exec("", "INSERT INTO schema_migrations VALUES (14, now())")
        .await
        .unwrap();
    db.exec(
        "",
        &format!("INSERT INTO schema_version VALUES (14, now(), '{marker}')"),
    )
    .await
    .unwrap();
    let schema = &db._schema.as_ref().unwrap().name;
    let b = PostgresBackend::connect(&url, schema).await.unwrap();
    b.initialize().await.unwrap();
    let err = b.plan_key(&ws).await.unwrap_err();
    assert_eq!(refusal_code(&err), Some("schema_too_new"), "{err:#}");
    let details = err
        .downcast_ref::<Refused>()
        .unwrap()
        .details
        .clone()
        .unwrap();
    assert_eq!(details["mode"], "read_only");
}
