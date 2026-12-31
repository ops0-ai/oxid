//! oxid's side tables (design 0010, 5.1): tables outside the numbered migrations, created
//! `IF NOT EXISTS` by 0.11.4 writers, so 0.11.3 and 0.11.4 share one database. Migration
//! records, plan keys and (PostgreSQL) older clients' sightings, with the queries over runs,
//! the journal and locks that the migration and recovery commands read. The trait methods of
//! both backends delegate here.
//!
//! SQLite has `migration_records` only: its plan keys are owner-only files next to the
//! database (design 0010, 12.4), so `oxid query`, which copies every table, never shows one,
//! and it has no server to note older clients.

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

use super::error::Refused;
use super::keys;
#[cfg(feature = "postgres")]
use super::migration::SchemaAccess;
use super::models::{
    run_status, ClientSighting, EncryptionEvent, Lock, MigrationRecordRow, PendingOp, RunRecord,
    RunnerSeen, PLAN_OPERATION,
};
#[cfg(feature = "postgres")]
use super::postgres::PostgresBackend;
use super::sqlite::{pending_op_from_row, run_from_row, SqliteBackend, RUN_COLUMNS};
use crate::migration::record::{allowed, MigrationState};

/// The side tables, which `harden` takes over with oxid's tables (PostgreSQL).
pub const SIDE_TABLES: &[&str] = &["migration_records", "plan_keys", "client_sightings"];

/// The record states in which the commit guard refuses writes (design 0010, 5.3).
const GUARDED: [&str; 2] = ["hand_back_pending", "source_written"];

/// Run operations the commit guard lets through in every guarded state: the sync that ends a
/// handback, and an export's serial bump, which that sync needs (design 0010, 4.5).
const GUARD_EXEMPT: [&str; 2] = ["sync", "state export"];

/// Exempt in `source_written` only: the ways out of a journal row, so recovery is never blocked.
const GUARD_EXEMPT_SOURCE_WRITTEN: [&str; 2] = ["state recover", "state pending reconcile"];

/// The disable runs 0.11.3 already records (`models.rs`' `NON_WRITING_OPERATIONS`).
const DISABLE_OPERATIONS: [&str; 2] = ["encryption disable", "encryption disable -lost-key"];

const SQLITE_DDL: &str = "
CREATE TABLE IF NOT EXISTS migration_records (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE RESTRICT,
    state TEXT NOT NULL,
    active INTEGER NOT NULL,
    source_json TEXT NOT NULL,
    attestation_json TEXT,
    verify_json TEXT,
    last_event_run_id TEXT,
    last_event_at TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    state_changed_at TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_migration_records_active
    ON migration_records(workspace_id) WHERE active = 1;
CREATE TRIGGER IF NOT EXISTS migration_records_keep_workspace
    BEFORE DELETE ON workspaces
    WHEN EXISTS (SELECT 1 FROM migration_records WHERE workspace_id = OLD.id)
BEGIN
    SELECT RAISE(ABORT, 'workspace has an oxid migration record: delete it with oxid 0.11.4 or later');
END;
";

// RESTRICT, not CASCADE, on migration_records: 0.11.3's `workspace delete` would otherwise drop
// an active record with its workspace (design 0010, 5.1); on SQLite a trigger says why first.
// `client` is '' when the write carried no `oxid.client` (a primary key column cannot be NULL).
#[cfg(feature = "postgres")]
const POSTGRES_DDL: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS migration_records (
        id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL
            CONSTRAINT migration_records_workspace_fk REFERENCES workspaces(id) ON DELETE RESTRICT,
        state TEXT NOT NULL,
        active BOOLEAN NOT NULL,
        source_json JSONB NOT NULL,
        attestation_json JSONB,
        verify_json JSONB,
        last_event_run_id TEXT,
        last_event_at TIMESTAMPTZ NOT NULL,
        created_at TIMESTAMPTZ NOT NULL,
        updated_at TIMESTAMPTZ NOT NULL,
        state_changed_at TIMESTAMPTZ NOT NULL,
        version BIGINT NOT NULL DEFAULT 1
    )",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_migration_records_active
        ON migration_records(workspace_id) WHERE active",
    "CREATE TABLE IF NOT EXISTS plan_keys (
        workspace_id TEXT PRIMARY KEY REFERENCES workspaces(id) ON DELETE CASCADE,
        key BYTEA NOT NULL,
        created_at TIMESTAMPTZ NOT NULL
    )",
    "CREATE TABLE IF NOT EXISTS client_sightings (
        workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
        db_user TEXT NOT NULL,
        client TEXT NOT NULL DEFAULT '',
        last_seen TIMESTAMPTZ NOT NULL,
        PRIMARY KEY (workspace_id, db_user, client)
    )",
];

/// Create the side tables SQLite lacks, in the migration transaction after the numbered
/// migrations (design 0010, 5.1).
pub(super) fn create_sqlite(tx: &Connection) -> Result<()> {
    tx.execute_batch(SQLITE_DDL)
        .context("Failed to create oxid's side tables")
}

/// Create the side tables PostgreSQL lacks in `schema`, in `migrate_locked`'s transaction
/// before the write functions are installed (design 0010, 5.1). The transaction's search path
/// is `schema`.
#[cfg(feature = "postgres")]
pub(super) async fn create_postgres(tx: &mut sqlx::PgConnection, _schema: &str) -> Result<()> {
    for sql in POSTGRES_DDL {
        sqlx::query(sql)
            .execute(&mut *tx)
            .await
            .context("Failed to create oxid's side tables")?;
    }
    Ok(())
}

/// SQLite's commit guard (design 0010, 5.3), called inside each state write's transaction next
/// to its fence: refuses a write while the workspace's record is `hand_back_pending` or
/// `source_written` and `holder`'s locks were taken after it moved there (or it holds none).
/// The run is `run_id`, or else the holder's single running run; a run that cannot be told is
/// refused. Journal clears are always allowed, so the clear paths do not call it.
pub(super) fn sqlite_guard(
    tx: &Connection,
    workspace_id: &str,
    run_id: Option<&str>,
    holder: &str,
) -> Result<()> {
    let record = no_table_is_none(
        tx.prepare_cached(
            "SELECT id, state, state_changed_at FROM migration_records
             WHERE workspace_id = ?1 AND active = 1 AND state IN (?2, ?3)",
        )
        .and_then(|mut s| {
            s.query_row(params![workspace_id, GUARDED[0], GUARDED[1]], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })
            .optional()
        }),
    )?;
    let Some((id, state, changed_at)) = record else {
        return Ok(());
    };
    // A run id that names no run of the workspace, like an unknown run, gets no exemption and
    // is refused: the guard fails closed.
    let operation: Option<String> = match run_id {
        Some(run) => tx
            .query_row(
                "SELECT operation FROM runs WHERE id = ?1 AND workspace_id = ?2",
                params![run, workspace_id],
                |r| r.get(0),
            )
            .optional()?,
        None => {
            let mut stmt = tx.prepare_cached(
                "SELECT operation FROM runs
                 WHERE workspace_id = ?1 AND holder = ?2 AND status = ?3 LIMIT 2",
            )?;
            let ops = stmt
                .query_map(params![workspace_id, holder, run_status::RUNNING], |r| {
                    r.get(0)
                })?
                .collect::<rusqlite::Result<Vec<String>>>()?;
            match <[String; 1]>::try_from(ops) {
                Ok([op]) => Some(op),
                Err(_) => None,
            }
        }
    };
    if let Some(op) = operation.as_deref() {
        if GUARD_EXEMPT.contains(&op)
            || (state == "source_written" && GUARD_EXEMPT_SOURCE_WRITTEN.contains(&op))
        {
            return Ok(());
        }
        let earliest: Option<String> = tx.query_row(
            "SELECT min(locked_at) FROM resource_locks
             WHERE workspace_id = ?1 AND locked_by = ?2
               AND (expires_at IS NULL OR expires_at >= ?3)",
            params![workspace_id, holder, SqliteBackend::now()],
            |r| r.get(0),
        )?;
        // Both times are this process's or another's clock (SqliteBackend::now): a file shared
        // between machines with skewed clocks can misorder them (design 0010, 5.3).
        if let (Some(locked), Some(changed)) = (earliest.as_deref().and_then(ts), ts(&changed_at)) {
            if locked <= changed {
                return Ok(());
            }
        }
    }
    let ends = match state.as_str() {
        "hand_back_pending" => "`oxid sync` after the export is pushed ends it",
        _ => {
            "`oxid migration reconfirm` (or `reconfirm -adopt-source`), `oxid migration \
             handback`, or `oxid migration retire` when the source is gone or unreadable ends it"
        }
    };
    let name: String = tx
        .query_row(
            "SELECT name FROM workspaces WHERE id = ?1",
            params![workspace_id],
            |r| r.get(0),
        )
        .optional()?
        .unwrap_or_else(|| workspace_id.to_string());
    Err(Refused::with_details(
        "migration_in_progress",
        format!(
            "Workspace {name} is in {state} (migration {id}): writes that began after \
             {changed_at} are refused; {ends}. Nothing was written."
        ),
        serde_json::json!({ "migration": id, "state": state, "since": changed_at }),
    ))
}

/// An RFC 3339 time (as both backends store and show them), or none when it is not one.
fn ts(s: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s)
        .ok()
        .map(|t| t.with_timezone(&Utc))
}

/// A read of a side table a 0.11.4 writer has not made yet (a file only older oxids opened):
/// nothing stored.
fn no_table_is_none<T>(r: rusqlite::Result<Option<T>>) -> Result<Option<T>> {
    match r {
        Err(rusqlite::Error::SqliteFailure(_, Some(m))) if m.starts_with("no such table") => {
            Ok(None)
        }
        r => Ok(r?),
    }
}

/// `record_changed`: the stored record is not the one the caller read.
fn record_changed(workspace_id: &str, expected: Option<i64>, found: Option<i64>) -> anyhow::Error {
    Refused::with_details(
        "record_changed",
        format!(
            "The migration record of workspace {workspace_id} changed meanwhile (expected \
             version {expected:?}, found {found:?}); run the command again."
        ),
        serde_json::json!({ "expected": expected, "found": found }),
    )
}

/// `migration_precondition` `transition`: the record may not move from `from` to `to`.
fn transition_refused(from: &str, to: &str) -> anyhow::Error {
    Refused::with_details(
        "migration_precondition",
        format!("A migration record may not move from {from} to {to}."),
        serde_json::json!({ "precondition": "transition", "from": from, "to": to }),
    )
}

/// A stored state as a [`MigrationState`].
fn parse_state(s: &str) -> Result<MigrationState> {
    serde_json::from_value(serde_json::Value::String(s.to_string()))
        .with_context(|| format!("unknown migration record state {s:?}"))
}

/// Whether a record whose stored state is `from` may be put with state `to`: a put that keeps
/// the state always may.
fn check_edge(from: &str, to: &str) -> Result<()> {
    if from == to || allowed(parse_state(from)?, parse_state(to)?) {
        return Ok(());
    }
    Err(transition_refused(from, to))
}

/// A record stays active until it ends: `aborted`, `source_owned` or `retired`.
fn active_in(state: MigrationState) -> bool {
    !matches!(
        state,
        MigrationState::Aborted | MigrationState::SourceOwned | MigrationState::Retired
    )
}

/// What both backends check before a put: a new record starts `assessed` (the only edge out of
/// none, design 0010, 5.2), and `active` is what the state says.
fn check_put(row: &MigrationRecordRow, expected: Option<i64>) -> Result<()> {
    let state = parse_state(&row.state)?;
    if expected.is_none() && state != MigrationState::Assessed {
        return Err(transition_refused("none", &row.state));
    }
    anyhow::ensure!(
        row.active == active_in(state),
        "a migration record in {} is {}active, not {}active",
        row.state,
        if active_in(state) { "" } else { "in" },
        if row.active { "" } else { "in" },
    );
    Ok(())
}

const RECORD_COLUMNS: &str = "id, workspace_id, state, active, source_json, attestation_json,
    verify_json, last_event_run_id, last_event_at, created_at, updated_at, state_changed_at,
    version";

fn record_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<MigrationRecordRow> {
    Ok(MigrationRecordRow {
        id: r.get(0)?,
        workspace_id: r.get(1)?,
        state: r.get(2)?,
        active: r.get(3)?,
        source_json: r.get(4)?,
        attestation_json: r.get(5)?,
        verify_json: r.get(6)?,
        last_event_run_id: r.get(7)?,
        last_event_at: r.get(8)?,
        created_at: r.get(9)?,
        updated_at: r.get(10)?,
        state_changed_at: r.get(11)?,
        version: r.get(12)?,
    })
}

/// SQLite's put (the compare and set PostgreSQL's `oxid_put_migration_record` does on the
/// server). Every put is an event: `updated_at` and `last_event_at` are now, `state_changed_at`
/// only when the state changes, and `created_at` the insert's.
fn put_sqlite(
    conn: &mut Connection,
    row: &MigrationRecordRow,
    expected: Option<i64>,
) -> Result<i64> {
    check_put(row, expected)?;
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let now = SqliteBackend::now();
    let stored: Option<(String, i64)> = tx
        .query_row(
            "SELECT state, version FROM migration_records WHERE id = ?1 AND workspace_id = ?2",
            params![row.id, row.workspace_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let version = match (expected, stored) {
        (None, None) => {
            let inserted = tx.execute(
                &format!(
                    "INSERT INTO migration_records ({RECORD_COLUMNS})
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?9, ?9, ?9, 1)"
                ),
                params![
                    row.id,
                    row.workspace_id,
                    row.state,
                    row.active,
                    row.source_json,
                    row.attestation_json,
                    row.verify_json,
                    row.last_event_run_id,
                    now,
                ],
            );
            match inserted {
                // Another record of that id, or another active one in the workspace (two
                // `assess` runs at once): the caller reads the one stored.
                Err(rusqlite::Error::SqliteFailure(e, _))
                    if e.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_PRIMARYKEY
                        || e.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE =>
                {
                    return Err(record_changed(&row.workspace_id, None, None));
                }
                r => r?,
            };
            1
        }
        (Some(expected), Some((state, found))) if found == expected => {
            check_edge(&state, &row.state)?;
            let updated = tx.execute(
                "UPDATE migration_records SET state = ?3, active = ?4, source_json = ?5,
                    attestation_json = ?6, verify_json = ?7, last_event_run_id = ?8,
                    last_event_at = ?9, updated_at = ?9,
                    state_changed_at = CASE WHEN state = ?3 THEN state_changed_at ELSE ?9 END,
                    version = version + 1
                 WHERE id = ?1 AND version = ?2",
                params![
                    row.id,
                    expected,
                    row.state,
                    row.active,
                    row.source_json,
                    row.attestation_json,
                    row.verify_json,
                    row.last_event_run_id,
                    now,
                ],
            );
            match updated {
                Err(rusqlite::Error::SqliteFailure(e, _))
                    if e.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE =>
                {
                    return Err(record_changed(&row.workspace_id, Some(expected), None));
                }
                r => r?,
            };
            expected + 1
        }
        (expected, stored) => {
            return Err(record_changed(
                &row.workspace_id,
                expected,
                stored.map(|s| s.1),
            ))
        }
    };
    tx.commit()?;
    Ok(version)
}

/// The SQL condition of an encryption event run (design 0010, 12.1): a `plan` run whose
/// provenance details (the `provenance_json` column) have an `encryption_event` with a `kind`
/// and no `status` other than succeeded, or a disable run.
const ENCRYPTION_EVENT_SQLITE: &str = "workspace_id = ?1 AND status = ?2 AND (
    (operation = ?3 AND json_valid(provenance_json)
        AND json_type(provenance_json, '$.encryption_event.kind') = 'text'
        AND coalesce(json_extract(provenance_json, '$.encryption_event.status'), ?2) = ?2)
    OR operation IN (?4, ?5))";

/// The event of a run found by the encryption event query (which a `plan` run passes only with
/// a `kind`).
fn encryption_event(
    run_id: String,
    at: String,
    operation: &str,
    provenance: Option<&str>,
) -> Result<EncryptionEvent> {
    let p: serde_json::Value = provenance
        .and_then(|p| serde_json::from_str(p).ok())
        .unwrap_or_default();
    let event = &p["encryption_event"];
    let text = |v: &serde_json::Value| v.as_str().map(str::to_string);
    match operation {
        PLAN_OPERATION => Ok(EncryptionEvent {
            kind: text(&event["kind"])
                .with_context(|| format!("encryption event run {run_id} names no kind"))?,
            kid: text(&event["kid"]),
            run_id,
            at,
        }),
        _ => Ok(EncryptionEvent {
            kind: operation.to_string(),
            kid: text(&p["kid"]),
            run_id,
            at,
        }),
    }
}

/// The JSON path of a top-level key of `provenance_json` (keys are oxid's own names).
fn sqlite_key_path(key: &str) -> Result<String> {
    anyhow::ensure!(
        !key.is_empty() && !key.contains(['"', '\\']),
        "provenance key {key:?} cannot be looked up"
    );
    Ok(format!("$.\"{key}\""))
}

impl SqliteBackend {
    pub(super) async fn side_migration_record(
        &self,
        workspace_id: &str,
    ) -> Result<Option<MigrationRecordRow>> {
        let ws = workspace_id.to_string();
        self.call(move |conn| {
            no_table_is_none(
                conn.query_row(
                    &format!(
                        "SELECT {RECORD_COLUMNS} FROM migration_records
                         WHERE workspace_id = ?1 AND active = 1"
                    ),
                    params![ws],
                    record_from_row,
                )
                .optional(),
            )
        })
        .await
    }

    pub(super) async fn side_put_migration_record(
        &self,
        row: &MigrationRecordRow,
        expected_version: Option<i64>,
    ) -> Result<i64> {
        let row = row.clone();
        self.call(move |conn| put_sqlite(conn, &row, expected_version))
            .await
    }

    pub(super) async fn side_recent_runners(
        &self,
        workspace_id: &str,
        since_secs: u64,
    ) -> Result<Vec<RunnerSeen>> {
        let ws = workspace_id.to_string();
        let since = since_cutoff(since_secs)?;
        self.call(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT oxid_version, hostname, max(holder), max(started_at), count(*)
                 FROM runs WHERE workspace_id = ?1 AND started_at >= ?2
                 GROUP BY oxid_version, hostname ORDER BY max(started_at) DESC",
            )?;
            let rows = stmt
                .query_map(params![ws, since], |r| {
                    Ok(RunnerSeen {
                        oxid_version: r.get(0)?,
                        hostname: r.get(1)?,
                        holder: r.get(2)?,
                        last_started_at: r.get(3)?,
                        runs: r.get(4)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .await
    }

    pub(super) async fn side_older_client_seen(
        &self,
        _workspace_id: &str,
        _since_secs: u64,
    ) -> Result<Vec<ClientSighting>> {
        Ok(Vec::new())
    }

    pub(super) async fn side_provenance_runs(
        &self,
        workspace_id: &str,
        key: &str,
        limit: usize,
    ) -> Result<Vec<(RunRecord, serde_json::Value)>> {
        let (ws, key, path) = (
            workspace_id.to_string(),
            key.to_string(),
            sqlite_key_path(key)?,
        );
        self.call(move |conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {RUN_COLUMNS}, provenance_json FROM runs
                 WHERE workspace_id = ?1 AND json_valid(provenance_json)
                   AND json_type(provenance_json, ?2) IS NOT NULL
                 ORDER BY rowid DESC LIMIT ?3"
            ))?;
            // The column after RUN_COLUMNS.
            let entry = RUN_COLUMNS.split(',').count();
            let rows = stmt
                .query_map(params![ws, path, limit as i64], |r| {
                    Ok((run_from_row(r)?, r.get::<_, String>(entry)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            rows.into_iter()
                .map(|(run, p)| {
                    let mut p: serde_json::Value = serde_json::from_str(&p)?;
                    Ok((run, p[&key].take()))
                })
                .collect()
        })
        .await
    }

    pub(super) async fn side_plan_key(&self, _workspace_id: &str) -> Result<Option<Vec<u8>>> {
        Ok(None)
    }

    pub(super) async fn side_all_pending_ops(&self, workspace_id: &str) -> Result<Vec<PendingOp>> {
        let ws = workspace_id.to_string();
        let mut rows = self
            .call(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, workspace_id, run_id, address, action, planned_json, created_at
                     FROM pending_ops WHERE workspace_id = ?1 ORDER BY address, created_at",
                )?;
                let rows = stmt
                    .query_map(params![ws], pending_op_from_row)?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok(rows)
            })
            .await?;
        keys::open_ops(self, workspace_id, &mut rows).await?;
        Ok(rows)
    }

    pub(super) async fn side_locks_of(&self, workspace_id: &str) -> Result<Vec<Lock>> {
        let ws = workspace_id.to_string();
        self.call(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT resource_address, workspace_id, locked_at, locked_by, lock_id, operation,
                        expires_at, info
                 FROM resource_locks
                 WHERE workspace_id = ?1 AND (expires_at IS NULL OR expires_at >= ?2)
                 ORDER BY locked_by, resource_address",
            )?;
            let rows = stmt
                .query_map(params![ws, Self::now()], |r| {
                    Ok(Lock {
                        resource_address: r.get(0)?,
                        workspace_id: r.get(1)?,
                        locked_at: r.get(2)?,
                        locked_by: r.get(3)?,
                        lock_id: r.get(4)?,
                        operation: r.get(5)?,
                        expires_at: r.get(6)?,
                        info: r.get(7)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .await
    }

    pub(super) async fn side_latest_encryption_event(
        &self,
        workspace_id: &str,
    ) -> Result<Option<EncryptionEvent>> {
        let ws = workspace_id.to_string();
        self.call(move |conn| {
            let found = conn
                .query_row(
                    &format!(
                        "SELECT id, started_at, operation, provenance_json FROM runs
                         WHERE {ENCRYPTION_EVENT_SQLITE} ORDER BY rowid DESC LIMIT 1"
                    ),
                    params![
                        ws,
                        run_status::SUCCEEDED,
                        PLAN_OPERATION,
                        DISABLE_OPERATIONS[0],
                        DISABLE_OPERATIONS[1]
                    ],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, Option<String>>(3)?,
                        ))
                    },
                )
                .optional()?;
            found
                .map(|(id, at, op, p)| encryption_event(id, at, &op, p.as_deref()))
                .transpose()
        })
        .await
    }
}

/// The client-clock start of the last `since_secs` (SQLite stamps runs with its clients'
/// clocks), as stored: RFC 3339.
fn since_cutoff(since_secs: u64) -> Result<String> {
    let secs = i64::try_from(since_secs).context("time window out of range")?;
    let since = chrono::Duration::try_seconds(secs).context("time window out of range")?;
    Ok((Utc::now() - since).to_rfc3339())
}

// ─── PostgreSQL ─────────────────────────────────────────────────────────────

/// A record's JSON as `oxid_migration_record` returns it and `oxid_put_migration_record`
/// takes it: `to_jsonb` of the row, so its JSON columns are JSON, not text.
#[cfg(feature = "postgres")]
fn record_to_jsonb(row: &MigrationRecordRow) -> Result<serde_json::Value> {
    let json = |s: &str| serde_json::from_str::<serde_json::Value>(s);
    let optional = |s: &Option<String>| s.as_deref().map(json).transpose();
    let mut v = serde_json::to_value(row)?;
    v["source_json"] = json(&row.source_json).context("the record's source_json")?;
    v["attestation_json"] = optional(&row.attestation_json)
        .context("the record's attestation_json")?
        .into();
    v["verify_json"] = optional(&row.verify_json)
        .context("the record's verify_json")?
        .into();
    Ok(v)
}

/// [`record_to_jsonb`]'s inverse; times as RFC 3339, as every PostgreSQL read shows them.
#[cfg(feature = "postgres")]
fn record_from_jsonb(mut v: serde_json::Value) -> Result<MigrationRecordRow> {
    anyhow::ensure!(
        v.is_object(),
        "oxid_migration_record returned a malformed record"
    );
    for col in ["source_json", "attestation_json", "verify_json"] {
        v[col] = match v[col].take() {
            serde_json::Value::Null => serde_json::Value::Null,
            j => j.to_string().into(),
        };
    }
    for col in [
        "last_event_at",
        "created_at",
        "updated_at",
        "state_changed_at",
    ] {
        let t = v[col].as_str().and_then(ts);
        if let Some(t) = t {
            v[col] = t.to_rfc3339().into();
        }
    }
    serde_json::from_value(v).context("oxid_migration_record returned a malformed record")
}

/// The SQLSTATE of a database error in `e`, if it is one.
#[cfg(feature = "postgres")]
fn sqlstate(e: &sqlx::Error) -> Option<String> {
    e.as_database_error()?.code().map(|c| c.into_owned())
}

/// An undefined table or function (42P01, 42883), which may be the side table or function
/// itself or something a function body uses: [`PostgresBackend::side_absent`] tells which.
#[cfg(feature = "postgres")]
fn is_undefined(e: &sqlx::Error) -> bool {
    matches!(sqlstate(e).as_deref(), Some("42P01" | "42883"))
}

/// The signature of the sightings read S2's version 4 functions provide (design 0010, 5.5):
/// SECURITY DEFINER after `setup-roles`, since `client_sightings` is private then.
#[cfg(feature = "postgres")]
const OLDER_CLIENT_SEEN: &str = "oxid_older_client_seen(text, double precision)";

/// What a side-table write function's refusal means: `OXW11` the record changed, `OXW12` a
/// disallowed edge (detail `{from, to}`), a unique violation a second active record, a missing
/// function a database whose functions predate 0.11.4.
#[cfg(feature = "postgres")]
fn pg_side_error(e: sqlx::Error, workspace_id: &str, expected: Option<i64>) -> anyhow::Error {
    let Some(db) = e.as_database_error() else {
        return e.into();
    };
    let detail: serde_json::Value = db
        .try_downcast_ref::<sqlx::postgres::PgDatabaseError>()
        .and_then(|p| p.detail())
        .and_then(|d| serde_json::from_str(d).ok())
        .unwrap_or_default();
    match db.code().as_deref() {
        Some("OXW11" | "23505") => record_changed(workspace_id, expected, detail["found"].as_i64()),
        Some("OXW12") => transition_refused(
            detail["from"].as_str().unwrap_or("?"),
            detail["to"].as_str().unwrap_or("?"),
        ),
        Some("42883") => Refused::error(
            "migration_required",
            "The state database's write functions predate this oxid: run `oxid state migrate` \
             once with this oxid, as the owner of oxid's tables (docs/postgresql.md, Upgrading). \
             Nothing was changed.",
        ),
        Some("OXW01" | "42501") => Refused::error(
            "write_not_permitted",
            format!(
                "{}. An administrator grants a scope with `oxid state grant-writer`.",
                db.message()
            ),
        ),
        _ => e.into(),
    }
}

#[cfg(feature = "postgres")]
fn pg_ts(row: &sqlx::postgres::PgRow, col: &str) -> Result<String> {
    use sqlx::Row;
    Ok(row.try_get::<DateTime<Utc>, _>(col)?.to_rfc3339())
}

#[cfg(feature = "postgres")]
impl PostgresBackend {
    pub(super) async fn side_migration_record(
        &self,
        workspace_id: &str,
    ) -> Result<Option<MigrationRecordRow>> {
        let read = sqlx::query_scalar::<_, Option<serde_json::Value>>(&format!(
            "SELECT {}($1)",
            self.function("oxid_migration_record")
        ))
        .bind(workspace_id)
        .fetch_one(&self.pool)
        .await;
        match read {
            Ok(v) => v.map(record_from_jsonb).transpose(),
            Err(e)
                if is_undefined(&e)
                    && self
                        .side_absent("oxid_migration_record(text)", "migration_records")
                        .await? =>
            {
                Ok(None)
            }
            // No EXECUTE (a login granted SELECT on oxid's tables after the version 4 install
            // ran its grants): the record has no secret, so a login that may SELECT the table
            // reads it there, as the INVOKER function would.
            Err(e) if sqlstate(&e).as_deref() == Some("42501") => {
                // Only a refused EXECUTE on the function itself; a refusal from inside it (on
                // the table) is the login's, and stays an error.
                let on_function = e.as_database_error().is_some_and(|d| {
                    d.message()
                        .contains("permission denied for function oxid_migration_record")
                });
                if on_function {
                    return self.side_record_by_select(workspace_id).await.context(
                        "This database login may not run oxid_migration_record, and reading \
                         migration_records directly failed",
                    );
                }
                Err(e).context(format!(
                    "This database login may not read the migration record: it needs EXECUTE on \
                 {} (and SELECT on {}.migration_records before `oxid state setup-roles`), \
                 granted as on resources. Before setup-roles, `oxid state migrate` with this oxid, \
                 run by the owner of oxid's tables, copies them; after it, `oxid state \
                 grant-writer` does",
                    self.function("oxid_migration_record(text)"),
                    self.schema
                ))
            }
            Err(e) => Err(e).context("Failed to read the workspace's migration record"),
        }
    }

    /// The active record read from `migration_records` directly (the caller's SELECT).
    async fn side_record_by_select(
        &self,
        workspace_id: &str,
    ) -> Result<Option<MigrationRecordRow>> {
        let read = sqlx::query_scalar::<_, Option<serde_json::Value>>(&format!(
            "SELECT to_jsonb(m) FROM {}.migration_records m WHERE m.workspace_id = $1 AND m.active",
            self.schema
        ))
        .bind(workspace_id)
        .fetch_optional(&self.pool)
        .await?;
        read.flatten().map(record_from_jsonb).transpose()
    }

    /// Whether `function` (a signature) or `table` is missing from oxid's schema: a database no
    /// 0.11.4 writer opened, which stores nothing (design 0010, 4.4).
    async fn side_absent(&self, function: &str, table: &str) -> Result<bool> {
        sqlx::query_scalar("SELECT to_regprocedure($1) IS NULL OR to_regclass($2) IS NULL")
            .bind(self.function(function))
            .bind(format!("{}.{table}", self.schema))
            .fetch_one(&self.pool)
            .await
            .context("Failed to look up oxid's side tables")
    }

    pub(super) async fn side_put_migration_record(
        &self,
        row: &MigrationRecordRow,
        expected_version: Option<i64>,
    ) -> Result<i64> {
        check_put(row, expected_version)?;
        sqlx::query_scalar::<_, i64>(&format!(
            "SELECT {}($1, $2, $3)",
            self.function("oxid_put_migration_record")
        ))
        .bind(&row.workspace_id)
        .bind(record_to_jsonb(row)?)
        .bind(expected_version)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| pg_side_error(e, &row.workspace_id, expected_version))
    }

    pub(super) async fn side_recent_runners(
        &self,
        workspace_id: &str,
        since_secs: u64,
    ) -> Result<Vec<RunnerSeen>> {
        let rows = sqlx::query(
            "SELECT oxid_version, hostname, max(holder) AS holder,
                    max(started_at) AS last_started_at, count(*) AS runs
             FROM runs
             WHERE workspace_id = $1
               AND started_at >= clock_timestamp() - make_interval(secs => $2)
             GROUP BY oxid_version, hostname ORDER BY max(started_at) DESC",
        )
        .bind(workspace_id)
        .bind(since_secs as f64)
        .fetch_all(&self.pool)
        .await
        .context("Failed to read the workspace's recent runners")?;
        rows.iter()
            .map(|r| {
                use sqlx::Row;
                Ok(RunnerSeen {
                    oxid_version: r.try_get("oxid_version")?,
                    hostname: r.try_get("hostname")?,
                    holder: r.try_get("holder")?,
                    last_started_at: pg_ts(r, "last_started_at")?,
                    runs: r.try_get("runs")?,
                })
            })
            .collect()
    }

    pub(super) async fn side_older_client_seen(
        &self,
        workspace_id: &str,
        since_secs: u64,
    ) -> Result<Vec<ClientSighting>> {
        let function = OLDER_CLIENT_SEEN.split('(').next().unwrap_or_default();
        let rows = sqlx::query(&format!(
            "SELECT db_user, client, last_seen FROM {}($1, $2)
             ORDER BY last_seen DESC, db_user, client",
            self.function(function)
        ))
        .bind(workspace_id)
        .bind(since_secs as f64)
        .fetch_all(&self.pool)
        .await;
        let rows = match rows {
            Err(e)
                if is_undefined(&e)
                    && self
                        .side_absent(OLDER_CLIENT_SEEN, "client_sightings")
                        .await? =>
            {
                return Ok(Vec::new())
            }
            r => r.context("Failed to read older oxid clients' sightings")?,
        };
        rows.iter()
            .map(|r| {
                use sqlx::Row;
                let client: String = r.try_get("client")?;
                Ok(ClientSighting {
                    db_user: r.try_get("db_user")?,
                    client: (!client.is_empty()).then_some(client),
                    last_seen: pg_ts(r, "last_seen")?,
                })
            })
            .collect()
    }

    pub(super) async fn side_provenance_runs(
        &self,
        workspace_id: &str,
        key: &str,
        limit: usize,
    ) -> Result<Vec<(RunRecord, serde_json::Value)>> {
        let rows = sqlx::query(
            "SELECT id, workspace_id, started_at, completed_at, status, operation,
                    resources_planned, resources_succeeded, resources_failed, error_message, holder,
                    agent_id, error_code, provenance_json -> $2 AS entry
             FROM runs WHERE workspace_id = $1 AND jsonb_exists(provenance_json, $2)
             ORDER BY started_at DESC LIMIT $3",
        )
        .bind(workspace_id)
        .bind(key)
        .bind(i64::try_from(limit).unwrap_or(i64::MAX))
        .fetch_all(&self.pool)
        .await
        .with_context(|| format!("Failed to read the workspace's runs with {key}"))?;
        rows.iter()
            .map(|r| {
                use sqlx::Row;
                Ok((super::postgres::run_from_row(r), r.try_get("entry")?))
            })
            .collect()
    }

    pub(super) async fn side_plan_key(&self, workspace_id: &str) -> Result<Option<Vec<u8>>> {
        // An existing key is read on any database; making one is a write (design 0010, 4.2),
        // so a read-only schema asks for none (and the function makes none in a read-only
        // transaction): refused only when none exists. The function makes the key itself, so
        // no key is ever a statement parameter. Planners make one (`may_write` is false
        // for them), so the server decides for logins.
        let access = super::backend::StateBackend::schema_access(self);
        let key = sqlx::query_scalar::<_, Option<Vec<u8>>>(&format!(
            "SELECT {}($1, $2)",
            self.function("oxid_plan_key")
        ))
        .bind(workspace_id)
        .bind(access == SchemaAccess::ReadWrite)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| pg_side_error(e, workspace_id, None))?;
        if key.is_none() {
            if let Err(e) = access.refuse_write() {
                // Name the write refused: the key, not the plan (an existing key is read).
                return Err(match e.downcast::<Refused>() {
                    Ok(mut r) => {
                        r.message = format!(
                            "This workspace has no plan key yet, and none can be made on a \
                             read-only database. {}",
                            r.message
                        );
                        r.into()
                    }
                    Err(e) => e,
                });
            }
            return Err(Refused::error(
                "write_not_permitted",
                "This workspace has no plan key yet, and this database login may not make one: \
                 a writer's `oxid plan -out` makes it once.",
            ));
        }
        Ok(key)
    }

    pub(super) async fn side_all_pending_ops(&self, workspace_id: &str) -> Result<Vec<PendingOp>> {
        let rows = sqlx::query(
            "SELECT id, workspace_id, run_id, address, action, planned_json, created_at
             FROM pending_ops WHERE workspace_id = $1 ORDER BY address, created_at",
        )
        .bind(workspace_id)
        .fetch_all(&self.pool)
        .await
        .context("Failed to read the workspace's journal")?;
        let mut rows: Vec<PendingOp> = rows
            .iter()
            .map(super::postgres::pending_op_from_row)
            .collect();
        keys::open_ops(self, workspace_id, &mut rows).await?;
        Ok(rows)
    }

    pub(super) async fn side_locks_of(&self, workspace_id: &str) -> Result<Vec<Lock>> {
        let rows = sqlx::query(
            "SELECT resource_address, workspace_id, locked_at, locked_by, lock_id, operation,
                    expires_at, info
             FROM resource_locks
             WHERE workspace_id = $1 AND (expires_at IS NULL OR expires_at >= clock_timestamp())
             ORDER BY locked_by, resource_address",
        )
        .bind(workspace_id)
        .fetch_all(&self.pool)
        .await
        .context("Failed to read the workspace's locks")?;
        rows.iter()
            .map(|r| {
                use sqlx::Row;
                Ok(Lock {
                    resource_address: r.try_get("resource_address")?,
                    workspace_id: r.try_get("workspace_id")?,
                    locked_at: pg_ts(r, "locked_at")?,
                    locked_by: r.try_get("locked_by")?,
                    lock_id: r.try_get("lock_id")?,
                    operation: r.try_get("operation")?,
                    expires_at: r
                        .try_get::<Option<DateTime<Utc>>, _>("expires_at")?
                        .map(|t| t.to_rfc3339()),
                    info: r.try_get("info")?,
                })
            })
            .collect()
    }

    pub(super) async fn side_latest_encryption_event(
        &self,
        workspace_id: &str,
    ) -> Result<Option<EncryptionEvent>> {
        let row = sqlx::query(
            "SELECT id, started_at, operation, provenance_json::text AS provenance FROM runs
             WHERE workspace_id = $1 AND status = $2 AND (
                (operation = $3
                    AND jsonb_typeof(provenance_json -> 'encryption_event' -> 'kind') = 'string'
                    AND coalesce(provenance_json -> 'encryption_event' ->> 'status', $2) = $2)
                OR operation IN ($4, $5))
             ORDER BY started_at DESC LIMIT 1",
        )
        .bind(workspace_id)
        .bind(run_status::SUCCEEDED)
        .bind(PLAN_OPERATION)
        .bind(DISABLE_OPERATIONS[0])
        .bind(DISABLE_OPERATIONS[1])
        .fetch_optional(&self.pool)
        .await
        .context("Failed to read the workspace's encryption events")?;
        row.map(|r| {
            use sqlx::Row;
            let operation: String = r.try_get("operation")?;
            let provenance: Option<String> = r.try_get("provenance")?;
            encryption_event(
                r.try_get("id")?,
                pg_ts(&r, "started_at")?,
                &operation,
                provenance.as_deref(),
            )
        })
        .transpose()
    }
}
