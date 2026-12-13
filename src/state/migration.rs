//! Versioned, additive schema migrations.
//!
//! Applied versions are recorded in `schema_migrations (version, applied_at)`.
//! Migrations only ever add (tables, columns, indexes, backfills) — never drop data.
//! A database whose version is newer than this binary knows is refused.

use anyhow::{Context, Result};
use rusqlite::{params, Connection, TransactionBehavior};

use super::error::StateError;
use super::schema;

/// SQLite migration 2: optimistic-concurrency versions, workspace lineage/serial,
/// and an index for workspace-wide lock checks.
const SQLITE_V2: &str = "
ALTER TABLE resources ADD COLUMN version INTEGER NOT NULL DEFAULT 0;
ALTER TABLE workspaces ADD COLUMN lineage TEXT;
ALTER TABLE workspaces ADD COLUMN serial INTEGER NOT NULL DEFAULT 0;
UPDATE workspaces SET lineage =
    lower(hex(randomblob(4))) || '-' || lower(hex(randomblob(2))) || '-4' ||
    substr(lower(hex(randomblob(2))), 2) || '-' ||
    substr('89ab', 1 + (abs(random()) % 4), 1) || substr(lower(hex(randomblob(2))), 2) || '-' ||
    lower(hex(randomblob(6)))
  WHERE lineage IS NULL;
CREATE INDEX IF NOT EXISTS idx_resource_locks_workspace ON resource_locks(workspace_id);
";

/// SQLite migration 3: provider private data per instance. Before v3 oxid wrote 0 as the
/// schema version whatever the provider's was, so a 0 is unknown (NULL: taken as current);
/// non-zero values came from imported Terraform state and are real.
const SQLITE_V3: &str = "
ALTER TABLE resources ADD COLUMN private BLOB;
UPDATE resources SET schema_version = NULL WHERE schema_version = 0;
";

/// SQLite migration 4: rows imported from Terraform state by earlier versions move to the
/// addresses the configuration uses: `for_each` keys quoted (`x["a"]`, was `x[a]`) and data
/// sources prefixed with `data.`. Their history and locks move with them; a row whose new
/// address is already taken is left as it is.
const SQLITE_V4: &str = "
CREATE TEMP TABLE oxid_v4_moves AS
SELECT workspace_id, address AS old, new FROM (
    SELECT workspace_id, address,
        CASE WHEN resource_mode = 'data' AND substr(address, 1, 5) <> 'data.' THEN 'data.' ELSE '' END ||
        CASE WHEN index_key IS NOT NULL AND (index_key = '' OR index_key GLOB '*[^0-9]*')
                  AND address = resource_type || '.' || resource_name || '[' || index_key || ']'
             THEN resource_type || '.' || resource_name || '[\"' || index_key || '\"]'
             ELSE address END AS new
    FROM resources
) m
WHERE new <> address
  AND NOT EXISTS (SELECT 1 FROM resources r WHERE r.workspace_id = m.workspace_id AND r.address = m.new);
UPDATE resource_history SET address = f.new FROM oxid_v4_moves f
    WHERE f.workspace_id = resource_history.workspace_id AND f.old = resource_history.address;
UPDATE resource_locks SET resource_address = f.new FROM oxid_v4_moves f
    WHERE f.workspace_id = resource_locks.workspace_id AND f.old = resource_locks.resource_address;
UPDATE resources SET address = f.new FROM oxid_v4_moves f
    WHERE f.workspace_id = resources.workspace_id AND f.old = resources.address;
DROP TABLE oxid_v4_moves;
";

/// Migration 5 (both backends): `run_resources.action` written by earlier versions as plan
/// symbols becomes the words `resource_history.action` uses.
pub const V5_RUN_ACTION_WORDS: &str = "
UPDATE run_resources SET action = CASE action
    WHEN '+' THEN 'create' WHEN '~' THEN 'update' WHEN '-' THEN 'delete'
    WHEN '-/+' THEN 'replace' WHEN '<=' THEN 'read' END
WHERE action IN ('+', '~', '-', '-/+', '<=')
";

/// Ordered SQLite migrations: (version, statements). Version 1 is the v0.4.x
/// baseline (all `IF NOT EXISTS`, so it is a no-op on existing v0.4.x databases).
pub const SQLITE_MIGRATIONS: &[(i64, &[&str])] = &[
    (1, &[schema::CREATE_TABLES_SQL, schema::CREATE_INDEXES_SQL]),
    (2, &[SQLITE_V2]),
    (3, &[SQLITE_V3]),
    (4, &[SQLITE_V4]),
    (5, &[V5_RUN_ACTION_WORDS]),
];

/// Highest schema version this binary understands (same for both backends).
pub const LATEST_VERSION: i64 = 5;

/// Fail if the database was written by a newer oxid.
pub fn ensure_not_newer(found: i64) -> Result<()> {
    if found > LATEST_VERSION {
        return Err(StateError::SchemaTooNew {
            found,
            supported: LATEST_VERSION,
        }
        .into());
    }
    Ok(())
}

/// Apply pending SQLite migrations in one IMMEDIATE transaction (serializes
/// concurrent processes migrating the same file).
pub fn migrate_sqlite(conn: &mut Connection) -> Result<()> {
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
            version INTEGER PRIMARY KEY,
            applied_at TEXT NOT NULL
        )",
    )?;
    let current: i64 = tx.query_row(
        "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
        [],
        |r| r.get(0),
    )?;
    ensure_not_newer(current)?;

    for (version, stmts) in SQLITE_MIGRATIONS.iter().filter(|(v, _)| *v > current) {
        for sql in *stmts {
            tx.execute_batch(sql)
                .with_context(|| format!("SQLite migration {version} failed"))?;
        }
        tx.execute(
            "INSERT INTO schema_migrations (version, applied_at) VALUES (?1, ?2)",
            params![version, chrono::Utc::now().to_rfc3339()],
        )?;
    }
    tx.commit()?;
    Ok(())
}
