//! Versioned, additive schema migrations.
//!
//! Applied versions are recorded in `schema_migrations (version, applied_at)`, and are a set:
//! a version is pending when it is not there, whatever the highest one is (design 0008,
//! 22.11). Migrations only ever add (tables, columns, indexes, backfills) — never drop data.
//! A database holding a version this binary does not know is refused.

use std::collections::BTreeMap;

use anyhow::{Context, Result};
use rusqlite::{params, Connection, TransactionBehavior};

use super::error::{Refused, StateError};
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

/// SQLite migration 7: the intent journal (`pending_ops`) and the process that ran each run
/// (`runs.holder`, as it holds locks), to close out runs of dead processes.
const SQLITE_V7: &str = "
CREATE TABLE IF NOT EXISTS pending_ops (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    run_id TEXT,
    address TEXT NOT NULL,
    action TEXT NOT NULL,
    planned_json TEXT,
    created_at TEXT NOT NULL,
    FOREIGN KEY (workspace_id) REFERENCES workspaces(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_pending_ops_address ON pending_ops(workspace_id, address);
ALTER TABLE runs ADD COLUMN holder TEXT;
";

/// Migration 8 (both backends; PostgreSQL adds `IF NOT EXISTS`): the agent that ran each run,
/// why a failed or refused run stopped, and which history rows were masked when written
/// (all from 0.5.0 on; older rows have NULL).
pub const V8_SQL: &str = "
ALTER TABLE runs ADD COLUMN agent_id TEXT;
ALTER TABLE runs ADD COLUMN error_code TEXT;
ALTER TABLE resource_history ADD COLUMN stored_masked INTEGER
";

/// Migration 9 (both backends; PostgreSQL adds `IF NOT EXISTS`): `lifecycle { destroy = false }`
/// as last applied, kept per instance as OpenTofu keeps `skip_destroy` (0.7.1 on).
pub const V9_SQL: &str =
    "ALTER TABLE resources ADD COLUMN skip_destroy BOOLEAN NOT NULL DEFAULT FALSE";

/// SQLite migration 10: who or what started each run and the identities it used (design 0006,
/// 3.1; 0.9.0 on). Every column is nullable: older rows read NULL. `provenance_json` and
/// `cloud_identities` hold JSON text; `db_user` stays NULL on SQLite.
const SQLITE_V10: &str = "
ALTER TABLE runs ADD COLUMN invocation_id TEXT;
ALTER TABLE runs ADD COLUMN initiator_kind TEXT;
ALTER TABLE runs ADD COLUMN actor TEXT;
ALTER TABLE runs ADD COLUMN actor_source TEXT;
ALTER TABLE runs ADD COLUMN os_user TEXT;
ALTER TABLE runs ADD COLUMN hostname TEXT;
ALTER TABLE runs ADD COLUMN agent TEXT;
ALTER TABLE runs ADD COLUMN agent_session TEXT;
ALTER TABLE runs ADD COLUMN ci_system TEXT;
ALTER TABLE runs ADD COLUMN ci_run_url TEXT;
ALTER TABLE runs ADD COLUMN vcs_commit TEXT;
ALTER TABLE runs ADD COLUMN reason TEXT;
ALTER TABLE runs ADD COLUMN plan_sha256 TEXT;
ALTER TABLE runs ADD COLUMN trace_id TEXT;
ALTER TABLE runs ADD COLUMN oxid_version TEXT;
ALTER TABLE runs ADD COLUMN db_user TEXT;
ALTER TABLE runs ADD COLUMN provenance_json TEXT;
ALTER TABLE runs ADD COLUMN cloud_identities TEXT
";

/// Migration 11 (both backends; PostgreSQL adds `IF NOT EXISTS`): the configuration revision
/// that last wrote each row and that each run applied, and each workspace's revision pin
/// (design 0008, 21.3; 0.11.0 on). Older rows read NULL.
const SQLITE_V11: &str = "
ALTER TABLE resources ADD COLUMN config_commit TEXT;
ALTER TABLE resources ADD COLUMN config_dirty BOOLEAN;
ALTER TABLE resources ADD COLUMN config_tree TEXT;
ALTER TABLE resources ADD COLUMN config_worktree TEXT;
ALTER TABLE resources ADD COLUMN config_hash TEXT;
ALTER TABLE resources ADD COLUMN config_run_id TEXT;
ALTER TABLE runs ADD COLUMN config_commit TEXT;
ALTER TABLE runs ADD COLUMN config_dirty BOOLEAN;
ALTER TABLE runs ADD COLUMN config_tree TEXT;
ALTER TABLE runs ADD COLUMN config_worktree TEXT;
ALTER TABLE runs ADD COLUMN config_hash TEXT;
ALTER TABLE runs ADD COLUMN allow_stale BOOLEAN;
ALTER TABLE workspaces ADD COLUMN pin_commit TEXT;
ALTER TABLE workspaces ADD COLUMN pin_tree TEXT;
ALTER TABLE workspaces ADD COLUMN pin_advance BOOLEAN NOT NULL DEFAULT FALSE
";

/// SQLite migration 13 (design 0008, 22.10): the columns PostgreSQL fills with the database
/// login and a moved row's old address, so `oxid query` reads the same columns on both
/// backends. Always NULL on SQLite.
const SQLITE_V13: &str = "
ALTER TABLE resource_history ADD COLUMN db_user TEXT;
ALTER TABLE resource_history ADD COLUMN moved_from TEXT;
ALTER TABLE resource_locks ADD COLUMN db_role TEXT
";

/// Migration 12 (design 0008, 8.3; applied on open): each workspace's
/// data keys, wrapped by the key provider's key, with the mode the workspace is encrypted in;
/// at most one current (not retired) key per workspace. Outputs keep their cty type
/// (`output_type`, JSON). Dynamic values imported in Terraform
/// state's form are rewritten in oxid's (see `cty_wrappers_as_oxid`), in code.
pub const SQLITE_V12: &str = "
CREATE TABLE IF NOT EXISTS encryption_keys (
    workspace_id TEXT NOT NULL,
    kid TEXT NOT NULL,
    wrapped_dek BLOB NOT NULL,
    key_provider TEXT NOT NULL,
    provider_meta TEXT,
    mode TEXT NOT NULL,
    created_at TEXT NOT NULL,
    retired_at TEXT,
    PRIMARY KEY (workspace_id, kid),
    FOREIGN KEY (workspace_id) REFERENCES workspaces(id) ON DELETE CASCADE
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_encryption_keys_current
    ON encryption_keys(workspace_id) WHERE retired_at IS NULL;
ALTER TABLE resource_outputs ADD COLUMN output_type TEXT
";

/// Migration 12's code step: stored dynamic values in Terraform state's `{"value", "type"}`
/// form (0.10's `import tfstate`, `init` and `sync`) in oxid's form, as an import now stores
/// them. Returns each changed row's (id, new attributes JSON); `attrs` yields (id, JSON).
pub fn dynamic_rows_repaired(
    attrs: impl Iterator<Item = (String, String)>,
) -> Vec<(String, String)> {
    attrs
        .filter(|(_, j)| j.contains("\"type\"") && j.contains("\"value\""))
        .filter_map(|(id, j)| {
            let mut v: serde_json::Value = serde_json::from_str(&j).ok()?;
            let before = v.clone();
            crate::cty::json::cty_wrappers_as_oxid(&mut v);
            (v != before).then(|| (id, v.to_string()))
        })
        .collect()
}

/// Ordered SQLite migrations: (version, statements). Version 1 is the v0.4.x
/// baseline (all `IF NOT EXISTS`, so it is a no-op on existing v0.4.x databases).
pub const SQLITE_MIGRATIONS: &[(i64, &[&str])] = &[
    (1, &[schema::CREATE_TABLES_SQL, schema::CREATE_INDEXES_SQL]),
    (2, &[SQLITE_V2]),
    (3, &[SQLITE_V3]),
    (4, &[SQLITE_V4]),
    (5, &[V5_RUN_ACTION_WORDS]),
    (6, &[]), // sqlite_v6_marks
    (7, &[SQLITE_V7]),
    (8, &[V8_SQL]),
    (9, &[V9_SQL]),
    (10, &[SQLITE_V10]),
    (11, &[SQLITE_V11]),
    (12, &[SQLITE_V12]),
    (13, &[SQLITE_V13]),
];

/// Highest schema version this binary understands (same for both backends).
pub const LATEST_VERSION: i64 = 13;

/// Every table and column this oxid knows, on either backend, side tables included (design
/// 0010, 4.3): a column a newer oxid added reads NULL through `oxid query`, and a table it
/// added is empty there, until an oxid that knows how to redact it shows it.
#[rustfmt::skip]
pub const KNOWN_COLUMNS: &[(&str, &[&str])] = &[
    ("client_sightings", &["workspace_id", "db_user", "client", "last_seen"]),
    ("encryption_keys", &["workspace_id", "kid", "wrapped_dek", "key_provider", "provider_meta",
        "mode", "created_at", "retired_at"]),
    ("enforcement", &["id", "enabled", "owner_role", "writers_role", "enabled_at", "enabled_by"]),
    ("migration_records", &["id", "workspace_id", "state", "active", "source_json",
        "attestation_json", "verify_json", "last_event_run_id", "last_event_at", "created_at",
        "updated_at", "state_changed_at", "version"]),
    ("modules", &["id", "workspace_id", "name", "source", "version", "config_hash", "status",
        "last_plan_at", "last_apply_at"]),
    ("pending_ops", &["id", "workspace_id", "run_id", "address", "action", "planned_json",
        "created_at"]),
    ("plan_keys", &["workspace_id", "key", "created_at"]),
    ("providers", &["id", "workspace_id", "source", "version", "config_hash"]),
    ("resource_dependencies", &["resource_id", "depends_on_id", "dependency_type"]),
    ("resource_history", &["id", "workspace_id", "address", "action", "attributes_json", "run_id",
        "captured_at", "stored_masked", "db_user", "moved_from"]),
    ("resource_locks", &["resource_address", "workspace_id", "locked_at", "locked_by", "lock_id",
        "operation", "expires_at", "info", "db_role"]),
    ("resource_outputs", &["id", "workspace_id", "module_path", "output_name", "output_value",
        "sensitive", "output_type"]),
    ("resources", &["id", "workspace_id", "module_path", "resource_type", "resource_name",
        "resource_mode", "provider_source", "index_key", "address", "status", "attributes_json",
        "sensitive_attrs", "schema_version", "created_at", "updated_at", "version", "private",
        "skip_destroy", "config_commit", "config_dirty", "config_tree", "config_worktree",
        "config_hash", "config_run_id"]),
    ("run_resources", &["run_id", "resource_address", "action", "status", "started_at",
        "completed_at", "error_message", "diff_json"]),
    ("runs", &["id", "workspace_id", "started_at", "completed_at", "status", "operation",
        "resources_planned", "resources_succeeded", "resources_failed", "error_message", "holder",
        "agent_id", "error_code", "invocation_id", "initiator_kind", "actor", "actor_source",
        "os_user", "hostname", "agent", "agent_session", "ci_system", "ci_run_url", "vcs_commit",
        "reason", "plan_sha256", "trace_id", "oxid_version", "db_user", "provenance_json",
        "cloud_identities", "config_commit", "config_dirty", "config_tree", "config_worktree",
        "config_hash", "allow_stale"]),
    ("schema_migrations", &["version", "applied_at"]),
    ("schema_version", &["version", "applied_at", "description"]),
    ("workspaces", &["id", "name", "created_at", "updated_at", "lineage", "serial", "pin_commit",
        "pin_tree", "pin_advance"]),
    ("writer_scopes", &["id", "role_oid", "role_name", "workspace_glob", "module_prefix",
        "type_glob", "can_pin", "created_by", "created_at"]),
];

/// Whether this oxid knows `column` of `table` ([`KNOWN_COLUMNS`]).
pub fn known_column(table: &str, column: &str) -> bool {
    KNOWN_COLUMNS
        .iter()
        .any(|(t, columns)| *t == table && columns.contains(&column))
}

/// Whether this oxid knows `table` ([`KNOWN_COLUMNS`]).
pub fn known_table(table: &str) -> bool {
    KNOWN_COLUMNS.iter().any(|(t, _)| *t == table)
}

/// Every schema version this binary knows, in order (the same on both backends).
pub fn known_versions() -> Vec<i64> {
    SQLITE_MIGRATIONS.iter().map(|(v, _)| *v).collect()
}

/// Migration 6 (both backends, in code): marks `import tfstate`, `init` and `sync` saved as
/// Terraform's cty paths become oxid's (see `models::stored_marks`), and the history of those
/// resources is masked by them, as apply stores it.
fn sqlite_v6_marks(tx: &rusqlite::Transaction<'_>) -> Result<()> {
    let rows: Vec<(String, String, Option<String>, String)> = tx
        .prepare("SELECT workspace_id, address, attributes_json, sensitive_attrs FROM resources WHERE sensitive_attrs <> '[]'")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (ws, address, attributes, stored) in rows {
        if serde_json::from_str::<Vec<String>>(&stored).is_ok() {
            continue;
        }
        let marks = super::models::read_marks(&stored, attributes.as_deref().unwrap_or("{}"));
        tx.execute(
            "UPDATE resources SET sensitive_attrs = ?1 WHERE workspace_id = ?2 AND address = ?3",
            params![serde_json::to_string(&marks)?, ws, address],
        )?;
        let history: Vec<(String, String)> = tx
            .prepare(
                "SELECT id, attributes_json FROM resource_history
                 WHERE workspace_id = ?1 AND address = ?2 AND attributes_json IS NOT NULL",
            )?
            .query_map(params![ws, address], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        for (id, attrs) in history {
            let Ok(state) = serde_json::from_str(&attrs) else {
                continue;
            };
            let masked = crate::executor::engine::history_attributes(&state, &marks)?;
            tx.execute(
                "UPDATE resource_history SET attributes_json = ?1 WHERE id = ?2",
                params![masked, id],
            )?;
        }
    }
    Ok(())
}

/// What this oxid may do with the database it opened (design 0010, 4.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchemaAccess {
    ReadWrite,
    /// A newer oxid's migrations (`versions`) allow this one to read only: writing needs oxid
    /// `min_write` or later.
    ReadOnly {
        versions: Vec<i64>,
        min_write: String,
    },
}

impl SchemaAccess {
    /// Fails `schema_too_new` (mode `read_only`) when this oxid may only read the database:
    /// every state, lock, run and key write calls this first.
    pub fn refuse_write(&self) -> Result<()> {
        let Self::ReadOnly {
            versions,
            min_write,
        } = self
        else {
            return Ok(());
        };
        let list: Vec<String> = versions.iter().map(i64::to_string).collect();
        Err(Refused::with_details(
            "schema_too_new",
            format!(
                "The state database has schema version {}, written by oxid {min_write} or later, \
                 which this oxid ({}) may read but not write: upgrade oxid to {min_write} to \
                 change state.",
                list.join(", "),
                env!("CARGO_PKG_VERSION")
            ),
            serde_json::json!({"mode": "read_only", "versions": versions, "min_write": min_write}),
        ))
    }
}

/// A newer migration's row in `schema_version` (design 0010, 4.1): `description` holds this as
/// JSON.
#[derive(serde::Deserialize)]
struct Marker {
    oxid_compat: i64,
    min_read: String,
    min_write: String,
    #[serde(default)]
    note: Option<String>,
}

/// `major.minor.patch` of an oxid version; a pre-release or build suffix counts as its release.
fn release(version: &str) -> Option<(u64, u64, u64)> {
    let core = version.split(['-', '+']).next()?;
    let mut parts = core.split('.').map(|p| p.parse::<u64>().ok());
    let v = (parts.next()??, parts.next()??, parts.next()??);
    parts.next().is_none().then_some(v)
}

/// What this oxid may do with a database that applied `applied`, from the marker rows of
/// `schema_version` (`marks`: version to `description`): refused (`SchemaTooNew`) for any
/// version it does not know without a marker that lets it read.
pub fn ensure_known(
    applied: &[i64],
    marks: &BTreeMap<i64, Option<String>>,
) -> Result<SchemaAccess> {
    ensure_known_as(applied, marks, env!("CARGO_PKG_VERSION"))
}

/// [`ensure_known`] for an oxid of version `this`.
pub fn ensure_known_as(
    applied: &[i64],
    marks: &BTreeMap<i64, Option<String>>,
    this: &str,
) -> Result<SchemaAccess> {
    let known = known_versions();
    let ours = release(this).with_context(|| format!("oxid version {this} is not x.y.z"))?;
    let mut unknown: Vec<i64> = applied
        .iter()
        .copied()
        .filter(|v| !known.contains(v))
        .collect();
    unknown.sort_unstable();
    // A pre-release counts as its release to read, but writes only a schema whose min_write it
    // is past: a 0.11.5-rc.1 may lack what 0.11.5 writes.
    let pre_release = this.split('+').next().is_some_and(|v| v.contains('-'));
    let writes = |w: (u64, u64, u64)| ours > w || (ours == w && !pre_release);
    let mut blocked: Vec<(i64, String, (u64, u64, u64))> = Vec::new();
    // Highest first, so a refusal names the newest version, as before markers.
    for &version in unknown.iter().rev() {
        let description = marks.get(&version).cloned().flatten();
        let marker = description
            .as_deref()
            .and_then(|d| serde_json::from_str::<Marker>(d).ok())
            .filter(|m| m.oxid_compat == 1);
        let readable = marker.as_ref().and_then(|m| {
            let (read, write) = (release(&m.min_read)?, release(&m.min_write)?);
            (ours >= read).then_some((m.min_write.clone(), write))
        });
        let Some((text, write)) = readable else {
            let e = anyhow::Error::from(StateError::SchemaTooNew {
                found: version,
                supported: LATEST_VERSION,
            });
            return Err(match marker.and_then(|m| m.note) {
                Some(note) => e.context(format!(
                    "state database schema version {version} ({note}) is newer than this oxid \
                     reads; upgrade oxid"
                )),
                None => e,
            });
        };
        if !writes(write) {
            blocked.push((version, text, write));
        }
    }
    blocked.sort_unstable_by_key(|(v, _, _)| *v);
    Ok(match blocked.iter().max_by_key(|(_, _, w)| *w) {
        Some((_, text, _)) => SchemaAccess::ReadOnly {
            min_write: text.clone(),
            versions: blocked.iter().map(|(v, _, _)| *v).collect(),
        },
        None => SchemaAccess::ReadWrite,
    })
}

/// The marker rows of `schema_version` (design 0010, 4.1) of a SQLite database: none before
/// the table exists.
fn sqlite_marks(tx: &rusqlite::Transaction<'_>) -> Result<BTreeMap<i64, Option<String>>> {
    let exists: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_version')",
        [],
        |r| r.get(0),
    )?;
    if !exists {
        return Ok(BTreeMap::new());
    }
    Ok(tx
        .prepare("SELECT version, description FROM schema_version")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?)
}

/// Whether a database that applied `applied` holds a version this oxid does not know (a newer
/// oxid's): it then applies no migration and makes no table or view there.
pub fn is_newer(applied: &[i64]) -> bool {
    let known = known_versions();
    applied.iter().any(|v| !known.contains(v))
}

/// Apply pending SQLite migrations in one IMMEDIATE transaction (serializes
/// concurrent processes migrating the same file) and return their versions; `dry_run` only
/// reads them, in a read transaction (a read-only file will do).
pub fn migrate_sqlite(conn: &mut Connection, dry_run: bool) -> Result<Vec<i64>> {
    migrate_sqlite_access(conn, dry_run).map(|(pending, _)| pending)
}

/// [`migrate_sqlite`], with what this oxid may do with the database (design 0010, 4.2).
pub fn migrate_sqlite_access(
    conn: &mut Connection,
    dry_run: bool,
) -> Result<(Vec<i64>, SchemaAccess)> {
    // Read first: a dry run, and a newer oxid's database (no copy, table or migration of
    // this one's there), go no further.
    let (applied, marks) = {
        let tx = conn.transaction()?;
        let exists: bool = tx.query_row(
            "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_migrations')",
            [],
            |r| r.get(0),
        )?;
        match exists {
            true => (sqlite_applied(&tx)?, sqlite_marks(&tx)?),
            false => Default::default(),
        }
    };
    let access = ensure_known(&applied, &marks)?;
    if is_newer(&applied) {
        return Ok((Vec::new(), access));
    }
    if dry_run {
        return Ok((pending_versions(SQLITE_MIGRATIONS, &applied), access));
    }
    backup_before_upgrade(conn);
    let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
            version INTEGER PRIMARY KEY,
            applied_at TEXT NOT NULL
        )",
    )?;
    let applied = sqlite_applied(&tx)?;
    let access = ensure_known(&applied, &sqlite_marks(&tx)?)?;
    if is_newer(&applied) {
        // A newer oxid migrated it meanwhile.
        return Ok((Vec::new(), access));
    }
    let pending = pending_versions(SQLITE_MIGRATIONS, &applied);

    for (version, stmts) in SQLITE_MIGRATIONS
        .iter()
        .filter(|(v, _)| pending.contains(v))
    {
        for sql in *stmts {
            tx.execute_batch(sql)
                .with_context(|| format!("SQLite migration {version} failed"))?;
        }
        if *version == 6 {
            sqlite_v6_marks(&tx).context("SQLite migration 6 failed")?;
        }
        if *version == 12 {
            sqlite_v12_dynamic(&tx).context("SQLite migration 12 failed")?;
        }
        tx.execute(
            "INSERT INTO schema_migrations (version, applied_at) VALUES (?1, ?2)",
            params![version, chrono::Utc::now().to_rfc3339()],
        )?;
    }
    super::side_tables::create_sqlite(&tx)?;
    crate::executor::kill_at("migrate sqlite", "before-commit");
    tx.commit()?;
    crate::executor::kill_at("migrate sqlite", "committed");
    announce_upgrade(applied.iter().max().copied().unwrap_or(0), &pending);
    Ok((pending, access))
}

/// The first schema version only 0.11 and later open (migration 11, design 0008 21.10).
const FIRST_011_VERSION: i64 = 11;

/// Say once, on stderr, that an existing database was migrated: which
/// versions, and that older oxid releases can no longer open it.
pub fn announce_upgrade(current: i64, pending: &[i64]) {
    if pending.is_empty() || current == 0 {
        return; // current, or a new database
    }
    let older = match current < FIRST_011_VERSION && pending.iter().any(|v| *v >= FIRST_011_VERSION)
    {
        true => "; oxid 0.10 and older can no longer open it, so upgrade every runner",
        false => "",
    };
    let list: Vec<String> = pending.iter().map(i64::to_string).collect();
    eprintln!(
        "note: upgraded the state database from schema version {current} (migrations {} \
         applied){older}",
        list.join(", ")
    );
}

/// Before the first 0.11 migration of a SQLite file: a copy of it as it was, at
/// `<file>.pre-0.11` (owner-only), which 0.10 still opens. Best effort: a
/// failure is a warning, the migration goes on.
fn backup_before_upgrade(conn: &Connection) {
    let current: i64 = conn
        .query_row(
            "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
            [],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let Some(path) = conn.path().filter(|p| !p.is_empty()) else {
        return; // in memory
    };
    if current == 0 || current >= FIRST_011_VERSION {
        return;
    }
    let copy = format!("{path}.pre-0.11");
    remove_stale_backup_tmp(&copy);
    // A copy from an earlier attempt is kept. The new copy never goes through a symlink planted
    // at that path: it is linked into place, which fails on any existing name.
    if let Ok(m) = std::fs::symlink_metadata(&copy) {
        if !m.is_file() {
            eprintln!("warning: {copy} is not a regular file, so no copy was saved there");
        }
        return;
    }
    // Written under a name of its own, then linked into place only while no copy is there:
    // another process upgrading the same file at once keeps its copy, and only this one's
    // temporary file is ever removed. Created empty and owner-only first: VACUUM INTO fills
    // an empty file, and WAL pages not yet checkpointed are in the copy.
    let tmp = format!("{copy}.{}.tmp", uuid::Uuid::new_v4().simple());
    let made = crate::private_fs::open_append(std::path::Path::new(&tmp))
        .map_err(anyhow::Error::from)
        .and_then(|_| {
            conn.execute("VACUUM INTO ?1", [&tmp])
                .map_err(anyhow::Error::from)
        })
        .and_then(|_| {
            crate::executor::kill_at("migrate sqlite", "backup-copied");
            std::fs::hard_link(&tmp, &copy)
                .or_else(|e| match e.kind() {
                    std::io::ErrorKind::AlreadyExists => Err(e),
                    // shortcut: a file system without hard links gets a check, then a rename, which
                    // two upgrades at once can race (both copies are complete); fine for local disks.
                    _ if !std::path::Path::new(&copy).exists() => std::fs::rename(&tmp, &copy),
                    _ => Err(e),
                })
                .map_err(anyhow::Error::from)
        });
    let _ = std::fs::remove_file(&tmp);
    crate::executor::kill_at("migrate sqlite", "backup-saved");
    match made {
        Ok(_) => eprintln!("note: saved a copy of the state database before upgrading it: {copy}"),
        // Another process upgrading it at once saved one.
        Err(_) if std::path::Path::new(&copy).exists() => {}
        Err(e) => eprintln!(
            "warning: could not save a copy of the state database before upgrading it ({e:#})"
        ),
    }
}

/// Removes the temporary copies (`<copy>.<uuid>.tmp`) that an upgrade killed while copying left,
/// once an hour old: a live upgrade's is younger. Best effort.
fn remove_stale_backup_tmp(copy: &str) {
    let copy = std::path::Path::new(copy);
    let (Some(dir), Some(name)) = (copy.parent(), copy.file_name()) else {
        return;
    };
    let dir = if dir.as_os_str().is_empty() {
        std::path::Path::new(".")
    } else {
        dir
    };
    let prefix = format!("{}.", name.to_string_lossy());
    let hour = std::time::Duration::from_secs(3600);
    for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let file = entry.file_name().to_string_lossy().to_string();
        if !(file.starts_with(&prefix) && file.ends_with(".tmp")) {
            continue;
        }
        // A regular file only (never through a symlink), modified over an hour ago.
        let old = std::fs::symlink_metadata(entry.path())
            .ok()
            .filter(|m| m.is_file())
            .and_then(|m| m.modified().ok())
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|age| age > hour);
        if old {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

fn sqlite_v12_dynamic(tx: &rusqlite::Transaction<'_>) -> Result<()> {
    let rows: Vec<(String, String)> = tx
        .prepare("SELECT id, attributes_json FROM resources")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (id, attrs) in dynamic_rows_repaired(rows.into_iter()) {
        tx.execute(
            "UPDATE resources SET attributes_json = ?1 WHERE id = ?2",
            params![attrs, id],
        )?;
    }
    Ok(())
}

fn sqlite_applied(tx: &rusqlite::Transaction<'_>) -> Result<Vec<i64>> {
    Ok(tx
        .prepare("SELECT version FROM schema_migrations")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

/// The versions of `migrations` a database that applied `applied` has still to apply, in
/// order.
pub fn pending_versions(migrations: &[(i64, &[&str])], applied: &[i64]) -> Vec<i64> {
    migrations
        .iter()
        .map(|(v, _)| *v)
        .filter(|v| !applied.contains(v))
        .collect()
}
