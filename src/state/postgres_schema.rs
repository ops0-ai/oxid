/// Postgres-native DDL for the oxid state database.
/// Uses JSONB for resource attributes, TIMESTAMPTZ for timestamps,
/// BOOLEAN for flags, and GIN indexes for JSON queryability.
///
/// This schema is used ONLY by the PostgreSQL backend. SQLite continues
/// to use the shared schema in `schema.rs`.
/// Frozen v0.4.x baseline (migration 1). Never edit; add to `PG_MIGRATIONS` instead.
pub const PG_SCHEMA_VERSION: i32 = 2;

pub const PG_CREATE_TABLES_SQL: &str = "
-- Schema version tracking
CREATE TABLE IF NOT EXISTS schema_version (
    version INTEGER PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL,
    description TEXT
);

-- Workspaces
CREATE TABLE IF NOT EXISTS workspaces (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

-- Providers used in workspaces
CREATE TABLE IF NOT EXISTS providers (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    source TEXT NOT NULL,
    version TEXT NOT NULL,
    config_hash TEXT,
    UNIQUE(workspace_id, source),
    FOREIGN KEY (workspace_id) REFERENCES workspaces(id) ON DELETE CASCADE
);

-- Resources: the core table for SQL-queryable infrastructure state
CREATE TABLE IF NOT EXISTS resources (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    module_path TEXT NOT NULL DEFAULT '',
    resource_type TEXT NOT NULL,
    resource_name TEXT NOT NULL,
    resource_mode TEXT NOT NULL DEFAULT 'managed',
    provider_source TEXT NOT NULL DEFAULT '',
    index_key TEXT,
    address TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'planned',
    attributes_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    sensitive_attrs JSONB NOT NULL DEFAULT '[]'::jsonb,
    schema_version INTEGER DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    UNIQUE(workspace_id, address),
    FOREIGN KEY (workspace_id) REFERENCES workspaces(id) ON DELETE CASCADE
);

-- Resource dependencies (DAG edges)
CREATE TABLE IF NOT EXISTS resource_dependencies (
    resource_id TEXT NOT NULL,
    depends_on_id TEXT NOT NULL,
    dependency_type TEXT NOT NULL DEFAULT 'explicit',
    PRIMARY KEY (resource_id, depends_on_id),
    FOREIGN KEY (resource_id) REFERENCES resources(id) ON DELETE CASCADE,
    FOREIGN KEY (depends_on_id) REFERENCES resources(id) ON DELETE CASCADE
);

-- Resource outputs
CREATE TABLE IF NOT EXISTS resource_outputs (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    module_path TEXT NOT NULL DEFAULT '',
    output_name TEXT NOT NULL,
    output_value TEXT NOT NULL,
    sensitive BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE(workspace_id, module_path, output_name),
    FOREIGN KEY (workspace_id) REFERENCES workspaces(id) ON DELETE CASCADE
);

-- Fine-grained resource locks
CREATE TABLE IF NOT EXISTS resource_locks (
    resource_address TEXT NOT NULL,
    workspace_id TEXT NOT NULL,
    locked_at TIMESTAMPTZ NOT NULL,
    locked_by TEXT NOT NULL,
    lock_id TEXT NOT NULL UNIQUE,
    operation TEXT NOT NULL,
    expires_at TIMESTAMPTZ,
    info TEXT,
    PRIMARY KEY (resource_address, workspace_id),
    FOREIGN KEY (workspace_id) REFERENCES workspaces(id) ON DELETE CASCADE
);

-- Execution runs
CREATE TABLE IF NOT EXISTS runs (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ,
    status TEXT NOT NULL DEFAULT 'running',
    operation TEXT NOT NULL,
    resources_planned INTEGER DEFAULT 0,
    resources_succeeded INTEGER DEFAULT 0,
    resources_failed INTEGER DEFAULT 0,
    error_message TEXT,
    FOREIGN KEY (workspace_id) REFERENCES workspaces(id) ON DELETE CASCADE
);

-- Per-resource results within a run
CREATE TABLE IF NOT EXISTS run_resources (
    run_id TEXT NOT NULL,
    resource_address TEXT NOT NULL,
    action TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    started_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ,
    error_message TEXT,
    diff_json JSONB,
    PRIMARY KEY (run_id, resource_address),
    FOREIGN KEY (run_id) REFERENCES runs(id) ON DELETE CASCADE
);

-- Resource change history (audit log of every resource change over time)
CREATE TABLE IF NOT EXISTS resource_history (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    address TEXT NOT NULL,
    action TEXT NOT NULL,
    attributes_json JSONB,
    run_id TEXT,
    captured_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    FOREIGN KEY (workspace_id) REFERENCES workspaces(id) ON DELETE CASCADE
)
";

pub const PG_CREATE_INDEXES_SQL: &str = "
-- B-tree indexes
CREATE INDEX IF NOT EXISTS idx_resources_type ON resources(resource_type);
CREATE INDEX IF NOT EXISTS idx_resources_module ON resources(module_path);
CREATE INDEX IF NOT EXISTS idx_resources_workspace ON resources(workspace_id);
CREATE INDEX IF NOT EXISTS idx_resources_status ON resources(status);
CREATE INDEX IF NOT EXISTS idx_resources_address ON resources(address);
CREATE INDEX IF NOT EXISTS idx_resource_deps_depends ON resource_dependencies(depends_on_id);
CREATE INDEX IF NOT EXISTS idx_outputs_workspace ON resource_outputs(workspace_id);
CREATE INDEX IF NOT EXISTS idx_runs_workspace ON runs(workspace_id);
CREATE INDEX IF NOT EXISTS idx_run_resources_run ON run_resources(run_id);

-- GIN indexes for JSONB queryability
CREATE INDEX IF NOT EXISTS idx_resources_attrs_gin ON resources USING GIN (attributes_json);
CREATE INDEX IF NOT EXISTS idx_resources_sensitive_gin ON resources USING GIN (sensitive_attrs);

-- Resource history indexes
CREATE INDEX IF NOT EXISTS idx_resource_history_address ON resource_history(address);
CREATE INDEX IF NOT EXISTS idx_resource_history_workspace ON resource_history(workspace_id);
CREATE INDEX IF NOT EXISTS idx_resource_history_captured ON resource_history(captured_at);
CREATE INDEX IF NOT EXISTS idx_resource_history_addr_time ON resource_history(address, captured_at)
";

/// Migration 2: optimistic-concurrency versions, workspace lineage/serial,
/// index for workspace-wide lock checks.
pub const PG_V2_SQL: &str = "
ALTER TABLE resources ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 0;
ALTER TABLE workspaces ADD COLUMN IF NOT EXISTS lineage TEXT;
ALTER TABLE workspaces ADD COLUMN IF NOT EXISTS serial BIGINT NOT NULL DEFAULT 0;
UPDATE workspaces SET lineage = md5(random()::text || clock_timestamp()::text || id)::uuid::text
    WHERE lineage IS NULL;
CREATE INDEX IF NOT EXISTS idx_resource_locks_workspace ON resource_locks(workspace_id)
";

/// Migration 3: provider private data per instance; legacy 0 schema versions become
/// unknown (see `migration::SQLITE_V3`).
pub const PG_V3_SQL: &str = "
ALTER TABLE resources ADD COLUMN IF NOT EXISTS private BYTEA;
UPDATE resources SET schema_version = NULL WHERE schema_version = 0
";

/// Migration 4: imported rows move to the addresses the configuration uses (see
/// `migration::SQLITE_V4`), with their history and locks.
pub const PG_V4_SQL: &str = "
CREATE TEMP TABLE oxid_v4_moves ON COMMIT DROP AS
SELECT workspace_id, address AS old, new FROM (
    SELECT workspace_id, address,
        CASE WHEN resource_mode = 'data' AND substr(address, 1, 5) <> 'data.' THEN 'data.' ELSE '' END ||
        CASE WHEN index_key IS NOT NULL AND index_key !~ '^[0-9]+$'
                  AND address = resource_type || '.' || resource_name || '[' || index_key || ']'
             THEN resource_type || '.' || resource_name || '[\"' || index_key || '\"]'
             ELSE address END AS new
    FROM resources
) m
WHERE new <> address
  AND NOT EXISTS (SELECT 1 FROM resources r WHERE r.workspace_id = m.workspace_id AND r.address = m.new);
UPDATE resource_history h SET address = f.new FROM oxid_v4_moves f
    WHERE f.workspace_id = h.workspace_id AND f.old = h.address;
UPDATE resource_locks l SET resource_address = f.new FROM oxid_v4_moves f
    WHERE f.workspace_id = l.workspace_id AND f.old = l.resource_address;
UPDATE resources r SET address = f.new FROM oxid_v4_moves f
    WHERE f.workspace_id = r.workspace_id AND f.old = r.address
";

/// Migration 7: the intent journal and `runs.holder` (see `migration::SQLITE_V7`).
pub const PG_V7_SQL: &str = "
CREATE TABLE IF NOT EXISTS pending_ops (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    run_id TEXT,
    address TEXT NOT NULL,
    action TEXT NOT NULL,
    planned_json JSONB,
    created_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_pending_ops_address ON pending_ops(workspace_id, address);
ALTER TABLE runs ADD COLUMN IF NOT EXISTS holder TEXT
";

/// Migration 8 (see `migration::V8_SQL`); `postgres::refresh_views` then adds the new columns to
/// the query views, if they exist.
pub const PG_V8_SQL: &str = "
ALTER TABLE runs ADD COLUMN IF NOT EXISTS agent_id TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS error_code TEXT;
ALTER TABLE resource_history ADD COLUMN IF NOT EXISTS stored_masked INTEGER
";

/// Migration 9 (see `migration::V9_SQL`); `postgres::refresh_views` then adds the column to the
/// query view, if it exists.
pub const PG_V9_SQL: &str =
    "ALTER TABLE resources ADD COLUMN IF NOT EXISTS skip_destroy BOOLEAN NOT NULL DEFAULT FALSE";

/// Migration 10 (see `migration::SQLITE_V10`); `postgres::refresh_views` then adds the columns to
/// the query view, if it exists. `db_user` gets its default after it is added, so rows already
/// there stay NULL instead of naming whoever ran the migration; new rows get the login that
/// wrote them (`session_user`: unlike `current_user`, no `SET ROLE` changes it).
pub const PG_V10_SQL: &str = "
ALTER TABLE runs ADD COLUMN IF NOT EXISTS invocation_id TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS initiator_kind TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS actor TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS actor_source TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS os_user TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS hostname TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS agent TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS agent_session TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS ci_system TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS ci_run_url TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS vcs_commit TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS reason TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS plan_sha256 TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS trace_id TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS oxid_version TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS db_user TEXT;
ALTER TABLE runs ALTER COLUMN db_user SET DEFAULT session_user;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS provenance_json JSONB;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS cloud_identities JSONB
";

/// Migration 11 (see `migration::SQLITE_V11`); `postgres::refresh_views` then adds the columns
/// to the query views, if they exist.
pub const PG_V11_SQL: &str = "
ALTER TABLE resources ADD COLUMN IF NOT EXISTS config_commit TEXT;
ALTER TABLE resources ADD COLUMN IF NOT EXISTS config_dirty BOOLEAN;
ALTER TABLE resources ADD COLUMN IF NOT EXISTS config_tree TEXT;
ALTER TABLE resources ADD COLUMN IF NOT EXISTS config_worktree TEXT;
ALTER TABLE resources ADD COLUMN IF NOT EXISTS config_hash TEXT;
ALTER TABLE resources ADD COLUMN IF NOT EXISTS config_run_id TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS config_commit TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS config_dirty BOOLEAN;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS config_tree TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS config_worktree TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS config_hash TEXT;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS allow_stale BOOLEAN;
ALTER TABLE workspaces ADD COLUMN IF NOT EXISTS pin_commit TEXT;
ALTER TABLE workspaces ADD COLUMN IF NOT EXISTS pin_tree TEXT;
ALTER TABLE workspaces ADD COLUMN IF NOT EXISTS pin_advance BOOLEAN NOT NULL DEFAULT FALSE
";

/// Migration 13 (design 0008, 22.10): who holds each lock and wrote each history row (the login,
/// `session_user`), where a moved row's history came from, the writers' scopes and whether
/// `oxid state setup-roles` has run; then [`PG_FUNCTIONS_SQL`]. `db_user` gets its default
/// after it is added, so older rows stay NULL.
pub const PG_V13_SQL: &str = "
ALTER TABLE resource_locks ADD COLUMN IF NOT EXISTS db_role TEXT NOT NULL DEFAULT session_user;
ALTER TABLE resource_history ADD COLUMN IF NOT EXISTS db_user TEXT;
ALTER TABLE resource_history ALTER COLUMN db_user SET DEFAULT session_user;
ALTER TABLE resource_history ADD COLUMN IF NOT EXISTS moved_from TEXT;
CREATE TABLE IF NOT EXISTS writer_scopes (
    id BIGSERIAL PRIMARY KEY,
    role_oid OID NOT NULL,
    role_name TEXT NOT NULL,
    workspace_glob TEXT NOT NULL,
    module_prefix TEXT,
    type_glob TEXT,
    can_pin BOOLEAN NOT NULL DEFAULT FALSE,
    created_by TEXT NOT NULL DEFAULT session_user,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS enforcement (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    owner_role TEXT,
    writers_role TEXT,
    enabled_at TIMESTAMPTZ,
    enabled_by TEXT
)
";

/// The write functions (design 0008, 22.5), with `@S@` for oxid's schema: one batch, since
/// PL/pgSQL bodies hold `;`. Installed by migration 13, and again whenever the database's bundle
/// is older than [`PG_FUNCTIONS_VERSION`]. Version 4's functions are in a file of their own
/// (design 0010, 4.5), which ends with its own grants.
pub const PG_FUNCTIONS_SQL: &str = concat!(
    include_str!("postgres_functions.sql"),
    include_str!("postgres_functions_v4.sql"),
    include_str!("postgres_functions_v4_grants.sql")
);

/// Version 4's grants alone (the end of [`PG_FUNCTIONS_SQL`]), with `@S@` for oxid's schema:
/// `migrate` runs them again before `setup-roles` when a role that may write `resources` lacks
/// them (a login granted after the install), so `oxid state migrate` is the remedy the commit
/// guard names. Idempotent.
pub const PG_V4_GRANTS_SQL: &str = include_str!("postgres_functions_v4_grants.sql");

/// The version of [`PG_FUNCTIONS_SQL`], apart from the migrations: raised whenever a body
/// changes, so `migrate` installs the bodies again under the migration lock. No migration
/// number, so older 0.11 binaries (bundle 1, no version recorded) keep opening the database;
/// the bundle keeps every signature they call. Recorded as the comment of `oxid_commit`
/// (`FUNCTIONS_COMMENT` and the version), which no older binary touches.
pub const PG_FUNCTIONS_VERSION: i64 = 4;

/// The comment that records the bundle's version, before the number.
pub const FUNCTIONS_COMMENT: &str = "oxid write functions ";

/// Tables only owners read: no query view, and writers get no SELECT on them. The plan keys
/// and older clients' sightings (side tables, design 0010, 5.1) are read through definer
/// functions only.
pub const PRIVATE_TABLES: &[&str] = &[
    "writer_scopes",
    "enforcement",
    "plan_keys",
    "client_sightings",
];

/// Migration 12 (see `migration::SQLITE_V12`), applied on open. `encryption_keys` is never
/// granted to the query role (`oxid_tables` leaves it out): wrapped keys are not for queries.
pub const PG_V12_SQL: &str = "
CREATE TABLE IF NOT EXISTS encryption_keys (
    workspace_id TEXT NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    kid TEXT NOT NULL,
    wrapped_dek BYTEA NOT NULL,
    key_provider TEXT NOT NULL,
    provider_meta JSONB,
    mode TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    retired_at TIMESTAMPTZ,
    PRIMARY KEY (workspace_id, kid)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_encryption_keys_current
    ON encryption_keys(workspace_id) WHERE retired_at IS NULL;
ALTER TABLE resource_outputs ADD COLUMN IF NOT EXISTS output_type TEXT
";

/// Ordered Postgres migrations: (version, `;`-separated statements).
/// Version numbers are shared with the SQLite list (`migration::LATEST_VERSION`).
pub const PG_MIGRATIONS: &[(i64, &[&str])] = &[
    (1, &[PG_CREATE_TABLES_SQL, PG_CREATE_INDEXES_SQL]),
    (2, &[PG_V2_SQL]),
    (3, &[PG_V3_SQL]),
    (4, &[PG_V4_SQL]),
    (5, &[super::migration::V5_RUN_ACTION_WORDS]),
    (6, &[]), // postgres::v6_marks
    (7, &[PG_V7_SQL]),
    (8, &[PG_V8_SQL]),
    (9, &[PG_V9_SQL]),
    (10, &[PG_V10_SQL]),
    (11, &[PG_V11_SQL]),
    (12, &[PG_V12_SQL]),
    (13, &[PG_V13_SQL]), // then PG_FUNCTIONS_SQL
];
