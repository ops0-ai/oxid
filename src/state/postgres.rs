use anyhow::{Context, Result};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use colored::Colorize;
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use sqlx::{Column, PgPool, Row};
use std::collections::HashMap;

use super::backend::StateBackend;
use super::error::{redact_url, CommitUnknown, StateError};
use super::lock::{find_lock_conflict, lock_expiry, normalize_lock_addresses};
use super::migration;
use super::models::*;
use super::postgres_schema;

/// PostgreSQL-backed state store for team/production workflows.
/// Uses connection pooling via sqlx for concurrent access.
/// Uses native Postgres types: JSONB, TIMESTAMPTZ, BOOLEAN.
pub struct PostgresBackend {
    pool: PgPool,
    /// The schema oxid's tables live in.
    schema: String,
    /// Role `oxid query` runs as when it exists (see [`Self::setup_query_role`]).
    query_role: String,
    /// `OXID_QUERY_DATABASE_URL`: `oxid query` logs in as the query role itself.
    query_url: Option<String>,
    /// `oxid query`'s statement timeout (`OXID_QUERY_TIMEOUT`, else 30s).
    query_timeout: String,
    /// `OXID_STATE_ENCRYPTION_KEY`: the passphrase sensitive outputs are encrypted with.
    /// Without it sensitive outputs are not stored (writing one fails).
    encryption_key: Option<String>,
}

/// The `oxid query` role for a database and schema: `oxid_query_<database>_<schema>`, lowercase
/// as PostgreSQL folds unquoted names (roles are server-wide: one per database and schema, so
/// granting it for one never opens another).
pub fn query_role_name(database: &str, schema: &str) -> String {
    let mut name: String = format!("oxid_query_{}_{}", database, schema)
        .chars()
        .map(|c| match c.to_ascii_lowercase() {
            c @ ('a'..='z' | '0'..='9' | '_') => c,
            _ => '_',
        })
        .collect();
    name.truncate(63); // PostgreSQL identifier limit
    name
}

/// oxid's own tables, from the migrations, so the query role gets SELECT on them and nothing
/// else in the schema.
fn oxid_tables() -> Vec<String> {
    let create =
        regex::Regex::new(r"(?i)CREATE TABLE (?:IF NOT EXISTS )?(\w+)").expect("valid regex");
    let mut tables: Vec<String> = postgres_schema::PG_MIGRATIONS
        .iter()
        .flat_map(|(_, stmts)| stmts.iter())
        .flat_map(|sql| create.captures_iter(sql).map(|c| c[1].to_lowercase()))
        .chain(["schema_migrations".to_string()])
        .collect();
    tables.sort();
    tables.dedup();
    tables
}

/// The schema holding the views `oxid query` reads (`<schema>_redacted`): oxid's tables with
/// secrets redacted, under the same names.
pub fn query_view_schema(schema: &str) -> Result<String> {
    let views = format!("{schema}_redacted");
    anyhow::ensure!(
        views.len() <= 63,
        "schema name {schema} is too long for its query views ({views})"
    );
    Ok(views)
}

/// Body of `<views>.oxid_redact(attrs, marks)`: `attrs` with every top-level attribute a mark
/// in `marks` (a `sensitive_attrs` array) points into replaced by `"(sensitive value)"`. Fails
/// closed: NULL when either is not of the expected shape or a mark is not a string. As
/// `sqlite::redact_sql`.
/// Its own search path: it sees raw values, so a caller's search path must not choose the
/// functions and operators it runs.
const REDACT_FUNCTION_BODY: &str = "RETURNS jsonb LANGUAGE sql IMMUTABLE
SET search_path = pg_catalog, pg_temp AS $f$
SELECT CASE
  WHEN jsonb_typeof(attrs) IS DISTINCT FROM 'object'
    OR jsonb_typeof(marks) IS DISTINCT FROM 'array' THEN NULL
  WHEN EXISTS (SELECT 1 FROM jsonb_array_elements(marks) e WHERE jsonb_typeof(e) <> 'string')
    THEN NULL
  ELSE attrs || COALESCE((SELECT jsonb_object_agg(k, to_jsonb('(sensitive value)'::text))
    FROM (SELECT DISTINCT split_part(m, '[', 1) AS k FROM jsonb_array_elements_text(marks) m) s
    WHERE attrs ? k), '{}'::jsonb)
END
$f$";

/// A column of a query view of `table` (read as `r`): secrets redacted, as
/// `sqlite::QUERY_REDACTIONS`. Sensitive attributes and outputs read `(sensitive value)`;
/// provider private data and the journal's planned objects read NULL.
/// `columns` are all of the table's (a table from before migration 8 has no `stored_masked`).
fn query_view_column(
    views: &str,
    schema: &str,
    table: &str,
    column: &str,
    columns: &[String],
) -> String {
    let quoted = format!("\"{}\"", column.replace('"', "\"\""));
    let expr = match (table, column) {
        ("resources", "attributes_json") => {
            format!("{views}.oxid_redact(r.attributes_json, r.sensitive_attrs)")
        }
        ("resources", "private") => "NULL::bytea".to_string(),
        // History is stored masked (0.5.0 on): rows marked so when written are shown as
        // stored. Older rows are masked by the resource's marks, or, once it is gone, show
        // nothing but `id`.
        ("resource_history", "attributes_json") => format!(
            "CASE WHEN {} THEN r.attributes_json ELSE \
             {views}.oxid_redact(r.attributes_json, COALESCE((SELECT x.sensitive_attrs FROM \
             {schema}.resources x WHERE x.workspace_id = r.workspace_id AND x.address = \
             r.address), (SELECT COALESCE(jsonb_agg(k), '[]'::jsonb) FROM jsonb_object_keys(\
             CASE WHEN jsonb_typeof(r.attributes_json) = 'object' THEN r.attributes_json END) k \
             WHERE k <> 'id'))) END",
            match columns.iter().any(|c| c == "stored_masked") {
                true => "r.stored_masked = 1",
                false => "false",
            }
        ),
        ("pending_ops", "planned_json") => "NULL::jsonb".to_string(),
        ("resource_outputs", "output_value") => {
            "CASE WHEN r.sensitive THEN '(sensitive value)' ELSE r.output_value END".to_string()
        }
        _ => format!("r.{quoted}"),
    };
    format!("{expr} AS {quoted}")
}

/// The SELECT of the query view of `table`, from its columns as they are now.
async fn query_view_select(
    conn: &mut sqlx::PgConnection,
    views: &str,
    schema: &str,
    table: &str,
) -> Result<String> {
    let columns: Vec<String> = sqlx::query_scalar(
        "SELECT column_name::text FROM information_schema.columns
         WHERE table_schema = $1 AND table_name = $2 ORDER BY ordinal_position",
    )
    .bind(schema)
    .bind(table)
    .fetch_all(&mut *conn)
    .await
    .with_context(|| format!("Failed to read the columns of {schema}.{table}"))?;
    let select: Vec<String> = columns
        .iter()
        .map(|c| query_view_column(views, schema, table, c, &columns))
        .collect();
    Ok(format!(
        "SELECT {} FROM {schema}.{table} r",
        select.join(", ")
    ))
}

/// Migrations 8, 9 and 10, in code: the query views of `tables`, if `setup-query-role` made them,
/// get the new columns (and history's new redaction rule).
/// `CREATE OR REPLACE` keeps the query role's grants (DROP would remove them); columns are
/// only appended, which it allows.
async fn refresh_views(tx: &mut sqlx::PgConnection, schema: &str, tables: &[&str]) -> Result<()> {
    let views = query_view_schema(schema)?;
    for &table in tables {
        let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(format!("{views}.{table}"))
            .fetch_one(&mut *tx)
            .await?;
        if exists {
            let select = query_view_select(tx, &views, schema, table).await?;
            sqlx::query(&format!(
                "CREATE OR REPLACE VIEW {views}.{table} AS {select}"
            ))
            .execute(&mut *tx)
            .await?;
        }
    }
    Ok(())
}

/// Said when a connection with TLS verified fails.
const TLS_HINT: &str = " (TLS is verified: sslmode=verify-full unless the URL sets sslmode; \
     for a server whose certificate a private CA signs, such as Amazon RDS, add \
     sslrootcert=<CA bundle file> to the URL)";

/// Connection options for `url`, with TLS verified by default. When neither the URL
/// (`sslmode=`) nor `PGSSLMODE` chooses a mode, a server that is not local (loopback or a unix
/// socket) gets `verify-full`: TLS required, the certificate checked against the Mozilla roots
/// plus any `sslrootcert`, and the host name checked. A local server keeps sqlx's `prefer`
/// (TLS if offered, unverified). The second value is a warning to show when a chosen mode
/// weaker than `verify-full` is used for a non-local server (naming
/// `OXID_STATE_ENCRYPTION_KEY` when `key_in_use`: it is sent over the connection).
pub fn connect_options(url: &str, key_in_use: bool) -> Result<(PgConnectOptions, Option<String>)> {
    use std::str::FromStr;
    // No statement logging: sqlx's lines (a slow statement is a warning) quote the SQL, and
    // oxid reports its own slow writes once, in its own words.
    let options = sqlx::ConnectOptions::disable_statement_logging(
        PgConnectOptions::from_str(url)
            .with_context(|| format!("Invalid PostgreSQL URL {}", redact_url(url)))?,
    );
    // As sqlx reads them: the URL's decoded query, and `PGSSLMODE` when it parses.
    let in_url = reqwest::Url::parse(url).is_ok_and(|u| {
        u.query_pairs()
            .any(|(k, _)| k == "sslmode" || k == "ssl-mode")
    });
    let in_env = std::env::var("PGSSLMODE").is_ok_and(|m| PgSslMode::from_str(&m).is_ok());
    let chosen = in_url || in_env;
    let host = options.get_host();
    let local = options.get_socket().is_some()
        || host.starts_with('/')
        || host.eq_ignore_ascii_case("localhost")
        || host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    if local {
        return Ok((options, None));
    }
    if !chosen {
        return Ok((options.ssl_mode(PgSslMode::VerifyFull), None));
    }
    let weak = !matches!(options.get_ssl_mode(), PgSslMode::VerifyFull);
    let warning = weak.then(|| {
        format!(
            "WARNING: the PostgreSQL connection to {} does not fully verify the server \
             (sslmode {:?}, set by {}): anyone on the network path can read{} the state. Use \
             sslmode=verify-full (with sslrootcert=<CA bundle> if a private CA signs the \
             server's certificate).",
            redact_url(url),
            options.get_ssl_mode(),
            // sqlx takes the URL's sslmode over PGSSLMODE.
            if in_url { "the URL" } else { "PGSSLMODE" },
            if key_in_use {
                format!(" {ENCRYPTION_KEY_ENV} and")
            } else {
                String::new()
            }
        )
    });
    Ok((options, warning))
}

/// `url` with oxid's schema as the search path, so every pooled connection uses it.
fn with_search_path(url: &str, schema: &str) -> String {
    if schema == "public" || schema.is_empty() {
        return url.to_string();
    }
    let separator = if url.contains('?') { "&" } else { "?" };
    format!("{url}{separator}options=-c search_path%3D{schema}")
}

/// Identifiers interpolated into SQL: letters, digits and `_`, not starting with a digit.
fn is_identifier(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .enumerate()
            .all(|(i, c)| c == '_' || c.is_ascii_alphabetic() || (i > 0 && c.is_ascii_digit()))
}

impl PostgresBackend {
    /// Connect to a PostgreSQL database and return a backend instance.
    pub async fn connect(connection_string: &str, schema: &str) -> Result<Self> {
        // The schema name is interpolated into SQL and the URL, so allow identifiers only.
        if !schema.is_empty() && !is_identifier(schema) {
            anyhow::bail!(
                "Invalid PostgreSQL schema name '{}': use letters, digits and '_' only",
                schema
            );
        }
        let conn_str = with_search_path(connection_string, schema);

        // Bounded statements, and server-side keepalives that end the session (and its locks)
        // of a client gone without closing it. Set after connecting, not as startup options
        // (which poolers such as PgBouncer refuse); settings the URL sets are left to it.
        let settings: Vec<String> = [
            ("statement_timeout", "'5min'"),
            ("tcp_keepalives_idle", "60"),
            ("tcp_keepalives_interval", "10"),
            ("tcp_keepalives_count", "6"),
        ]
        .into_iter()
        .filter(|(k, _)| !conn_str.contains(k))
        .map(|(k, v)| format!("SET {k} = {v}"))
        .collect();
        let key_in_use = std::env::var(ENCRYPTION_KEY_ENV).is_ok_and(|k| !k.is_empty());
        let (options, warning) = connect_options(&conn_str, key_in_use)?;
        if let Some(warning) = warning {
            eprintln!("{}", warning.red().bold());
        }
        let verified = matches!(options.get_ssl_mode(), PgSslMode::VerifyFull);
        let max = pool_max(std::env::var(POOL_MAX_ENV).ok().as_deref())?;
        let pool = PgPoolOptions::new()
            .max_connections(max)
            .after_connect(move |conn, _| {
                let settings = settings.clone();
                Box::pin(async move {
                    for set in &settings {
                        sqlx::Executor::execute(&mut *conn, set.as_str()).await?;
                    }
                    Ok(())
                })
            })
            .connect_with(options)
            .await
            .with_context(|| {
                format!(
                    "Failed to connect to PostgreSQL at {}{}",
                    redact_url(connection_string),
                    if verified { TLS_HINT } else { "" }
                )
            })?;

        // Create schema if non-public
        if schema != "public" && !schema.is_empty() {
            sqlx::query(&format!("CREATE SCHEMA IF NOT EXISTS {}", schema))
                .execute(&pool)
                .await
                .ok(); // ignore if it already exists or no permission
        }

        let schema = if schema.is_empty() { "public" } else { schema };
        let database: String = sqlx::query_scalar("SELECT current_database()::text")
            .fetch_one(&pool)
            .await?;
        Ok(Self {
            pool,
            schema: schema.to_lowercase(),
            query_role: query_role_name(&database, schema),
            query_url: None,
            query_timeout: std::env::var(QUERY_TIMEOUT_ENV).unwrap_or_else(|_| "30s".into()),
            encryption_key: std::env::var(ENCRYPTION_KEY_ENV)
                .ok()
                .filter(|k| !k.is_empty()),
        })
    }

    /// Run `oxid query` over its own login (`OXID_QUERY_DATABASE_URL`, normally the query
    /// role with a password): then nothing in a query can act as oxid's own user.
    pub fn with_query_url(mut self, url: &str) -> Self {
        self.query_url = Some(url.to_string());
        self
    }

    /// `oxid query`'s statement timeout, as PostgreSQL reads it (`30s`, `2min`).
    pub fn with_query_timeout(mut self, timeout: &str) -> Self {
        self.query_timeout = timeout.to_string();
        self
    }

    /// The pool's connection limit (`OXID_PG_POOL_MAX`).
    pub fn max_connections(&self) -> u32 {
        self.pool.options().get_max_connections()
    }

    /// The role `oxid query` runs as.
    pub fn query_role(&self) -> &str {
        &self.query_role
    }

    /// Run `oxid query` as `role` instead of [`query_role_name`] (when it exists).
    pub fn with_query_role(mut self, role: &str) -> Result<Self> {
        anyhow::ensure!(is_identifier(role), "Invalid role name '{}'", role);
        // Unquoted in SQL, so PostgreSQL folds it: compare it folded too.
        self.query_role = role.to_ascii_lowercase();
        Ok(self)
    }

    /// Create the `oxid query` role if needed, let the current user switch to it, and give it
    /// SELECT on a view of each of oxid's tables in [`query_view_schema`], with secrets
    /// redacted, and nothing else (none on the tables themselves). With `password` the role
    /// can log in (for `OXID_QUERY_DATABASE_URL`); without, it is NOLOGIN. Idempotent; re-run
    /// after upgrading oxid so new tables and columns are readable.
    pub async fn setup_query_role(&self, password: Option<&str>) -> Result<()> {
        let (role, schema) = (&self.query_role, &self.schema);
        // DDL takes no bind parameters: let the server quote the password (correct whatever
        // standard_conforming_strings is).
        let login: String = match password {
            Some(p) => {
                sqlx::query_scalar("SELECT format('LOGIN PASSWORD %L', $1::text)")
                    .bind(p)
                    .fetch_one(&self.pool)
                    .await?
            }
            None => "NOLOGIN".to_string(),
        };
        let existing: Vec<String> = sqlx::query_scalar(
            "SELECT table_name::text FROM information_schema.tables WHERE table_schema = $1",
        )
        .bind(schema)
        .fetch_all(&self.pool)
        .await?;
        let tables: Vec<String> = oxid_tables()
            .into_iter()
            .filter(|t| existing.contains(t))
            .collect();
        anyhow::ensure!(
            !tables.is_empty(),
            "No oxid tables in schema {schema}; run `oxid init` first"
        );
        let views = query_view_schema(schema)?;
        let mut tx = self
            .pool
            .begin()
            .await
            .context("Failed to set up the query role")?;
        let mut statements = vec![
            format!(
                "DO $$ BEGIN CREATE ROLE {role} NOLOGIN; \
                 EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$"
            ),
            format!("ALTER ROLE {role} {login}"),
            format!("GRANT {role} TO CURRENT_USER"),
            // The role reads the redacted views only, never the tables (grants from earlier
            // versions are revoked).
            format!("REVOKE ALL ON ALL TABLES IN SCHEMA {schema} FROM {role}"),
            format!("REVOKE ALL ON SCHEMA {schema} FROM {role}"),
            format!("CREATE SCHEMA IF NOT EXISTS {views}"),
            // A schema of that name made by someone else is not trusted with the role's grants.
            format!(
                "DO $$ BEGIN IF (SELECT nspowner FROM pg_namespace WHERE nspname = '{views}') \
                 <> (SELECT oid FROM pg_roles WHERE rolname = current_user) THEN \
                 RAISE EXCEPTION 'schema {views} is not owned by oxid''s database user'; \
                 END IF; END $$"
            ),
            format!("CREATE OR REPLACE FUNCTION {views}.oxid_redact(attrs jsonb, marks jsonb) {REDACT_FUNCTION_BODY}"),
        ];
        for table in &tables {
            let select = query_view_select(&mut tx, &views, schema, table).await?;
            statements.push(format!("DROP VIEW IF EXISTS {views}.{table}"));
            statements.push(format!("CREATE VIEW {views}.{table} AS {select}"));
        }
        statements.push(format!("GRANT USAGE ON SCHEMA {views} TO {role}"));
        let view_names: Vec<String> = tables.iter().map(|t| format!("{views}.{t}")).collect();
        statements.push(format!(
            "GRANT SELECT ON {} TO {role}",
            view_names.join(", ")
        ));
        for sql in statements {
            sqlx::query(&sql).execute(&mut *tx).await.with_context(|| {
                // Never echo the statement: it may hold the password.
                format!("Failed to set up query role {role}")
            })?;
        }
        tx.commit()
            .await
            .with_context(|| format!("Failed to set up query role {role}"))?;
        Ok(())
    }

    /// pgcrypto's schema as a qualifier (`"public".`), so `pgp_*` calls resolve whatever the
    /// search_path of this oxid schema. Read over `executor`: a write asks on its own
    /// transaction's connection, so it never waits for a second one from the pool.
    async fn pgcrypto<'e, E: sqlx::PgExecutor<'e>>(&self, executor: E) -> Result<String> {
        let schema: Option<String> = sqlx::query_scalar(
            "SELECT n.nspname::text FROM pg_extension e
             JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'pgcrypto'",
        )
        .fetch_optional(executor)
        .await?;
        let schema = schema.context(
            "The pgcrypto extension is not installed, and sensitive outputs are stored encrypted with it. \
             Ask a database administrator to run `CREATE EXTENSION pgcrypto WITH SCHEMA public`.",
        )?;
        Ok(format!("\"{}\".", schema.replace('"', "\"\"")))
    }

    /// Insert or replace an output, encrypting it when sensitive.
    #[allow(clippy::too_many_arguments)]
    async fn write_output(
        &self,
        conn: &mut sqlx::PgConnection,
        workspace_id: &str,
        module_path: &str,
        name: &str,
        value: &str,
        sensitive: bool,
    ) -> Result<()> {
        // Non-sensitive outputs must not need pgcrypto or a key.
        let crypto = match sensitive {
            true => Some((self.pgcrypto(&mut *conn).await?, self.require_key(name)?)),
            false => None,
        };
        let value_sql = match &crypto {
            Some((p, _)) => format!(
                "encode({p}pgp_sym_encrypt($5::text, $7::text, 'cipher-algo=aes256'), 'base64')"
            ),
            None => "$5".to_string(),
        };
        let sql = format!(
            "INSERT INTO resource_outputs (id, workspace_id, module_path, output_name, output_value, sensitive)
             VALUES ($1, $2, $3, $4, {value_sql}, $6)
             ON CONFLICT(workspace_id, module_path, output_name) DO UPDATE SET
                output_value = EXCLUDED.output_value, sensitive = EXCLUDED.sensitive"
        );
        let mut query = sqlx::query(&sql)
            .bind(uuid::Uuid::new_v4().to_string())
            .bind(workspace_id)
            .bind(module_path)
            .bind(name)
            .bind(value)
            .bind(sensitive);
        if let Some((_, key)) = crypto {
            query = query.bind(key);
        }
        query.execute(conn).await?;
        Ok(())
    }

    fn require_key(&self, output: &str) -> Result<String> {
        self.encryption_key.clone().with_context(|| {
            format!(
                "sensitive output \"{output}\" was not stored: PostgreSQL state stores sensitive \
                 outputs encrypted, and {ENCRYPTION_KEY_ENV} is not set. Set it to a long random \
                 secret (e.g. `openssl rand -hex 32`), the same for everyone sharing this state."
            )
        })
    }

    /// Decrypt a stored sensitive output value: with `OXID_STATE_ENCRYPTION_KEY`, then with
    /// the key earlier versions derived from `OXID_DATABASE_URL` (such rows are re-encrypted with the
    /// new key when the output is next written).
    async fn decrypt_output(&self, output: &str, ciphertext: &str) -> Result<String> {
        let p = self
            .pgcrypto(&self.pool)
            .await
            .with_context(|| format!("cannot decrypt sensitive output \"{output}\""))?;
        let sql = format!("SELECT {p}pgp_sym_decrypt(decode($1, 'base64'), $2::text)");
        for key in self
            .encryption_key
            .iter()
            .cloned()
            .chain([legacy_url_key()])
        {
            let plain: Result<String, _> = sqlx::query_scalar(&sql)
                .bind(ciphertext)
                .bind(key)
                .fetch_one(&self.pool)
                .await;
            if let Ok(plain) = plain {
                return Ok(plain);
            }
        }
        anyhow::bail!(
            "cannot decrypt sensitive output \"{output}\": {ENCRYPTION_KEY_ENV} is {} the key it was stored with",
            if self.encryption_key.is_some() { "not" } else { "unset, and is needed as" }
        )
    }

    /// Stored outputs as read, with sensitive values decrypted. One that cannot be decrypted
    /// keeps an empty value and the reason in `decrypt_error`, so the others stay readable.
    async fn decrypt_outputs(&self, mut outputs: Vec<OutputValue>) -> Vec<OutputValue> {
        for o in outputs.iter_mut().filter(|o| o.sensitive) {
            match self.decrypt_output(&o.output_name, &o.output_value).await {
                Ok(plain) => o.output_value = plain,
                Err(e) => {
                    o.output_value = String::new();
                    o.decrypt_error = Some(format!("{e:#}"));
                }
            }
        }
        outputs
    }

    fn now() -> String {
        Utc::now().to_rfc3339()
    }

    fn now_dt() -> DateTime<Utc> {
        // Debug builds: `OXID_TEST_CLOCK_OFFSET_SECS` skews this client's clock (the tests'
        // proof that lock expiry follows the database's clock, not a client's).
        #[cfg(debug_assertions)]
        if let Some(offset) = std::env::var("OXID_TEST_CLOCK_OFFSET_SECS")
            .ok()
            .and_then(|o| o.parse().ok())
        {
            return Utc::now() + chrono::Duration::seconds(offset);
        }
        Utc::now()
    }

    /// The one INSERT of a run row, and the only write of its provenance columns (design 0006,
    /// 3.2). A run that is not `running` is recorded already completed; `refusal` is its error
    /// code and message. `db_user` is left to its column default (`session_user`).
    /// PostgreSQL rejects NUL in TEXT and JSONB, so NULs in the provenance columns are dropped
    /// here too (the sanitizer should have removed them already); `holder` is stored as given,
    /// as before, because locks are matched by it.
    async fn insert_run(
        &self,
        workspace_id: &str,
        operation: &str,
        status: &str,
        resources_planned: i32,
        refusal: Option<(&str, &str)>,
        p: &RunProvenance,
    ) -> Result<String> {
        let id = uuid::Uuid::new_v4().to_string();
        let now = Self::now_dt();
        let text = |v: Option<&String>| v.map(|s| s.replace('\0', ""));
        sqlx::query(
            "INSERT INTO runs (id, workspace_id, started_at, completed_at, status, operation,
                resources_planned, error_code, error_message, holder, agent_id,
                invocation_id, initiator_kind, actor, actor_source, os_user, hostname, agent,
                agent_session, ci_system, ci_run_url, vcs_commit, reason, plan_sha256, trace_id,
                oxid_version, provenance_json, cloud_identities, config_commit, config_dirty,
                config_tree, config_worktree, config_hash, allow_stale)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17,
                $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28, $29, $30, $31, $32, $33, $34)",
        )
        .bind(&id)
        .bind(workspace_id)
        .bind(now)
        .bind((status != run_status::RUNNING).then_some(now))
        .bind(status)
        .bind(operation)
        .bind(resources_planned)
        .bind(refusal.map(|r| r.0))
        .bind(refusal.map(|r| r.1))
        .bind(p.holder.as_str())
        .bind(text(p.agent_id.as_ref()))
        .bind(text(p.invocation_id.as_ref()))
        .bind(text(p.initiator_kind.as_ref()))
        .bind(text(p.actor.as_ref()))
        .bind(text(p.actor_source.as_ref()))
        .bind(text(p.os_user.as_ref()))
        .bind(text(p.hostname.as_ref()))
        .bind(text(p.agent.as_ref()))
        .bind(text(p.agent_session.as_ref()))
        .bind(text(p.ci_system.as_ref()))
        .bind(text(p.ci_run_url.as_ref()))
        .bind(text(p.vcs_commit.as_ref()))
        .bind(text(p.reason.as_ref()))
        .bind(text(p.plan_sha256.as_ref()))
        .bind(text(p.trace_id.as_ref()))
        .bind(text(p.oxid_version.as_ref()))
        .bind(p.details.as_ref().map(provenance_json))
        .bind(p.cloud_identities.as_ref().map(provenance_json))
        .bind(text(p.revision.commit.as_ref()))
        .bind(p.revision.dirty)
        .bind(text(p.revision.tree.as_ref()))
        .bind(text(p.revision.worktree.as_ref()))
        .bind(text(p.revision.config_hash.as_ref()))
        .bind(p.allow_stale)
        .execute(&self.pool)
        .await?;
        Ok(id)
    }

    /// All-or-nothing lock acquisition. A per-workspace advisory transaction lock
    /// serializes acquirers, so the check-then-insert below cannot race (the
    /// primary key on (address, workspace) is a second line of defense).
    async fn acquire_locks_inner(
        &self,
        workspace_id: &str,
        addresses: &[String],
        locked_by: &str,
        operation: &str,
        info: Option<&str>,
        ttl_secs: Option<u64>,
    ) -> Result<Vec<Lock>> {
        let addrs = normalize_lock_addresses(addresses);
        if addrs.is_empty() {
            return Ok(vec![]);
        }
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
            .bind(workspace_id)
            .execute(&mut *tx)
            .await?;
        // The database's clock, as every host judges expiry by it (read after the advisory
        // lock: `now()` would be the transaction start, stale after a wait).
        let (now, expires_at): (DateTime<Utc>, Option<DateTime<Utc>>) = sqlx::query_as(
            "SELECT clock_timestamp(), clock_timestamp() + make_interval(secs => $1)",
        )
        .bind(ttl_interval(ttl_secs))
        .fetch_one(&mut *tx)
        .await?;
        sqlx::query(
            "DELETE FROM resource_locks
             WHERE workspace_id = $1 AND expires_at IS NOT NULL AND expires_at < $2",
        )
        .bind(workspace_id)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        let existing: Vec<(String, String, String)> = sqlx::query(
            "SELECT resource_address, locked_by, locked_at FROM resource_locks
             WHERE workspace_id = $1 ORDER BY resource_address",
        )
        .bind(workspace_id)
        .fetch_all(&mut *tx)
        .await?
        .iter()
        .map(|r| {
            (
                r.get("resource_address"),
                r.get("locked_by"),
                read_ts(r, "locked_at"),
            )
        })
        .collect();
        if let Some(err) = find_lock_conflict(&existing, &addrs) {
            return Err(err.into());
        }

        let ids: Vec<String> = addrs
            .iter()
            .map(|_| uuid::Uuid::new_v4().to_string())
            .collect();
        // One statement for all of them (a run locks every address it changes).
        sqlx::query(
            "INSERT INTO resource_locks (resource_address, workspace_id, locked_at, locked_by, lock_id, operation, expires_at, info)
             SELECT a, $2, $3, $4, id, $6, $7, $8 FROM UNNEST($1::text[], $5::text[]) AS t(a, id)",
        )
        .bind(&addrs)
        .bind(workspace_id)
        .bind(now)
        .bind(locked_by)
        .bind(&ids)
        .bind(operation)
        .bind(expires_at)
        .bind(info)
        .execute(&mut *tx)
        .await?;
        let mut locks = Vec::with_capacity(addrs.len());
        for (address, lock_id) in addrs.into_iter().zip(ids) {
            locks.push(Lock {
                resource_address: address,
                workspace_id: workspace_id.to_string(),
                locked_at: now.to_rfc3339(),
                locked_by: locked_by.to_string(),
                lock_id,
                operation: operation.to_string(),
                expires_at: expires_at.map(|t| t.to_rfc3339()),
                info: info.map(str::to_string),
            });
        }
        tx.commit().await?;
        Ok(locks)
    }
}

// ─── Timestamp helpers ───────────────────────────────────────────────────────

/// A lock TTL as `make_interval(secs => ..)` takes it: `None` (no expiry) for `None`, `0`
/// and TTLs out of range, as [`lock_expiry`] reads them.
fn ttl_interval(ttl_secs: Option<u64>) -> Option<f64> {
    lock_expiry(Utc::now(), ttl_secs)
        .and(ttl_secs)
        .map(|t| t as f64)
}

/// Parse an RFC3339 string into a chrono DateTime<Utc> for binding to TIMESTAMPTZ.
fn parse_ts(s: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(s)
        .map(|dt| dt.with_timezone(&Utc))
        .unwrap_or_else(|_| Utc::now())
}

/// Read a required TIMESTAMPTZ column as RFC3339 String.
fn read_ts(row: &sqlx::postgres::PgRow, col: &str) -> String {
    row.try_get::<DateTime<Utc>, _>(col)
        .map(|dt| dt.to_rfc3339())
        .unwrap_or_default()
}

/// Read an optional TIMESTAMPTZ column as Option<String>.
fn read_optional_ts(row: &sqlx::postgres::PgRow, col: &str) -> Option<String> {
    row.try_get::<Option<DateTime<Utc>>, _>(col)
        .ok()
        .flatten()
        .map(|dt| dt.to_rfc3339())
}

// ─── Query guard ────────────────────────────────────────────────────────────

/// Server functions `oxid query` refuses by name. A backstop only, since names can be hidden:
/// the reader role (`oxid state setup-query-role`) is what actually limits a query. It is
/// applied with the role too, because `set_config('role', ...)` could switch back.
fn check_query_functions(sql: &str) -> Result<()> {
    static DENIED: std::sync::OnceLock<regex::Regex> = std::sync::OnceLock::new();
    let denied = DENIED.get_or_init(|| {
        regex::Regex::new(
            r"(?i)\b(pg_terminate_backend|pg_cancel_backend|pg_signal_backend|pg_create_\w*replication_slot|pg_drop_replication_slot|pg_copy_\w*replication_slot|pg_replication_slot_advance|pg_replication_origin_\w+|pg_logical_\w+|pg_stat_reset\w*|pg_stat_statements_reset|pg_backup_\w+|pg_start_backup|pg_stop_backup|pg_wal_replay_\w+|pg_log_backend_memory_contexts|pg_import_system_collations|pg_reload_conf|pg_rotate_logfile\w*|pg_promote|pg_read_file|pg_read_binary_file|pg_ls_\w+|pg_stat_file|pg_file_\w+|pg_logdir_ls|lo_\w+|dblink\w*|set_config|pg_sleep\w*|query_to_xml\w*|cursor_to_xml\w*|pg_switch_wal|pg_create_restore_point|ts_stat|ts_rewrite)\b",
        )
        .expect("valid regex")
    });
    // Quoted identifiers ("set_config") name the same function.
    let unquoted = sql.replace('"', "");
    if unquoted.to_ascii_lowercase().contains("u&") {
        anyhow::bail!("Unicode-escaped identifiers (U&\"...\") are not allowed in oxid query");
    }
    if let Some(m) = denied.find(&unquoted) {
        anyhow::bail!(
            "`{}` is not allowed in oxid query (server administration function)",
            m.as_str()
        );
    }
    Ok(())
}

/// `oxid query`'s statement timeout on PostgreSQL, as PostgreSQL reads it (`30s`, `2min`,
/// `5000` ms); 30s by default.
pub const QUERY_TIMEOUT_ENV: &str = "OXID_QUERY_TIMEOUT";

/// The most connections one process opens to PostgreSQL (1 to 100, default 10).
pub const POOL_MAX_ENV: &str = "OXID_PG_POOL_MAX";

/// The pool size an `OXID_PG_POOL_MAX` value gives (unset or empty: 10); refused outside 1 to
/// 100.
pub fn pool_max(value: Option<&str>) -> Result<u32> {
    let Some(value) = value.map(str::trim).filter(|v| !v.is_empty()) else {
        return Ok(10);
    };
    match value.parse::<u32>() {
        Ok(n @ 1..=100) => Ok(n),
        _ => {
            anyhow::bail!("Invalid {POOL_MAX_ENV} {value:?}: expected a whole number from 1 to 100")
        }
    }
}

// ─── Encryption helpers ─────────────────────────────────────────────────────

/// Environment variable holding the passphrase sensitive outputs are encrypted with.
pub const ENCRYPTION_KEY_ENV: &str = "OXID_STATE_ENCRYPTION_KEY";

/// The key earlier versions used: SHA-256 of `OXID_DATABASE_URL`. Only read, as a fallback, so values
/// it encrypted still decrypt; never used to write.
fn legacy_url_key() -> String {
    let url = std::env::var("OXID_DATABASE_URL").unwrap_or_default();
    let hash = Sha256::digest(url.as_bytes());
    hex::encode(hash)
}

// ─── Query results ───────────────────────────────────────────────────────────

/// One column of an `oxid query` row as JSON. Numbers (NUMERIC as the nearest f64 unless
/// integral), `bytea` as lowercase hex, timestamps as RFC 3339; non-finite floats as strings.
/// Any other type that does not decode as text is an error, never a silent `null`.
fn pg_value_to_json(row: &sqlx::postgres::PgRow, i: usize) -> Result<serde_json::Value> {
    use serde_json::Value as J;
    use sqlx::ValueRef;
    let raw = row.try_get_raw(i)?;
    if raw.is_null() {
        return Ok(J::Null);
    }
    let type_name = raw.type_info().to_string();
    let float = |f: f64| {
        serde_json::Number::from_f64(f)
            .map(J::Number)
            .unwrap_or_else(|| J::String(f.to_string()))
    };
    Ok(match type_name.as_str() {
        "JSONB" | "JSON" => row.try_get::<J, _>(i)?,
        "TIMESTAMPTZ" => J::String(row.try_get::<DateTime<Utc>, _>(i)?.to_rfc3339()),
        "TIMESTAMP" => J::String(row.try_get::<chrono::NaiveDateTime, _>(i)?.to_string()),
        "DATE" => J::String(row.try_get::<chrono::NaiveDate, _>(i)?.to_string()),
        "TIME" => J::String(row.try_get::<chrono::NaiveTime, _>(i)?.to_string()),
        "BOOL" => J::Bool(row.try_get(i)?),
        "INT2" => J::from(row.try_get::<i16, _>(i)?),
        "INT4" => J::from(row.try_get::<i32, _>(i)?),
        "INT8" => J::from(row.try_get::<i64, _>(i)?),
        "OID" => J::from(row.try_get::<sqlx::postgres::types::Oid, _>(i)?.0),
        "FLOAT4" => float(f64::from(row.try_get::<f32, _>(i)?)),
        "FLOAT8" => float(row.try_get::<f64, _>(i)?),
        "NUMERIC" => {
            let text = pg_numeric_text(raw.as_bytes().map_err(|e| anyhow::anyhow!(e))?)?;
            match (text.parse::<i64>(), text.parse::<f64>()) {
                (Ok(n), _) => J::from(n),
                (_, Ok(f)) if f.is_finite() => float(f),
                _ => J::String(text),
            }
        }
        "BYTEA" => J::String(hex::encode(row.try_get::<Vec<u8>, _>(i)?)),
        "UUID" => J::String(row.try_get::<uuid::Uuid, _>(i)?.to_string()),
        // Functions returning nothing (`pg_advisory_lock`, ...)
        "VOID" => J::Null,
        _ => J::String(row.try_get::<String, _>(i)?),
    })
}

/// PostgreSQL's binary NUMERIC (`ndigits, weight, sign, dscale`, then base-10000 digits) as
/// decimal text.
fn pg_numeric_text(b: &[u8]) -> Result<String> {
    let word = |k: usize| -> Result<i16> {
        let s = b.get(2 * k..2 * k + 2).context("truncated NUMERIC value")?;
        Ok(i16::from_be_bytes([s[0], s[1]]))
    };
    let (ndigits, weight, sign, dscale) = (word(0)?, word(1)?, word(2)? as u16, word(3)?);
    match sign {
        0xC000 => return Ok("NaN".into()),
        0xD000 => return Ok("Infinity".into()),
        0xF000 => return Ok("-Infinity".into()),
        _ => {}
    }
    let digits = (0..ndigits.max(0) as usize)
        .map(|k| word(4 + k))
        .collect::<Result<Vec<i16>>>()?;
    let digit = |pos: i32| -> i16 {
        usize::try_from(pos)
            .ok()
            .and_then(|p| digits.get(p))
            .copied()
            .unwrap_or(0)
    };
    // Base-10000 digit k has weight `weight - k`.
    let mut int = String::new();
    for k in 0..=i32::from(weight) {
        let d = digit(k);
        if int.is_empty() {
            if d != 0 {
                int = d.to_string();
            }
        } else {
            int.push_str(&format!("{d:04}"));
        }
    }
    if int.is_empty() {
        int.push('0');
    }
    let mut frac = String::new();
    let mut k = i32::from(weight) + 1;
    while (frac.len() as i32) < i32::from(dscale) {
        frac.push_str(&format!("{:04}", digit(k)));
        k += 1;
    }
    frac.truncate(dscale.max(0) as usize);
    let sign = if sign == 0x4000 { "-" } else { "" };
    Ok(match frac.is_empty() {
        true => format!("{sign}{int}"),
        false => format!("{sign}{int}.{frac}"),
    })
}

// ─── JSONB helpers ───────────────────────────────────────────────────────────

/// Parse a JSON string into serde_json::Value for binding to JSONB columns.
fn parse_json(s: &str) -> serde_json::Value {
    jsonb_keys(serde_json::from_str(s).unwrap_or(serde_json::json!({})))
}

/// `v` with each object key equal to `TYPED_KEY` (which holds NUL, refused by JSONB) as
/// `JSONB_TYPED_KEY`, for every JSONB write. Values and other keys are left as they are.
fn jsonb_keys(v: serde_json::Value) -> serde_json::Value {
    use crate::cty::json::{JSONB_TYPED_KEY, TYPED_KEY};
    rename_key(v, TYPED_KEY, JSONB_TYPED_KEY)
}

/// [`jsonb_keys`] undone, for every JSONB read: oxid's JSON as the encoder writes it, so a
/// stored row compares equal to a freshly encoded one (refresh, saved plans).
fn oxid_keys(v: serde_json::Value) -> serde_json::Value {
    use crate::cty::json::{JSONB_TYPED_KEY, TYPED_KEY};
    rename_key(v, JSONB_TYPED_KEY, TYPED_KEY)
}

/// `v` with each object key equal to `from` as `to`, at any depth.
fn rename_key(v: serde_json::Value, from: &str, to: &str) -> serde_json::Value {
    match v {
        serde_json::Value::Array(items) => {
            items.into_iter().map(|v| rename_key(v, from, to)).collect()
        }
        serde_json::Value::Object(m) => m
            .into_iter()
            .map(|(k, v)| {
                let k = if k == from { to.to_string() } else { k };
                (k, rename_key(v, from, to))
            })
            .collect(),
        v => v,
    }
}

/// A journal row's planned object for JSONB, which cannot hold NUL characters: those of its
/// unknown values (`UNKNOWN_SENTINEL`) are dropped. The row is only shown to people.
fn journal_json(s: &str) -> serde_json::Value {
    fn strip_nul(v: &mut serde_json::Value) {
        match v {
            serde_json::Value::String(s) => s.retain(|c| c != '\0'),
            serde_json::Value::Array(items) => items.iter_mut().for_each(strip_nul),
            serde_json::Value::Object(m) => m.values_mut().for_each(strip_nul),
            _ => {}
        }
    }
    let mut v = parse_json(s);
    strip_nul(&mut v);
    v
}

/// A run's provenance JSON for JSONB, which rejects NUL in keys and strings: NULs are dropped,
/// so a value the sanitizer missed cannot make the run's INSERT, and its command, fail.
fn provenance_json(v: &serde_json::Value) -> serde_json::Value {
    use serde_json::Value;
    match v {
        Value::String(s) => Value::String(s.replace('\0', "")),
        Value::Array(items) => Value::Array(items.iter().map(provenance_json).collect()),
        Value::Object(m) => Value::Object(
            m.iter()
                .map(|(k, v)| (k.replace('\0', ""), provenance_json(v)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Read a JSONB column as a String (for model compatibility).
fn read_jsonb_as_string(row: &sqlx::postgres::PgRow, col: &str, default: &str) -> String {
    row.try_get::<serde_json::Value, _>(col)
        .map(|v| serde_json::to_string(&oxid_keys(v)).unwrap_or_else(|_| default.to_string()))
        .unwrap_or_else(|_| default.to_string())
}

#[async_trait]
impl StateBackend for PostgresBackend {
    // ─── Initialization ─────────────────────────────────────────────────────

    async fn migrate(&self, dry_run: bool) -> Result<Vec<i64>> {
        // A TEXT-typed attributes_json is a pre-release schema that never shipped.
        // Refuse instead of dropping it: state must never be destroyed implicitly.
        let row = sqlx::query(
            "SELECT data_type FROM information_schema.columns
             WHERE table_name = 'resources' AND column_name = 'attributes_json'
             AND table_schema = current_schema()",
        )
        .fetch_optional(&self.pool)
        .await?;
        if let Some(r) = row {
            let dtype: String = r.get("data_type");
            if dtype == "text" {
                anyhow::bail!(
                    "Unsupported pre-release Postgres state schema (TEXT attributes_json). \
                     Export it with `oxid` <= 0.1.6 or migrate the columns to JSONB manually; \
                     oxid will not drop existing tables."
                );
            }
        }

        // pgcrypto encrypts sensitive outputs. One install per database: when absent, in
        // `public` rather than whichever oxid schema initializes first. Wherever it is, it
        // stays there (other applications may use it); calls are qualified with its schema
        // (see `pgcrypto()`). May lack permission: only sensitive outputs need it.
        if !dry_run {
            let _ = sqlx::query("CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA public")
                .execute(&self.pool)
                .await;
        }

        if dry_run {
            // Reads only: a role without CREATE can dry-run too.
            let exists: bool =
                sqlx::query_scalar("SELECT to_regclass('schema_migrations') IS NOT NULL")
                    .fetch_one(&self.pool)
                    .await?;
            let current: i64 = match exists {
                true => {
                    sqlx::query_scalar(
                        "SELECT COALESCE(MAX(version), 0)::BIGINT FROM schema_migrations",
                    )
                    .fetch_one(&self.pool)
                    .await?
                }
                false => 0,
            };
            migration::ensure_not_newer(current)?;
            return Ok(migration::pending_versions(
                postgres_schema::PG_MIGRATIONS,
                current,
            ));
        }
        let mut tx = self.pool.begin().await?;
        // Serialize concurrent migrators (key is arbitrary but fixed).
        sqlx::query("SELECT pg_advisory_xact_lock(7364913829101)")
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS schema_migrations (
                version BIGINT PRIMARY KEY,
                applied_at TIMESTAMPTZ NOT NULL
            )",
        )
        .execute(&mut *tx)
        .await?;
        let current: i64 =
            sqlx::query_scalar("SELECT COALESCE(MAX(version), 0)::BIGINT FROM schema_migrations")
                .fetch_one(&mut *tx)
                .await?;
        migration::ensure_not_newer(current)?;
        let pending = migration::pending_versions(postgres_schema::PG_MIGRATIONS, current);
        for (version, stmts) in postgres_schema::PG_MIGRATIONS
            .iter()
            .filter(|(v, _)| *v > current)
        {
            for sql in *stmts {
                for statement in sql.split(';').map(str::trim).filter(|s| !s.is_empty()) {
                    sqlx::query(statement)
                        .execute(&mut *tx)
                        .await
                        .with_context(|| format!("Postgres migration {version} failed"))?;
                }
            }
            if *version == 6 {
                v6_marks(&mut tx)
                    .await
                    .context("Postgres migration 6 failed")?;
            }
            if *version == 8 {
                refresh_views(&mut tx, &self.schema, &["runs", "resource_history"])
                    .await
                    .context("Postgres migration 8 failed")?;
            }
            if *version == 9 {
                refresh_views(&mut tx, &self.schema, &["resources"])
                    .await
                    .context("Postgres migration 9 failed")?;
            }
            if *version == 10 {
                refresh_views(&mut tx, &self.schema, &["runs"])
                    .await
                    .context("Postgres migration 10 failed")?;
            }
            if *version == 11 {
                refresh_views(&mut tx, &self.schema, &["resources", "runs", "workspaces"])
                    .await
                    .context("Postgres migration 11 failed")?;
            }
            sqlx::query("INSERT INTO schema_migrations (version, applied_at) VALUES ($1, $2)")
                .bind(version)
                .bind(Self::now_dt())
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(pending)
    }

    // ─── Workspace Operations ───────────────────────────────────────────────

    async fn create_workspace(&self, name: &str) -> Result<String> {
        let id = uuid::Uuid::new_v4().to_string();
        let now = Self::now_dt();
        sqlx::query(
            "INSERT INTO workspaces (id, name, created_at, updated_at, lineage, serial)
             VALUES ($1, $2, $3, $4, $5, 0)",
        )
        .bind(&id)
        .bind(name)
        .bind(now)
        .bind(now)
        .bind(uuid::Uuid::new_v4().to_string())
        .execute(&self.pool)
        .await?;
        Ok(id)
    }

    async fn get_workspace(&self, name: &str) -> Result<Option<Workspace>> {
        let row = sqlx::query(
            "SELECT id, name, created_at, updated_at, COALESCE(lineage, '') AS lineage, serial,
                 pin_commit, pin_tree, pin_advance
             FROM workspaces WHERE name = $1",
        )
        .bind(name)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.as_ref().map(workspace_from_row))
    }

    async fn list_workspaces(&self) -> Result<Vec<Workspace>> {
        let rows = sqlx::query(
            "SELECT id, name, created_at, updated_at, COALESCE(lineage, '') AS lineage, serial,
                 pin_commit, pin_tree, pin_advance
             FROM workspaces ORDER BY name",
        )
        .fetch_all(&self.pool)
        .await?;

        Ok(rows.iter().map(workspace_from_row).collect())
    }

    async fn delete_workspace(&self, name: &str) -> Result<()> {
        sqlx::query("DELETE FROM workspaces WHERE name = $1")
            .bind(name)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn set_workspace_pin(
        &self,
        workspace_id: &str,
        pin: Option<&Pin>,
        only_if: Option<&str>,
    ) -> Result<bool> {
        let done = sqlx::query(
            "UPDATE workspaces SET pin_commit = $1, pin_tree = $2, pin_advance = $3, updated_at = $4
             WHERE id = $5 AND ($6::text IS NULL OR (pin_commit = $6 AND pin_advance))",
        )
        .bind(pin.map(|p| &p.commit))
        .bind(pin.and_then(|p| p.tree.as_ref()))
        .bind(pin.is_some_and(|p| p.advance))
        .bind(Self::now_dt())
        .bind(workspace_id)
        .bind(only_if)
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected() > 0)
    }

    async fn deleted_by(
        &self,
        workspace_id: &str,
        addresses: &[String],
    ) -> Result<HashMap<String, Revision>> {
        let rows = sqlx::query(
            "SELECT DISTINCT ON (h.address) h.address, h.action, r.config_commit, r.config_dirty,
                    r.config_tree, r.config_worktree, r.config_hash, r.id AS run_id
             FROM resource_history h LEFT JOIN runs r ON r.id = h.run_id AND r.operation = 'apply'
             WHERE h.workspace_id = $1 AND h.address = ANY($2)
             ORDER BY h.address, h.captured_at DESC",
        )
        .bind(workspace_id)
        .bind(addresses)
        .fetch_all(&self.pool)
        .await?;
        let mut out = HashMap::new();
        for row in rows {
            let action: String = row.try_get("action")?;
            let commit: Option<String> = row.try_get("config_commit")?;
            if action != "delete" || commit.is_none() {
                continue;
            }
            out.insert(
                row.try_get("address")?,
                Revision {
                    commit,
                    dirty: row.try_get("config_dirty")?,
                    tree: row.try_get("config_tree")?,
                    worktree: row.try_get("config_worktree")?,
                    config_hash: row.try_get("config_hash")?,
                    run_id: row.try_get("run_id")?,
                },
            );
        }
        Ok(out)
    }

    // ─── Resource CRUD ──────────────────────────────────────────────────────

    async fn get_resource(
        &self,
        workspace_id: &str,
        address: &str,
    ) -> Result<Option<ResourceState>> {
        let row = sqlx::query(
            "SELECT id, workspace_id, module_path, resource_type, resource_name,
                    resource_mode, provider_source, index_key, address, status,
                    attributes_json, sensitive_attrs, schema_version, created_at, updated_at, version, private, skip_destroy,
                 config_commit, config_dirty, config_tree, config_worktree, config_hash, config_run_id
             FROM resources WHERE workspace_id = $1 AND address = $2",
        )
        .bind(workspace_id)
        .bind(address)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(|r| resource_from_row(&r)))
    }

    async fn upsert_resource(&self, resource: &ResourceState) -> Result<()> {
        let attrs = parse_json(&resource.attributes_json);
        let sensitive = serde_json::to_value(&resource.sensitive_attrs)?;
        let created_at = parse_ts(&resource.created_at);
        let updated_at = parse_ts(&resource.updated_at);

        sqlx::query(
            "WITH up AS (
                INSERT INTO resources (id, workspace_id, module_path, resource_type, resource_name,
                    resource_mode, provider_source, index_key, address, status,
                    attributes_json, sensitive_attrs, schema_version, created_at, updated_at, version, private, skip_destroy,
                    config_commit, config_dirty, config_tree, config_worktree, config_hash, config_run_id)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, COALESCE((SELECT serial FROM workspaces WHERE id = $2), 0) + 1, $16, $17,
                    $18, $19, $20, $21, $22, $23)
                ON CONFLICT(workspace_id, address) DO UPDATE SET
                    status = EXCLUDED.status,
                    attributes_json = EXCLUDED.attributes_json,
                    sensitive_attrs = EXCLUDED.sensitive_attrs,
                    schema_version = EXCLUDED.schema_version,
                    updated_at = EXCLUDED.updated_at,
                    version = resources.version + 1,
                    private = EXCLUDED.private,
                    skip_destroy = EXCLUDED.skip_destroy,
                    config_commit = EXCLUDED.config_commit, config_dirty = EXCLUDED.config_dirty,
                    config_tree = EXCLUDED.config_tree, config_worktree = EXCLUDED.config_worktree,
                    config_hash = EXCLUDED.config_hash, config_run_id = EXCLUDED.config_run_id
                RETURNING workspace_id)
             UPDATE workspaces SET serial = serial + 1 WHERE id IN (SELECT workspace_id FROM up)",
        )
        .bind(&resource.id)
        .bind(&resource.workspace_id)
        .bind(&resource.module_path)
        .bind(&resource.resource_type)
        .bind(&resource.resource_name)
        .bind(&resource.resource_mode)
        .bind(&resource.provider_source)
        .bind(&resource.index_key)
        .bind(&resource.address)
        .bind(&resource.status)
        .bind(attrs)
        .bind(sensitive)
        .bind(resource.schema_version)
        .bind(created_at)
        .bind(updated_at)
        .bind(private_param(&resource.private))
        .bind(resource.skip_destroy)
        .bind(&resource.revision.commit)
        .bind(resource.revision.dirty)
        .bind(&resource.revision.tree)
        .bind(&resource.revision.worktree)
        .bind(&resource.revision.config_hash)
        .bind(&resource.revision.run_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn delete_resource(&self, workspace_id: &str, address: &str) -> Result<()> {
        sqlx::query(
            "WITH d AS (DELETE FROM resources WHERE workspace_id = $1 AND address = $2
                        RETURNING workspace_id)
             UPDATE workspaces SET serial = serial + 1 WHERE id IN (SELECT workspace_id FROM d)",
        )
        .bind(workspace_id)
        .bind(address)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn list_resources(
        &self,
        workspace_id: &str,
        filter: &ResourceFilter,
    ) -> Result<Vec<ResourceState>> {
        let mut sql = String::from(
            "SELECT id, workspace_id, module_path, resource_type, resource_name,
                    resource_mode, provider_source, index_key, address, status,
                    attributes_json, sensitive_attrs, schema_version, created_at, updated_at, version, private, skip_destroy,
                 config_commit, config_dirty, config_tree, config_worktree, config_hash, config_run_id
             FROM resources WHERE workspace_id = $1",
        );
        let mut param_values: Vec<String> = vec![workspace_id.to_string()];
        let mut param_idx = 2;

        if let Some(ref rt) = filter.resource_type {
            sql.push_str(&format!(" AND resource_type = ${}", param_idx));
            param_values.push(rt.clone());
            param_idx += 1;
        }
        if let Some(ref mp) = filter.module_path {
            sql.push_str(&format!(" AND module_path = ${}", param_idx));
            param_values.push(mp.clone());
            param_idx += 1;
        }
        if let Some(ref st) = filter.status {
            sql.push_str(&format!(" AND status = ${}", param_idx));
            param_values.push(st.clone());
            param_idx += 1;
        }
        if let Some(ref pat) = filter.address_pattern {
            sql.push_str(&format!(" AND address LIKE ${}", param_idx));
            param_values.push(pat.clone());
        }

        sql.push_str(" ORDER BY address");

        let mut query = sqlx::query(&sql);
        for val in &param_values {
            query = query.bind(val);
        }

        let rows = query.fetch_all(&self.pool).await?;
        Ok(rows.iter().map(resource_from_row).collect())
    }

    async fn count_resources(&self, workspace_id: &str) -> Result<usize> {
        let row = sqlx::query("SELECT COUNT(*) as count FROM resources WHERE workspace_id = $1")
            .bind(workspace_id)
            .fetch_one(&self.pool)
            .await?;
        let count: i64 = row.get("count");
        Ok(count as usize)
    }

    // ─── Dependencies ───────────────────────────────────────────────────────

    async fn set_dependencies(
        &self,
        resource_id: &str,
        depends_on: &[(String, String)],
    ) -> Result<()> {
        sqlx::query("DELETE FROM resource_dependencies WHERE resource_id = $1")
            .bind(resource_id)
            .execute(&self.pool)
            .await?;

        for (dep_id, dep_type) in depends_on {
            sqlx::query(
                "INSERT INTO resource_dependencies (resource_id, depends_on_id, dependency_type) VALUES ($1, $2, $3)",
            )
            .bind(resource_id)
            .bind(dep_id)
            .bind(dep_type)
            .execute(&self.pool)
            .await?;
        }
        Ok(())
    }

    async fn get_dependencies(&self, resource_id: &str) -> Result<Vec<String>> {
        let rows =
            sqlx::query("SELECT depends_on_id FROM resource_dependencies WHERE resource_id = $1")
                .bind(resource_id)
                .fetch_all(&self.pool)
                .await?;
        Ok(rows.iter().map(|r| r.get("depends_on_id")).collect())
    }

    async fn get_dependents(&self, resource_id: &str) -> Result<Vec<String>> {
        let rows =
            sqlx::query("SELECT resource_id FROM resource_dependencies WHERE depends_on_id = $1")
                .bind(resource_id)
                .fetch_all(&self.pool)
                .await?;
        Ok(rows.iter().map(|r| r.get("resource_id")).collect())
    }

    // ─── Locking ────────────────────────────────────────────────────────────

    async fn acquire_lock(
        &self,
        address: &str,
        workspace_id: &str,
        info: &LockInfo,
    ) -> Result<Lock> {
        let mut locks = self
            .acquire_locks_inner(
                workspace_id,
                &[address.to_string()],
                &info.locked_by,
                &info.operation,
                info.info.as_deref(),
                info.ttl_secs,
            )
            .await?;
        Ok(locks.remove(0))
    }

    async fn release_lock(&self, lock_id: &str) -> Result<()> {
        let result = sqlx::query("DELETE FROM resource_locks WHERE lock_id = $1")
            .bind(lock_id)
            .execute(&self.pool)
            .await?;
        if result.rows_affected() == 0 {
            anyhow::bail!("Lock {} not found", lock_id);
        }
        Ok(())
    }

    async fn force_unlock(&self, address: &str, workspace_id: &str) -> Result<bool> {
        let done = sqlx::query(
            "DELETE FROM resource_locks WHERE resource_address = $1 AND workspace_id = $2",
        )
        .bind(address)
        .bind(workspace_id)
        .execute(&self.pool)
        .await?;
        Ok(done.rows_affected() > 0)
    }

    async fn is_locked(&self, address: &str, workspace_id: &str) -> Result<Option<Lock>> {
        // Clean expired locks
        sqlx::query(
            "DELETE FROM resource_locks
             WHERE workspace_id = $1 AND expires_at IS NOT NULL AND expires_at < clock_timestamp()",
        )
        .bind(workspace_id)
        .execute(&self.pool)
        .await?;

        let row = sqlx::query(
            "SELECT resource_address, workspace_id, locked_at, locked_by, lock_id, operation, expires_at, info
             FROM resource_locks WHERE resource_address = $1 AND workspace_id = $2",
        )
        .bind(address)
        .bind(workspace_id)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(|r| Lock {
            resource_address: r.get("resource_address"),
            workspace_id: r.get("workspace_id"),
            locked_at: read_ts(&r, "locked_at"),
            locked_by: r.get("locked_by"),
            lock_id: r.get("lock_id"),
            operation: r.get("operation"),
            expires_at: read_optional_ts(&r, "expires_at"),
            info: r.get("info"),
        }))
    }

    async fn acquire_locks(
        &self,
        workspace_id: &str,
        addresses: &[String],
        holder: &str,
        ttl_secs: u64,
    ) -> Result<Vec<Lock>> {
        self.acquire_locks_inner(workspace_id, addresses, holder, "run", None, Some(ttl_secs))
            .await
    }

    async fn release_locks(&self, lock_ids: &[String]) -> Result<()> {
        sqlx::query("DELETE FROM resource_locks WHERE lock_id = ANY($1)")
            .bind(lock_ids)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn renew_locks(&self, lock_ids: &[String], ttl_secs: u64) -> Result<()> {
        // A TTL with no expiry (0, out of range) would turn the locks permanent: refused.
        let ttl = ttl_interval(Some(ttl_secs))
            .with_context(|| format!("invalid lock TTL {ttl_secs}s for a renewal"))?;
        // An expired lock stays lost: the run's writes were fenced off meanwhile.
        let renewed = sqlx::query(
            "UPDATE resource_locks SET expires_at = clock_timestamp() + make_interval(secs => $1)
             WHERE lock_id = ANY($2) AND (expires_at IS NULL OR expires_at >= clock_timestamp())",
        )
        .bind(ttl)
        .bind(lock_ids)
        .execute(&self.pool)
        .await?
        .rows_affected() as usize;
        if renewed < lock_ids.len() {
            return Err(StateError::LocksLost {
                lost: lock_ids.len() - renewed,
                held: lock_ids.len(),
            }
            .into());
        }
        Ok(())
    }

    async fn lock_holders(&self, workspace_id: &str) -> Result<Vec<String>> {
        Ok(sqlx::query_scalar(
            "SELECT DISTINCT locked_by FROM resource_locks
             WHERE workspace_id = $1 AND (expires_at IS NULL OR expires_at >= clock_timestamp())",
        )
        .bind(workspace_id)
        .fetch_all(&self.pool)
        .await?)
    }

    async fn release_holder(&self, workspace_id: &str, holder: &str) -> Result<usize> {
        let mut tx = self.pool.begin().await?;
        let released =
            sqlx::query("DELETE FROM resource_locks WHERE workspace_id = $1 AND locked_by = $2")
                .bind(workspace_id)
                .bind(holder)
                .execute(&mut *tx)
                .await?
                .rows_affected() as usize;
        // completed_at stays NULL: the run never completed, and when it stopped is unknown.
        sqlx::query(
            "UPDATE runs SET status = $3
             WHERE workspace_id = $1 AND holder = $2 AND status = $4",
        )
        .bind(workspace_id)
        .bind(holder)
        .bind(run_status::CRASHED)
        .bind(run_status::RUNNING)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(released)
    }

    // ─── Optimistic concurrency ─────────────────────────────────────────────

    async fn get_resource_versions(
        &self,
        workspace_id: &str,
        addresses: &[String],
    ) -> Result<HashMap<String, i64>> {
        let rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT address, version FROM resources WHERE workspace_id = $1 AND address = ANY($2)",
        )
        .bind(workspace_id)
        .bind(addresses)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().collect())
    }

    async fn locked_by_others(
        &self,
        workspace_id: &str,
        addresses: &[String],
        holder: &str,
    ) -> Result<Vec<String>> {
        Ok(sqlx::query_scalar(
            "SELECT resource_address FROM resource_locks
             WHERE workspace_id = $1 AND locked_by <> $3 AND (expires_at IS NULL OR expires_at >= clock_timestamp())
               AND resource_address = ANY($2)
             UNION
             SELECT p.address FROM pending_ops p JOIN runs r ON r.id = p.run_id
             WHERE p.workspace_id = $1 AND r.holder <> $3 AND p.address = ANY($2)
               AND EXISTS (SELECT 1 FROM resource_locks l
                 WHERE l.workspace_id = $1 AND l.locked_by = r.holder
                   AND (l.expires_at IS NULL OR l.expires_at >= clock_timestamp()))
             ORDER BY 1",
        )
        .bind(workspace_id)
        .bind(addresses)
        .bind(holder)
        .fetch_all(&self.pool)
        .await?)
    }

    async fn upsert_resource_checked(
        &self,
        r: &ResourceState,
        expected_version: Option<i64>,
    ) -> Result<i64> {
        upsert_checked(&mut *self.pool.acquire().await?, r, expected_version).await
    }

    async fn delete_resource_checked(
        &self,
        workspace_id: &str,
        address: &str,
        expected_version: i64,
    ) -> Result<()> {
        let mut conn = self.pool.acquire().await?;
        delete_checked(&mut conn, workspace_id, address, expected_version).await
    }

    async fn move_resources(&self, workspace_id: &str, moves: &[Move]) -> Result<Vec<i64>> {
        let mut tx = self.pool.begin().await?;
        let mut versions = Vec::with_capacity(moves.len());
        for m in moves {
            let (module_path, resource_name, index_key) = move_target(&m.to)?;
            fail_move_row(&m.from)?;
            if let Some(actual) = resource_version(&mut *tx, workspace_id, &m.to).await? {
                return Err(StateError::StaleResource {
                    address: m.to.clone(),
                    expected: None,
                    actual: Some(actual),
                }
                .into());
            }
            // A new version above the serial: versions never repeat for an address.
            let version: Option<i64> = sqlx::query_scalar(
                "UPDATE resources SET address = $1, module_path = $2, resource_name = $3, index_key = $4,
                    updated_at = now(), version = COALESCE((SELECT serial FROM workspaces WHERE id = $5), 0) + 1
                 WHERE workspace_id = $5 AND address = $6 AND version = $7
                 RETURNING version",
            )
            .bind(&m.to)
            .bind(&module_path)
            .bind(&resource_name)
            .bind(&index_key)
            .bind(workspace_id)
            .bind(&m.from)
            .bind(m.expected_version)
            .fetch_optional(&mut *tx)
            .await?;
            let Some(version) = version else {
                return Err(StateError::StaleResource {
                    address: m.from.clone(),
                    expected: Some(m.expected_version),
                    actual: resource_version(&mut *tx, workspace_id, &m.from).await?,
                }
                .into());
            };
            if let Some(r) = &m.revision {
                sqlx::query(
                    "UPDATE resources SET config_commit = $1, config_dirty = $2, config_tree = $3,
                        config_worktree = $4, config_hash = $5, config_run_id = $6
                     WHERE workspace_id = $7 AND address = $8",
                )
                .bind(&r.commit)
                .bind(r.dirty)
                .bind(&r.tree)
                .bind(&r.worktree)
                .bind(&r.config_hash)
                .bind(&r.run_id)
                .bind(workspace_id)
                .bind(&m.to)
                .execute(&mut *tx)
                .await?;
            }
            sqlx::query(
                "UPDATE resource_history SET address = $1 WHERE workspace_id = $2 AND address = $3",
            )
            .bind(&m.to)
            .bind(workspace_id)
            .bind(&m.from)
            .execute(&mut *tx)
            .await?;
            versions.push(version);
        }
        bump_serial(&mut *tx, workspace_id).await?;
        tx.commit().await?;
        Ok(versions)
    }

    // ─── Intent journal ─────────────────────────────────────────────────────

    async fn add_pending_op(&self, op: &PendingOp) -> Result<()> {
        insert_pending_op(&mut *self.pool.acquire().await?, op).await
    }

    async fn remove_pending_op(&self, id: &str) -> Result<()> {
        sqlx::query("DELETE FROM pending_ops WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn list_pending_ops(&self, workspace_id: &str, holder: &str) -> Result<Vec<PendingOp>> {
        let rows = sqlx::query(
            "SELECT id, workspace_id, run_id, address, action, planned_json, created_at
             FROM pending_ops p WHERE workspace_id = $1 AND NOT EXISTS (
                SELECT 1 FROM resource_locks l WHERE l.workspace_id = p.workspace_id
                  AND l.resource_address IN (p.address, $2) AND l.locked_by <> $3
                  AND (l.expires_at IS NULL OR l.expires_at >= clock_timestamp()))
             ORDER BY address, created_at",
        )
        .bind(workspace_id)
        .bind(WORKSPACE_LOCK_ADDRESS)
        .bind(holder)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.iter().map(pending_op_from_row).collect())
    }

    async fn clear_pending_ops(&self, workspace_id: &str, address: &str) -> Result<usize> {
        Ok(
            sqlx::query("DELETE FROM pending_ops WHERE workspace_id = $1 AND address = $2")
                .bind(workspace_id)
                .bind(address)
                .execute(&self.pool)
                .await?
                .rows_affected() as usize,
        )
    }

    async fn commit_change(
        &self,
        c: &ChangeCommit<'_>,
        fence: Option<&str>,
    ) -> Result<Option<i64>> {
        let mut tx = self.pool.begin().await?;
        check_fence(&mut tx, fence, [(c.workspace_id, c.address)]).await?;
        let version = write_change(&mut tx, c).await?;
        tx.commit().await?;
        Ok(version)
    }

    async fn commit_batch(
        &self,
        writes: &[BatchWrite<'_>],
        fence: Option<&str>,
    ) -> Result<Vec<Option<i64>>> {
        let mut tx = self.pool.begin().await?;
        check_fence(&mut tx, fence, writes.iter().map(BatchWrite::target)).await?;
        let out = match journal_order_free(writes) {
            true => write_batch_by_set(&mut tx, writes).await?,
            false => {
                let mut out = Vec::with_capacity(writes.len());
                for w in writes {
                    out.push(match w {
                        BatchWrite::Change(c) => write_change(&mut tx, c).await?,
                        BatchWrite::Journal(op) => {
                            insert_pending_op(&mut tx, op).await?;
                            None
                        }
                    });
                }
                out
            }
        };
        tx.commit().await.context(CommitUnknown)?;
        Ok(out)
    }

    async fn replace_provider(
        &self,
        workspace_id: &str,
        from: &str,
        to: &str,
        run_id: Option<&str>,
        fence: Option<&str>,
    ) -> Result<Vec<String>> {
        let (from, to) = provider_pair(from, to)?;
        let mut tx = self.pool.begin().await?;
        // No row locks: the fence keeps every fenced writer off the rows that change, locking
        // the whole workspace could deadlock with a run's batch, and each update checks the
        // value read (an unfenced write in between fails the whole replacement).
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT address, provider_source FROM resources WHERE workspace_id = $1",
        )
        .bind(workspace_id)
        .fetch_all(&mut *tx)
        .await?;
        let mut changes: Vec<(String, String, String)> = rows
            .into_iter()
            .filter_map(|(a, old)| replaced_provider(&old, &from, &to).map(|new| (a, old, new)))
            .collect();
        changes.sort(); // by address, bytewise as SQLite, whatever the database's collation
        check_fence(
            &mut tx,
            fence,
            changes.iter().map(|(a, ..)| (workspace_id, a.as_str())),
        )
        .await?;
        if changes.is_empty() {
            return Ok(vec![]);
        }
        for (address, old, new) in &changes {
            let n = sqlx::query(
                "UPDATE resources SET provider_source = $1, version = version + 1, updated_at = $2
                 WHERE workspace_id = $3 AND address = $4 AND provider_source = $5",
            )
            .bind(new)
            .bind(Self::now_dt())
            .bind(workspace_id)
            .bind(address)
            .bind(old)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            if n != 1 {
                anyhow::bail!("{}", replace_provider_raced(address));
            }
            let history = replace_provider_history(old, new);
            insert_history(
                &mut tx,
                workspace_id,
                address,
                action::REPLACE_PROVIDER,
                Some(&history),
                run_id,
            )
            .await?;
        }
        bump_serial(&mut *tx, workspace_id).await?;
        tx.commit().await.context(CommitUnknown)?;
        Ok(changes.into_iter().map(|(a, ..)| a).collect())
    }

    // ─── Outputs ────────────────────────────────────────────────────────────

    async fn set_output(
        &self,
        workspace_id: &str,
        module_path: &str,
        name: &str,
        value: &str,
        sensitive: bool,
        fence: Option<&str>,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        check_workspace_fence(&mut tx, workspace_id, fence).await?;
        self.write_output(&mut tx, workspace_id, module_path, name, value, sensitive)
            .await?;
        bump_serial(&mut *tx, workspace_id).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn get_output(
        &self,
        workspace_id: &str,
        module_path: &str,
        name: &str,
    ) -> Result<Option<OutputValue>> {
        let row = sqlx::query(
            "SELECT id, workspace_id, module_path, output_name, output_value, sensitive
             FROM resource_outputs WHERE workspace_id = $1 AND module_path = $2 AND output_name = $3",
        )
        .bind(workspace_id)
        .bind(module_path)
        .bind(name)
        .fetch_optional(&self.pool)
        .await?;
        match self
            .decrypt_outputs(row.as_ref().map(output_from_row).into_iter().collect())
            .await
            .pop()
        {
            Some(OutputValue {
                decrypt_error: Some(e),
                ..
            }) => Err(anyhow::anyhow!(e)),
            o => Ok(o),
        }
    }

    async fn list_outputs(
        &self,
        workspace_id: &str,
        module_path: Option<&str>,
    ) -> Result<Vec<OutputValue>> {
        let rows = sqlx::query(
            "SELECT id, workspace_id, module_path, output_name, output_value, sensitive
             FROM resource_outputs WHERE workspace_id = $1 AND ($2::text IS NULL OR module_path = $2)
             ORDER BY module_path, output_name",
        )
        .bind(workspace_id)
        .bind(module_path)
        .fetch_all(&self.pool)
        .await?;
        Ok(self
            .decrypt_outputs(rows.iter().map(output_from_row).collect())
            .await)
    }

    async fn retain_outputs(
        &self,
        workspace_id: &str,
        module_path: &str,
        keep: &[String],
        fence: Option<&str>,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        check_workspace_fence(&mut tx, workspace_id, fence).await?;
        sqlx::query(
            "WITH d AS (DELETE FROM resource_outputs
                        WHERE workspace_id = $1 AND module_path = $2
                          AND NOT (output_name = ANY($3))
                        RETURNING workspace_id)
             UPDATE workspaces SET serial = serial + 1
             WHERE id IN (SELECT DISTINCT workspace_id FROM d)",
        )
        .bind(workspace_id)
        .bind(module_path)
        .bind(keep)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn clear_outputs(&self, workspace_id: &str, module_path: &str) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("DELETE FROM resource_outputs WHERE workspace_id = $1 AND module_path = $2")
            .bind(workspace_id)
            .bind(module_path)
            .execute(&mut *tx)
            .await?;
        bump_serial(&mut *tx, workspace_id).await?;
        tx.commit().await?;
        Ok(())
    }

    // ─── Runs ───────────────────────────────────────────────────────────────

    async fn start_run(
        &self,
        workspace_id: &str,
        operation: &str,
        resources_planned: i32,
        provenance: &RunProvenance,
    ) -> Result<String> {
        self.insert_run(
            workspace_id,
            operation,
            run_status::RUNNING,
            resources_planned,
            None,
            provenance,
        )
        .await
    }

    async fn complete_run(
        &self,
        run_id: &str,
        status: &str,
        resources_succeeded: i32,
        resources_failed: i32,
        error_code: Option<&str>,
        error_message: Option<&str>,
    ) -> Result<()> {
        let now = Self::now_dt();
        sqlx::query(
            "UPDATE runs SET completed_at = $2, status = $3, resources_succeeded = $4, resources_failed = $5,
                error_code = $6, error_message = $7
             WHERE id = $1",
        )
        .bind(run_id)
        .bind(now)
        .bind(status)
        .bind(resources_succeeded)
        .bind(resources_failed)
        .bind(error_code)
        .bind(error_message)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn record_refused_run(
        &self,
        workspace_id: &str,
        operation: &str,
        provenance: &RunProvenance,
        error_code: &str,
        message: &str,
    ) -> Result<String> {
        self.insert_run(
            workspace_id,
            operation,
            run_status::REFUSED,
            0,
            Some((error_code, message)),
            provenance,
        )
        .await
    }

    async fn record_plan_run(
        &self,
        workspace_id: &str,
        provenance: &RunProvenance,
        resources_planned: i32,
    ) -> Result<String> {
        self.insert_run(
            workspace_id,
            PLAN_OPERATION,
            run_status::SUCCEEDED,
            resources_planned,
            None,
            provenance,
        )
        .await
    }

    async fn record_resource_results(
        &self,
        run_id: &str,
        results: &[ResourceResult],
    ) -> Result<()> {
        // One statement, which may change a row only once. A repeated address ends as
        // row-by-row upserts leave it: inserted from its first result, updated by its last.
        let mut first: HashMap<&str, usize> = HashMap::new();
        let mut last: HashMap<&str, usize> = HashMap::new();
        for (i, r) in results.iter().enumerate() {
            first.entry(r.address.as_str()).or_insert(i);
            last.insert(r.address.as_str(), i);
        }
        let (mut inserted, mut rows): (Vec<&ResourceResult>, Vec<&ResourceResult>) =
            (vec![], vec![]);
        for (i, r) in results.iter().enumerate() {
            if last[r.address.as_str()] == i {
                inserted.push(&results[first[r.address.as_str()]]);
                rows.push(r);
            }
        }
        let col = |f: fn(&ResourceResult) -> Option<&String>| -> Vec<Option<String>> {
            rows.iter().map(|r| f(r).cloned()).collect()
        };
        let ts = |f: fn(&ResourceResult) -> Option<&String>| -> Vec<Option<DateTime<Utc>>> {
            rows.iter().map(|r| f(r).map(|s| parse_ts(s))).collect()
        };
        let diff_json: Vec<Option<serde_json::Value>> = rows
            .iter()
            .map(|r| {
                r.diff_json
                    .as_ref()
                    .and_then(|s| serde_json::from_str(s).ok())
                    .map(jsonb_keys)
            })
            .collect();

        sqlx::query(
            "INSERT INTO run_resources (run_id, resource_address, action, status, started_at, completed_at, error_message, diff_json)
             SELECT $1, * FROM UNNEST($2::text[], $3::text[], $4::text[], $5::timestamptz[],
                                      $6::timestamptz[], $7::text[], $8::jsonb[])
             ON CONFLICT(run_id, resource_address) DO UPDATE SET
                status = EXCLUDED.status, completed_at = EXCLUDED.completed_at,
                error_message = EXCLUDED.error_message, diff_json = EXCLUDED.diff_json",
        )
        .bind(run_id)
        .bind(col(|r| Some(&r.address)))
        .bind(inserted.iter().map(|r| r.action.as_str()).collect::<Vec<_>>())
        .bind(col(|r| Some(&r.status)))
        .bind(
            inserted
                .iter()
                .map(|r| r.started_at.as_deref().map(parse_ts))
                .collect::<Vec<_>>(),
        )
        .bind(ts(|r| r.completed_at.as_ref()))
        .bind(col(|r| r.error_message.as_ref()))
        .bind(diff_json)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn get_latest_run(&self, workspace_id: &str) -> Result<Option<RunRecord>> {
        let row = sqlx::query(
            "SELECT id, workspace_id, started_at, completed_at, status, operation,
                    resources_planned, resources_succeeded, resources_failed, error_message, holder,
                    agent_id, error_code
             FROM runs WHERE workspace_id = $1 AND status <> $2 AND operation <> $3
             ORDER BY started_at DESC LIMIT 1",
        )
        .bind(workspace_id)
        .bind(run_status::REFUSED)
        .bind(PLAN_OPERATION)
        .fetch_optional(&self.pool)
        .await?;

        Ok(row.map(|r| run_from_row(&r)))
    }

    async fn list_runs(&self, workspace_id: &str, limit: usize) -> Result<Vec<RunRecord>> {
        let rows = sqlx::query(
            "SELECT id, workspace_id, started_at, completed_at, status, operation,
                    resources_planned, resources_succeeded, resources_failed, error_message, holder,
                    agent_id, error_code
             FROM runs WHERE workspace_id = $1 AND status <> $3 AND operation <> $4
             ORDER BY started_at DESC LIMIT $2",
        )
        .bind(workspace_id)
        .bind(limit as i64)
        .bind(run_status::REFUSED)
        .bind(PLAN_OPERATION)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows.iter().map(run_from_row).collect())
    }

    // ─── Resource History ────────────────────────────────────────────────────

    async fn record_resource_history(
        &self,
        workspace_id: &str,
        address: &str,
        action: &str,
        attributes_json: Option<&str>,
        run_id: Option<&str>,
    ) -> Result<()> {
        let id = uuid::Uuid::new_v4().to_string();
        let attrs = attributes_json.map(parse_json);
        // The server's clock, as `insert_history`.
        sqlx::query(
            "INSERT INTO resource_history (id, workspace_id, address, action, attributes_json, run_id, captured_at, stored_masked)
             VALUES ($1, $2, $3, $4, $5, $6, clock_timestamp(), 1)",
        )
        .bind(&id)
        .bind(workspace_id)
        .bind(address)
        .bind(action)
        .bind(attrs)
        .bind(run_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn get_resource_history(
        &self,
        workspace_id: &str,
        address: &str,
        limit: usize,
    ) -> Result<Vec<super::models::ResourceHistory>> {
        let rows = sqlx::query(
            "SELECT id, workspace_id, address, action, attributes_json::text, run_id, captured_at
             FROM resource_history
             WHERE workspace_id = $1 AND address = $2
             ORDER BY captured_at DESC
             LIMIT $3",
        )
        .bind(workspace_id)
        .bind(address)
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .iter()
            .map(|r| {
                let captured: DateTime<Utc> = r.get("captured_at");
                super::models::ResourceHistory {
                    id: r.get("id"),
                    workspace_id: r.get("workspace_id"),
                    address: r.get("address"),
                    action: r.get("action"),
                    attributes_json: r
                        .get::<Option<String>, _>("attributes_json")
                        .map(|t| serde_json::from_str(&t).map_or(t, |v| oxid_keys(v).to_string())),
                    run_id: r.get("run_id"),
                    captured_at: captured.to_rfc3339(),
                }
            })
            .collect())
    }

    // ─── Query ──────────────────────────────────────────────────────────────

    async fn query_with_columns(&self, sql: &str) -> Result<(Vec<String>, Vec<serde_json::Value>)> {
        check_query_functions(sql)?;
        // Read-only transaction; sqlx prepares the statement, so multiple
        // statements are rejected by the server. The connection is detached
        // (closed afterwards) so session state such as pg_advisory_lock() taken
        // by the query never leaks back into the pool.
        //
        // Who the query runs as, strongest first: its own login (OXID_QUERY_DATABASE_URL);
        // else the query role via SET ROLE, which a query can undo through functions that
        // run SQL text (the session user stays oxid's), so results are discarded when it
        // did. Never oxid's own user: it can read other schemas and the server catalogs.
        let mut conn = match &self.query_url {
            Some(url) => <sqlx::PgConnection as sqlx::Connection>::connect_with(&{
                let (options, warning) =
                    connect_options(&with_search_path(url, &self.schema), false)?;
                if let Some(warning) = warning {
                    eprintln!("{}", warning.red().bold());
                }
                options
            })
            .await
            .with_context(|| {
                format!(
                    "Failed to connect with OXID_QUERY_DATABASE_URL ({})",
                    redact_url(url)
                )
            })?,
            None => self.pool.acquire().await?.detach(),
        };
        let rows = {
            let mut tx = sqlx::Connection::begin(&mut conn).await?;
            sqlx::query("SET TRANSACTION READ ONLY")
                .execute(&mut *tx)
                .await?;
            // Bound, so any value is only ever a setting (an invalid one fails here).
            let timeout = &self.query_timeout;
            sqlx::query("SELECT set_config('statement_timeout', $1, true)")
                .bind(timeout)
                .execute(&mut *tx)
                .await
                .with_context(|| format!("invalid {QUERY_TIMEOUT_ENV}={timeout:?}"))?;
            if self.query_url.is_some() {
                // A URL that logs in as the state owner would run queries with all its rights.
                let user: String = sqlx::query_scalar("SELECT current_user::text")
                    .fetch_one(&mut *tx)
                    .await?;
                let owner: String = sqlx::query_scalar("SELECT current_user::text")
                    .fetch_one(&self.pool)
                    .await?;
                if user == owner {
                    anyhow::bail!(
                        "OXID_QUERY_DATABASE_URL logs in as {user}, oxid's own database user: \
                         it must log in as the query role {} (see `oxid state \
                         setup-query-role`)",
                        self.query_role
                    );
                }
            }
            let role_exists: bool = self.query_url.is_none()
                && sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)")
                    .bind(&self.query_role)
                    .fetch_one(&mut *tx)
                    .await?;
            if self.query_url.is_none() && !role_exists {
                anyhow::bail!(
                    "oxid query on PostgreSQL runs only as the read-only query role {}, which \
                     does not exist. Run `oxid state setup-query-role` once as the oxid database \
                     user (with OXID_QUERY_ROLE_PASSWORD set to give it a login, then set \
                     OXID_QUERY_DATABASE_URL to log in as it).",
                    self.query_role
                );
            }
            if role_exists {
                sqlx::query(&format!("SET LOCAL ROLE {}", self.query_role))
                    .execute(&mut *tx)
                    .await
                    .with_context(|| {
                        format!(
                            "Cannot switch to role {}; run `oxid state setup-query-role` as the oxid database user",
                            self.query_role
                        )
                    })?;
            }
            // Queries read the redacted views under the tables' names. A role that can still
            // read an oxid table, in this schema or any other holding oxid's tables (set up by
            // an earlier version), would see secrets: refused. (A `_redacted` schema holds views,
            // so its `resource_history` is not a table.)
            let views = query_view_schema(&self.schema)?;
            let ready: bool = sqlx::query_scalar(
                "SELECT to_regnamespace($1) IS NOT NULL
                    AND NOT EXISTS (SELECT 1 FROM pg_class c
                        JOIN pg_namespace n ON n.oid = c.relnamespace
                        WHERE c.relname::text = ANY($2)
                          AND EXISTS (SELECT 1 FROM pg_class h WHERE h.relnamespace = n.oid
                              AND h.relname = 'resource_history' AND h.relkind = 'r')
                          AND has_any_column_privilege(c.oid, 'SELECT'))
                    AND set_config('search_path', $1, true) IS NOT NULL",
            )
            .bind(&views)
            .bind(oxid_tables())
            .fetch_one(&mut *tx)
            .await
            .context("Failed to check the query role's access")?;
            if !ready {
                anyhow::bail!(
                    "oxid query reads state through redacted views that the query role {} \
                     cannot use yet (or it can still read the tables themselves); re-run \
                     `oxid state setup-query-role` as the oxid database user",
                    self.query_role
                );
            }
            let rows = sqlx::query(sql).fetch_all(&mut *tx).await.with_context(|| {
                match role_exists {
                    true => format!(
                        "query failed (run as role {}; if permission was denied on an oxid table, re-run `oxid state setup-query-role`)",
                        self.query_role
                    ),
                    false => "query failed".to_string(),
                }
            })?;
            if role_exists {
                let still: String = sqlx::query_scalar("SELECT current_user::text")
                    .fetch_one(&mut *tx)
                    .await?;
                if still != self.query_role {
                    anyhow::bail!(
                        "Refusing query results: the query switched away from role {}. \
                         Use OXID_QUERY_DATABASE_URL to run queries under their own login.",
                        self.query_role
                    );
                }
            }
            tx.rollback().await?;
            rows
        };
        let _ = sqlx::Connection::close(conn).await;

        let columns = super::query::unique_column_names(match rows.first() {
            Some(row) => row.columns().iter().map(|c| c.name().to_string()).collect(),
            None => Vec::new(),
        });
        let mut result = Vec::new();
        for row in &rows {
            let mut map = serde_json::Map::new();
            for (col, key) in row.columns().iter().zip(&columns) {
                let name = col.name();
                let value = pg_value_to_json(row, col.ordinal()).with_context(|| {
                    format!(
                        "column \"{name}\" ({}): cannot be shown; cast it, e.g. `{name}::text`",
                        col.type_info()
                    )
                })?;
                map.insert(key.clone(), value);
            }
            result.push(serde_json::Value::Object(map));
        }

        Ok((columns, result))
    }

    async fn query_schema(&self) -> Result<Vec<(String, Vec<String>)>> {
        // What `oxid query` reads: the redacted views, which exist once setup-query-role ran.
        let views = query_view_schema(&self.schema)?;
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT table_name::text, column_name::text FROM information_schema.columns
             WHERE table_schema = $1 ORDER BY table_name, ordinal_position",
        )
        .bind(&views)
        .fetch_all(&self.pool)
        .await?;
        if rows.is_empty() {
            anyhow::bail!(
                "oxid query is not set up on this PostgreSQL state yet: run `oxid state \
                 setup-query-role` once as the oxid database user"
            );
        }
        let mut schema: Vec<(String, Vec<String>)> = Vec::new();
        for (table, column) in rows {
            match schema.last_mut() {
                Some((t, columns)) if *t == table => columns.push(column),
                _ => schema.push((table, vec![column])),
            }
        }
        Ok(schema)
    }

    // ─── Import ─────────────────────────────────────────────────────────────

    async fn import_tfstate(&self, workspace_id: &str, state_json: &str) -> Result<ImportResult> {
        let state = TfState::parse(state_json)?;
        let (mut imported, mut skipped, mut warnings) = (0, 0, Vec::new());
        let now = Self::now_dt();
        // One transaction: a row that fails fails the import, which then writes nothing.
        let mut tx = self.pool.begin().await?;
        let roots: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT address, resource_type, attributes_json::text FROM resources
             WHERE workspace_id = $1 AND module_path = '' AND resource_mode = 'managed'",
        )
        .bind(workspace_id)
        .fetch_all(&mut *tx)
        .await?;
        state.refuse_collapsed(&roots)?;
        for (address, r, instance) in state.instances() {
            super::models::fail_tfstate_row(&address)?;
            let marks = instance.marks();
            let rows = sqlx::query(
                "INSERT INTO resources (id, workspace_id, module_path, resource_type, resource_name,
                    resource_mode, provider_source, index_key, address, status,
                    attributes_json, sensitive_attrs, schema_version, created_at, updated_at, version, private, skip_destroy)
                 VALUES ($1, $2, $15, $3, $4, $5, $6, $7, $8, $14, $9, $10, $11, $12, $12, COALESCE((SELECT serial FROM workspaces WHERE id = $2), 0) + 1, $13, $16)
                 ON CONFLICT(workspace_id, address) DO NOTHING",
            )
            .bind(uuid::Uuid::new_v4().to_string())
            .bind(workspace_id)
            .bind(&r.resource_type)
            .bind(&r.name)
            .bind(&r.mode)
            .bind(&r.provider)
            .bind(super::models::tfstate_index_key(instance.index_key.as_ref()))
            .bind(&address)
            .bind(jsonb_keys(instance.attributes.clone()))
            .bind(serde_json::to_value(&marks)?)
            .bind(instance.schema_version.unwrap_or(0))
            .bind(now)
            .bind(instance.private_bytes())
            .bind(instance.row_status())
            .bind(r.module_path())
            .bind(instance.skip_destroy)
            .execute(&mut *tx)
            .await
            .with_context(|| format!("Failed to import {address}"))?
            .rows_affected();
            if rows == 0 {
                skipped += 1;
                warnings.push(format!("Skipped {} (already exists)", address));
                continue;
            }
            imported += 1;
            let attrs = instance.history(&marks)?;
            insert_history(
                &mut tx,
                workspace_id,
                &address,
                "import",
                Some(&attrs),
                None,
            )
            .await?;
        }
        for (name, output) in &state.outputs {
            let value = serde_json::to_string(&output.value)?;
            let sensitive = output.sensitive.unwrap_or(false);
            self.write_output(&mut tx, workspace_id, "", name, &value, sensitive)
                .await
                .with_context(|| format!("Failed to import output \"{name}\""))?;
        }
        bump_serial(&mut *tx, workspace_id).await?;
        tx.commit().await?;
        Ok(ImportResult {
            imported,
            skipped,
            warnings,
        })
    }

    async fn sync_tfstate(
        &self,
        workspace_id: &str,
        state_json: &str,
        run_id: Option<&str>,
    ) -> Result<SyncResult> {
        let state = TfState::parse(state_json)?;
        let (mut added, mut removed) = (0, 0);
        let now = Self::now_dt();
        let mut seen = std::collections::HashSet::new();
        // One transaction: a row that fails fails the sync, which then writes nothing.
        let mut tx = self.pool.begin().await?;
        for (address, r, instance) in state.instances() {
            super::models::fail_tfstate_row(&address)?;
            let existing = sqlx::query(
                "SELECT attributes_json, sensitive_attrs FROM resources WHERE workspace_id = $1 AND address = $2",
            )
            .bind(workspace_id)
            .bind(&address)
            .fetch_optional(&mut *tx)
            .await?;
            let existing = existing.map(|row| {
                let attrs: serde_json::Value =
                    oxid_keys(row.try_get("attributes_json").unwrap_or_default());
                let stored: serde_json::Value = row
                    .try_get("sensitive_attrs")
                    .unwrap_or(serde_json::Value::Bool(false));
                (attrs, stored)
            });
            let action = match &existing {
                None => Some("create"),
                Some((old, _)) if *old != instance.attributes => Some("update"),
                _ => None,
            };
            let marks = match existing {
                // State without `sensitive_attributes` (before Terraform 0.15) keeps the marks
                // saved.
                Some((old, stored)) if instance.sensitive_attributes.is_null() => {
                    super::models::stored_marks(&stored, &old)
                }
                _ => instance.marks(),
            };
            sqlx::query(
                "INSERT INTO resources (id, workspace_id, module_path, resource_type, resource_name,
                    resource_mode, provider_source, index_key, address, status,
                    attributes_json, sensitive_attrs, schema_version, created_at, updated_at, version, private, skip_destroy)
                 VALUES ($1, $2, $15, $3, $4, $5, $6, $7, $8, $14, $9, $10, $11, $12, $12, COALESCE((SELECT serial FROM workspaces WHERE id = $2), 0) + 1, $13, $16)
                 ON CONFLICT(workspace_id, address) DO UPDATE SET
                    attributes_json = EXCLUDED.attributes_json,
                    sensitive_attrs = EXCLUDED.sensitive_attrs,
                    provider_source = EXCLUDED.provider_source,
                    status = EXCLUDED.status,
                    schema_version = EXCLUDED.schema_version,
                    private = EXCLUDED.private,
                    skip_destroy = EXCLUDED.skip_destroy,
                    updated_at = EXCLUDED.updated_at,
                    version = resources.version + 1,
                    config_commit = NULL, config_dirty = NULL, config_tree = NULL,
                    config_worktree = NULL, config_hash = NULL, config_run_id = NULL",
            )
            .bind(uuid::Uuid::new_v4().to_string())
            .bind(workspace_id)
            .bind(&r.resource_type)
            .bind(&r.name)
            .bind(&r.mode)
            .bind(&r.provider)
            .bind(super::models::tfstate_index_key(instance.index_key.as_ref()))
            .bind(&address)
            .bind(jsonb_keys(instance.attributes.clone()))
            .bind(serde_json::to_value(&marks)?)
            .bind(instance.schema_version.unwrap_or(0))
            .bind(now)
            .bind(instance.private_bytes())
            .bind(instance.row_status())
            .bind(r.module_path())
            .bind(instance.skip_destroy)
            .execute(&mut *tx)
            .await
            .with_context(|| format!("Failed to sync {address}"))?;
            if let Some(act) = action {
                added += 1;
                tracing::info!(
                    event = "state.sync.resource",
                    address = %address,
                    resource_type = %r.resource_type,
                    action = %act,
                    provider = %r.provider,
                    "Resource synced"
                );
                let attrs = instance.history(&marks)?;
                insert_history(&mut tx, workspace_id, &address, act, Some(&attrs), run_id).await?;
            }
            seen.insert(address);
        }
        for (name, output) in &state.outputs {
            let value = serde_json::to_string(&output.value)?;
            let sensitive = output.sensitive.unwrap_or(false);
            self.write_output(&mut tx, workspace_id, "", name, &value, sensitive)
                .await
                .with_context(|| format!("Failed to sync output \"{name}\""))?;
        }
        // Rows no longer in the state file are removed.
        let stored: Vec<String> =
            sqlx::query_scalar("SELECT address FROM resources WHERE workspace_id = $1")
                .bind(workspace_id)
                .fetch_all(&mut *tx)
                .await?;
        for address in stored.iter().filter(|a| !seen.contains(*a)) {
            super::models::fail_tfstate_row(address)?;
            sqlx::query("DELETE FROM resources WHERE workspace_id = $1 AND address = $2")
                .bind(workspace_id)
                .bind(address)
                .execute(&mut *tx)
                .await?;
            insert_history(&mut tx, workspace_id, address, "delete", None, run_id).await?;
            removed += 1;
        }
        bump_serial(&mut *tx, workspace_id).await?;
        tx.commit().await?;
        Ok(SyncResult {
            updated: added,
            added,
            removed,
        })
    }

    // ─── Providers ──────────────────────────────────────────────────────────

    async fn register_provider(
        &self,
        workspace_id: &str,
        source: &str,
        version: &str,
    ) -> Result<String> {
        let id = uuid::Uuid::new_v4().to_string();
        sqlx::query(
            "INSERT INTO providers (id, workspace_id, source, version)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT(workspace_id, source) DO UPDATE SET version = EXCLUDED.version",
        )
        .bind(&id)
        .bind(workspace_id)
        .bind(source)
        .bind(version)
        .execute(&self.pool)
        .await?;
        Ok(id)
    }

    async fn list_providers(&self, workspace_id: &str) -> Result<Vec<(String, String, String)>> {
        let rows = sqlx::query(
            "SELECT id, source, version FROM providers WHERE workspace_id = $1 ORDER BY source",
        )
        .bind(workspace_id)
        .fetch_all(&self.pool)
        .await?;

        Ok(rows
            .iter()
            .map(|r| (r.get("id"), r.get("source"), r.get("version")))
            .collect())
    }
}

// ─── Helper functions ───────────────────────────────────────────────────────

fn output_from_row(r: &sqlx::postgres::PgRow) -> OutputValue {
    OutputValue {
        id: r.get("id"),
        workspace_id: r.get("workspace_id"),
        module_path: r.get("module_path"),
        output_name: r.get("output_name"),
        output_value: r.get("output_value"),
        sensitive: r.get::<bool, _>("sensitive"),
        decrypt_error: None,
    }
}

/// Migration 6: marks saved as cty paths become oxid's, and their history is masked (see
/// `migration::sqlite_v6_marks`).
async fn v6_marks(tx: &mut sqlx::PgConnection) -> Result<()> {
    let rows = sqlx::query(
        "SELECT workspace_id, address, attributes_json, sensitive_attrs FROM resources WHERE sensitive_attrs <> '[]'::jsonb",
    )
    .fetch_all(&mut *tx)
    .await?;
    for row in rows {
        let stored: serde_json::Value = row.try_get("sensitive_attrs")?;
        if serde_json::from_value::<Vec<String>>(stored.clone()).is_ok() {
            continue;
        }
        let ws: String = row.try_get("workspace_id")?;
        let address: String = row.try_get("address")?;
        let attributes: serde_json::Value =
            oxid_keys(row.try_get("attributes_json").unwrap_or_default());
        let marks = super::models::stored_marks(&stored, &attributes);
        sqlx::query(
            "UPDATE resources SET sensitive_attrs = $1 WHERE workspace_id = $2 AND address = $3",
        )
        .bind(serde_json::to_value(&marks)?)
        .bind(&ws)
        .bind(&address)
        .execute(&mut *tx)
        .await?;
        let history = sqlx::query(
            "SELECT id, attributes_json FROM resource_history
             WHERE workspace_id = $1 AND address = $2 AND attributes_json IS NOT NULL",
        )
        .bind(&ws)
        .bind(&address)
        .fetch_all(&mut *tx)
        .await?;
        for h in history {
            let id: String = h.try_get("id")?;
            let state: serde_json::Value = oxid_keys(h.try_get("attributes_json")?);
            let masked = crate::executor::engine::history_attributes(&state, &marks)?;
            sqlx::query("UPDATE resource_history SET attributes_json = $1 WHERE id = $2")
                .bind(parse_json(&masked))
                .bind(&id)
                .execute(&mut *tx)
                .await?;
        }
    }
    Ok(())
}

fn resource_from_row(row: &sqlx::postgres::PgRow) -> ResourceState {
    // JSONB → serde_json::Value → String for model compatibility
    let attributes_json = read_jsonb_as_string(row, "attributes_json", "{}");

    // JSONB → serde_json::Value → Vec<String> (a column not read masks every attribute)
    let sensitive_val: serde_json::Value = row
        .try_get("sensitive_attrs")
        .unwrap_or(serde_json::Value::Bool(false));
    let sensitive_attrs = serde_json::from_value(sensitive_val.clone()).unwrap_or_else(|_| {
        let attributes = serde_json::from_str(&attributes_json).unwrap_or_default();
        super::models::stored_marks(&sensitive_val, &attributes)
    });

    ResourceState {
        id: row.try_get("id").unwrap_or_default(),
        workspace_id: row.try_get("workspace_id").unwrap_or_default(),
        module_path: row.try_get("module_path").unwrap_or_default(),
        resource_type: row.try_get("resource_type").unwrap_or_default(),
        resource_name: row.try_get("resource_name").unwrap_or_default(),
        resource_mode: row.try_get("resource_mode").unwrap_or_default(),
        provider_source: row.try_get("provider_source").unwrap_or_default(),
        index_key: row.try_get("index_key").unwrap_or_default(),
        address: row.try_get("address").unwrap_or_default(),
        status: row.try_get("status").unwrap_or_default(),
        attributes_json,
        sensitive_attrs,
        schema_version: row.try_get("schema_version").unwrap_or_default(),
        created_at: read_ts(row, "created_at"),
        updated_at: read_ts(row, "updated_at"),
        version: row.try_get("version").unwrap_or_default(),
        private: row
            .try_get::<Option<Vec<u8>>, _>("private")
            .ok()
            .flatten()
            .unwrap_or_default(),
        skip_destroy: row.try_get("skip_destroy").unwrap_or_default(),
        revision: Revision {
            commit: row.try_get("config_commit").unwrap_or_default(),
            dirty: row.try_get("config_dirty").unwrap_or_default(),
            tree: row.try_get("config_tree").unwrap_or_default(),
            worktree: row.try_get("config_worktree").unwrap_or_default(),
            config_hash: row.try_get("config_hash").unwrap_or_default(),
            run_id: row.try_get("config_run_id").unwrap_or_default(),
        },
    }
}

/// Empty private data is stored as NULL.
fn private_param(private: &[u8]) -> Option<&[u8]> {
    (!private.is_empty()).then_some(private)
}

fn workspace_from_row(r: &sqlx::postgres::PgRow) -> Workspace {
    Workspace {
        id: r.get("id"),
        name: r.get("name"),
        created_at: read_ts(r, "created_at"),
        updated_at: read_ts(r, "updated_at"),
        lineage: r.get("lineage"),
        serial: r.get("serial"),
        pin: r
            .try_get::<Option<String>, _>("pin_commit")
            .ok()
            .flatten()
            .map(|commit| Pin {
                commit,
                tree: r.try_get("pin_tree").unwrap_or_default(),
                advance: r.try_get("pin_advance").unwrap_or_default(),
            }),
    }
}

async fn bump_serial<'e, E: sqlx::PgExecutor<'e>>(ex: E, workspace_id: &str) -> Result<()> {
    sqlx::query("UPDATE workspaces SET serial = serial + 1 WHERE id = $1")
        .bind(workspace_id)
        .execute(ex)
        .await?;
    Ok(())
}

async fn resource_version<'e, E: sqlx::PgExecutor<'e>>(
    ex: E,
    workspace_id: &str,
    address: &str,
) -> Result<Option<i64>> {
    Ok(
        sqlx::query_scalar(
            "SELECT version FROM resources WHERE workspace_id = $1 AND address = $2",
        )
        .bind(workspace_id)
        .bind(address)
        .fetch_optional(ex)
        .await?,
    )
}

/// The checked insert/update of `upsert_resource_checked` on `conn` (a transaction or not).
async fn upsert_checked(
    conn: &mut sqlx::PgConnection,
    r: &ResourceState,
    expected_version: Option<i64>,
) -> Result<i64> {
    let attrs = parse_json(&r.attributes_json);
    let sensitive = serde_json::to_value(&r.sensitive_attrs)?;
    let updated_at = parse_ts(&r.updated_at);
    // One statement each: the row write and the workspace serial bump commit
    // together, and concurrent writers re-check the version predicate.
    let new_version: Option<i64> = match expected_version {
        None => {
            sqlx::query_scalar(
                "WITH up AS (
                    INSERT INTO resources (id, workspace_id, module_path, resource_type, resource_name,
                        resource_mode, provider_source, index_key, address, status,
                        attributes_json, sensitive_attrs, schema_version, created_at, updated_at, version, private, skip_destroy,
                        config_commit, config_dirty, config_tree, config_worktree, config_hash, config_run_id)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, COALESCE((SELECT serial FROM workspaces WHERE id = $2), 0) + 1, $16, $17,
                        $18, $19, $20, $21, $22, $23)
                    ON CONFLICT(workspace_id, address) DO NOTHING
                    RETURNING workspace_id, version),
                 s AS (UPDATE workspaces SET serial = serial + 1
                       WHERE id IN (SELECT workspace_id FROM up))
                 SELECT version FROM up",
            )
            .bind(&r.id)
            .bind(&r.workspace_id)
            .bind(&r.module_path)
            .bind(&r.resource_type)
            .bind(&r.resource_name)
            .bind(&r.resource_mode)
            .bind(&r.provider_source)
            .bind(&r.index_key)
            .bind(&r.address)
            .bind(&r.status)
            .bind(attrs)
            .bind(sensitive)
            .bind(r.schema_version)
            .bind(parse_ts(&r.created_at))
            .bind(updated_at)
            .bind(private_param(&r.private))
            .bind(r.skip_destroy)
            .bind(&r.revision.commit)
            .bind(r.revision.dirty)
            .bind(&r.revision.tree)
            .bind(&r.revision.worktree)
            .bind(&r.revision.config_hash)
            .bind(&r.revision.run_id)
            .fetch_optional(&mut *conn)
            .await?
        }
        Some(v) => {
            sqlx::query_scalar(
                "WITH up AS (
                    UPDATE resources SET status = $1, attributes_json = $2, sensitive_attrs = $3,
                        schema_version = $4, updated_at = $5, version = version + 1, private = $9,
                        skip_destroy = $10, config_commit = $11, config_dirty = $12,
                        config_tree = $13, config_worktree = $14, config_hash = $15,
                        config_run_id = $16
                    WHERE workspace_id = $6 AND address = $7 AND version = $8
                    RETURNING workspace_id, version),
                 s AS (UPDATE workspaces SET serial = serial + 1
                       WHERE id IN (SELECT workspace_id FROM up))
                 SELECT version FROM up",
            )
            .bind(&r.status)
            .bind(attrs)
            .bind(sensitive)
            .bind(r.schema_version)
            .bind(updated_at)
            .bind(&r.workspace_id)
            .bind(&r.address)
            .bind(v)
            .bind(private_param(&r.private))
            .bind(r.skip_destroy)
            .bind(&r.revision.commit)
            .bind(r.revision.dirty)
            .bind(&r.revision.tree)
            .bind(&r.revision.worktree)
            .bind(&r.revision.config_hash)
            .bind(&r.revision.run_id)
            .fetch_optional(&mut *conn)
            .await?
        }
    };
    match new_version {
        Some(v) => Ok(v),
        None => Err(StateError::StaleResource {
            address: r.address.clone(),
            expected: expected_version,
            actual: resource_version(&mut *conn, &r.workspace_id, &r.address).await?,
        }
        .into()),
    }
}

/// The checked delete of `delete_resource_checked` on `conn` (a transaction or not).
async fn delete_checked(
    conn: &mut sqlx::PgConnection,
    workspace_id: &str,
    address: &str,
    expected_version: i64,
) -> Result<()> {
    let deleted: Option<String> = sqlx::query_scalar(
        "WITH d AS (DELETE FROM resources
                    WHERE workspace_id = $1 AND address = $2 AND version = $3
                    RETURNING workspace_id),
         s AS (UPDATE workspaces SET serial = serial + 1
               WHERE id IN (SELECT workspace_id FROM d))
         SELECT workspace_id FROM d",
    )
    .bind(workspace_id)
    .bind(address)
    .bind(expected_version)
    .fetch_optional(&mut *conn)
    .await?;
    if deleted.is_none() {
        return Err(StateError::StaleResource {
            address: address.to_string(),
            expected: Some(expected_version),
            actual: resource_version(&mut *conn, workspace_id, address).await?,
        }
        .into());
    }
    Ok(())
}

/// `commit_change`'s writes, in the caller's transaction `conn`.
async fn write_change(conn: &mut sqlx::PgConnection, c: &ChangeCommit<'_>) -> Result<Option<i64>> {
    let version = write_row(&mut *conn, c).await?;
    insert_history(
        &mut *conn,
        c.workspace_id,
        c.address,
        c.history_action,
        c.history_attributes,
        c.run_id,
    )
    .await?;
    match c.clears {
        JournalClear::Op(id) => {
            sqlx::query("DELETE FROM pending_ops WHERE id = $1")
                .bind(id)
                .execute(&mut *conn)
                .await?;
        }
        JournalClear::Address => {
            sqlx::query("DELETE FROM pending_ops WHERE workspace_id = $1 AND address = $2")
                .bind(c.workspace_id)
                .bind(c.address)
                .execute(&mut *conn)
                .await?;
        }
        JournalClear::Nothing => {}
    }
    if let Some(op) = c.journal {
        insert_pending_op(&mut *conn, op).await?;
    }
    Ok(version)
}

/// A change's checked row write (see `commit_change`).
async fn write_row(conn: &mut sqlx::PgConnection, c: &ChangeCommit<'_>) -> Result<Option<i64>> {
    Ok(match c.write {
        RowWrite::Upsert(r, expected) => Some(upsert_checked(&mut *conn, r, expected).await?),
        RowWrite::Delete(expected) => {
            delete_checked(&mut *conn, c.workspace_id, c.address, expected).await?;
            None
        }
        RowWrite::Keep => None,
    })
}

/// Whether a batch's journal writes may run in any order: none clears a whole address, and
/// none clears a row the batch adds (so each clear and add touch different rows).
fn journal_order_free(writes: &[BatchWrite<'_>]) -> bool {
    let mut added = std::collections::HashSet::new();
    let mut cleared = Vec::new();
    for w in writes {
        match w {
            BatchWrite::Journal(op) => {
                added.insert(op.id.as_str());
            }
            BatchWrite::Change(c) => {
                match c.clears {
                    JournalClear::Address => return false,
                    JournalClear::Op(id) => cleared.push(id),
                    JournalClear::Nothing => {}
                }
                if let Some(op) = c.journal {
                    added.insert(op.id.as_str());
                }
            }
        }
    }
    !cleared.iter().any(|id| added.contains(id))
}

/// `commit_batch` with few round trips: each change's checked row write, then every history
/// row, journal row added and journal row cleared in one statement each. Only for batches
/// whose journal writes may run in any order (see [`journal_order_free`]).
async fn write_batch_by_set(
    conn: &mut sqlx::PgConnection,
    writes: &[BatchWrite<'_>],
) -> Result<Vec<Option<i64>>> {
    let mut out = Vec::with_capacity(writes.len());
    let mut changes = Vec::new();
    let mut added: Vec<&PendingOp> = Vec::new();
    for w in writes {
        match w {
            BatchWrite::Change(c) => {
                out.push(write_row(&mut *conn, c).await?);
                changes.push(c);
                added.extend(c.journal);
            }
            BatchWrite::Journal(op) => {
                out.push(None);
                added.push(op);
            }
        }
    }
    if !changes.is_empty() {
        // The server's clock, as `insert_history`.
        sqlx::query(
            "INSERT INTO resource_history (id, workspace_id, address, action, attributes_json, run_id, captured_at, stored_masked)
             SELECT *, clock_timestamp(), 1 FROM UNNEST($1::text[], $2::text[], $3::text[], $4::text[], $5::jsonb[], $6::text[])",
        )
        .bind(
            changes
                .iter()
                .map(|_| uuid::Uuid::new_v4().to_string())
                .collect::<Vec<_>>(),
        )
        .bind(changes.iter().map(|c| c.workspace_id).collect::<Vec<_>>())
        .bind(changes.iter().map(|c| c.address).collect::<Vec<_>>())
        .bind(changes.iter().map(|c| c.history_action).collect::<Vec<_>>())
        .bind(
            changes
                .iter()
                .map(|c| c.history_attributes.map(parse_json))
                .collect::<Vec<_>>(),
        )
        .bind(changes.iter().map(|c| c.run_id).collect::<Vec<_>>())
        .execute(&mut *conn)
        .await?;
    }
    if !added.is_empty() {
        sqlx::query(
            "INSERT INTO pending_ops (id, workspace_id, run_id, address, action, planned_json, created_at)
             SELECT * FROM UNNEST($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::jsonb[], $7::timestamptz[])",
        )
        .bind(added.iter().map(|o| o.id.as_str()).collect::<Vec<_>>())
        .bind(added.iter().map(|o| o.workspace_id.as_str()).collect::<Vec<_>>())
        .bind(added.iter().map(|o| o.run_id.as_deref()).collect::<Vec<_>>())
        .bind(added.iter().map(|o| o.address.as_str()).collect::<Vec<_>>())
        .bind(added.iter().map(|o| o.action.as_str()).collect::<Vec<_>>())
        .bind(
            added
                .iter()
                .map(|o| o.planned_json.as_deref().map(journal_json))
                .collect::<Vec<_>>(),
        )
        .bind(
            added
                .iter()
                .map(|o| parse_ts(&o.created_at))
                .collect::<Vec<_>>(),
        )
        .execute(&mut *conn)
        .await?;
    }
    let cleared: Vec<&str> = changes
        .iter()
        .filter_map(|c| match c.clears {
            JournalClear::Op(id) => Some(id),
            _ => None,
        })
        .collect();
    if !cleared.is_empty() {
        sqlx::query("DELETE FROM pending_ops WHERE id = ANY($1)")
            .bind(&cleared)
            .execute(&mut *conn)
            .await?;
    }
    Ok(out)
}

/// The fence of `commit_change` / `commit_batch`, first in their transaction. The holder's
/// lock rows are locked FOR KEY SHARE (in address order) until the commit: a concurrent
/// unlock or reclaim (a DELETE) waits for it, while renewal (an UPDATE of `expires_at`, no key)
/// does not.
async fn check_fence<'a>(
    conn: &mut sqlx::PgConnection,
    holder: Option<&str>,
    targets: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<()> {
    let Some(holder) = holder else {
        return Ok(());
    };
    let mut by_ws: std::collections::BTreeMap<&str, Vec<&str>> = Default::default();
    for (ws, address) in targets {
        by_ws.entry(ws).or_default().push(address);
    }
    for (ws, addresses) in by_ws {
        let held: Vec<String> = sqlx::query_scalar(
            "SELECT resource_address FROM resource_locks
             WHERE workspace_id = $1 AND locked_by = $2
               AND (resource_address = ANY($3) OR resource_address = $4)
               AND (expires_at IS NULL OR expires_at >= clock_timestamp())
             ORDER BY resource_address FOR KEY SHARE",
        )
        .bind(ws)
        .bind(holder)
        .bind(&addresses)
        .bind(WORKSPACE_LOCK_ADDRESS)
        .fetch_all(&mut *conn)
        .await?;
        if held.iter().any(|a| a == WORKSPACE_LOCK_ADDRESS) {
            continue;
        }
        if let Some(lost) = addresses.iter().find(|a| !held.iter().any(|h| h == *a)) {
            return Err(StateError::NotLocked {
                address: lost.to_string(),
            }
            .into());
        }
    }
    Ok(())
}

/// The fence of a workspace-wide write (outputs): `holder` has some unexpired lock there, held
/// FOR KEY SHARE until the commit (as [`check_fence`]).
async fn check_workspace_fence(
    conn: &mut sqlx::PgConnection,
    workspace_id: &str,
    holder: Option<&str>,
) -> Result<()> {
    let Some(holder) = holder else {
        return Ok(());
    };
    let held: Option<String> = sqlx::query_scalar(
        "SELECT resource_address FROM resource_locks
         WHERE workspace_id = $1 AND locked_by = $2
           AND (expires_at IS NULL OR expires_at >= clock_timestamp())
         ORDER BY resource_address LIMIT 1 FOR KEY SHARE",
    )
    .bind(workspace_id)
    .bind(holder)
    .fetch_optional(&mut *conn)
    .await?;
    if held.is_none() {
        return Err(StateError::NotLocked {
            address: "the workspace's outputs".to_string(),
        }
        .into());
    }
    Ok(())
}

async fn insert_history(
    conn: &mut sqlx::PgConnection,
    workspace_id: &str,
    address: &str,
    action: &str,
    attributes_json: Option<&str>,
    run_id: Option<&str>,
) -> Result<()> {
    // The server's clock: `deleted_by` takes the newest row, whichever runner wrote it.
    sqlx::query(
        "INSERT INTO resource_history (id, workspace_id, address, action, attributes_json, run_id, captured_at, stored_masked)
         VALUES ($1, $2, $3, $4, $5, $6, clock_timestamp(), 1)",
    )
    .bind(uuid::Uuid::new_v4().to_string())
    .bind(workspace_id)
    .bind(address)
    .bind(action)
    .bind(attributes_json.map(parse_json))
    .bind(run_id)
    .execute(conn)
    .await?;
    Ok(())
}

async fn insert_pending_op(conn: &mut sqlx::PgConnection, op: &PendingOp) -> Result<()> {
    sqlx::query(
        "INSERT INTO pending_ops (id, workspace_id, run_id, address, action, planned_json, created_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7)",
    )
    .bind(&op.id)
    .bind(&op.workspace_id)
    .bind(&op.run_id)
    .bind(&op.address)
    .bind(&op.action)
    .bind(op.planned_json.as_deref().map(journal_json))
    .bind(parse_ts(&op.created_at))
    .execute(conn)
    .await?;
    Ok(())
}

fn pending_op_from_row(r: &sqlx::postgres::PgRow) -> PendingOp {
    PendingOp {
        id: r.get("id"),
        workspace_id: r.get("workspace_id"),
        run_id: r.get("run_id"),
        address: r.get("address"),
        action: r.get("action"),
        planned_json: r
            .get::<Option<serde_json::Value>, _>("planned_json")
            .map(|v| oxid_keys(v).to_string()),
        created_at: read_ts(r, "created_at"),
    }
}

fn run_from_row(row: &sqlx::postgres::PgRow) -> RunRecord {
    RunRecord {
        id: row.try_get("id").unwrap_or_default(),
        workspace_id: row.try_get("workspace_id").unwrap_or_default(),
        started_at: read_ts(row, "started_at"),
        completed_at: read_optional_ts(row, "completed_at"),
        status: row.try_get("status").unwrap_or_default(),
        operation: row.try_get("operation").unwrap_or_default(),
        resources_planned: row.try_get("resources_planned").unwrap_or_default(),
        resources_succeeded: row.try_get("resources_succeeded").unwrap_or_default(),
        resources_failed: row.try_get("resources_failed").unwrap_or_default(),
        error_message: row.try_get("error_message").unwrap_or_default(),
        holder: row.try_get("holder").unwrap_or_default(),
        agent_id: row.try_get("agent_id").unwrap_or_default(),
        error_code: row.try_get("error_code").unwrap_or_default(),
    }
}
