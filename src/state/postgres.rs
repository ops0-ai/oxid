use anyhow::{Context, Result};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use colored::Colorize;
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use sqlx::{Column, PgPool, Row};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, PoisonError};

use super::backend::StateBackend;
use super::crypto::{self, KeyCache, KeyRow, Reseal, ResealReport};
use super::error::{redact_url, CommitUnknown, Refused, StateError};
use super::keys;
use super::lock::lock_expiry;
use super::migration::{self, SchemaAccess};
use super::models::*;
use super::postgres_schema;
use super::side_tables;

/// `oxid state setup-roles` and the writers' scopes.
#[path = "postgres_roles.rs"]
pub mod roles;

/// PostgreSQL-backed state store for team/production workflows.
/// Uses connection pooling via sqlx for concurrent access.
/// Uses native Postgres types: JSONB, TIMESTAMPTZ, BOOLEAN.
pub struct PostgresBackend {
    pub(super) pool: PgPool,
    /// The schema oxid's tables live in.
    pub(super) schema: String,
    /// Role `oxid query` runs as when it exists (see [`Self::setup_query_role`]).
    query_role: String,
    /// `OXID_QUERY_DATABASE_URL`: `oxid query` logs in as the query role itself.
    query_url: Option<String>,
    /// `oxid query`'s statement timeout (`OXID_QUERY_TIMEOUT`, else 30s).
    query_timeout: String,
    /// `OXID_STATE_ENCRYPTION_KEY`: the passphrase sensitive outputs are encrypted with.
    /// Without it sensitive outputs are not stored (writing one fails).
    encryption_key: Option<String>,
    /// Workspace keys of state encryption (`state::keys`); encrypted workspaces never use
    /// pgcrypto or `encryption_key`.
    keys: KeyCache,
    /// What the last open found this oxid may do (design 0010, 4.2).
    access: Mutex<SchemaAccess>,
    /// Whether this login may write state (not a read-only login or a standby; design 0010,
    /// 4.4), as the last open found.
    login_writes: AtomicBool,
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
        // Wrapped data keys are never for queries (writers read them, see postgres_roles).
        .filter(|t| t != "encryption_keys")
        .filter(|t| !postgres_schema::PRIVATE_TABLES.contains(&t.as_str()))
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

/// The version of `<views>.oxid_redact` this oxid makes, in the function's comment: `oxid query`
/// refuses views made with another (an earlier one missed values copied from sensitive ones).
const REDACT_VERSION: u32 = 2;
const REDACT_COMMENT: &str = "oxid query redaction ";
/// In this oxid's `oxid_redact` body (0.11.2 on): a body without it (made by 0.11.1's
/// `setup-query-role`, whose comment says version 2 too) is made again by a writer.
const REDACT_BODY: &str = "oxid query redaction body 4";

/// `<views>.oxid_redact(attrs, marks, source, source_marks)`, as
/// `engine::query_redacted` (which SQLite runs): `attrs` as plain JSON (each dynamic value
/// without its type wrapper), with what each mark in `marks` points to (its whole top-level
/// attribute when the path is not there), and each value outside `id` showing a value `source`
/// holds under `source_marks`, read `"(sensitive value)"`. A string shows a string value when
/// it equals it or, for one of 4+ characters, contains it, also as JSON escapes it; a number
/// or boolean when it equals one. The words of a dynamic value's type are no secret. Fails
/// closed: NULL when `attrs` is not an object or a marks argument is not an array of strings
/// (a NULL `source` has no secrets). Each row's secrets are read once (the long ones as `LIKE`
/// patterns, matched in C by `LIKE ANY`). Its own search path: it sees raw values, so a
/// caller's search path must not choose the functions and operators it runs.
/// [`REDACT_VERSION`] stays 2: this body masks the same secrets as 0.11.1's and shows more of
/// the rest, so an earlier 0.11 binary keeps querying views made with it.
fn redact_function_sql(views: &str) -> [String; 3] {
    [
        format!(
            r#"CREATE OR REPLACE FUNCTION {views}.oxid_redact(attrs jsonb, marks jsonb,
  source jsonb, source_marks jsonb)
RETURNS jsonb LANGUAGE plpgsql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $f$
-- {REDACT_BODY}
DECLARE
  typed text := chr(1) || 'oxid:typed';
  exact text[] := '{{}}';
  long text[] := '{{}}';
  scalars jsonb[] := '{{}}';
  steps text := E'\\[("(?:[^"\\\\]|\\\\.)*"|[0-9]+)\\]';
  w text; m text; top text; step text; rest text; p text[]; v jsonb; leaf jsonb; s text; e text;
  found text[];
BEGIN
  IF jsonb_typeof(attrs) IS DISTINCT FROM 'object' OR jsonb_typeof(marks) IS DISTINCT FROM 'array'
    OR EXISTS (SELECT 1 FROM jsonb_array_elements(marks) x WHERE jsonb_typeof(x) <> 'string') THEN
    RETURN NULL;
  END IF;
  IF source IS NOT NULL THEN
    IF jsonb_typeof(source) IS DISTINCT FROM 'object'
      OR jsonb_typeof(source_marks) IS DISTINCT FROM 'array'
      OR EXISTS (SELECT 1 FROM jsonb_array_elements(source_marks) x
        WHERE jsonb_typeof(x) <> 'string') THEN
      RETURN NULL;
    END IF;
    FOR m IN SELECT jsonb_array_elements_text(source_marks) LOOP
      top := split_part(m, '[', 1);
      CONTINUE WHEN top = 'id' OR NOT source ? top;
      -- The value the mark's path points to (`input["k"][0]`), else its whole attribute.
      v := source -> top;
      FOR step IN SELECT x[1] FROM regexp_matches(substr(m, length(top) + 1),
          E'\\[("(?:[^"\\\\]|\\\\.)*"|[0-9]+)\\]', 'g') x LOOP
        IF jsonb_typeof(v) = 'object' AND v ? typed THEN v := v -> typed -> 1; END IF;
        v := CASE WHEN left(step, 1) = '"' THEN v -> (step::jsonb #>> '{{}}')
          ELSE v -> step::int END;
        EXIT WHEN v IS NULL;
      END LOOP;
      v := coalesce(v, source -> top);
      found := '{{}}';
      FOR leaf IN SELECT jsonb_path_query(v, 'strict $.**') LOOP
        IF jsonb_typeof(leaf) IN ('number', 'boolean') THEN
          scalars := scalars || leaf;
          -- Its text too (a number in a string, `port-48213`), as a string secret is matched.
          found := found || CASE jsonb_typeof(leaf)
            WHEN 'number' THEN trim_scale((leaf::text)::numeric)::text ELSE leaf::text END;
        ELSIF jsonb_typeof(leaf) = 'string' THEN
          found := found || (leaf #>> '{{}}');
        ELSIF jsonb_typeof(leaf) = 'object' THEN
          -- A marked map's keys too: a copy of it shows them.
          found := found || ARRAY(SELECT k FROM jsonb_object_keys(leaf) k WHERE k <> typed);
        END IF;
      END LOOP;
      FOREACH s IN ARRAY found LOOP
        CONTINUE WHEN s IN ('', 'bool', 'number', 'string', 'dynamic', 'list', 'map', 'set',
          'object', 'tuple');
        -- As JSON escapes it too (a copy inside a JSON document).
        e := to_jsonb(s)::text;
        e := substr(e, 2, length(e) - 2);
        FOREACH w IN ARRAY CASE WHEN e = s THEN ARRAY[s] ELSE ARRAY[s, e] END LOOP
          exact := exact || w;
          -- `LIKE '%<x>%'`, its `\`, `%` and `_` escaped.
          IF char_length(s) >= 4 THEN
            long := long || ('%' || replace(replace(replace(w, E'\\', E'\\\\'), '%', E'\\%'),
              '_', E'\\_') || '%');
          END IF;
        END LOOP;
      END LOOP;
    END LOOP;
  END IF;
  -- Plain JSON: each value written with its type replaced by the value, the deepest first
  -- (a path holds the wrappers above it).
  -- (Only where there is one: most rows hold none.)
  FOR p IN WITH RECURSIVE t(tp, tv) AS (
      SELECT ARRAY[]::text[], attrs WHERE strpos(attrs::text, 'oxid:typed') > 0
      UNION ALL
      SELECT t.tp || c.ck, c.cv FROM t, LATERAL (
        SELECT key, value FROM jsonb_each(CASE WHEN jsonb_typeof(t.tv) = 'object' THEN t.tv END)
        UNION ALL
        SELECT (o - 1)::text, value FROM jsonb_array_elements(
          CASE WHEN jsonb_typeof(t.tv) = 'array' THEN t.tv END) WITH ORDINALITY a(value, o)
      ) c(ck, cv))
    SELECT tp FROM t WHERE cardinality(tp) > 0 AND jsonb_typeof(tv) = 'object' AND tv ? typed
      AND jsonb_typeof(tv -> typed) = 'array' AND jsonb_array_length(tv -> typed) = 2
    ORDER BY cardinality(tp) DESC LOOP
    attrs := jsonb_set(attrs, p, attrs #> (p || ARRAY[typed, '1']));
  END LOOP;
  -- What each mark points to, else its whole attribute.
  FOR m IN SELECT jsonb_array_elements_text(marks) LOOP
    top := split_part(m, '[', 1);
    CONTINUE WHEN NOT attrs ? top;
    rest := substr(m, length(top) + 1);
    p := ARRAY[top];
    FOR step IN SELECT x[1] FROM regexp_matches(rest, steps, 'g') x LOOP
      p := p || CASE WHEN left(step, 1) = '"' THEN step::jsonb #>> '{{}}' ELSE step END;
    END LOOP;
    IF regexp_replace(rest, steps, '', 'g') <> '' OR attrs #> p IS NULL THEN
      p := ARRAY[top];
    END IF;
    attrs := jsonb_set(attrs, p, to_jsonb('(sensitive value)'::text));
  END LOOP;
  -- Each value outside `id` showing a secret.
  IF cardinality(exact) > 0 OR cardinality(scalars) > 0 THEN
    FOR p IN WITH RECURSIVE t(tp, tv) AS (
        SELECT ARRAY[key], value FROM jsonb_each(attrs) WHERE key <> 'id'
        UNION ALL
        SELECT t.tp || c.ck, c.cv FROM t, LATERAL (
          SELECT key, value FROM jsonb_each(CASE WHEN jsonb_typeof(t.tv) = 'object' THEN t.tv END)
          UNION ALL
          SELECT (o - 1)::text, value FROM jsonb_array_elements(
            CASE WHEN jsonb_typeof(t.tv) = 'array' THEN t.tv END) WITH ORDINALITY a(value, o)
        ) c(ck, cv))
      SELECT tp FROM t WHERE CASE jsonb_typeof(tv)
          WHEN 'string' THEN (tv #>> '{{}}') = ANY(exact) OR (tv #>> '{{}}') LIKE ANY(long)
          -- A number or boolean equal to one, or whose text shows one (a string of digits).
          WHEN 'number' THEN tv = ANY(scalars)
            OR trim_scale((tv::text)::numeric)::text = ANY(exact)
            OR trim_scale((tv::text)::numeric)::text LIKE ANY(long)
          WHEN 'boolean' THEN tv = ANY(scalars) OR tv::text = ANY(exact)
            OR tv::text LIKE ANY(long)
          ELSE false END LOOP
      attrs := jsonb_set(attrs, p, to_jsonb('(sensitive value)'::text));
    END LOOP;
    -- An attribute with an object key showing one, whole (a key cannot be masked alone).
    FOR top IN SELECT key FROM jsonb_each(attrs) WHERE key <> 'id' AND EXISTS (
        SELECT 1 FROM jsonb_path_query(value, 'strict $.** ? (@.type() == "object").keyvalue()') kv
        WHERE (kv ->> 'key') = ANY(exact) OR (kv ->> 'key') LIKE ANY(long)) LOOP
      attrs := jsonb_set(attrs, ARRAY[top], to_jsonb('(sensitive value)'::text));
    END LOOP;
  END IF;
  RETURN attrs;
END
$f$"#
        ),
        format!(
            "COMMENT ON FUNCTION {views}.oxid_redact(jsonb, jsonb, jsonb, jsonb) IS \
             '{REDACT_COMMENT}{REDACT_VERSION}'"
        ),
        // The one earlier versions made (its views are made again with the new one).
        format!("DROP FUNCTION IF EXISTS {views}.oxid_redact(jsonb, jsonb)"),
    ]
}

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
            format!(
                "{views}.oxid_redact(r.attributes_json, r.sensitive_attrs, r.attributes_json, \
                 r.sensitive_attrs)"
            )
        }
        ("resources", "private") => "NULL::bytea".to_string(),
        // History is stored masked (0.5.0 on): rows marked so when written are shown as
        // stored, but for copies of the resource's sensitive values (rows written before
        // 0.11.1 kept them). Older rows, and rows of a run before 0.11.1 (or of no run) whose
        // resource is gone, are masked by the resource's marks (each whole top-level attribute
        // they point into: a mark's path may have moved since), or, once it is gone, show
        // nothing but `id`. The run's version is read from its whole row: a view made before
        // migration 10 has no `oxid_version` column to name.
        ("resource_history", "attributes_json") => format!(
            // In order: a run's version is looked up only for a row whose resource is gone.
            "CASE WHEN {stored} AND EXISTS (SELECT 1 FROM {schema}.resources x \
             WHERE x.workspace_id = r.workspace_id AND x.address = r.address) \
             THEN (SELECT {views}.oxid_redact(r.attributes_json, \
             '[]'::jsonb, x.attributes_json, x.sensitive_attrs) FROM {schema}.resources x \
             WHERE x.workspace_id = r.workspace_id AND x.address = r.address) \
             WHEN {stored} AND COALESCE(( \
             SELECT v ~ '^[0-9]+[.][0-9]+[.][0-9]+' AND (string_to_array(substring(v FROM \
             '^[0-9]+[.][0-9]+[.][0-9]+'), '.')::numeric[] > ARRAY[0, 11, 1]::numeric[] \
             OR v = '0.11.1') FROM (SELECT to_jsonb(x) ->> 'oxid_version' AS v \
             FROM {schema}.runs x WHERE x.id = r.run_id) q), false) \
             THEN {views}.oxid_redact(r.attributes_json, '[]'::jsonb, NULL, NULL) ELSE (SELECT {views}.oxid_redact(r.attributes_json, m.m, \
             r.attributes_json, m.m) FROM (SELECT COALESCE((SELECT CASE WHEN \
             jsonb_typeof(x.sensitive_attrs) = 'array' THEN (SELECT COALESCE(jsonb_agg(DISTINCT \
             split_part(e, '[', 1)), '[]'::jsonb) FROM jsonb_array_elements_text(\
             x.sensitive_attrs) e) END FROM \
             {schema}.resources x WHERE x.workspace_id = r.workspace_id AND x.address = \
             r.address), (SELECT COALESCE(jsonb_agg(k), '[]'::jsonb) FROM jsonb_object_keys(\
             CASE WHEN jsonb_typeof(r.attributes_json) = 'object' THEN r.attributes_json END) k \
             WHERE k <> 'id')) AS m) m) END",
            stored = match columns.iter().any(|c| c == "stored_masked") {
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

/// Whether the query views of `schema` exist with an `oxid_redact` another oxid made (its body
/// lacks [`REDACT_BODY`]).
async fn views_stale(conn: &mut sqlx::PgConnection, schema: &str) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_proc WHERE pronamespace = to_regnamespace($1)
           AND proname = 'oxid_redact' AND strpos(prosrc, $2) = 0)",
    )
    .bind(query_view_schema(schema)?)
    .bind(REDACT_BODY)
    .fetch_one(conn)
    .await?)
}

/// The SELECT of the query view of `table`, from its columns as they are now.
async fn query_view_select(
    conn: &mut sqlx::PgConnection,
    views: &str,
    schema: &str,
    table: &str,
) -> Result<String> {
    // `format_type` names every type as SQL writes it (information_schema says `ARRAY`).
    let typed: Vec<(String, String)> = sqlx::query_as(
        "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a
         WHERE a.attrelid = to_regclass(quote_ident($1) || '.' || quote_ident($2))
           AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum",
    )
    .bind(schema)
    .bind(table)
    .fetch_all(&mut *conn)
    .await
    .with_context(|| format!("Failed to read the columns of {schema}.{table}"))?;
    let columns: Vec<String> = typed.iter().map(|(c, _)| c.clone()).collect();
    // A column a newer oxid added reads NULL: this one does not know what in it to redact.
    let select: Vec<String> = (typed.iter())
        .map(|(c, ty)| match migration::known_column(table, c) {
            true => query_view_column(views, schema, table, c, &columns),
            false => format!("NULL::{ty} AS \"{}\"", c.replace('"', "\"\"")),
        })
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
    let made: bool = sqlx::query_scalar("SELECT to_regnamespace($1) IS NOT NULL")
        .bind(&views)
        .fetch_one(&mut *tx)
        .await?;
    if !made {
        return Ok(());
    }
    // The views call this version's function.
    let [function, comment, _] = redact_function_sql(&views);
    for sql in [function, comment] {
        sqlx::query(&sql).execute(&mut *tx).await?;
    }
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

/// Whether the first schema of `search_path` (a setting's text) is `schema`, as PostgreSQL
/// folds an unquoted name.
fn search_path_starts_with(search_path: &str, schema: &str) -> bool {
    let first = search_path.split(',').next().unwrap_or_default().trim();
    match first.strip_prefix('"').and_then(|f| f.strip_suffix('"')) {
        Some(quoted) => quoted == schema,
        None => first.to_lowercase() == schema,
    }
}

/// The oldest PostgreSQL oxid runs on (`server_version_num`): 13.
const MIN_SERVER_VERSION: i32 = 130000;

/// Refuses a server older than [`MIN_SERVER_VERSION`] (`server_version_num`).
fn refuse_old_server(version: i32) -> Result<()> {
    if version < MIN_SERVER_VERSION {
        anyhow::bail!(
            "PostgreSQL {} is too old for this oxid: PostgreSQL 13 or later is required from \
             oxid 0.11.2 (0.11.1 still runs on 12). Upgrade the server, or keep using \
             0.11.1 until then. Nothing was changed.",
            server_version_text(version)
        );
    }
    Ok(())
}

/// `server_version_num` as people write it (`120022` is 12.22).
fn server_version_text(num: i32) -> String {
    format!("{}.{}", num / 10000, num % 10000)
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
        Self::connect_with(connection_string, schema, true).await
    }

    /// [`Self::connect`]; `create_schema` is false for an open that changes no state (design
    /// 0010, 4.4): a missing schema is then left missing.
    pub async fn connect_with(
        connection_string: &str,
        schema: &str,
        create_schema: bool,
    ) -> Result<Self> {
        // The schema name is interpolated into SQL and the URL, so allow identifiers only.
        if !schema.is_empty() && !is_identifier(schema) {
            anyhow::bail!(
                "Invalid PostgreSQL schema name '{}': use letters, digits and '_' only",
                schema
            );
        }
        let conn_str = with_search_path(connection_string, schema);
        // Debug builds: `OXID_TEST_DROP_PG_OPTIONS` connects without the startup options, as a
        // pooler that ignores them does (the test of the search_path check below).
        #[cfg(debug_assertions)]
        let conn_str = match std::env::var_os("OXID_TEST_DROP_PG_OPTIONS") {
            Some(_) => connection_string.to_string(),
            None => conn_str,
        };

        // Bounded statements, READ COMMITTED (the write functions refuse other levels, which a
        // database or role may make the default), and server-side keepalives that end the
        // session (and its locks) of a client gone without closing it. Set after connecting,
        // not as startup options (which poolers such as PgBouncer refuse); settings the URL
        // sets are left to it.
        let statement = format!("'{}s'", statement_timeout().as_secs());
        let settings: Vec<String> = [
            ("default_transaction_isolation", "'read committed'"),
            ("statement_timeout", statement.as_str()),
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
        let acquire = acquire_timeout(std::env::var(ACQUIRE_TIMEOUT_ENV).ok().as_deref())?;
        let pool = PgPoolOptions::new()
            .max_connections(max)
            // Also the first connect's bound: a serverless database waking up can take a while.
            .acquire_timeout(acquire)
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

        // Before anything is read, created, migrated or installed: the write functions call
        // gen_random_uuid(), built in from PostgreSQL 13. Installed on 12 they would break every
        // write, of older oxid binaries too (they never install theirs again).
        let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
            .fetch_one(&pool)
            .await?;
        refuse_old_server(version)?;

        // Tables are named unqualified: on another schema (a pooler that drops the `options`
        // startup parameter) oxid would read and write that one's state.
        if schema != "public" && !schema.is_empty() {
            let path: String = sqlx::query_scalar("SELECT current_setting('search_path')")
                .fetch_one(&pool)
                .await?;
            if !search_path_starts_with(&path, &schema.to_lowercase()) {
                anyhow::bail!(
                    "The PostgreSQL connection's search_path is \"{path}\", not oxid's schema \
                     {schema} (OXID_DATABASE_SCHEMA), so oxid refuses it rather than read or \
                     write another schema's state. oxid selects the schema with the `options` \
                     startup parameter: a connection pooler that drops it (PgBouncer's \
                     ignore_startup_parameters = options) must pass it, or connect to \
                     PostgreSQL directly."
                );
            }
        }

        // Create schema if non-public
        if create_schema && schema != "public" && !schema.is_empty() {
            // Only when absent: a writer login may not create one (design 0008, 22.11).
            let absent: bool = sqlx::query_scalar("SELECT to_regnamespace($1) IS NULL")
                .bind(schema.to_lowercase())
                .fetch_one(&pool)
                .await
                .unwrap_or(true);
            if absent {
                sqlx::query(&format!("CREATE SCHEMA IF NOT EXISTS {}", schema))
                    .execute(&pool)
                    .await
                    .ok(); // ignore if it already exists or no permission
            }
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
            query_timeout: super::query::query_timeout_setting(),
            encryption_key: std::env::var(ENCRYPTION_KEY_ENV)
                .ok()
                .filter(|k| !k.is_empty()),
            keys: KeyCache::default(),
            access: Mutex::new(SchemaAccess::ReadWrite),
            login_writes: AtomicBool::new(true),
        })
    }

    /// Fails `schema_too_new` when a newer oxid's migration lets this one only read.
    fn writable(&self) -> Result<()> {
        self.access
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .refuse_write()
    }

    /// The applied versions and the marker rows (design 0010, 4.1), read in one snapshot.
    async fn read_versions(&self) -> Result<(Vec<i64>, BTreeMap<i64, Option<String>>)> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            .execute(&mut *tx)
            .await?;
        let applied = applied_versions(&mut tx).await?;
        let marks = schema_marks(&mut tx).await?;
        tx.commit().await?;
        Ok((applied, marks))
    }

    /// Remember whether this login may write state: not in a read-only transaction or on a
    /// standby, and granted the tables (before `setup-roles`) or the write functions (after).
    async fn note_login(&self) -> Result<()> {
        let writes: bool = sqlx::query_scalar(
            "SELECT current_setting('transaction_read_only') = 'off' AND NOT pg_is_in_recovery()
               AND (COALESCE(has_table_privilege(to_regclass('resources'), 'INSERT'), false)
                 OR COALESCE(has_function_privilege(to_regprocedure($1), 'EXECUTE'), false))",
        )
        .bind(format!("{}.{OXID_COMMIT_SIGNATURE}", self.schema))
        .fetch_one(&self.pool)
        .await?;
        self.login_writes.store(writes, Ordering::Relaxed);
        // Best effort, never a failed open: a warning for administrators (who can fix it),
        // a debug line for everyone else.
        let mut missing = Vec::new();
        if let Ok(mut conn) = self.pool.acquire().await {
            missing = roles::planners_missing(&mut conn, &self.schema)
                .await
                .unwrap_or_default();
        }
        if !missing.is_empty() {
            let text = format!(
                "the plan-only group of schema {} may not run {}: `plan -out` by its logins \
                 fails until an administrator runs `oxid state grant-writer -plan-only` with \
                 this oxid, which grants them",
                self.schema,
                missing.join(", ")
            );
            let admin: bool = sqlx::query_scalar(
                "SELECT COALESCE(pg_has_role(session_user, (SELECT c.relowner FROM pg_class c
                    WHERE c.oid = to_regclass($1)), 'MEMBER'), false)",
            )
            .bind(format!("{}.resources", self.schema))
            .fetch_one(&self.pool)
            .await
            .unwrap_or(false);
            match admin {
                true => eprintln!("warning: {text}"),
                false => tracing::debug!("{text}"),
            }
        }
        Ok(())
    }

    /// Version 4's grants again (`PG_V4_GRANTS_SQL`), before `setup-roles`, when the login owns
    /// oxid's tables and a role that may write `resources` lacks what the install would have
    /// copied to it (granted after the install): the commit guard names `oxid state migrate`
    /// for that. One catalog read otherwise. After `setup-roles` the functions are definers and
    /// `harden` grants.
    async fn copy_v4_grants(&self) -> Result<()> {
        let s = &self.schema;
        let due: bool = sqlx::query_scalar(&format!(
            "SELECT to_regprocedure('{s}.oxid__note_client(text)') IS NOT NULL
               AND NOT COALESCE((SELECT e.enabled FROM {s}.enforcement e WHERE e.id = 1), false)
               AND pg_has_role(session_user, (SELECT c.relowner FROM pg_class c
                                              WHERE c.oid = '{s}.resources'::regclass), 'MEMBER')
               AND EXISTS (
                 SELECT 1 FROM pg_class c CROSS JOIN LATERAL aclexplode(c.relacl) a
                 JOIN pg_roles r ON r.oid = a.grantee
                 WHERE c.oid = '{s}.resources'::regclass
                   AND a.privilege_type IN ('SELECT', 'INSERT', 'UPDATE', 'DELETE')
                   AND (NOT has_table_privilege(r.oid, '{s}.migration_records', a.privilege_type)
                        OR NOT has_function_privilege(r.oid, '{s}.oxid_migration_record(text)',
                                                      'EXECUTE')
                        OR (a.privilege_type <> 'SELECT' AND (
                            NOT has_table_privilege(r.oid, '{s}.plan_keys', a.privilege_type)
                            OR NOT has_function_privilege(r.oid, '{s}.oxid__note_client(text)',
                                                          'EXECUTE')))))"
        ))
        .fetch_one(&self.pool)
        .await?;
        if due {
            let mut tx = self.pool.begin().await?;
            run_batch(
                &mut tx,
                &postgres_schema::PG_V4_GRANTS_SQL.replace("@S@", s),
            )
            .await?;
            tx.commit().await?;
        }
        Ok(())
    }

    /// `e` as `write_not_permitted` when it is a permission denial on oxid's tables.
    fn no_access(&self, e: anyhow::Error) -> anyhow::Error {
        match is_permission_denied(&e) {
            true => Refused::error(
                "write_not_permitted",
                format!(
                    "This database login may not use oxid's state in schema {} (it has no \
                     privilege on its tables; `oxid state setup-roles` revokes those of every \
                     login but the owner role): an administrator grants it a scope with `oxid \
                     state grant-writer`.",
                    self.schema
                ),
            ),
            false => e,
        }
    }

    /// Remember what [`migration::ensure_known`] found for `applied`.
    fn know(&self, applied: &[i64], marks: &BTreeMap<i64, Option<String>>) -> Result<()> {
        let access = migration::ensure_known(applied, marks)?;
        *self.access.lock().unwrap_or_else(PoisonError::into_inner) = access;
        Ok(())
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

    /// How long the pool waits for a connection (see [`acquire_timeout`]).
    pub fn acquire_timeout(&self) -> std::time::Duration {
        self.pool.options().get_acquire_timeout()
    }

    /// The schema oxid's tables live in.
    pub fn schema(&self) -> &str {
        &self.schema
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
    /// can log in (for `OXID_QUERY_DATABASE_URL`) with it; without, a new role is NOLOGIN and
    /// an existing one keeps its login and password. Idempotent; re-run after upgrading oxid so
    /// new tables and columns are readable.
    pub async fn setup_query_role(&self, password: Option<&str>) -> Result<()> {
        let (role, schema) = (&self.query_role, &self.schema);
        self.require_admin_login("setup-query-role").await?;
        // Views over tables a newer oxid changed are that oxid's to make (design 0010, 4.3).
        if migration::is_newer(&applied_versions(&mut *self.pool.acquire().await?).await?) {
            return Err(Refused::error(
                "schema_too_new",
                format!(
                    "The state database in schema {schema} has a schema version from a newer \
                     oxid, which knows what its tables hold: run `oxid state setup-query-role` \
                     with that oxid. Nothing was changed."
                ),
            ));
        }
        // DDL takes no bind parameters: let the server quote the password (correct whatever
        // standard_conforming_strings is).
        let login: Option<String> = match password {
            Some(p) => Some(
                sqlx::query_scalar("SELECT format('LOGIN PASSWORD %L', $1::text)")
                    .bind(p)
                    .fetch_one(&self.pool)
                    .await?,
            ),
            None => None,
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
        let enforced = self.enforcement().await?;
        let mut tx = self
            .pool
            .begin()
            .await
            .context("Failed to set up the query role")?;
        // Built-ins from pg_catalog only: the views bind the functions they call now.
        sqlx::query("SET LOCAL search_path = pg_catalog, pg_temp")
            .execute(&mut *tx)
            .await?;
        // On an enforced database the owner role owns the views (design 0008, 22.11): role
        // statements run as this login (CREATEROLE), the views' under the owner role.
        let as_owner = enforced
            .as_ref()
            .map(|e| format!("SET LOCAL ROLE {}", e.owner_role));
        let mut statements = vec![format!(
            "DO $$ BEGIN CREATE ROLE {role} NOLOGIN; \
                 EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL; END $$"
        )];
        statements.extend(login.map(|login| format!("ALTER ROLE {role} {login}")));
        // Limits of the role's own login, also for a plain SQL client: queries end at
        // OXID_QUERY_TIMEOUT, as do idle transactions (which could hold advisory locks
        // applies wait for), sessions are read-only, and few at once. temp_file_limit needs a
        // superuser (or SET on it), so it is set only when this login may.
        let timeout = super::query::query_timeout_setting();
        let quoted: String = sqlx::query_scalar("SELECT quote_literal($1::text)")
            .bind(&timeout)
            .fetch_one(&self.pool)
            .await?;
        statements.extend([
            format!("ALTER ROLE {role} SET statement_timeout = {quoted}"),
            format!("ALTER ROLE {role} SET idle_in_transaction_session_timeout = {quoted}"),
            format!("ALTER ROLE {role} SET default_transaction_read_only = on"),
            format!("ALTER ROLE {role} CONNECTION LIMIT {QUERY_ROLE_CONNECTIONS}"),
            format!(
                "DO $$ BEGIN EXECUTE 'ALTER ROLE {role} SET temp_file_limit = ''1GB'''; \
                 EXCEPTION WHEN insufficient_privilege THEN NULL; END $$"
            ),
        ]);
        statements.extend([
            format!("GRANT {role} TO CURRENT_USER"),
            // The role reads the redacted views only, never the tables (grants from earlier
            // versions are revoked).
            format!("REVOKE ALL ON ALL TABLES IN SCHEMA {schema} FROM {role}"),
            format!("REVOKE ALL ON SCHEMA {schema} FROM {role}"),
        ]);
        if let Some(e) = &enforced {
            // Writers fall back to it with SET ROLE for `oxid query` (granted as this login,
            // which holds ADMIN on the role).
            statements.push(format!("GRANT {role} TO {}", e.writers_role));
        }
        statements.extend(as_owner);
        statements.extend([
            format!("CREATE SCHEMA IF NOT EXISTS {views}"),
            // A schema of that name made by someone else is not trusted with the role's grants.
            format!(
                "DO $$ BEGIN IF (SELECT nspowner FROM pg_namespace WHERE nspname = '{views}') \
                 <> (SELECT oid FROM pg_roles WHERE rolname = current_user) THEN \
                 RAISE EXCEPTION 'schema {views} is not owned by oxid''s database user'; \
                 END IF; END $$"
            ),
        ]);
        let [function, comment, drop_old] = redact_function_sql(&views);
        statements.extend([function, comment]);
        for table in &tables {
            let select = query_view_select(&mut tx, &views, schema, table).await?;
            statements.push(format!("DROP VIEW IF EXISTS {views}.{table}"));
            statements.push(format!("CREATE VIEW {views}.{table} AS {select}"));
        }
        statements.push(drop_old);
        statements.push(format!("GRANT USAGE ON SCHEMA {views} TO {role}"));
        // A view's caller needs EXECUTE on the functions it calls: not PUBLIC's once
        // setup-roles revoked that by default.
        statements.push(format!(
            "GRANT EXECUTE ON FUNCTION {views}.oxid_redact(jsonb, jsonb, jsonb, jsonb) TO {role}"
        ));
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

    /// The `set` op of [`Self::set_outputs`] for an output, its value encrypted first when
    /// sensitive (the write function only stores it).
    async fn output_op(
        &self,
        conn: &mut sqlx::PgConnection,
        module_path: &str,
        name: &str,
        value: &str,
        sensitive: bool,
        output_type: Option<&str>,
    ) -> Result<serde_json::Value> {
        // Non-sensitive outputs must not need pgcrypto or a key; nor do values sealed client
        // side (an encrypted workspace: its key never goes to the server).
        let stored = match sensitive && !crypto::is_sealed(value) {
            true => {
                let (p, key) = (self.pgcrypto(&mut *conn).await?, self.require_key(name)?);
                sqlx::query_scalar(&format!(
                    "SELECT encode({p}pgp_sym_encrypt($1::text, $2::text, 'cipher-algo=aes256'), 'base64')"
                ))
                .bind(value)
                .bind(key)
                .fetch_one(&mut *conn)
                .await?
            }
            false => value.to_string(),
        };
        Ok(serde_json::json!({
            "op": "set", "module_path": module_path, "name": name, "value": stored,
            "sensitive": sensitive, "output_type": output_type,
        }))
    }

    /// `oxid_set_outputs` (design 0008, 22.5) on `conn`, fenced by `fence` for every login.
    async fn set_outputs(
        &self,
        conn: &mut sqlx::PgConnection,
        workspace_id: &str,
        fence: &str,
        ops: Vec<serde_json::Value>,
    ) -> Result<()> {
        sqlx::query(&format!(
            "SELECT {}($1, NULL, $2, $3, $4) FROM {OXID_CLIENT}",
            self.function("oxid_set_outputs")
        ))
        .bind(workspace_id)
        .bind(fence)
        .bind(true)
        .bind(serde_json::Value::Array(ops))
        .execute(conn)
        .await
        .map_err(write_error)?;
        Ok(())
    }

    /// `oxid_adopt_lineage` on `conn`: the workspace's serial at least the state's, and with
    /// `adopt` (it was empty) the state's lineage; fenced by `fence`'s workspace lock.
    async fn adopt_lineage(
        &self,
        conn: &mut sqlx::PgConnection,
        workspace_id: &str,
        run_id: Option<&str>,
        state: &TfState,
        adopt: bool,
        fence: &str,
    ) -> Result<()> {
        let lineage = state.lineage.as_deref().filter(|l| adopt && !l.is_empty());
        sqlx::query(&format!(
            "SELECT {}($1, $2, $3, $4, $5, $6, true) FROM {OXID_CLIENT}",
            self.function("oxid_adopt_lineage")
        ))
        .bind(workspace_id)
        .bind(run_id)
        .bind(fence)
        .bind(lineage)
        .bind(state.serial.unwrap_or(0))
        // Never the function's `fresh` path: it set the serial to the state's even below the
        // workspace's and every version back to 1, so an emptied workspace could repeat
        // versions a saved plan holds. Without it the serial is the greater of the two, as on
        // SQLite.
        .bind(false)
        .execute(conn)
        .await
        .map_err(write_error)?;
        Ok(())
    }

    /// `<schema>.<name>`: oxid's functions are called qualified, so no other schema on the
    /// search path can offer one of the same name.
    pub(super) fn function(&self, name: &str) -> String {
        format!("{}.{name}", self.schema)
    }

    /// `oxid_commit` (design 0008, 22.5) on `ex`: the ops' results, one per op. Fenced by
    /// `fence`, the holder, which the database matches with its locks and run, for every login.
    async fn commit<'e, E: sqlx::PgExecutor<'e>>(
        &self,
        ex: E,
        workspace_id: &str,
        run_id: Option<&str>,
        fence: &str,
        ops: Vec<serde_json::Value>,
    ) -> Result<Vec<serde_json::Value>> {
        let out: serde_json::Value = sqlx::query_scalar(&format!(
            "SELECT {}($1, $2, $3, $4, $5) FROM {OXID_CLIENT}",
            self.function("oxid_commit")
        ))
        .bind(workspace_id)
        .bind(run_id)
        .bind(fence)
        .bind(true)
        .bind(serde_json::Value::Array(ops))
        .fetch_one(ex)
        .await
        .map_err(write_error)?;
        Ok(match out {
            serde_json::Value::Array(v) => v,
            _ => Vec::new(),
        })
    }

    /// `oxid_unlock`: how many of `lock_ids` were released (a scoped login's own only).
    async fn unlock(&self, lock_ids: &[String]) -> Result<i32> {
        sqlx::query_scalar(&format!("SELECT {}($1)", self.function("oxid_unlock")))
            .bind(lock_ids)
            .fetch_one(&self.pool)
            .await
            .map_err(write_error)
    }

    /// The enforcement `oxid state setup-roles` recorded, if it ran.
    async fn enforcement(&self) -> Result<Option<roles::Enforcement>> {
        roles::enforcement(&mut *self.pool.acquire().await?, &self.schema).await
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
        for o in outputs
            .iter_mut()
            .filter(|o| o.sensitive && !crypto::is_sealed(&o.output_value))
        {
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

    pub(super) fn now() -> String {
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
    /// 3.2). A run that is not `running` is begun running and completed at once (the database
    /// begins only running runs for scoped logins, and stamps both times); `refusal` is its
    /// error code and message. `db_user` is left to its column default (`session_user`).
    /// PostgreSQL rejects NUL in TEXT and JSONB, so NULs in the provenance columns are dropped
    /// here too (the sanitizer should have removed them already); `holder` is stored as given,
    /// as before, because locks are matched by it.
    // The run row's fields.
    #[allow(clippy::too_many_arguments)]
    async fn insert_run(
        &self,
        // None: a new UUID
        id: Option<&str>,
        workspace_id: &str,
        operation: &str,
        status: &str,
        resources_planned: i32,
        refusal: Option<(&str, &str)>,
        p: &RunProvenance,
    ) -> Result<String> {
        let id = id.map_or_else(|| uuid::Uuid::new_v4().to_string(), str::to_string);
        let text = |v: Option<&String>| v.map(|s| s.replace('\0', ""));
        // `oxid_begin_run` stamps `db_user` (the login) itself, never from here.
        let run = serde_json::json!({
            "id": id, "status": run_status::RUNNING,
            "operation": operation, "resources_planned": resources_planned,
            "error_code": refusal.map(|r| r.0), "error_message": refusal.map(|r| r.1),
            "holder": p.holder, "agent_id": text(p.agent_id.as_ref()),
            "invocation_id": text(p.invocation_id.as_ref()),
            "initiator_kind": text(p.initiator_kind.as_ref()), "actor": text(p.actor.as_ref()),
            "actor_source": text(p.actor_source.as_ref()), "os_user": text(p.os_user.as_ref()),
            "hostname": text(p.hostname.as_ref()), "agent": text(p.agent.as_ref()),
            "agent_session": text(p.agent_session.as_ref()),
            "ci_system": text(p.ci_system.as_ref()), "ci_run_url": text(p.ci_run_url.as_ref()),
            "vcs_commit": text(p.vcs_commit.as_ref()), "reason": text(p.reason.as_ref()),
            "plan_sha256": text(p.plan_sha256.as_ref()), "trace_id": text(p.trace_id.as_ref()),
            "oxid_version": text(p.oxid_version.as_ref()),
            "provenance_json": p.details.as_ref().map(provenance_json),
            "cloud_identities": p.cloud_identities.as_ref().map(provenance_json),
            "config_commit": text(p.revision.commit.as_ref()), "config_dirty": p.revision.dirty,
            "config_tree": text(p.revision.tree.as_ref()),
            "config_worktree": text(p.revision.worktree.as_ref()),
            "config_hash": text(p.revision.config_hash.as_ref()), "allow_stale": p.allow_stale,
        });
        // One transaction: a run born finished is never left running (with no locks to
        // reclaim) by a failure between the two calls.
        let mut tx = self.pool.begin().await?;
        sqlx::query(&format!(
            "SELECT {}($1, $2)",
            self.function("oxid_begin_run")
        ))
        .bind(workspace_id)
        .bind(run)
        .execute(&mut *tx)
        .await
        .map_err(write_error)?;
        if status != run_status::RUNNING {
            // Debug builds: the connection lost between the two calls.
            if crate::executor::test_fault("fail-after-begin-run", "run") {
                anyhow::bail!("injected failure after beginning the run");
            }
            self.finish_run(
                &mut *tx,
                &id,
                status,
                (0, 0),
                refusal.map(|r| r.0),
                refusal.map(|r| r.1),
            )
            .await?;
        }
        tx.commit().await?;
        Ok(id)
    }

    /// `oxid_finish_run` on `ex`: a running run completed, at the database's clock.
    async fn finish_run<'e, E: sqlx::PgExecutor<'e>>(
        &self,
        ex: E,
        run_id: &str,
        status: &str,
        (succeeded, failed): (i32, i32),
        error_code: Option<&str>,
        error_message: Option<&str>,
    ) -> Result<()> {
        sqlx::query(&format!(
            "SELECT {}($1, $2, $3, $4, $5, $6, $7)",
            self.function("oxid_finish_run")
        ))
        .bind(run_id)
        .bind(status)
        .bind(succeeded)
        .bind(failed)
        .bind(error_code)
        .bind(error_message)
        .bind(Self::now_dt())
        .execute(ex)
        .await
        .map_err(write_error)?;
        Ok(())
    }

    /// [`views_stale`]'s views made again under the migrators' lock, as the owner role when
    /// roles are set up and this login is a member of it.
    async fn refresh_stale_views(&self) -> Result<()> {
        let enforced = self.enforcement().await?;
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(7364913829101)")
            .execute(&mut *tx)
            .await?;
        sqlx::query(&format!(
            "SET LOCAL search_path = {}, pg_catalog, pg_temp",
            super::backends::pg::quote_ident(&self.schema)
        ))
        .execute(&mut *tx)
        .await?;
        if let Some(e) = &enforced {
            sqlx::query(&format!("SET LOCAL ROLE {}", e.owner_role))
                .execute(&mut *tx)
                .await?;
        }
        if views_stale(&mut tx, &self.schema).await? {
            refresh_views(&mut tx, &self.schema, &["resources", "resource_history"]).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// The migrations still pending, and the write functions when the database's are older
    /// than [`postgres_schema::PG_FUNCTIONS_VERSION`], in one transaction under the lock that
    /// serializes migrators (so two binaries starting together install them once). Returns the
    /// versions applied before and the ones applied now.
    async fn migrate_locked(
        &self,
        enforced: Option<&roles::Enforcement>,
    ) -> Result<(Vec<i64>, Vec<i64>)> {
        let mut tx = self.pool.begin().await?;
        // No statement bound in this transaction (the session's is 5 minutes): a data
        // migration scales with history, and another runner waits for it below.
        sqlx::query("SET LOCAL statement_timeout = 0")
            .execute(&mut *tx)
            .await?;
        // Serialize concurrent migrators (key is arbitrary but fixed), waited for without
        // bound: another migrator may run long, and this one then finds nothing pending.
        sqlx::query("SELECT pg_advisory_xact_lock(7364913829101)")
            .execute(&mut *tx)
            .await?;
        // But no wait behind another session's table lock for longer than
        // MIGRATION_LOCK_TIMEOUT: while DDL waits, every other query on its table queues behind
        // it.
        sqlx::query(&format!(
            "SET LOCAL lock_timeout = '{MIGRATION_LOCK_TIMEOUT}'"
        ))
        .execute(&mut *tx)
        .await?;
        // Unqualified names resolve in oxid's schema, then the built-ins, never in a schema
        // another login can create objects in, nor its temporary schema.
        sqlx::query(&format!(
            "SET LOCAL search_path = {}, pg_catalog, pg_temp",
            super::backends::pg::quote_ident(&self.schema)
        ))
        .execute(&mut *tx)
        .await?;
        if let Some(e) = enforced {
            // New objects are the owner role's.
            sqlx::query(&format!("SET LOCAL ROLE {}", e.owner_role))
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS schema_migrations (
                version BIGINT PRIMARY KEY,
                applied_at TIMESTAMPTZ NOT NULL
            )",
        )
        .execute(&mut *tx)
        .await?;
        // Again under the lock: another runner may have migrated meanwhile.
        let applied = applied_versions(&mut tx).await?;
        self.know(&applied, &schema_marks(&mut tx).await?)?;
        if migration::is_newer(&applied) {
            // A newer oxid's: nothing of this one's is made there.
            return Ok((applied, Vec::new()));
        }
        let pending = migration::pending_versions(postgres_schema::PG_MIGRATIONS, &applied);
        for (version, stmts) in postgres_schema::PG_MIGRATIONS
            .iter()
            .filter(|(v, _)| pending.contains(v))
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
            if *version == 12 {
                pg_v12_dynamic(&mut tx)
                    .await
                    .context("Postgres migration 12 failed")?;
                refresh_views(&mut tx, &self.schema, &["resource_outputs"])
                    .await
                    .context("Postgres migration 12 failed")?;
            }
            if *version == 13 {
                refresh_views(
                    &mut tx,
                    &self.schema,
                    &["resource_locks", "resource_history"],
                )
                .await
                .context("Postgres migration 13 failed")?;
            }
            sqlx::query("INSERT INTO schema_migrations (version, applied_at) VALUES ($1, $2)")
                .bind(version)
                .bind(Self::now_dt())
                .execute(&mut *tx)
                .await?;
        }
        side_tables::create_postgres(&mut tx, &self.schema).await?;
        // The write functions: with migration 13, again after 12 (they know the key table's
        // columns), and whenever the database's are older than this oxid's.
        if (applied.contains(&13) || pending.contains(&13))
            && (pending.contains(&12)
                || pending.contains(&13)
                || functions_version(&mut tx, &self.schema).await?
                    < postgres_schema::PG_FUNCTIONS_VERSION)
        {
            // One batch: PL/pgSQL bodies hold `;`. The schema is an identifier.
            let functions = format!(
                "{};\nCOMMENT ON FUNCTION {}.{OXID_COMMIT_SIGNATURE} IS '{}{}'",
                postgres_schema::PG_FUNCTIONS_SQL.replace("@S@", &self.schema),
                self.schema,
                postgres_schema::FUNCTIONS_COMMENT,
                postgres_schema::PG_FUNCTIONS_VERSION
            );
            run_batch(&mut tx, &functions)
                .await
                .context("Failed to install oxid's PostgreSQL write functions")?;
            // Bundle 3 (0.11.2): the query views mask by path and show dynamic values plain.
            refresh_views(&mut tx, &self.schema, &["resources", "resource_history"])
                .await
                .context("Failed to update the query views")?;
        }
        if let Some(e) = enforced {
            // `harden` grants them again (CREATE OR REPLACE made them SECURITY INVOKER).
            roles::harden(&mut tx, &self.schema, e)
                .await
                .context("Failed to grant the migrated objects to the writers")?;
        }
        crate::executor::kill_at("migrate postgres", "before-commit");
        tx.commit().await?;
        crate::executor::kill_at("migrate postgres", "committed");
        Ok((applied, pending))
    }

    /// A migration that waited [`MIGRATION_LOCK_TIMEOUT`] for another session's lock (and was
    /// rolled back): said with the sessions holding locks on oxid's tables, when they can be
    /// read.
    async fn lock_timeout_error(&self, e: anyhow::Error) -> anyhow::Error {
        let holders: Option<String> = sqlx::query_scalar(
            "SELECT string_agg(DISTINCT format('pid %s (%s, %s)', l.pid, a.usename,
                 COALESCE(a.state, 'unknown')), ', ')
             FROM pg_locks l JOIN pg_class c ON c.oid = l.relation
             JOIN pg_namespace n ON n.oid = c.relnamespace
             LEFT JOIN pg_stat_activity a ON a.pid = l.pid
             WHERE n.nspname = $1 AND l.granted AND l.pid <> pg_backend_pid()",
        )
        .bind(&self.schema)
        .fetch_one(&self.pool)
        .await
        .ok()
        .flatten();
        e.context(format!(
            "The schema migration waited more than {MIGRATION_LOCK_TIMEOUT} for a lock on \
             oxid's tables in schema {}, held by another session{}: end it (an open \
             transaction in psql, a long `oxid query`) and run the command again. Nothing was \
             changed.",
            self.schema,
            holders.map(|h| format!(" ({h})")).unwrap_or_default()
        ))
    }

    /// All-or-nothing lock acquisition through `oxid_lock`, which serializes acquirers with a
    /// per-workspace advisory transaction lock and checks the login's scopes.
    async fn acquire_locks_inner(
        &self,
        workspace_id: &str,
        addresses: &[String],
        locked_by: &str,
        operation: &str,
        info: Option<&str>,
        ttl_secs: Option<u64>,
    ) -> Result<Vec<Lock>> {
        if addresses.is_empty() {
            return Ok(vec![]);
        }
        type Row = (String, String, DateTime<Utc>, Option<DateTime<Utc>>);
        let rows: Vec<Row> = sqlx::query_as(&format!(
            "SELECT * FROM {}($1, $2, $3, $4, $5, $6)",
            self.function("oxid_lock")
        ))
        .bind(workspace_id)
        .bind(addresses)
        .bind(locked_by)
        .bind(operation)
        .bind(ttl_interval(ttl_secs))
        .bind(info)
        .fetch_all(&self.pool)
        .await
        .map_err(write_error)?;
        let mut locks: Vec<Lock> = rows
            .into_iter()
            .map(|(address, lock_id, locked_at, expires_at)| Lock {
                resource_address: address,
                workspace_id: workspace_id.to_string(),
                locked_at: locked_at.to_rfc3339(),
                locked_by: locked_by.to_string(),
                lock_id,
                operation: operation.to_string(),
                expires_at: expires_at.map(|t| t.to_rfc3339()),
                info: info.map(str::to_string),
            })
            .collect();
        // Sorted bytewise, as the addresses were locked.
        locks.sort_by(|a, b| a.resource_address.cmp(&b.resource_address));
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

/// Run `sql` in `tx` (read-only, its timeout set) over the redacted views of `schema`, as the
/// query role (`role` when it is taken by SET ROLE): refused unless the views are ready and
/// were made with this oxid's redaction. Rows are made JSON as they come, under the caps.
async fn query_views(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema: &str,
    sql: &str,
    role: Option<&str>,
) -> Result<(Vec<String>, Vec<serde_json::Value>)> {
    // Queries read the redacted views under the tables' names. A role that can still
    // read an oxid table, in this schema or any other holding oxid's tables (set up by
    // an earlier version), would see secrets: refused. (A `_redacted` schema holds views,
    // so its `resource_history` is not a table.)
    let views = query_view_schema(schema)?;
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
    // Wrapped data keys and the private tables too: never readable by a query.
    .bind(
        (oxid_tables().into_iter())
            .chain(["encryption_keys".to_string()])
            .chain(
                postgres_schema::PRIVATE_TABLES
                    .iter()
                    .map(|t| t.to_string()),
            )
            .chain(side_tables::SIDE_TABLES.iter().map(|t| t.to_string()))
            .collect::<Vec<_>>(),
    )
    .fetch_one(&mut **tx)
    .await
    .context("Failed to check the query role's access")?;
    if !ready {
        anyhow::bail!(
            "oxid query reads state through redacted views that the query role{} \
             cannot use yet (or it can still read the tables themselves); re-run \
             `oxid state setup-query-role` as the oxid database user",
            role.map_or(String::new(), |r| format!(" {r}"))
        );
    }
    // The redaction the views were made with (`redact_function_sql`).
    let comments: Vec<Option<String>> = sqlx::query_scalar(
        "SELECT obj_description(p.oid, 'pg_proc') FROM pg_proc p
         WHERE p.pronamespace = to_regnamespace($1) AND p.proname = 'oxid_redact'",
    )
    .bind(&views)
    .fetch_all(&mut **tx)
    .await
    .context("Failed to check the query views' redaction")?;
    let made = (comments.iter().flatten())
        .filter_map(|c| c.strip_prefix(REDACT_COMMENT)?.parse::<u32>().ok())
        .max();
    match made {
        Some(v) if v > REDACT_VERSION => anyhow::bail!(
            "the query views were made by a newer oxid (redaction version {v}): \
             upgrade oxid to query this state"
        ),
        Some(v) if v == REDACT_VERSION => {}
        _ => anyhow::bail!(
            "the query views were made by an earlier oxid, whose redaction shows values \
             copied from sensitive ones: run `oxid state setup-query-role` again as the \
             oxid database user (the query role keeps its login and password)"
        ),
    }
    let failed = || {
        match role {
        Some(role) => format!(
            "query failed (run as role {role}; if permission was denied on an oxid table, re-run `oxid state setup-query-role`)"
        ),
        None => "query failed".to_string(),
    }
    };
    // Row by row, each made JSON as it comes, so a huge result fails at its cap
    // instead of being held whole first.
    let mut columns: Option<Vec<String>> = None;
    let mut result = Vec::new();
    let mut budget = super::query::ResultBudget::default();
    {
        use futures::TryStreamExt;
        let mut stream = sqlx::query(sql).fetch(&mut **tx);
        while let Some(row) = stream.try_next().await.with_context(failed)? {
            let keys = columns.get_or_insert_with(|| {
                super::query::unique_column_names(
                    row.columns().iter().map(|c| c.name().to_string()).collect(),
                )
            });
            let mut map = serde_json::Map::new();
            for (col, key) in row.columns().iter().zip(keys.iter()) {
                let name = col.name();
                let value = pg_value_to_json(&row, col.ordinal()).with_context(|| {
                    format!(
                        "column \"{name}\" ({}): cannot be shown; cast it, e.g. `{name}::text`",
                        col.type_info()
                    )
                })?;
                map.insert(key.clone(), value);
            }
            let row = serde_json::Value::Object(map);
            budget.add(&row)?;
            result.push(row);
        }
    }
    Ok((columns.unwrap_or_default(), result))
}

/// `oxid query` with only `OXID_QUERY_DATABASE_URL` set (no `OXID_DATABASE_URL`): connected
/// as the query role's own login alone, over the redacted views of `schema`. A login that can
/// act as the owner of oxid's tables is refused, as it could read them whole.
pub async fn query_alone(
    url: &str,
    schema: &str,
    sql: &str,
) -> Result<(Vec<String>, Vec<serde_json::Value>)> {
    check_query_functions(sql)?;
    let (options, warning) = connect_options(&with_search_path(url, schema), false)?;
    if let Some(warning) = warning {
        eprintln!("{}", warning.red().bold());
    }
    let mut conn = <sqlx::PgConnection as sqlx::Connection>::connect_with(&options)
        .await
        .with_context(|| {
            format!(
                "Failed to connect with OXID_QUERY_DATABASE_URL ({})",
                redact_url(url)
            )
        })?;
    let out = async {
        let mut tx = sqlx::Connection::begin(&mut conn).await?;
        sqlx::query("SET TRANSACTION READ ONLY")
            .execute(&mut *tx)
            .await?;
        let timeout = super::query::query_timeout_setting();
        sqlx::query("SELECT set_config('statement_timeout', $1, true)")
            .bind(&timeout)
            .execute(&mut *tx)
            .await
            .with_context(|| format!("invalid {QUERY_TIMEOUT_ENV}={timeout:?}"))?;
        let owner: bool = sqlx::query_scalar(
            "SELECT COALESCE(bool_or(pg_has_role(current_user, c.relowner, 'USAGE')), false)
             FROM pg_class c WHERE c.relnamespace = to_regnamespace($1)
               AND c.relname = 'resources'",
        )
        .bind(schema)
        .fetch_one(&mut *tx)
        .await?;
        if owner {
            anyhow::bail!(
                "OXID_QUERY_DATABASE_URL logs in as a user that owns oxid's tables in {schema}: \
                 it must log in as the query role (see `oxid state setup-query-role`)"
            );
        }
        let rows = query_views(&mut tx, schema, sql, None).await?;
        tx.rollback().await?;
        Ok(rows)
    }
    .await;
    let _ = sqlx::Connection::close(conn).await;
    out
}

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
pub const QUERY_TIMEOUT_ENV: &str = super::query::QUERY_TIMEOUT_ENV;

/// How many sessions the query role's login may hold at once (`setup-query-role`).
const QUERY_ROLE_CONNECTIONS: u32 = 10;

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

/// The session's `statement_timeout` (unless the URL sets one): 5 minutes, or in debug builds
/// `OXID_TEST_PG_STATEMENT_TIMEOUT` seconds. `state::bounded` bounds reads by it.
// shortcut: a `statement_timeout` in the URL is not parsed, so reads keep the 5 minute bound;
// parse it if a longer one is ever needed.
pub fn statement_timeout() -> std::time::Duration {
    #[cfg(debug_assertions)]
    if let Some(secs) = std::env::var("OXID_TEST_PG_STATEMENT_TIMEOUT")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|s| *s > 0)
    {
        return std::time::Duration::from_secs(secs);
    }
    std::time::Duration::from_secs(5 * 60)
}

/// Environment variable: how many seconds the pool waits for a connection, the first included.
pub const ACQUIRE_TIMEOUT_ENV: &str = "OXID_PG_ACQUIRE_TIMEOUT_SECS";

/// The pool acquire timeout an `OXID_PG_ACQUIRE_TIMEOUT_SECS` value gives (unset or empty: 30 s,
/// sqlx's default); refused outside 1 to 600.
pub fn acquire_timeout(value: Option<&str>) -> Result<std::time::Duration> {
    let Some(value) = value.map(str::trim).filter(|v| !v.is_empty()) else {
        return Ok(std::time::Duration::from_secs(30));
    };
    match value.parse::<u64>() {
        Ok(n @ 1..=600) => Ok(std::time::Duration::from_secs(n)),
        _ => anyhow::bail!(
            "Invalid {ACQUIRE_TIMEOUT_ENV} {value:?}: expected a whole number of seconds from 1 to 600"
        ),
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

    async fn initialize(&self) -> Result<()> {
        self.migrate(false).await?;
        self.note_login().await
    }

    async fn initialize_read(&self) -> Result<()> {
        let not_initialized = || {
            Refused::error(
                "not_initialized",
                format!(
                    "There is no oxid state in PostgreSQL schema {}: run `oxid init` first. \
                     Nothing was created.",
                    self.schema
                ),
            )
        };
        let absent: bool = sqlx::query_scalar("SELECT to_regnamespace($1) IS NULL")
            .bind(&self.schema)
            .fetch_one(&self.pool)
            .await?;
        if absent {
            return Err(not_initialized());
        }
        let (applied, marks) = self.read_versions().await.map_err(|e| self.no_access(e))?;
        if applied.is_empty() {
            return Err(not_initialized());
        }
        self.know(&applied, &marks)?;
        self.note_login().await?;
        if migration::is_newer(&applied) {
            return Ok(());
        }
        let pending = migration::pending_versions(postgres_schema::PG_MIGRATIONS, &applied);
        if !pending.is_empty() {
            let list: Vec<String> = pending.iter().map(i64::to_string).collect();
            return Err(Refused::error(
                "migration_required",
                format!(
                    "The state database in schema {} needs migration(s) {} before this oxid can \
                     read it. Run `oxid state migrate` once, as the owner of oxid's tables, after \
                     taking a backup (docs/postgresql.md, Upgrading). Nothing was changed.",
                    self.schema,
                    list.join(", ")
                ),
            ));
        }
        let installed = functions_version(&mut *self.pool.acquire().await?, &self.schema).await?;
        if installed < postgres_schema::PG_FUNCTIONS_VERSION {
            tracing::debug!(
                installed,
                bundled = postgres_schema::PG_FUNCTIONS_VERSION,
                "Older write functions: a write command (or `oxid state migrate`) installs these"
            );
        }
        Ok(())
    }

    fn schema_access(&self) -> SchemaAccess {
        self.access
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn may_write(&self) -> bool {
        self.login_writes.load(Ordering::Relaxed)
    }

    async fn functions_update(&self) -> Result<Option<(i64, i64)>> {
        let mut conn = self.pool.acquire().await?;
        if !applied_versions(&mut conn).await?.contains(&13) {
            return Ok(None); // migration 13 installs them
        }
        let installed = functions_version(&mut conn, &self.schema).await?;
        let bundled = postgres_schema::PG_FUNCTIONS_VERSION;
        Ok((installed < bundled).then_some((installed, bundled)))
    }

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

        // Reads only until a version is pending, so a writer's open runs no DDL and needs no
        // CREATE on the schema (design 0008, 22.11).
        let (applied, marks) = self.read_versions().await.map_err(|e| self.no_access(e))?;
        self.know(&applied, &marks)?;
        if migration::is_newer(&applied) {
            // A newer oxid's database: no migration, functions or views of this one's there.
            return Ok(Vec::new());
        }
        let pending = migration::pending_versions(postgres_schema::PG_MIGRATIONS, &applied);
        let installed = match applied.contains(&13) {
            true => functions_version(&mut *self.pool.acquire().await?, &self.schema).await?,
            false => postgres_schema::PG_FUNCTIONS_VERSION,
        };
        let old_functions = installed < postgres_schema::PG_FUNCTIONS_VERSION;
        let functions_due = || {
            format!(
                "its write functions updated (installed: version {installed}; this oxid's: {})",
                postgres_schema::PG_FUNCTIONS_VERSION
            )
        };
        if dry_run || (pending.is_empty() && !old_functions) {
            // Query views another oxid made again (0.11.1's `setup-query-role` after this one
            // updated them): made again with this redaction, best effort (a login that may
            // not leaves them; they mask as that oxid did).
            let stale = match dry_run {
                true => false,
                false => views_stale(&mut *self.pool.acquire().await?, &self.schema)
                    .await
                    .unwrap_or(false),
            };
            if stale {
                if let Err(e) = self.refresh_stale_views().await {
                    tracing::debug!(error = %format!("{e:#}"), "Query views not updated");
                }
            }
            if !dry_run && applied.contains(&13) {
                if let Err(e) = self.copy_v4_grants().await {
                    tracing::debug!(error = %format!("{e:#}"), "Version 4 grants not copied");
                }
            }
            return Ok(pending);
        }
        // After setup-roles only the owner role's members migrate, as that role. A writer that
        // may not even read that is told what is due, as below.
        let enforced = match self.enforcement().await {
            Err(e) if pending.is_empty() && is_refused(&e, "migration_required") => {
                return Err(Refused::error(
                    "migration_required",
                    format!(
                        "The state database in schema {} needs {}, which only an administrator \
                         (the owner of oxid's tables) may install: ask one to run `oxid state \
                         migrate` with this oxid. Nothing was changed.",
                        self.schema,
                        functions_due()
                    ),
                ))
            }
            e => e?,
        };
        if let Some(e) = &enforced {
            let member: bool = sqlx::query_scalar("SELECT pg_has_role(session_user, $1, 'MEMBER')")
                .bind(&e.owner_role)
                .fetch_one(&self.pool)
                .await?;
            if !member {
                let what = match pending.is_empty() {
                    true => functions_due(),
                    false => format!(
                        "schema migration(s) {}",
                        pending
                            .iter()
                            .map(i64::to_string)
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                };
                return Err(Refused::error(
                    "migration_required",
                    format!(
                        "The state database needs {what}, which only an administrator (a \
                         member of {}) may apply: ask one to run `oxid state migrate` with \
                         this oxid. Nothing was changed.",
                        e.owner_role
                    ),
                ));
            }
        }

        // pgcrypto encrypts sensitive outputs. One install per database: when absent, in
        // `public` rather than whichever oxid schema initializes first. Wherever it is, it
        // stays there (other applications may use it); calls are qualified with its schema
        // (see `pgcrypto()`). May lack permission: only sensitive outputs need it.
        let _ = sqlx::query("CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA public")
            .execute(&self.pool)
            .await;

        let (applied, pending) = match self.migrate_locked(enforced.as_ref()).await {
            Err(e) if is_lock_timeout(&e) => return Err(self.lock_timeout_error(e).await),
            // A login granted the tables but not owning them (before setup-roles).
            Err(e) if is_permission_denied(&e) => {
                return Err(Refused::error(
                    "migration_required",
                    format!(
                        "The state database in schema {} needs {}, which this database login \
                         may not apply (it does not own oxid's tables): ask their owner to run \
                         `oxid state migrate` with this oxid. Nothing was changed. ({e:#})",
                        self.schema,
                        match pending.is_empty() {
                            true => functions_due(),
                            false => format!("schema migration(s) {pending:?}"),
                        }
                    ),
                ))
            }
            done => done?,
        };
        migration::announce_upgrade(applied.iter().max().copied().unwrap_or(0), &pending);
        Ok(pending)
    }

    // ─── Workspace Operations ───────────────────────────────────────────────

    async fn create_workspace(&self, name: &str) -> Result<String> {
        self.writable()?;
        let id = uuid::Uuid::new_v4().to_string();
        let created = sqlx::query(&format!(
            "SELECT {}($1, $2, $3)",
            self.function("oxid_create_workspace")
        ))
        .bind(&id)
        .bind(name)
        .bind(uuid::Uuid::new_v4().to_string())
        .execute(&self.pool)
        .await;
        match created {
            Ok(_) => Ok(id),
            // Another first `init` created it meanwhile: that one is the workspace.
            Err(e)
                if e.as_database_error()
                    .is_some_and(|d| d.is_unique_violation()) =>
            {
                self.get_workspace(name)
                    .await?
                    .map(|w| w.id)
                    .with_context(|| format!("Failed to create workspace {name}: {e}"))
            }
            Err(e) => Err(write_error(e)),
        }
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
        self.writable()?;
        sqlx::query(&format!(
            "SELECT {}($1)",
            self.function("oxid_delete_workspace_v4")
        ))
        .bind(name)
        .execute(&self.pool)
        .await
        .map_err(write_error)?;
        Ok(())
    }

    async fn set_workspace_pin(
        &self,
        workspace_id: &str,
        pin: Option<&Pin>,
        only_if: Option<&str>,
        fence: &str,
    ) -> Result<bool> {
        self.writable()?;
        Ok(sqlx::query_scalar(&format!(
            "SELECT {}($1, $2, $3, $4, $5, $6) FROM {OXID_CLIENT}",
            self.function("oxid_set_pin")
        ))
        .bind(workspace_id)
        .bind(pin.map(|p| &p.commit))
        .bind(pin.and_then(|p| p.tree.as_ref()))
        .bind(pin.is_some_and(|p| p.advance))
        .bind(only_if)
        .bind(fence)
        .fetch_one(&self.pool)
        .await
        .map_err(write_error)?)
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

    async fn workspace_origin(&self, workspace_id: &str) -> Result<Origin> {
        let source = sqlx::query(
            "SELECT id, provenance_json FROM runs WHERE workspace_id = $1 AND status = 'succeeded'
               AND provenance_json ? 'state_source'
             ORDER BY started_at DESC LIMIT 1",
        )
        .bind(workspace_id)
        .fetch_optional(&self.pool)
        .await?
        .map(|r| -> Result<(String, serde_json::Value)> {
            Ok((r.try_get("id")?, r.try_get("provenance_json")?))
        })
        .transpose()?;
        let skip: Vec<String> = NON_WRITING_OPERATIONS
            .iter()
            .map(|o| o.to_string())
            .collect();
        let last_write = sqlx::query(&format!(
            "SELECT id, operation FROM runs WHERE workspace_id = $1 AND operation <> ALL($2)
                   AND ({RUN_WROTE})
                 ORDER BY started_at DESC LIMIT 1"
        ))
        .bind(workspace_id)
        .bind(&skip)
        .fetch_optional(&self.pool)
        .await?
        .map(|r| -> Result<(String, String)> { Ok((r.try_get("id")?, r.try_get("operation")?)) })
        .transpose()?;
        Ok(Origin { source, last_write })
    }

    async fn workspace_with_lineage(&self, lineage: &str, except: &str) -> Result<Option<String>> {
        Ok(sqlx::query_scalar(
            "SELECT workspace_id FROM runs WHERE status = 'succeeded' AND workspace_id <> $2
               AND provenance_json -> 'state_source' ->> 'lineage' = $1
               AND workspace_id IN (SELECT id FROM workspaces)
             ORDER BY started_at DESC LIMIT 1",
        )
        .bind(lineage)
        .bind(except)
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn run_writers(&self, run_ids: &[String]) -> Result<HashMap<String, RunWriter>> {
        let rows = sqlx::query(
            "SELECT id, started_at, actor, agent, ci_run_url, hostname, config_commit,
                    config_dirty, config_tree, config_worktree, config_hash
             FROM runs WHERE id = ANY($1)",
        )
        .bind(run_ids)
        .fetch_all(&self.pool)
        .await?;
        let mut out = HashMap::new();
        for row in rows {
            let started: chrono::DateTime<chrono::Utc> = row.try_get("started_at")?;
            let id: String = row.try_get("id")?;
            out.insert(
                id.clone(),
                RunWriter {
                    revision: Revision {
                        commit: row.try_get("config_commit")?,
                        dirty: row.try_get("config_dirty")?,
                        tree: row.try_get("config_tree")?,
                        worktree: row.try_get("config_worktree")?,
                        config_hash: row.try_get("config_hash")?,
                        run_id: Some(id),
                    },
                    started_at: started.to_rfc3339(),
                    actor: row.try_get("actor")?,
                    agent: row.try_get("agent")?,
                    ci_run_url: row.try_get("ci_run_url")?,
                    hostname: row.try_get("hostname")?,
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

        let mut rows: Vec<ResourceState> = row.map(|r| resource_from_row(&r)).into_iter().collect();
        keys::open_resources(self, workspace_id, &mut rows).await?;
        Ok(rows.pop())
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
        let mut rows: Vec<ResourceState> = rows.iter().map(resource_from_row).collect();
        keys::open_resources(self, workspace_id, &mut rows).await?;
        Ok(rows)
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
        fence: &str,
    ) -> Result<()> {
        self.writable()?;
        let ws: String = sqlx::query_scalar("SELECT workspace_id FROM resources WHERE id = $1")
            .bind(resource_id)
            .fetch_optional(&self.pool)
            .await?
            .with_context(|| format!("No resource {resource_id} in state"))?;
        let op = serde_json::json!({
            "op": "deps", "resource_id": resource_id, "depends_on": depends_on,
        });
        self.commit(&self.pool, &ws, None, fence, vec![op]).await?;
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
        self.writable()?;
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
        self.writable()?;
        if self.unlock(&[lock_id.to_string()]).await? == 0 {
            anyhow::bail!("Lock {} not found", lock_id);
        }
        Ok(())
    }

    async fn force_unlock(&self, address: &str, workspace_id: &str) -> Result<bool> {
        self.writable()?;
        Ok(sqlx::query_scalar(&format!(
            "SELECT {}($1, $2)",
            self.function("oxid_force_unlock")
        ))
        .bind(workspace_id)
        .bind(address)
        .fetch_one(&self.pool)
        .await
        .map_err(write_error)?)
    }

    async fn is_locked(&self, address: &str, workspace_id: &str) -> Result<Option<Lock>> {
        // A read: an expired lock is not a lock (`oxid_lock` reclaims it).
        let row = sqlx::query(
            "SELECT resource_address, workspace_id, locked_at, locked_by, lock_id, operation, expires_at, info
             FROM resource_locks WHERE resource_address = $1 AND workspace_id = $2
               AND (expires_at IS NULL OR expires_at >= clock_timestamp())",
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
        self.writable()?;
        let locks = self
            .acquire_locks_inner(workspace_id, addresses, holder, "run", None, Some(ttl_secs))
            .await;
        // Under the locks, the key rows are read again: one changed before is seen.
        self.keys.forget(workspace_id);
        locks
    }

    async fn release_locks(&self, lock_ids: &[String]) -> Result<()> {
        self.writable()?;
        self.unlock(lock_ids).await.map(drop)
    }

    async fn renew_locks(&self, lock_ids: &[String], ttl_secs: u64) -> Result<()> {
        self.writable()?;
        // A TTL with no expiry (0, out of range) would turn the locks permanent: refused.
        let ttl = ttl_interval(Some(ttl_secs))
            .with_context(|| format!("invalid lock TTL {ttl_secs}s for a renewal"))?;
        // An expired lock stays lost: the run's writes were fenced off meanwhile.
        let renewed: i32 =
            sqlx::query_scalar(&format!("SELECT {}($1, $2)", self.function("oxid_renew")))
                .bind(lock_ids)
                .bind(ttl)
                .fetch_one(&self.pool)
                .await
                .map_err(write_error)?;
        let renewed = renewed as usize;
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
        self.writable()?;
        let released: i32 = sqlx::query_scalar(&format!(
            "SELECT {}($1, $2)",
            self.function("oxid_release_holder")
        ))
        .bind(workspace_id)
        .bind(holder)
        .fetch_one(&self.pool)
        .await
        .map_err(write_error)?;
        Ok(released as usize)
    }

    async fn workspace_root_identity(
        &self,
        workspace_id: &str,
    ) -> Result<Option<serde_json::Value>> {
        let skip: Vec<String> = NON_WRITING_OPERATIONS
            .iter()
            .map(|o| o.to_string())
            .collect();
        Ok(sqlx::query_scalar(&format!(
            "SELECT provenance_json -> 'root_identity' FROM runs
             WHERE workspace_id = $1 AND operation <> ALL($2) AND ({RUN_WROTE})
               AND jsonb_typeof(provenance_json -> 'root_identity') = 'object'
             ORDER BY started_at DESC LIMIT 1"
        ))
        .bind(workspace_id)
        .bind(&skip)
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn remote_sensitive_reads(&self, workspace_id: &str) -> Result<RemoteReads> {
        let skip: Vec<String> = NON_WRITING_OPERATIONS
            .iter()
            .map(|o| o.to_string())
            .collect();
        // Writers: runs that wrote state (no plan).
        let writers = format!(
            "SELECT provenance_json -> '{READ_REMOTE_SENSITIVE}' AS v, started_at FROM runs
             WHERE workspace_id = $1 AND operation <> ALL($2) AND ({RUN_WROTE})"
        );
        let (writer_true, writer_absent, writer_bool, newest): (bool, bool, bool, Option<bool>) =
            sqlx::query_as(&format!(
                "WITH w AS ({writers}) SELECT
                   EXISTS (SELECT 1 FROM w WHERE v = 'true'::jsonb),
                   EXISTS (SELECT 1 FROM w WHERE v IS NULL),
                   EXISTS (SELECT 1 FROM w WHERE jsonb_typeof(v) = 'boolean'),
                   (SELECT CASE WHEN jsonb_typeof(v) = 'boolean' THEN (v #>> '{{}}')::boolean END
                      FROM w ORDER BY started_at DESC LIMIT 1)"
            ))
            .bind(workspace_id)
            .bind(&skip)
            .fetch_one(&self.pool)
            .await?;
        Ok(RemoteReads {
            writer_true,
            writer_absent,
            writer_bool,
            newest,
        })
    }

    async fn exported_after(&self, workspace_id: &str, run_id: &str) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM runs e, runs w
               WHERE w.id = $2 AND e.workspace_id = $1 AND e.operation = 'state export'
                 AND e.status = 'succeeded' AND e.started_at > w.started_at)",
        )
        .bind(workspace_id)
        .bind(run_id)
        .fetch_one(&self.pool)
        .await?)
    }

    async fn holder_renewed_since(
        &self,
        workspace_id: &str,
        holder: &str,
        ttl_secs: u64,
        within_secs: u64,
    ) -> Result<bool> {
        // The database's clock, which stamped lock expiries and run starts; never this client's.
        Ok(sqlx::query_scalar(
            "SELECT CASE WHEN EXISTS (SELECT 1 FROM resource_locks
                 WHERE workspace_id = $1 AND locked_by = $2
                   AND (expires_at IS NULL OR expires_at >= clock_timestamp()))
               THEN EXISTS (SELECT 1 FROM resource_locks
                 WHERE workspace_id = $1 AND locked_by = $2
                   AND expires_at >= clock_timestamp() + make_interval(secs => $3))
               ELSE EXISTS (SELECT 1 FROM runs
                 WHERE workspace_id = $1 AND holder = $2 AND status = 'running'
                   AND started_at >= clock_timestamp() - make_interval(secs => $4)) END",
        )
        .bind(workspace_id)
        .bind(holder)
        .bind(ttl_secs as f64 - within_secs as f64)
        .bind(ttl_secs as f64)
        .fetch_one(&self.pool)
        .await?)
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
        fence: &str,
    ) -> Result<i64> {
        self.writable()?;
        let k = keys::write_keys(self, &r.workspace_id).await?;
        let r = &*crypto::seal_resource(k.as_deref(), r)?;
        let op = row_op(r, serde_json::json!(expected_version), None);
        let out = self
            .commit(&self.pool, &r.workspace_id, None, fence, vec![op])
            .await?;
        version_of(&out, 0)
    }

    async fn delete_resource_checked(
        &self,
        workspace_id: &str,
        address: &str,
        expected_version: i64,
        fence: &str,
    ) -> Result<()> {
        self.writable()?;
        let op = serde_json::json!({
            "op": "change", "address": address, "write": "delete", "expected": expected_version,
        });
        self.commit(&self.pool, workspace_id, None, fence, vec![op])
            .await?;
        Ok(())
    }

    async fn move_resources(
        &self,
        workspace_id: &str,
        moves: &[Move],
        fence: &str,
    ) -> Result<Vec<i64>> {
        self.writable()?;
        let k = keys::write_keys(self, workspace_id).await?;
        let mut ops = Vec::with_capacity(moves.len());
        let mut rebound = Vec::new();
        for m in moves {
            let (module_path, resource_name, index_key) = move_target(&m.to)?;
            fail_move_row(&m.from)?;
            ops.push(serde_json::json!({
                "op": "move", "from": m.from, "to": m.to, "expected": m.expected_version,
                "module_path": module_path, "resource_name": resource_name,
                "index_key": index_key, "revision": m.revision.as_ref().map(revision_json),
            }));
        }
        // A sealed row is bound to its address: written again after its move, sealed for the
        // new one (history stays at the old address, bound to it).
        for (i, m) in moves.iter().enumerate() {
            let row = sqlx::query(
                "SELECT id, workspace_id, module_path, resource_type, resource_name,
                    resource_mode, provider_source, index_key, address, status,
                    attributes_json, sensitive_attrs, schema_version, created_at, updated_at, version, private, skip_destroy,
                 config_commit, config_dirty, config_tree, config_worktree, config_hash, config_run_id
                 FROM resources WHERE workspace_id = $1 AND address = $2",
            )
            .bind(workspace_id)
            .bind(&m.from)
            .fetch_optional(&self.pool)
            .await?;
            let Some(mut row) = row.map(|r| resource_from_row(&r)) else {
                continue;
            };
            let Some((attrs, private)) = crypto::rebind_resource(
                k.as_deref(),
                workspace_id,
                &m.from,
                &m.to,
                &row.attributes_json,
                &row.private,
                &row.sensitive_attrs,
            )?
            else {
                continue;
            };
            let (module_path, resource_name, index_key) = move_target(&m.to)?;
            row.address = m.to.clone();
            row.module_path = module_path;
            row.resource_name = resource_name;
            row.index_key = index_key;
            row.attributes_json = attrs;
            row.private = private;
            if let Some(rev) = &m.revision {
                row.revision = rev.clone();
            }
            rebound.push((i, ops.len()));
            ops.push(row_op(&row, serde_json::json!("any"), None));
        }
        // History stays at the old address; the function appends a `move` row at the new one
        // (design 0008, 22.5 rule 8).
        let out = self
            .commit(&self.pool, workspace_id, None, fence, ops)
            .await?;
        (0..moves.len())
            .map(|i| match rebound.iter().find(|(m, _)| *m == i) {
                Some((_, at)) => version_of(&out, *at),
                None => version_of(&out, i),
            })
            .collect()
    }

    // ─── Intent journal ─────────────────────────────────────────────────────

    async fn add_pending_op(&self, op: &PendingOp, fence: &str) -> Result<()> {
        self.writable()?;
        let k = keys::write_keys(self, &op.workspace_id).await?;
        let op = &*crypto::seal_op(k.as_deref(), op)?;
        let add = serde_json::json!({"op": "journal_add", "journal": journal_op(op)});
        self.commit(&self.pool, &op.workspace_id, None, fence, vec![add])
            .await?;
        Ok(())
    }

    async fn remove_pending_op(&self, id: &str, fence: &str) -> Result<()> {
        self.writable()?;
        // Its workspace, for the function's checks (gone: nothing to remove).
        let ws: Option<String> =
            sqlx::query_scalar("SELECT workspace_id FROM pending_ops WHERE id = $1")
                .bind(id)
                .fetch_optional(&self.pool)
                .await?;
        if let Some(ws) = ws {
            let clear = serde_json::json!({"op": "journal_clear", "id": id});
            self.commit(&self.pool, &ws, None, fence, vec![clear])
                .await?;
        }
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
        let mut rows: Vec<PendingOp> = rows.iter().map(pending_op_from_row).collect();
        keys::open_ops(self, workspace_id, &mut rows).await?;
        Ok(rows)
    }

    async fn clear_pending_ops(
        &self,
        workspace_id: &str,
        address: &str,
        all: bool,
        fence: &str,
    ) -> Result<usize> {
        self.writable()?;
        let clear = serde_json::json!({"op": "journal_clear", "address": address, "all": all});
        let out = self
            .commit(&self.pool, workspace_id, None, fence, vec![clear])
            .await?;
        Ok(version_of(&out, 0).unwrap_or(0) as usize)
    }

    async fn commit_change(&self, c: &ChangeCommit<'_>, fence: &str) -> Result<Option<i64>> {
        self.writable()?;
        let sealed = keys::seal_batch(self, &[BatchWrite::Change(*c)]).await?;
        let c = &crypto::sealed_commit(&sealed[0], c);
        let out = self
            .commit(
                &self.pool,
                c.workspace_id,
                c.run_id,
                fence,
                vec![change_op(c)],
            )
            .await?;
        Ok(out.first().and_then(serde_json::Value::as_i64))
    }

    async fn commit_batch(
        &self,
        writes: &[BatchWrite<'_>],
        fence: &str,
    ) -> Result<Vec<Option<i64>>> {
        self.writable()?;
        let sealed = keys::seal_batch(self, writes).await?;
        let writes = &crypto::sealed_batch(&sealed, writes);
        let Some(first) = writes.first() else {
            return Ok(vec![]);
        };
        let (ws, _) = first.target();
        anyhow::ensure!(
            writes.iter().all(|w| w.target().0 == ws),
            "a state batch writes one workspace"
        );
        // One run per call: the changes' (journal rows name theirs themselves).
        let run_id = writes.iter().find_map(|w| match w {
            BatchWrite::Change(c) => c.run_id,
            BatchWrite::Journal(_) => None,
        });
        let ops = writes
            .iter()
            .map(|w| match w {
                BatchWrite::Change(c) => change_op(c),
                BatchWrite::Journal(op) => {
                    serde_json::json!({"op": "journal_add", "journal": journal_op(op)})
                }
            })
            .collect();
        let out = self
            .commit(&self.pool, ws, run_id, fence, ops)
            .await
            .and_then(
                |out| match crate::executor::test_fault("lose-commit-reply", "batch") {
                    // Debug builds: committed, then an error that is not the server's.
                    true => Err(sqlx::Error::Protocol("injected lost reply".into()).into()),
                    false => Ok(out),
                },
            )
            .map_err(outcome_unknown)?;
        Ok(writes
            .iter()
            .enumerate()
            .map(|(i, w)| match w {
                BatchWrite::Change(_) => out.get(i).and_then(serde_json::Value::as_i64),
                BatchWrite::Journal(_) => None,
            })
            .collect())
    }

    async fn replace_provider(
        &self,
        workspace_id: &str,
        from: &str,
        to: &str,
        run_id: Option<&str>,
        fence: &str,
    ) -> Result<Vec<String>> {
        self.writable()?;
        let (from, to) = provider_pair(from, to)?;
        // The rows are read under the caller's locks; each op checks the value read (an
        // unfenced write in between fails the whole replacement).
        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT address, provider_source FROM resources WHERE workspace_id = $1",
        )
        .bind(workspace_id)
        .fetch_all(&self.pool)
        .await?;
        let mut changes: Vec<(String, String, String)> = rows
            .into_iter()
            .filter_map(|(a, old)| replaced_provider(&old, &from, &to).map(|new| (a, old, new)))
            .collect();
        changes.sort(); // by address, bytewise as SQLite, whatever the database's collation
        if changes.is_empty() {
            return Ok(vec![]);
        }
        let ops = changes
            .iter()
            .map(|(address, old, new)| {
                serde_json::json!({"op": "provider", "address": address, "from": old, "to": new})
            })
            .collect();
        self.commit(&self.pool, workspace_id, run_id, fence, ops)
            .await
            .map_err(|e| match e.downcast_ref::<StateError>() {
                Some(StateError::StaleResource { address, .. }) => {
                    anyhow::anyhow!("{}", replace_provider_raced(address))
                }
                _ => outcome_unknown(e),
            })?;
        Ok(changes.into_iter().map(|(a, ..)| a).collect())
    }

    async fn record_resource_provider(
        &self,
        workspace_id: &str,
        address: &str,
        from: &str,
        to: &str,
        fence: &str,
    ) -> Result<()> {
        self.writable()?;
        // The write `replace_provider` makes, for one row.
        let op = serde_json::json!({"op": "provider", "address": address, "from": from, "to": to});
        self.commit(&self.pool, workspace_id, None, fence, vec![op])
            .await
            .map_err(|e| match e.downcast_ref::<StateError>() {
                Some(StateError::StaleResource { address, .. }) => {
                    anyhow::anyhow!("{}", replace_provider_raced(address))
                }
                _ => e,
            })?;
        Ok(())
    }

    // ─── Outputs ────────────────────────────────────────────────────────────

    async fn set_output_typed(
        &self,
        workspace_id: &str,
        module_path: &str,
        name: &str,
        value: &str,
        sensitive: bool,
        output_type: Option<&str>,
        fence: &str,
    ) -> Result<()> {
        self.writable()?;
        let k = keys::write_keys(self, workspace_id).await?;
        // Without one given, the type an import stored is kept while the value stays the
        // same (compared in plain text: sealed values never compare equal).
        let kept_type = match output_type {
            Some(t) => Some(t.to_string()),
            None => self
                .get_output(workspace_id, module_path, name)
                .await
                .ok()
                .flatten()
                .filter(|o| o.output_value == value)
                .and_then(|o| o.output_type),
        };
        let value = &crypto::seal_output(k.as_deref(), module_path, name, value, sensitive, &[])?;
        let mut conn = self.pool.acquire().await?;
        let op = self
            .output_op(
                &mut conn,
                module_path,
                name,
                value,
                sensitive,
                kept_type.as_deref(),
            )
            .await?;
        self.set_outputs(&mut conn, workspace_id, fence, vec![op])
            .await
    }

    async fn get_output(
        &self,
        workspace_id: &str,
        module_path: &str,
        name: &str,
    ) -> Result<Option<OutputValue>> {
        let row = sqlx::query(
            "SELECT id, workspace_id, module_path, output_name, output_value, sensitive, output_type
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
            o => {
                let mut rows: Vec<OutputValue> = o.into_iter().collect();
                keys::open_outputs(self, workspace_id, &mut rows).await?;
                Ok(rows.pop())
            }
        }
    }

    async fn list_outputs(
        &self,
        workspace_id: &str,
        module_path: Option<&str>,
    ) -> Result<Vec<OutputValue>> {
        let rows = sqlx::query(
            "SELECT id, workspace_id, module_path, output_name, output_value, sensitive, output_type
             FROM resource_outputs WHERE workspace_id = $1 AND ($2::text IS NULL OR module_path = $2)
             ORDER BY module_path, output_name",
        )
        .bind(workspace_id)
        .bind(module_path)
        .fetch_all(&self.pool)
        .await?;
        let mut rows = self
            .decrypt_outputs(rows.iter().map(output_from_row).collect())
            .await;
        keys::open_outputs(self, workspace_id, &mut rows).await?;
        Ok(rows)
    }

    async fn retain_outputs(
        &self,
        workspace_id: &str,
        module_path: &str,
        keep: &[String],
        fence: &str,
    ) -> Result<()> {
        self.writable()?;
        let op = serde_json::json!({"op": "retain", "module_path": module_path, "keep": keep});
        self.set_outputs(
            &mut *self.pool.acquire().await?,
            workspace_id,
            fence,
            vec![op],
        )
        .await
    }

    async fn workspace_serial(&self, workspace_id: &str) -> Result<i64> {
        Ok(
            sqlx::query_scalar("SELECT serial FROM workspaces WHERE id = $1")
                .bind(workspace_id)
                .fetch_one(&self.pool)
                .await?,
        )
    }

    async fn set_outputs_if_serial(
        &self,
        workspace_id: &str,
        outputs: &[(String, String, bool, String)],
        fence: &str,
        serial: i64,
    ) -> Result<bool> {
        self.writable()?;
        let k = keys::write_keys(self, workspace_id).await?;
        let mut conn = self.pool.acquire().await?;
        let mut ops = Vec::new();
        for (name, value, sensitive, output_type) in outputs {
            let value = crypto::seal_output(k.as_deref(), "", name, value, *sensitive, &[])?;
            ops.push(
                self.output_op(&mut conn, "", name, &value, *sensitive, Some(output_type))
                    .await?,
            );
        }
        Ok(sqlx::query_scalar(&format!(
            "SELECT {}($1, NULL, $2, $3, $4, $5) FROM {OXID_CLIENT}",
            self.function("oxid_set_outputs")
        ))
        .bind(workspace_id)
        .bind(fence)
        .bind(true)
        .bind(serde_json::Value::Array(ops))
        .bind(serial)
        .fetch_one(&mut *conn)
        .await
        .map_err(write_error)?)
    }

    async fn clear_outputs(
        &self,
        workspace_id: &str,
        module_path: &str,
        fence: &str,
    ) -> Result<()> {
        self.writable()?;
        let op = serde_json::json!({"op": "clear", "module_path": module_path});
        self.set_outputs(
            &mut *self.pool.acquire().await?,
            workspace_id,
            fence,
            vec![op],
        )
        .await
    }

    // ─── Runs ───────────────────────────────────────────────────────────────

    async fn start_run_with_id(
        &self,
        workspace_id: &str,
        run_id: &str,
        operation: &str,
        resources_planned: i32,
        provenance: &RunProvenance,
    ) -> Result<String> {
        self.writable()?;
        self.insert_run(
            Some(run_id),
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
        self.writable()?;
        self.finish_run(
            &self.pool,
            run_id,
            status,
            (resources_succeeded, resources_failed),
            error_code,
            error_message,
        )
        .await
    }

    async fn record_refused_run(
        &self,
        workspace_id: &str,
        operation: &str,
        provenance: &RunProvenance,
        error_code: &str,
        message: &str,
    ) -> Result<String> {
        self.writable()?;
        self.insert_run(
            None,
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
        self.writable()?;
        self.insert_run(
            None,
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
        self.writable()?;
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
        let ts = |t: Option<&String>| t.map(|s| parse_ts(s).to_rfc3339());
        let results: Vec<serde_json::Value> = rows
            .iter()
            .zip(&inserted)
            .map(|(r, first)| {
                serde_json::json!({
                    "resource_address": r.address, "action": first.action, "status": r.status,
                    "started_at": ts(first.started_at.as_ref()),
                    "completed_at": ts(r.completed_at.as_ref()),
                    "error_message": r.error_message,
                    "diff_json": r.diff_json.as_ref()
                        .and_then(|s| serde_json::from_str(s).ok())
                        .map(jsonb_keys),
                })
            })
            .collect();
        sqlx::query(&format!(
            "SELECT {}($1, $2)",
            self.function("oxid_run_results")
        ))
        .bind(run_id)
        .bind(serde_json::Value::Array(results))
        .execute(&self.pool)
        .await
        .map_err(write_error)?;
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

    async fn get_runs(&self, workspace_id: &str, run_ids: &[String]) -> Result<Vec<RunRecord>> {
        if run_ids.is_empty() {
            return Ok(vec![]);
        }
        let rows = sqlx::query(
            "SELECT id, workspace_id, started_at, completed_at, status, operation,
                    resources_planned, resources_succeeded, resources_failed, error_message, holder,
                    agent_id, error_code
             FROM runs WHERE workspace_id = $1 AND id = ANY ($2)",
        )
        .bind(workspace_id)
        .bind(run_ids)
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
        fence: &str,
    ) -> Result<()> {
        self.writable()?;
        let k = keys::write_keys(self, workspace_id).await?;
        let attributes_json = crypto::seal_history(k.as_deref(), address, attributes_json, &[])?;
        // The server stamps the time, the login and the run (a scoped login: `deposed` only).
        let op = serde_json::json!({
            "op": "history", "address": address, "action": action,
            "attributes": attributes_json.as_deref().map(parse_json),
        });
        self.commit(&self.pool, workspace_id, run_id, fence, vec![op])
            .await?;
        Ok(())
    }

    async fn get_resource_history(
        &self,
        workspace_id: &str,
        address: &str,
        limit: usize,
    ) -> Result<Vec<super::models::ResourceHistory>> {
        // History stays where it was written (design 0008, 22.5 rule 8): back through each
        // `move` row, the old address's rows captured before that move (at most 100 moves).
        let rows = sqlx::query(
            "WITH RECURSIVE chain (address, before, hops) AS (
                SELECT $2::text, 'infinity'::timestamptz, 0
                UNION ALL
                SELECT m.moved_from, m.captured_at, c.hops + 1 FROM chain c
                CROSS JOIN LATERAL (
                    SELECT h.moved_from, h.captured_at FROM resource_history h
                    WHERE h.workspace_id = $1 AND h.address = c.address AND h.action = 'move'
                      AND h.moved_from IS NOT NULL AND h.captured_at < c.before
                    ORDER BY h.captured_at DESC LIMIT 1) m
                WHERE c.hops < 100)
             SELECT * FROM (
                 SELECT DISTINCT ON (h.id) h.id, h.workspace_id, h.address, h.action,
                        h.attributes_json::text, h.run_id, h.captured_at
                 FROM chain c JOIN resource_history h
                   ON h.workspace_id = $1 AND h.address = c.address AND h.captured_at < c.before
             ) found
             ORDER BY captured_at DESC
             LIMIT $3",
        )
        .bind(workspace_id)
        .bind(address)
        .bind(limit as i64)
        .fetch_all(&self.pool)
        .await?;

        let mut rows: Vec<super::models::ResourceHistory> = rows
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
            .collect();
        keys::open_history_rows(self, workspace_id, &mut rows).await?;
        Ok(rows)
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
            let (columns, result) = query_views(
                &mut tx,
                &self.schema,
                sql,
                role_exists.then_some(self.query_role.as_str()),
            )
            .await?;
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
            (columns, result)
        };
        let _ = sqlx::Connection::close(conn).await;
        Ok(rows)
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

    async fn import_tfstate(
        &self,
        workspace_id: &str,
        state_json: &str,
        run_id: Option<&str>,
        fence: &str,
    ) -> Result<ImportResult> {
        self.writable()?;
        let state = TfState::parse(state_json)?;
        let k = keys::write_keys(self, workspace_id).await?;
        // Also the workspace's stored secrets: an import evaluates no configuration.
        let mut extra = state.sensitive_strings();
        if k.is_some() {
            extra.extend(keys::stored_secrets(self, workspace_id).await?);
        }
        let k = k.as_deref();
        let (mut imported, mut skipped, mut warnings) = (0, 0, Vec::new());
        let now = Self::now_dt().to_rfc3339();
        // One transaction: a row that fails fails the import, which then writes nothing.
        let mut tx = self.pool.begin().await?;
        refuse_lineage_taken(&mut tx, workspace_id, &state).await?;
        let rows: Vec<(String, String, String, String, String)> = sqlx::query_as(
            "SELECT address, module_path, resource_type, provider_source, attributes_json::text
             FROM resources WHERE workspace_id = $1 AND resource_mode = 'managed'",
        )
        .bind(workspace_id)
        .fetch_all(&mut *tx)
        .await?;
        let managed = rows
            .into_iter()
            .map(|(a, m, t, p, j)| {
                let j = oxid_keys(serde_json::from_str(&j).unwrap_or_default()).to_string();
                let j = crypto::open_attrs(k, workspace_id, &a, &j)?;
                Ok((m, (a, t, p, j)))
            })
            .collect::<Result<Vec<_>>>()?;
        let roots: Vec<_> = (managed.iter())
            .filter(|(m, _)| m.is_empty())
            .map(|(_, (a, t, _, j))| (a.clone(), t.clone(), j.clone()))
            .collect();
        state.refuse_collapsed(&roots)?;
        let managed: Vec<_> = managed.into_iter().map(|(_, row)| row).collect();
        state.refuse_moved(&managed)?;
        // Rows already there are skipped (the caller holds the workspace lock).
        let existing: std::collections::HashSet<String> =
            sqlx::query_scalar("SELECT address FROM resources WHERE workspace_id = $1")
                .bind(workspace_id)
                .fetch_all(&mut *tx)
                .await?
                .into_iter()
                .collect();
        let mut ops = Vec::new();
        let mut added = std::collections::HashSet::new();
        let mut addresses = Vec::new();
        for (address, r, instance) in state.instances() {
            super::models::fail_tfstate_row(&address)?;
            if existing.contains(&address) || !added.insert(address.clone()) {
                skipped += 1;
                warnings.push(format!("Skipped {} (already exists)", address));
                continue;
            }
            imported += 1;
            let marks = instance.marks();
            addresses.push(address.clone());
            let row = tfstate_row(workspace_id, &address, r, instance, &marks, &now, k, &extra)?;
            let history =
                crypto::seal_history(k, &address, Some(&instance.history(&marks)?), &extra)?;
            ops.push(serde_json::json!({
                "op": "change", "address": address, "write": "upsert", "row": row,
                "expected": null, "history_action": "import",
                "history_attributes": history.as_deref().map(parse_json),
            }));
        }
        let mut outputs = Vec::new();
        for (name, output) in &state.outputs {
            let sensitive = output.sensitive.unwrap_or(false);
            let value = crypto::seal_output(
                k,
                "",
                name,
                &serde_json::to_string(&output.value)?,
                sensitive,
                &extra,
            )?;
            outputs.push(
                self.output_op(
                    &mut tx,
                    "",
                    name,
                    &value,
                    sensitive,
                    output.type_json().as_deref(),
                )
                .await
                .with_context(|| format!("Failed to import output \"{name}\""))?,
            );
        }
        // Its deposed objects too, those not journaled yet.
        let mut known: Vec<PendingOp> = sqlx::query(
            "SELECT id, workspace_id, run_id, address, action, planned_json, created_at
             FROM pending_ops WHERE workspace_id = $1 AND action = $2",
        )
        .bind(workspace_id)
        .bind(DEPOSED_ACTION)
        .fetch_all(&mut *tx)
        .await?
        .iter()
        .map(pending_op_from_row)
        .collect();
        for op in &mut known {
            crypto::open_op(k, op)?;
        }
        let deposed = state.new_deposed_ops(workspace_id, run_id, &known);
        for op in &deposed {
            let op = crypto::seal_op(k, op)?;
            ops.push(serde_json::json!({"op": "journal_add", "journal": journal_op(&op)}));
        }
        if !ops.is_empty() {
            self.commit(&mut *tx, workspace_id, run_id, fence, ops)
                .await
                .context("Failed to import the state")?;
        }
        if !outputs.is_empty() {
            self.set_outputs(&mut tx, workspace_id, fence, outputs)
                .await
                .context("Failed to import the state's outputs")?;
        }
        // An empty workspace takes the state's lineage, and every one its serial at least
        // (design 0008, 10.3): `state export` then hands it back without `-force`.
        self.adopt_lineage(
            &mut tx,
            workspace_id,
            None,
            &state,
            existing.is_empty(),
            fence,
        )
        .await?;
        let written = written(&mut tx, workspace_id, &addresses, k, &state, deposed).await?;
        tx.commit().await?;
        Ok(ImportResult {
            imported,
            skipped,
            warnings,
            written,
        })
    }

    async fn sync_tfstate(
        &self,
        workspace_id: &str,
        state_json: &str,
        run_id: Option<&str>,
        fence: &str,
    ) -> Result<SyncResult> {
        self.writable()?;
        let state = TfState::parse(state_json)?;
        let k = keys::write_keys(self, workspace_id).await?;
        let mut extra = state.sensitive_strings();
        if k.is_some() {
            extra.extend(keys::stored_secrets(self, workspace_id).await?);
        }
        let k = k.as_deref();
        let (mut added, mut removed) = (0, 0);
        let now = Self::now_dt().to_rfc3339();
        let mut seen = std::collections::HashSet::new();
        // One transaction: a row that fails fails the sync, which then writes nothing.
        let mut tx = self.pool.begin().await?;
        refuse_lineage_taken(&mut tx, workspace_id, &state).await?;
        let adopt: bool = !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM resources WHERE workspace_id = $1)",
        )
        .bind(workspace_id)
        .fetch_one(&mut *tx)
        .await?;
        let mut ops = Vec::new();
        for (address, r, instance) in state.instances() {
            super::models::fail_tfstate_row(&address)?;
            let existing = sqlx::query(
                "SELECT attributes_json, sensitive_attrs FROM resources WHERE workspace_id = $1 AND address = $2",
            )
            .bind(workspace_id)
            .bind(&address)
            .fetch_optional(&mut *tx)
            .await?;
            let existing = existing
                .map(|row| {
                    let attrs: serde_json::Value =
                        oxid_keys(row.try_get("attributes_json").unwrap_or_default());
                    let attrs = crypto::open_attrs(k, workspace_id, &address, &attrs.to_string())?;
                    let attrs: serde_json::Value = serde_json::from_str(&attrs)?;
                    let stored: serde_json::Value = row
                        .try_get("sensitive_attrs")
                        .unwrap_or(serde_json::Value::Bool(false));
                    Ok::<_, anyhow::Error>((attrs, stored))
                })
                .transpose()?;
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
            // A synced row has no revision: oxid did not write it.
            let row = tfstate_row(workspace_id, &address, r, instance, &marks, &now, k, &extra)?;
            let history = match action {
                Some(act) => {
                    added += 1;
                    tracing::info!(
                        event = "state.sync.resource",
                        address = %address,
                        resource_type = %r.resource_type,
                        action = %act,
                        provider = %r.provider,
                        "Resource synced"
                    );
                    crypto::seal_history(k, &address, Some(&instance.history(&marks)?), &extra)?
                        .as_deref()
                        .map(parse_json)
                }
                None => None,
            };
            // Every row is written (its private data or schema version may have changed); the
            // history row only when its attributes did (a scoped login's write always gets one).
            ops.push(serde_json::json!({
                "op": "change", "address": address, "write": "upsert", "row": row,
                "expected": "any", "history_action": action, "history_attributes": history,
            }));
            seen.insert(address);
        }
        let mut outputs = Vec::new();
        for (name, output) in &state.outputs {
            let sensitive = output.sensitive.unwrap_or(false);
            let value = crypto::seal_output(
                k,
                "",
                name,
                &serde_json::to_string(&output.value)?,
                sensitive,
                &extra,
            )?;
            outputs.push(
                self.output_op(
                    &mut tx,
                    "",
                    name,
                    &value,
                    sensitive,
                    output.type_json().as_deref(),
                )
                .await
                .with_context(|| format!("Failed to sync output \"{name}\""))?,
            );
        }
        // Outputs and deposed objects no longer in the state file go too: the deposed set is
        // the state's (journaled in this run), not added to.
        let names: Vec<&String> = state.outputs.keys().collect();
        outputs.push(serde_json::json!({"op": "retain", "module_path": "", "keep": names}));
        let deposed: Vec<String> = sqlx::query_scalar(
            "SELECT id FROM pending_ops WHERE workspace_id = $1 AND action = $2",
        )
        .bind(workspace_id)
        .bind(DEPOSED_ACTION)
        .fetch_all(&mut *tx)
        .await?;
        let mut journal: Vec<serde_json::Value> = (deposed.iter())
            .map(|id| serde_json::json!({"op": "journal_clear", "id": id}))
            .collect();
        let deposed = state.deposed_ops(workspace_id, run_id);
        for op in &deposed {
            let op = crypto::seal_op(k, op)?;
            journal.push(serde_json::json!({"op": "journal_add", "journal": journal_op(&op)}));
        }
        // Rows no longer in the state file are removed.
        let stored: Vec<String> =
            sqlx::query_scalar("SELECT address FROM resources WHERE workspace_id = $1")
                .bind(workspace_id)
                .fetch_all(&mut *tx)
                .await?;
        for address in stored.iter().filter(|a| !seen.contains(*a)) {
            super::models::fail_tfstate_row(address)?;
            ops.push(serde_json::json!({
                "op": "change", "address": address, "write": "delete", "expected": "any",
                "history_action": "delete",
            }));
            removed += 1;
        }
        ops.extend(journal);
        if !ops.is_empty() {
            self.commit(&mut *tx, workspace_id, run_id, fence, ops)
                .await
                .context("Failed to sync the state")?;
        }
        self.set_outputs(&mut tx, workspace_id, fence, outputs)
            .await
            .context("Failed to sync the state's outputs")?;
        self.adopt_lineage(&mut tx, workspace_id, run_id, &state, adopt, fence)
            .await?;
        let seen: Vec<String> = seen.into_iter().collect();
        let written = written(&mut tx, workspace_id, &seen, k, &state, deposed).await?;
        tx.commit().await?;
        Ok(SyncResult {
            updated: added,
            added,
            removed,
            written,
        })
    }

    // ─── Providers ──────────────────────────────────────────────────────────

    async fn register_provider(
        &self,
        workspace_id: &str,
        source: &str,
        version: &str,
    ) -> Result<String> {
        self.writable()?;
        let id = uuid::Uuid::new_v4().to_string();
        sqlx::query(&format!(
            "SELECT {}($1, $2, $3, $4)",
            self.function("oxid_register_provider")
        ))
        .bind(&id)
        .bind(workspace_id)
        .bind(source)
        .bind(version)
        .execute(&self.pool)
        .await
        .map_err(write_error)?;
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

    async fn set_workspace_lineage(
        &self,
        workspace_id: &str,
        lineage: &str,
        serial: i64,
        fence: &str,
    ) -> Result<()> {
        self.writable()?;
        let mut conn = self.pool.acquire().await?;
        sqlx::query(&format!(
            "SELECT {}($1, NULL, $2, $3, $4, false, true) FROM {OXID_CLIENT}",
            self.function("oxid_adopt_lineage")
        ))
        .bind(workspace_id)
        .bind(fence)
        .bind(lineage)
        .bind(serial)
        .execute(&mut *conn)
        .await
        .map_err(write_error)?;
        Ok(())
    }

    // ─── Workspace migrations and recovery (side_tables.rs) ─────────────────

    async fn migration_record(&self, workspace_id: &str) -> Result<Option<MigrationRecordRow>> {
        self.side_migration_record(workspace_id).await
    }

    async fn put_migration_record(
        &self,
        row: &MigrationRecordRow,
        expected_version: Option<i64>,
    ) -> Result<i64> {
        self.writable()?;
        self.side_put_migration_record(row, expected_version).await
    }

    async fn recent_runners(&self, workspace_id: &str, since_secs: u64) -> Result<Vec<RunnerSeen>> {
        self.side_recent_runners(workspace_id, since_secs).await
    }

    async fn older_client_seen(
        &self,
        workspace_id: &str,
        since_secs: u64,
    ) -> Result<Vec<ClientSighting>> {
        self.side_older_client_seen(workspace_id, since_secs).await
    }

    async fn provenance_runs(
        &self,
        workspace_id: &str,
        key: &str,
        limit: usize,
    ) -> Result<Vec<(RunRecord, serde_json::Value)>> {
        self.side_provenance_runs(workspace_id, key, limit).await
    }

    async fn plan_key(&self, workspace_id: &str) -> Result<Option<Vec<u8>>> {
        self.side_plan_key(workspace_id).await
    }

    async fn all_pending_ops(&self, workspace_id: &str) -> Result<Vec<PendingOp>> {
        self.side_all_pending_ops(workspace_id).await
    }

    async fn locks_of(&self, workspace_id: &str) -> Result<Vec<Lock>> {
        self.side_locks_of(workspace_id).await
    }

    async fn latest_encryption_event(&self, workspace_id: &str) -> Result<Option<EncryptionEvent>> {
        self.side_latest_encryption_event(workspace_id).await
    }

    fn key_cache(&self) -> &KeyCache {
        &self.keys
    }

    async fn encryption_keys(&self, workspace_id: &str) -> Result<Vec<KeyRow>> {
        let rows = sqlx::query(
            "SELECT workspace_id, kid, wrapped_dek, key_provider, provider_meta::text AS meta,
                mode, created_at, retired_at
             FROM encryption_keys WHERE workspace_id = $1 ORDER BY created_at, kid",
        )
        .bind(workspace_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .iter()
            .map(|r| KeyRow {
                workspace_id: r.get("workspace_id"),
                kid: r.get("kid"),
                wrapped_dek: r.get("wrapped_dek"),
                key_provider: r.get("key_provider"),
                provider_meta: r.get("meta"),
                mode: r.get("mode"),
                created_at: read_ts(r, "created_at"),
                retired_at: read_optional_ts(r, "retired_at"),
            })
            .collect())
    }

    async fn workspace_has_state(&self, workspace_id: &str) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM resources WHERE workspace_id = $1)
                 OR EXISTS (SELECT 1 FROM resource_outputs WHERE workspace_id = $1)
                 OR EXISTS (SELECT 1 FROM pending_ops WHERE workspace_id = $1)",
        )
        .bind(workspace_id)
        .fetch_one(&self.pool)
        .await?)
    }

    async fn holds_sealed_values(&self, workspace_id: &str) -> Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM resources WHERE workspace_id = $1
                    AND (attributes_json::text LIKE '%\"oxenc:1:%'
                         OR position('oxenc:1:'::bytea in private) = 1))
                 OR EXISTS (SELECT 1 FROM resource_history WHERE workspace_id = $1
                    AND attributes_json::text LIKE '%\"oxenc:1:%')
                 OR EXISTS (SELECT 1 FROM pending_ops WHERE workspace_id = $1
                    AND planned_json::text LIKE '\"oxenc:1:%')
                 OR EXISTS (SELECT 1 FROM resource_outputs WHERE workspace_id = $1
                    AND output_value LIKE 'oxenc:1:%')",
        )
        .bind(workspace_id)
        .fetch_one(&self.pool)
        .await?)
    }

    async fn holds_values_sealed_with(&self, workspace_id: &str, kid: &str) -> Result<bool> {
        anyhow::ensure!(
            kid.chars().all(|c| c.is_ascii_alphanumeric() || c == '-'),
            "a key id oxid did not make: {kid:?}"
        );
        let plain = format!("oxenc:1:{kid}:%");
        Ok(sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM resources WHERE workspace_id = $1
                    AND (attributes_json::text LIKE '%\"' || $2
                         OR position(convert_to(rtrim($2, '%'), 'UTF8') in private) = 1))
                 OR EXISTS (SELECT 1 FROM resource_history WHERE workspace_id = $1
                    AND attributes_json::text LIKE '%\"' || $2)
                 OR EXISTS (SELECT 1 FROM pending_ops WHERE workspace_id = $1
                    AND planned_json::text LIKE '\"' || $2)
                 OR EXISTS (SELECT 1 FROM resource_outputs WHERE workspace_id = $1
                    AND output_value LIKE $2)",
        )
        .bind(workspace_id)
        .bind(plain)
        .fetch_one(&self.pool)
        .await?)
    }

    async fn put_encryption_keys(&self, current: &KeyRow, retired: &[KeyRow]) -> Result<()> {
        self.writable()?;
        let mut tx = self.pool.begin().await?;
        for r in retired {
            sqlx::query(
                "UPDATE encryption_keys SET wrapped_dek = $1, key_provider = $2,
                    provider_meta = $3::jsonb, retired_at = $4
                 WHERE workspace_id = $5 AND kid = $6",
            )
            .bind(&r.wrapped_dek)
            .bind(&r.key_provider)
            .bind(&r.provider_meta)
            .bind(r.retired_at.as_deref().map(parse_ts))
            .bind(&r.workspace_id)
            .bind(&r.kid)
            .execute(&mut *tx)
            .await
            .map_err(key_write_error)?;
        }
        sqlx::query(
            "INSERT INTO encryption_keys (workspace_id, kid, wrapped_dek, key_provider,
                provider_meta, mode, created_at, retired_at)
             VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, NULL)",
        )
        .bind(&current.workspace_id)
        .bind(&current.kid)
        .bind(&current.wrapped_dek)
        .bind(&current.key_provider)
        .bind(&current.provider_meta)
        .bind(&current.mode)
        .bind(parse_ts(&current.created_at))
        .execute(&mut *tx)
        .await
        .map_err(key_write_error)?;
        tx.commit().await?;
        Ok(())
    }

    async fn update_encryption_keys(&self, rows: &[KeyRow]) -> Result<()> {
        self.writable()?;
        let mut tx = self.pool.begin().await?;
        for row in rows {
            sqlx::query(
                "UPDATE encryption_keys SET wrapped_dek = $1, key_provider = $2,
                    provider_meta = $3::jsonb
                 WHERE workspace_id = $4 AND kid = $5",
            )
            .bind(&row.wrapped_dek)
            .bind(&row.key_provider)
            .bind(&row.provider_meta)
            .bind(&row.workspace_id)
            .bind(&row.kid)
            .execute(&mut *tx)
            .await
            .map_err(key_write_error)?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn delete_encryption_keys(&self, workspace_id: &str, kids: &[String]) -> Result<()> {
        self.writable()?;
        sqlx::query("DELETE FROM encryption_keys WHERE workspace_id = $1 AND kid = ANY($2)")
            .bind(workspace_id)
            .bind(kids)
            .execute(&self.pool)
            .await
            .map_err(key_write_error)?;
        Ok(())
    }

    async fn reseal_workspace(&self, workspace_id: &str, plan: &Reseal) -> Result<ResealReport> {
        self.writable()?;
        let mut report = ResealReport::default();
        let mut batch = 0;
        for table in [
            "resources",
            "resource_history",
            "pending_ops",
            "resource_outputs",
        ] {
            let mut after = String::new();
            loop {
                let mut tx = self.pool.begin().await?;
                let last = self
                    .reseal_batch(&mut tx, table, workspace_id, &after, plan, &mut report)
                    .await?;
                let Some(last) = last else {
                    break;
                };
                after = last;
                if !plan.dry_run {
                    tx.commit().await?;
                    batch += 1;
                    crypto::batch_done(batch).await?;
                }
            }
        }
        report.dropped.sort();
        report.dropped.dedup();
        Ok(report)
    }

    async fn compact(&self) -> Result<bool> {
        self.writable()?;
        // The plain copies rewritten rows leave in the tables' pages; it takes each table's
        // lock while it runs (`enable` says so first).
        let mut done = true;
        for table in [
            "resources",
            "resource_history",
            "pending_ops",
            "resource_outputs",
        ] {
            if let Err(e) = sqlx::query(&format!("VACUUM FULL {table}"))
                .execute(&self.pool)
                .await
            {
                eprintln!(
                    "warning: VACUUM FULL {table} failed ({e}): old plain copies may remain in \
                     its pages until PostgreSQL reuses them; run it as the schema's owner"
                );
                done = false;
            }
        }
        Ok(done)
    }

    async fn check_plain_sensitive_outputs(&self, workspace_id: &str) -> Result<()> {
        let n: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM resource_outputs WHERE workspace_id = $1 AND sensitive",
        )
        .bind(workspace_id)
        .fetch_one(&self.pool)
        .await?;
        if n > 0 && self.encryption_key.is_none() {
            anyhow::bail!(
                "this workspace has sensitive outputs, which PostgreSQL state stores encrypted \
                 with {ENCRYPTION_KEY_ENV} when the workspace is not encrypted: set it before \
                 `oxid state encryption disable`. Nothing was changed."
            );
        }
        Ok(())
    }

    async fn pgcrypto_outputs(&self, workspace_id: &str) -> Result<usize> {
        let values: Vec<String> = sqlx::query_scalar(
            "SELECT output_value FROM resource_outputs WHERE workspace_id = $1 AND sensitive",
        )
        .bind(workspace_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(values.iter().filter(|v| !crypto::is_sealed(v)).count())
    }
}

// ─── Helper functions ───────────────────────────────────────────────────────

/// What an import or sync of `state` wrote, in its transaction `tx`: the rows at `addresses` as
/// stored and opened, the state's root outputs and the `deposed` journal rows (design 0010, 7).
// shortcut: holds every row written in memory (a sync holds the whole state); stream them to the
// fidelity report if states of tens of thousands of rows make that too large.
async fn written(
    tx: &mut sqlx::PgConnection,
    workspace_id: &str,
    addresses: &[String],
    k: Option<&crypto::WorkspaceKeys>,
    state: &TfState,
    deposed: Vec<PendingOp>,
) -> Result<Written> {
    let mut rows: Vec<ResourceState> = sqlx::query(
        "SELECT id, workspace_id, module_path, resource_type, resource_name,
                resource_mode, provider_source, index_key, address, status,
                attributes_json, sensitive_attrs, schema_version, created_at, updated_at, version, private, skip_destroy,
             config_commit, config_dirty, config_tree, config_worktree, config_hash, config_run_id
         FROM resources WHERE workspace_id = $1 AND address = ANY($2) ORDER BY address",
    )
    .bind(workspace_id)
    .bind(addresses)
    .fetch_all(&mut *tx)
    .await?
    .iter()
    .map(resource_from_row)
    .collect();
    for row in &mut rows {
        crypto::open_resource(k, row)?;
    }
    Ok(Written {
        rows,
        outputs: super::backend::written_outputs(workspace_id, state),
        deposed,
    })
}

fn output_from_row(r: &sqlx::postgres::PgRow) -> OutputValue {
    OutputValue {
        id: r.get("id"),
        workspace_id: r.get("workspace_id"),
        module_path: r.get("module_path"),
        output_name: r.get("output_name"),
        output_value: r.get("output_value"),
        sensitive: r.get::<bool, _>("sensitive"),
        decrypt_error: None,
        output_type: r.try_get("output_type").unwrap_or_default(),
    }
}

/// Migration 12's code step, as `migration::dynamic_rows_repaired`.
async fn pg_v12_dynamic(tx: &mut sqlx::PgConnection) -> Result<()> {
    let rows: Vec<(String, serde_json::Value)> =
        sqlx::query_as("SELECT id, attributes_json FROM resources")
            .fetch_all(&mut *tx)
            .await?;
    let rows = rows
        .into_iter()
        .map(|(id, v)| (id, oxid_keys(v).to_string()));
    for (id, attrs) in migration::dynamic_rows_repaired(rows) {
        sqlx::query("UPDATE resources SET attributes_json = $1 WHERE id = $2")
            .bind(parse_json(&attrs))
            .bind(id)
            .execute(&mut *tx)
            .await?;
    }
    Ok(())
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

impl PostgresBackend {
    /// One batch of [`StateBackend::reseal_workspace`] (see `sqlite::reseal_batch`), written by
    /// `oxid_reseal` (an administrator's: no version, serial or history change); outputs still
    /// under pgcrypto are decrypted with `OXID_STATE_ENCRYPTION_KEY` first, and written back
    /// through pgcrypto when they stay plain (`disable`).
    async fn reseal_batch(
        &self,
        tx: &mut sqlx::PgConnection,
        table: &str,
        ws: &str,
        after: &str,
        plan: &Reseal,
        report: &mut ResealReport,
    ) -> Result<Option<String>> {
        const BATCH: i64 = 500;
        let mut last = None;
        let mut ops: Vec<serde_json::Value> = Vec::new();
        match table {
            "resources" => {
                let rows = sqlx::query(
                    "SELECT id, address, attributes_json, private, sensitive_attrs, version
                     FROM resources WHERE workspace_id = $1 AND id > $2 ORDER BY id LIMIT $3",
                )
                .bind(ws)
                .bind(after)
                .bind(BATCH)
                .fetch_all(&mut *tx)
                .await?;
                for row in rows {
                    let id: String = row.get("id");
                    let address: String = row.get("address");
                    let attrs = read_jsonb_as_string(&row, "attributes_json", "{}");
                    let stored: serde_json::Value = row
                        .try_get("sensitive_attrs")
                        .unwrap_or(serde_json::Value::Bool(false));
                    let marks = super::models::stored_marks(&stored, &parse_json(&attrs));
                    let private: Vec<u8> =
                        row.get::<Option<Vec<u8>>, _>("private").unwrap_or_default();
                    let mut dropped = false;
                    let new =
                        plan.resource(ws, &address, &attrs, &private, &marks, &mut dropped)?;
                    if dropped {
                        report.dropped.push(address.clone());
                    }
                    if let Some((a, p)) = new {
                        report.rows += 1;
                        ops.push(serde_json::json!({
                            "table": "resources", "id": id, "address": address,
                            "version": row.get::<i64, _>("version"),
                            "attributes_json": parse_json(&a),
                            "private": private_param(&p)
                                .map(|p| format!("\\x{}", hex::encode(p))),
                        }));
                    }
                    last = Some(id);
                }
            }
            "resource_history" => {
                let rows = sqlx::query(
                    "SELECT id, address, attributes_json::text AS attrs FROM resource_history
                     WHERE workspace_id = $1 AND id > $2 AND attributes_json IS NOT NULL
                     ORDER BY id LIMIT $3",
                )
                .bind(ws)
                .bind(after)
                .bind(BATCH)
                .fetch_all(&mut *tx)
                .await?;
                for row in rows {
                    let id: String = row.get("id");
                    let address: String = row.get("address");
                    let text: String = row.get("attrs");
                    let attrs =
                        serde_json::from_str(&text).map_or(text, |v| oxid_keys(v).to_string());
                    let mut dropped = false;
                    if let Some(a) = plan.history(ws, &address, &attrs, &mut dropped)? {
                        report.rows += 1;
                        // Not through a function (none changes history): the administrator's
                        // own privilege; a writer has none.
                        if !plan.dry_run {
                            sqlx::query(
                                "UPDATE resource_history SET attributes_json = $1 WHERE id = $2",
                            )
                            .bind(parse_json(&a))
                            .bind(&id)
                            .execute(&mut *tx)
                            .await
                            .map_err(key_write_error)?;
                        }
                    }
                    last = Some(id);
                }
            }
            "pending_ops" => {
                let rows = sqlx::query(
                    "SELECT id, workspace_id, run_id, address, action, planned_json, created_at
                     FROM pending_ops WHERE workspace_id = $1 AND id > $2 ORDER BY id LIMIT $3",
                )
                .bind(ws)
                .bind(after)
                .bind(BATCH)
                .fetch_all(&mut *tx)
                .await?;
                for op in rows.iter().map(pending_op_from_row) {
                    let mut dropped = false;
                    if let Some(planned) = plan.op(&op, &mut dropped)? {
                        report.rows += 1;
                        if dropped {
                            report
                                .dropped
                                .push(format!("{} (pending operation)", op.address));
                        }
                        ops.push(serde_json::json!({
                            "table": "pending_ops", "id": op.id,
                            "planned_json": planned.as_deref().map(journal_json),
                        }));
                    }
                    last = Some(op.id);
                }
            }
            _ => {
                let rows = sqlx::query(
                    "SELECT id, workspace_id, module_path, output_name, output_value, sensitive,
                        output_type
                     FROM resource_outputs WHERE workspace_id = $1 AND id > $2 ORDER BY id LIMIT $3",
                )
                .bind(ws)
                .bind(after)
                .bind(BATCH)
                .fetch_all(&mut *tx)
                .await?;
                let outputs = self
                    .decrypt_outputs(rows.iter().map(output_from_row).collect())
                    .await;
                for o in outputs {
                    if let Some(e) = &o.decrypt_error {
                        anyhow::bail!("{e}");
                    }
                    let mut dropped = false;
                    if let Some(v) = plan.output(&o, &mut dropped)? {
                        report.rows += 1;
                        if dropped {
                            report.dropped.push(format!("output {}", o.output_name));
                        }
                        // A dropped output is removed: the next apply writes it again.
                        let value = match dropped {
                            true => None,
                            false => self
                                .output_op(
                                    &mut *tx,
                                    &o.module_path,
                                    &o.output_name,
                                    &v,
                                    o.sensitive,
                                    None,
                                )
                                .await?
                                .get("value")
                                .cloned(),
                        };
                        ops.push(serde_json::json!({
                            "table": "resource_outputs", "id": o.id, "delete": dropped,
                            "output_value": value,
                        }));
                    }
                    last = Some(o.id);
                }
            }
        }
        if !plan.dry_run && !ops.is_empty() {
            // Debug builds: a machine asleep between the read and the write (the fence test).
            if crate::executor::test_fault("pause-before-reseal", table) {
                let secs = std::env::var("OXID_TEST_BATCH_SECS")
                    .ok()
                    .and_then(|s| s.parse().ok());
                std::thread::sleep(std::time::Duration::from_secs(secs.unwrap_or(5)));
            }
            // Under the key change's workspace lock, at the versions read (design 0008, 8.7).
            sqlx::query(&format!(
                "SELECT {}($1, $2, $3)",
                self.function("oxid_reseal")
            ))
            .bind(ws)
            .bind(super::lock::process_holder())
            .bind(serde_json::Value::Array(ops))
            .execute(&mut *tx)
            .await
            .map_err(write_error)?;
        }
        Ok(last)
    }
}

/// A refused write of the key table: only an administrator (an unscoped login) changes a
/// workspace's keys.
fn key_write_error(e: sqlx::Error) -> anyhow::Error {
    match e.as_database_error().and_then(|d| d.code()) {
        Some(c) if c == "42501" => Refused::error(
            "write_not_permitted",
            "this database login may not change the workspace's encryption keys: an \
             administrator runs `oxid state encryption enable` (or `rekey`, `rotate-key`) \
             first. Nothing was changed.",
        ),
        _ => anyhow::Error::new(e).context("Failed to store the workspace's data key"),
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

// ─── Write functions (migration 13) ─────────────────────────────────────────

/// What to do when a write function refuses: `oxid state grant-writer` is the remedy.
const WRITE_HINT: &str = "An administrator grants a scope with `oxid state grant-writer`.";

/// The error a write function's refusal stands for (design 0008, 22.12): the typed state
/// errors callers match on, and the `write_not_permitted` and `pin_not_satisfied` refusals.
fn write_error(e: sqlx::Error) -> anyhow::Error {
    let Some(db) = e.as_database_error() else {
        return e.into();
    };
    let code = db.code().map(|c| c.into_owned()).unwrap_or_default();
    let detail: serde_json::Value = db
        .try_downcast_ref::<sqlx::postgres::PgDatabaseError>()
        .and_then(|p| p.detail())
        .and_then(|d| serde_json::from_str(d).ok())
        .unwrap_or_default();
    let text = |k: &str| detail[k].as_str().unwrap_or_default().to_string();
    let message = db.message().to_string();
    match code.as_str() {
        "OXW08" => StateError::StaleResource {
            address: text("address"),
            expected: detail["expected"].as_i64(),
            actual: detail["actual"].as_i64(),
        }
        .into(),
        "OXW09" => StateError::LockHeld {
            address: text("address"),
            holder: text("holder"),
            acquired_at: text("acquired_at"),
        }
        .into(),
        "OXW02" => StateError::NotLocked {
            address: text("address"),
        }
        .into(),
        "OXW01" | "42501" => {
            Refused::error("write_not_permitted", format!("{message}. {WRITE_HINT}"))
        }
        "OXW03" => Refused::error("state_write_failed", message),
        "OXW06" => Refused::error("pin_not_satisfied", message),
        "OXW10" => Refused::error("migration_in_progress", message),
        _ => e.into(),
    }
}

/// A write function's statement is its own transaction: an error the server did not report
/// (a dropped connection, a protocol error, a timeout) may come after its COMMIT, whose
/// outcome is then unknown. Not one from the pool: nothing was sent.
fn outcome_unknown(e: anyhow::Error) -> anyhow::Error {
    match e.downcast_ref::<sqlx::Error>() {
        Some(sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed) => e,
        Some(s) if s.as_database_error().is_none() => e.context(CommitUnknown),
        _ => e,
    }
}

/// Whether `e` is PostgreSQL's "permission denied" (42501).
fn is_permission_denied(e: &anyhow::Error) -> bool {
    e.chain()
        .filter_map(|c| c.downcast_ref::<sqlx::Error>())
        .filter_map(|e| e.as_database_error())
        .any(|d| d.code().is_some_and(|c| c == "42501"))
}

/// Run `sql`, several statements, as one simple-query batch on `conn`.
async fn run_batch(conn: &mut sqlx::PgConnection, sql: &str) -> Result<()> {
    sqlx::Executor::execute(conn, sqlx::raw_sql(sql)).await?;
    Ok(())
}

/// Whether `e` is a refusal with `code`.
fn is_refused(e: &anyhow::Error, code: &str) -> bool {
    e.downcast_ref::<Refused>().is_some_and(|r| r.code == code)
}

/// How long a migration waits for another session's lock on a table before it gives up.
const MIGRATION_LOCK_TIMEOUT: &str = "10s";

/// Before a write function's call, in its statement's transaction: this oxid's version as
/// `oxid.client`, transaction-local, so a pooler in transaction mode keeps it with the write
/// (the functions note writes without it as an older oxid's; design 0010, 5.5). In a FROM
/// subquery because one with a volatile function is never merged into its query: it runs first.
const OXID_CLIENT: &str = concat!(
    "(SELECT set_config('oxid.client', '",
    env!("CARGO_PKG_VERSION"),
    "', true)) oxid_client"
);

/// `oxid_commit`'s argument types: the function whose comment records the bundle version.
const OXID_COMMIT_SIGNATURE: &str = "oxid_commit(text, text, text, boolean, jsonb)";

/// The version of the write functions installed in `schema`: from `oxid_commit`'s comment, or
/// 1 (0.11.0 and 0.11.1 recorded none) when it has none.
async fn functions_version(conn: &mut sqlx::PgConnection, schema: &str) -> Result<i64> {
    let comment: Option<String> =
        sqlx::query_scalar("SELECT obj_description(to_regprocedure($1), 'pg_proc')")
            .bind(format!("{schema}.{OXID_COMMIT_SIGNATURE}"))
            .fetch_one(&mut *conn)
            .await?;
    Ok(comment
        .and_then(|c| {
            c.strip_prefix(postgres_schema::FUNCTIONS_COMMENT)?
                .parse()
                .ok()
        })
        .unwrap_or(1))
}

/// Whether `e` is PostgreSQL's lock timeout (55P03, `lock_timeout` ran out).
fn is_lock_timeout(e: &anyhow::Error) -> bool {
    e.chain()
        .filter_map(|c| c.downcast_ref::<sqlx::Error>())
        .filter_map(|e| e.as_database_error())
        .any(|d| d.code().is_some_and(|c| c == "55P03"))
}

/// The versions `schema_migrations` records (none before it exists), read only.
async fn applied_versions(conn: &mut sqlx::PgConnection) -> Result<Vec<i64>> {
    let exists: bool = sqlx::query_scalar("SELECT to_regclass('schema_migrations') IS NOT NULL")
        .fetch_one(&mut *conn)
        .await?;
    Ok(match exists {
        true => {
            sqlx::query_scalar("SELECT version FROM schema_migrations")
                .fetch_all(&mut *conn)
                .await?
        }
        false => Vec::new(),
    })
}

/// The rows of `schema_version` (version to `description`), whose descriptions a newer oxid's
/// migrations make markers (design 0010, 4.1); none before the table exists.
async fn schema_marks(conn: &mut sqlx::PgConnection) -> Result<BTreeMap<i64, Option<String>>> {
    let exists: bool = sqlx::query_scalar("SELECT to_regclass('schema_version') IS NOT NULL")
        .fetch_one(&mut *conn)
        .await?;
    if !exists {
        return Ok(BTreeMap::new());
    }
    let rows: Vec<(i64, Option<String>)> =
        sqlx::query_as("SELECT version::bigint, description FROM schema_version")
            .fetch_all(&mut *conn)
            .await?;
    Ok(rows.into_iter().collect())
}

/// A resource row by column name, as `oxid_commit` reads it.
fn row_json(r: &ResourceState) -> serde_json::Value {
    serde_json::json!({
        "id": r.id, "workspace_id": r.workspace_id, "module_path": r.module_path,
        "resource_type": r.resource_type, "resource_name": r.resource_name,
        "resource_mode": r.resource_mode, "provider_source": r.provider_source,
        "index_key": r.index_key, "address": r.address, "status": r.status,
        "attributes_json": parse_json(&r.attributes_json), "sensitive_attrs": r.sensitive_attrs,
        "schema_version": r.schema_version,
        "created_at": parse_ts(&r.created_at).to_rfc3339(),
        "updated_at": parse_ts(&r.updated_at).to_rfc3339(),
        // bytea's text form
        "private": private_param(&r.private).map(|p| format!("\\x{}", hex::encode(p))),
        "skip_destroy": r.skip_destroy,
        "config_commit": r.revision.commit, "config_dirty": r.revision.dirty,
        "config_tree": r.revision.tree, "config_worktree": r.revision.worktree,
        "config_hash": r.revision.config_hash, "config_run_id": r.revision.run_id,
    })
}

/// A revision by column name.
fn revision_json(r: &Revision) -> serde_json::Value {
    serde_json::json!({
        "config_commit": r.commit, "config_dirty": r.dirty, "config_tree": r.tree,
        "config_worktree": r.worktree, "config_hash": r.config_hash, "config_run_id": r.run_id,
    })
}

/// An upsert of `r` with `expected` (null: insert only; a version; "any": unchecked).
fn row_op(
    r: &ResourceState,
    expected: serde_json::Value,
    history_action: Option<&str>,
) -> serde_json::Value {
    serde_json::json!({
        "op": "change", "address": r.address, "write": "upsert", "row": row_json(r),
        "expected": expected, "history_action": history_action,
    })
}

/// A journal row by column name.
fn journal_op(op: &PendingOp) -> serde_json::Value {
    serde_json::json!({
        "id": op.id, "workspace_id": op.workspace_id, "run_id": op.run_id,
        "address": op.address, "action": op.action,
        "planned_json": op.planned_json.as_deref().map(journal_json),
        "created_at": parse_ts(&op.created_at).to_rfc3339(),
    })
}

/// A [`ChangeCommit`] as an `oxid_commit` op.
fn change_op(c: &ChangeCommit<'_>) -> serde_json::Value {
    let (write, row, expected) = match c.write {
        RowWrite::Upsert(r, expected) => ("upsert", Some(row_json(r)), serde_json::json!(expected)),
        RowWrite::Delete(expected) => ("delete", None, serde_json::json!(expected)),
        RowWrite::Keep => ("keep", None, serde_json::Value::Null),
    };
    serde_json::json!({
        "op": "change", "address": c.address, "write": write, "row": row, "expected": expected,
        "history_action": c.history_action,
        "history_attributes": c.history_attributes.map(parse_json),
        "clears": match c.clears {
            JournalClear::Op(id) => serde_json::json!({ "op": id }),
            JournalClear::Address => serde_json::json!("operations"),
            JournalClear::Nothing => serde_json::Value::Null,
        },
        "journal": c.journal.map(journal_op),
    })
}

/// The `i`th result of `oxid_commit` as a version (or count).
fn version_of(out: &[serde_json::Value], i: usize) -> Result<i64> {
    out.get(i)
        .and_then(serde_json::Value::as_i64)
        .context("the state write returned no version")
}

/// Refuse, in an import's or sync's transaction, a state whose lineage another workspace took:
/// one whose run imported it, or whose import of it committed while its run still runs. Under
/// a transaction-scoped advisory lock on the lineage, which the other import holds until it
/// commits (and with it the lineage it adopts): two imports of one state cannot both pass.
async fn refuse_lineage_taken(
    tx: &mut sqlx::PgConnection,
    workspace_id: &str,
    state: &TfState,
) -> Result<()> {
    let Some(lineage) = state.lineage.as_deref().filter(|l| !l.is_empty()) else {
        return Ok(());
    };
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext('oxid lineage ' || $1))")
        .bind(lineage)
        .execute(&mut *tx)
        .await?;
    let other: Option<String> = sqlx::query_scalar(
        "SELECT w.name FROM workspaces w
         WHERE w.id <> $2 AND EXISTS (
           SELECT 1 FROM runs r WHERE r.workspace_id = w.id
             AND r.provenance_json #>> '{state_source,lineage}' = $1
             AND (r.status = 'succeeded' OR (r.status = 'running' AND w.lineage = $1)))
         ORDER BY w.name LIMIT 1",
    )
    .bind(lineage)
    .bind(workspace_id)
    .fetch_optional(&mut *tx)
    .await?;
    match other {
        Some(name) => Err(super::error::Refused::lineage_taken(lineage, &name)),
        None => Ok(()),
    }
}

/// A Terraform state instance as a new row at `address`.
#[allow(clippy::too_many_arguments)]
fn tfstate_row(
    workspace_id: &str,
    address: &str,
    r: &super::models::TfStateResource,
    instance: &super::models::TfInstance,
    marks: &[String],
    now: &str,
    k: Option<&crypto::WorkspaceKeys>,
    extra: &[String],
) -> Result<serde_json::Value> {
    let mut row = ResourceState::new(workspace_id, &r.resource_type, &r.name, address);
    row.module_path = r.module_path().to_string();
    row.resource_mode = r.mode.clone();
    row.provider_source = instance.provider_of(r).to_string();
    row.index_key = super::models::tfstate_index_key(instance.index_key.as_ref());
    row.status = instance.row_status().to_string();
    row.attributes_json = serde_json::to_string(&instance.attributes)?;
    row.sensitive_attrs = marks.to_vec();
    row.schema_version = Some(instance.schema_version.unwrap_or(0));
    row.created_at = now.to_string();
    row.updated_at = now.to_string();
    row.private = instance.private_bytes().unwrap_or_default();
    row.skip_destroy = instance.skip_destroy;
    let (attrs, private) = crypto::seal_imported(
        k,
        address,
        &row.attributes_json,
        marks,
        Some(row.private.clone()),
        extra,
    )?;
    row.attributes_json = attrs;
    row.private = private.unwrap_or_default();
    Ok(row_json(&row))
}

pub(super) fn pending_op_from_row(r: &sqlx::postgres::PgRow) -> PendingOp {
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

pub(super) fn run_from_row(row: &sqlx::postgres::PgRow) -> RunRecord {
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

#[cfg(test)]
mod tests {
    use super::*;

    /// 0.11.2: a PostgreSQL 12 server is refused when oxid connects, naming 13 and that nothing
    /// changed (the check runs before anything is read, created, migrated or installed).
    #[test]
    fn postgres_12_is_refused_before_anything_changes() {
        let e = refuse_old_server(120022).unwrap_err().to_string();
        assert!(e.contains("PostgreSQL 12.22 is too old"), "{e}");
        assert!(e.contains("PostgreSQL 13 or later is required"), "{e}");
        assert!(e.contains("Nothing was changed"), "{e}");
        assert!(refuse_old_server(129999).is_err());
        assert!(refuse_old_server(130000).is_ok());
        assert!(refuse_old_server(160004).is_ok());
    }
}
