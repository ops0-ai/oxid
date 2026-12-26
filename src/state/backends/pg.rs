//! The `pg` backend reader (design 0008, 5.2.6): `SELECT data FROM <schema_name>.states WHERE
//! name = $1`, connecting with `conn_str` (or `PG_CONN_STR`, else the `PG*` variables).
//! Workspaces are the `name` column, `default` included.

use anyhow::Result;

use super::{Read, Settings};

/// OpenTofu's default `schema_name`.
pub const DEFAULT_SCHEMA: &str = "terraform_remote_state";

#[cfg(feature = "postgres")]
pub async fn read(settings: &Settings, workspace: &str) -> Result<Read> {
    use anyhow::Context;
    use sqlx::{ConnectOptions, Connection};
    let (options, source) = connect_options(settings)?;
    let schema = super::text(settings, "schema_name").unwrap_or(DEFAULT_SCHEMA);
    let mut conn =
        (options.clone().disable_statement_logging().connect().await).with_context(|| {
            format!(
                "backend \"pg\": cannot connect to {source}{}",
                tls_hint(&options)
            )
        })?;
    // OpenTofu quotes the schema name as an identifier.
    let sql = format!(
        "SELECT data FROM {}.states WHERE name = $1",
        quote_ident(schema)
    );
    let data: Option<String> = match sqlx::query_scalar(&sql)
        .bind(workspace)
        .fetch_optional(&mut conn)
        .await
    {
        Ok(data) => data,
        // No table yet (tofu creates it on first write): no state.
        Err(sqlx::Error::Database(e))
            if matches!(e.code().as_deref(), Some("42P01") | Some("3F000")) =>
        {
            None
        }
        Err(e) => {
            return Err(e)
                .with_context(|| format!("backend \"pg\": reading {schema}.states on {source}"))
        }
    };
    let _ = conn.close().await;
    Ok(Read {
        state: data.filter(|d| !d.trim().is_empty()),
        source: format!("pg {source} {schema}.states name={workspace}"),
        notes: Vec::new(),
    })
}

/// The Terraform workspaces other than `default` with state: the other `name`s.
#[cfg(feature = "postgres")]
pub async fn workspaces(settings: &Settings) -> Result<Vec<String>> {
    use anyhow::Context;
    use sqlx::{ConnectOptions, Connection};
    let (options, _) = connect_options(settings)?;
    let schema = super::text(settings, "schema_name").unwrap_or(DEFAULT_SCHEMA);
    let mut conn = (options.clone().disable_statement_logging().connect().await)
        .with_context(|| format!("backend \"pg\": cannot connect{}", tls_hint(&options)))?;
    let sql = format!(
        "SELECT name FROM {}.states WHERE name <> 'default' AND COALESCE(data, '') <> '' \
         ORDER BY name",
        quote_ident(schema)
    );
    let names = sqlx::query_scalar(&sql).fetch_all(&mut conn).await;
    let _ = conn.close().await;
    Ok(names.unwrap_or_default())
}

#[cfg(not(feature = "postgres"))]
pub async fn workspaces(_settings: &Settings) -> Result<Vec<String>> {
    Ok(Vec::new())
}

#[cfg(not(feature = "postgres"))]
pub async fn read(_settings: &Settings, _workspace: &str) -> Result<Read> {
    anyhow::bail!("the pg backend reader needs oxid built with the `postgres` feature")
}

/// What to add to a connect error when the server's certificate is verified (0.11.2): the
/// public roots lack the CAs of Amazon RDS and Cloud SQL.
#[cfg(feature = "postgres")]
fn tls_hint(options: &sqlx::postgres::PgConnectOptions) -> &'static str {
    match options.get_ssl_mode() {
        sqlx::postgres::PgSslMode::VerifyFull => {
            " (TLS is verified: sslmode=verify-full unless `conn_str` or PGSSLMODE sets \
             sslmode; for a server whose certificate a private CA signs, such as Amazon RDS or \
             Cloud SQL, add sslrootcert=<CA bundle file> to `conn_str`, or sslmode=require to \
             skip the check as OpenTofu does)"
        }
        _ => "",
    }
}

/// The connection's options from `conn_str`, else the `PG*` variables, and the server it names
/// (without credentials) for messages.
#[cfg(feature = "postgres")]
pub fn connect_options(settings: &Settings) -> Result<(sqlx::postgres::PgConnectOptions, String)> {
    use anyhow::Context;
    let conn_str = super::text(settings, "conn_str");
    let options = match conn_str {
        Some(url) => url
            .parse::<sqlx::postgres::PgConnectOptions>()
            .context("backend \"pg\": `conn_str` is not a PostgreSQL connection string")?,
        // As lib/pq: PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE, PGSSLMODE.
        None => sqlx::postgres::PgConnectOptions::new(),
    };
    // lib/pq, which OpenTofu's pg backend uses, defaults to `sslmode=require`, which checks no
    // certificate: oxid keeps that only for a local server and verifies the others' (as its own
    // PostgreSQL state does). An `sslmode` in `conn_str` or PGSSLMODE is used as it is.
    let chosen = conn_str.is_some_and(|c| c.contains("sslmode"))
        || std::env::var("PGSSLMODE").is_ok_and(|v| !v.is_empty());
    let host = options.get_host();
    let local = options.get_socket().is_some()
        || host.starts_with('/')
        || host.eq_ignore_ascii_case("localhost")
        || (host.trim_start_matches('[').trim_end_matches(']'))
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    let options = match (chosen, local) {
        (true, _) => options,
        (false, true) => options.ssl_mode(sqlx::postgres::PgSslMode::Require),
        (false, false) => options.ssl_mode(sqlx::postgres::PgSslMode::VerifyFull),
    };
    let source = format!(
        "{}:{}/{}",
        options.get_host(),
        options.get_port(),
        options.get_database().unwrap_or("")
    );
    Ok((options, source))
}

/// `name` as a quoted SQL identifier.
pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Refuse the settings this reader does not take, with no I/O (design 0009, section 8).
// shortcut: accepts everything (interface commit); track S moves the reader's refusals here.
pub fn check_settings(settings: &Settings) -> Result<()> {
    let _ = settings;
    Ok(())
}
