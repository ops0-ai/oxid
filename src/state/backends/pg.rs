//! The `pg` backend reader (design 0008, 5.2.6): `SELECT data FROM <schema_name>.states WHERE
//! name = $1`, connecting with `conn_str` (or `PG_CONN_STR`, else the `PG*` variables).
//! Workspaces are the `name` column, `default` included.

use anyhow::Result;

use super::{Probe, Read, Settings};

/// OpenTofu's default `schema_name`.
pub const DEFAULT_SCHEMA: &str = "terraform_remote_state";

#[cfg(feature = "postgres")]
pub async fn read(settings: &Settings, workspace: &str) -> Result<Read> {
    use sqlx::{ConnectOptions, Connection};
    let (options, source) = connect_options(settings)?;
    let schema = super::text(settings, "schema_name").unwrap_or(DEFAULT_SCHEMA);
    let mut conn = (options.clone().disable_statement_logging().connect().await)
        .map_err(|e| cannot_connect(&e, &source, &options))?;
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
            anyhow::bail!(
                "backend \"pg\": reading {schema}.states on {source} failed ({})",
                failure(&e)
            )
        }
    };
    let _ = conn.close().await;
    let state = data.filter(|d| !d.trim().is_empty());
    Ok(Read {
        version: super::version_of(state.as_deref(), Default::default()),
        state,
        source: format!("pg {source} {schema}.states name={workspace}"),
        notes: Vec::new(),
    })
}

/// `SELECT 1` on the configured connection (design 0010, 6.1): a refused login is denied.
#[cfg(feature = "postgres")]
pub(super) async fn probe(settings: &Settings) -> Result<Probe> {
    use sqlx::{ConnectOptions, Connection};
    let (options, source) = connect_options(settings)?;
    let denied = |e: &sqlx::Error| match failure(e).as_str() {
        "authentication failed" => Some(Probe::Denied(format!(
            "backend \"pg\": {source} refused the login (authentication failed)"
        ))),
        _ => None,
    };
    let mut conn = match options.clone().disable_statement_logging().connect().await {
        Ok(c) => c,
        Err(e) => {
            return match denied(&e) {
                Some(p) => Ok(p),
                None => Err(cannot_connect(&e, &source, &options)),
            }
        }
    };
    let one = sqlx::query_scalar::<_, i32>("SELECT 1")
        .fetch_one(&mut conn)
        .await;
    let _ = conn.close().await;
    match one {
        Ok(_) => Ok(Probe::Ready),
        Err(e) => anyhow::bail!(
            "backend \"pg\": SELECT 1 on {source} failed ({})",
            failure(&e)
        ),
    }
}

/// Without the `postgres` feature nothing connects: refused, never a read of the state.
#[cfg(not(feature = "postgres"))]
pub(super) async fn probe(_settings: &Settings) -> Result<Probe> {
    anyhow::bail!(
        "the pg backend's credential check needs oxid built with the `postgres` feature; \
         nothing was read"
    )
}

/// The Terraform workspaces other than `default` with state: the other `name`s.
#[cfg(feature = "postgres")]
pub async fn workspaces(settings: &Settings) -> Result<Vec<String>> {
    use sqlx::{ConnectOptions, Connection};
    let (options, source) = connect_options(settings)?;
    let schema = super::text(settings, "schema_name").unwrap_or(DEFAULT_SCHEMA);
    let mut conn = (options.clone().disable_statement_logging().connect().await)
        .map_err(|e| cannot_connect(&e, &source, &options))?;
    let sql = format!(
        "SELECT name FROM {}.states WHERE name <> 'default' AND COALESCE(data, '') <> '' \
         ORDER BY name",
        quote_ident(schema)
    );
    let names = sqlx::query_scalar(&sql).fetch_all(&mut conn).await;
    let _ = conn.close().await;
    Ok(names.unwrap_or_default())
}

/// A connect error as fixed text: the server and a class of failure, never sqlx's message
/// (it can hold the user, and a password given through `PGPASSWORD`, `PG_CONN_STR` or
/// percent-encoded would escape any scrubbing of it).
#[cfg(feature = "postgres")]
fn cannot_connect(
    e: &sqlx::Error,
    source: &str,
    options: &sqlx::postgres::PgConnectOptions,
) -> anyhow::Error {
    anyhow::anyhow!(
        "backend \"pg\": cannot connect to {source} ({}){}",
        failure(e),
        tls_hint(options)
    )
}

/// The class of a pg reader failure, for [`cannot_connect`]: never the error's own text.
#[cfg(feature = "postgres")]
fn failure(e: &sqlx::Error) -> String {
    match e {
        sqlx::Error::Io(io) => match io.kind() {
            std::io::ErrorKind::ConnectionRefused => "refused".into(),
            std::io::ErrorKind::TimedOut => "timed out".into(),
            kind => kind.to_string(),
        },
        sqlx::Error::Tls(_) => "TLS failed".into(),
        sqlx::Error::PoolTimedOut => "timed out".into(),
        sqlx::Error::Database(db) => match db.code().as_deref() {
            Some("28P01") | Some("28000") => "authentication failed".into(),
            Some(code) => code.to_string(),
            None => "database error".into(),
        },
        sqlx::Error::Protocol(_) => "protocol error".into(),
        _ => "failed".into(),
    }
}

/// The server `settings` name (`host:port/database`, no credentials), for messages.
#[cfg(feature = "postgres")]
pub(crate) fn server(settings: &Settings) -> String {
    connect_options(settings).map_or_else(|_| "the pg server".to_string(), |(_, s)| s)
}

#[cfg(not(feature = "postgres"))]
pub(crate) fn server(_settings: &Settings) -> String {
    "the pg server".to_string()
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
    let conn_str = super::text(settings, "conn_str");
    let options = match conn_str {
        Some(url) => url
            .parse::<sqlx::postgres::PgConnectOptions>()
            // Not sqlx's message: it may quote the string, password included.
            .map_err(|_| {
                anyhow::anyhow!("backend \"pg\": `conn_str` is not a PostgreSQL connection string")
            })?,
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

/// Refuse the settings this reader does not take, with no I/O (design 0009, section 8): a
/// `conn_str` that is not a PostgreSQL connection string. The `skip_*` settings only say how
/// tofu writes.
#[cfg(feature = "postgres")]
pub fn check_settings(settings: &Settings) -> Result<()> {
    connect_options(settings).map(drop)
}

#[cfg(not(feature = "postgres"))]
pub fn check_settings(_settings: &Settings) -> Result<()> {
    Ok(())
}
