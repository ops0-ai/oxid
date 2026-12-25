use anyhow::{bail, Result};

use super::backend::StateBackend;

/// Output format for query results.
#[derive(Debug, Clone, Copy)]
pub enum QueryFormat {
    Table,
    Json,
    Csv,
}

impl QueryFormat {
    pub fn parse(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "json" => QueryFormat::Json,
            "csv" => QueryFormat::Csv,
            _ => QueryFormat::Table,
        }
    }
}

/// Result column names made unique, so each column keeps its own key in a row (and its own
/// column in table, JSON and CSV output): a repeated name gets `_2`, `_3`, ... in SELECT
/// order, skipping names the query already uses (`SELECT b, a, b` gives `b, a, b_2`).
pub fn unique_column_names(names: Vec<String>) -> Vec<String> {
    let mut taken: std::collections::HashSet<String> = names.iter().cloned().collect();
    let mut seen = std::collections::HashSet::new();
    names
        .into_iter()
        .map(|name| {
            if seen.insert(name.clone()) {
                return name;
            }
            let renamed = (2..)
                .map(|i| format!("{name}_{i}"))
                .find(|n| !taken.contains(n))
                .expect("an unused name");
            taken.insert(renamed.clone());
            renamed
        })
        .collect()
}

/// `oxid query`'s time limit: a number of seconds (`30`), or a duration with its unit as
/// PostgreSQL reads `statement_timeout` (`30s`, `2min`, `500ms`); `0` for none. 30s by default.
pub const QUERY_TIMEOUT_ENV: &str = "OXID_QUERY_TIMEOUT";

/// [`QUERY_TIMEOUT_ENV`] as PostgreSQL's `statement_timeout` reads it: a bare number given
/// its unit, seconds (PostgreSQL would read milliseconds).
pub fn query_timeout_setting() -> String {
    match std::env::var(QUERY_TIMEOUT_ENV) {
        Ok(v) if !v.trim().is_empty() && v.trim().bytes().all(|b| b.is_ascii_digit()) => {
            // Before 0.11.2 PostgreSQL read a bare number as milliseconds: a value that large
            // was most likely meant so.
            static WARNED: std::sync::Once = std::sync::Once::new();
            if v.trim().parse::<u64>().is_ok_and(|n| n >= 1000) {
                WARNED.call_once(|| {
                    eprintln!(
                        "warning: {QUERY_TIMEOUT_ENV}={} is read as seconds since 0.11.2; \
                         write {}ms for milliseconds",
                        v.trim(),
                        v.trim()
                    )
                });
            }
            format!("{}s", v.trim())
        }
        Ok(v) => v,
        Err(_) => "30s".into(),
    }
}

/// [`QUERY_TIMEOUT_ENV`] as a duration (`Duration::MAX` for `0`), for SQLite.
pub fn query_timeout() -> Result<std::time::Duration> {
    let v = query_timeout_setting();
    let v = v.trim();
    match super::lock::parse_duration(&v.replace("min", "m")) {
        Ok(d) if d.is_zero() => Ok(std::time::Duration::MAX),
        Ok(d) => Ok(d),
        Err(_) => bail!("invalid {QUERY_TIMEOUT_ENV}={v:?} (examples: 30, 30s, 2min, 500ms)"),
    }
}

/// The most rows, and bytes of values, one query returns: past them it fails, naming LIMIT.
const MAX_QUERY_ROWS: usize = 1_000_000;
const MAX_QUERY_BYTES: usize = 512 << 20;

/// What a query's rows hold so far, against [`MAX_QUERY_ROWS`] and [`MAX_QUERY_BYTES`].
#[derive(Default)]
pub struct ResultBudget {
    rows: usize,
    bytes: usize,
}

impl ResultBudget {
    pub fn add(&mut self, row: &serde_json::Value) -> Result<()> {
        fn size(v: &serde_json::Value) -> usize {
            match v {
                serde_json::Value::String(s) => s.len() + 2,
                serde_json::Value::Array(a) => a.iter().map(size).sum::<usize>() + 2,
                serde_json::Value::Object(o) => {
                    o.iter().map(|(k, v)| k.len() + 3 + size(v)).sum::<usize>() + 2
                }
                _ => 8,
            }
        }
        self.rows += 1;
        self.bytes += size(row);
        if self.rows > MAX_QUERY_ROWS || self.bytes > MAX_QUERY_BYTES {
            bail!(
                "the query returns more than {MAX_QUERY_ROWS} rows or {} MiB: narrow it or add \
                 a LIMIT",
                MAX_QUERY_BYTES >> 20
            );
        }
        Ok(())
    }
}

/// Execute a user query and format the results.
pub async fn execute_query(
    backend: &dyn StateBackend,
    sql: &str,
    format: QueryFormat,
) -> Result<String> {
    check_select(sql)?;
    let (columns, rows) = match backend.query_with_columns(sql).await {
        Ok(found) => found,
        Err(e) => return Err(with_schema_hint(backend, sql, e).await),
    };
    format_rows(&columns, &rows, format)
}

/// Basic safety: only SELECT queries (`WITH ... SELECT` too). The backends enforce read-only
/// execution, so a data-modifying CTE still fails there.
pub fn check_select(sql: &str) -> Result<()> {
    let trimmed = sql.trim().to_uppercase();
    if !trimmed.starts_with("SELECT") && !trimmed.starts_with("WITH") {
        bail!("Only SELECT queries are allowed. Use oxid commands for mutations.");
    }
    Ok(())
}

/// A query's rows in `format` (`No results.`, or `[]` in JSON, for none).
pub fn format_rows(
    columns: &[String],
    rows: &[serde_json::Value],
    format: QueryFormat,
) -> Result<String> {
    if rows.is_empty() {
        // JSON output stays JSON for scripts.
        return Ok(match format {
            QueryFormat::Json => "[]",
            _ => "No results.",
        }
        .to_string());
    }
    match format {
        QueryFormat::Table => format_table(columns, rows),
        QueryFormat::Json => format_json(columns, rows),
        QueryFormat::Csv => format_csv(columns, rows),
    }
}

/// What the query named that does not exist: `Some(true)` a table, `Some(false)` a column.
fn unknown_name(e: &anyhow::Error) -> Option<bool> {
    for cause in e.chain() {
        #[cfg(feature = "postgres")]
        if let Some(code) = cause
            .downcast_ref::<sqlx::Error>()
            .and_then(|e| e.as_database_error())
            .and_then(|e| e.code())
        {
            match code.as_ref() {
                "42P01" => return Some(true),
                "42703" => return Some(false),
                _ => {}
            }
        }
        let text = cause.to_string();
        if text.starts_with("no such table") {
            return Some(true);
        }
        if text.starts_with("no such column") {
            return Some(false);
        }
    }
    None
}

/// `e`, for a table or column that does not exist, with what does: the columns of the tables
/// the query names, else the tables.
async fn with_schema_hint(
    backend: &dyn StateBackend,
    sql: &str,
    e: anyhow::Error,
) -> anyhow::Error {
    let Some(table) = unknown_name(&e) else {
        return e;
    };
    let Ok(schema) = backend.query_schema().await else {
        return e;
    };
    let lower = sql.to_ascii_lowercase();
    let named: Vec<String> = schema
        .iter()
        .filter(|(t, _)| !table && contains_word(&lower, t))
        .map(|(t, columns)| format!("  {t}: {}", columns.join(", ")))
        .collect();
    let hint = match named.is_empty() {
        true => format!(
            "Tables: {} (columns: `oxid query --schema`)",
            schema
                .iter()
                .map(|(t, _)| t.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ),
        false => format!("Columns:\n{}", named.join("\n")),
    };
    anyhow::anyhow!("{e:#}\n{hint}")
}

/// Whether `word` appears in `text` with no identifier character on either side.
fn contains_word(text: &str, word: &str) -> bool {
    let ident = |c: char| c.is_ascii_alphanumeric() || c == '_';
    text.match_indices(word)
        .any(|(i, _)| !text[..i].ends_with(ident) && !text[i + word.len()..].starts_with(ident))
}

/// `oxid query --schema`: each table `oxid query` can read with its columns, as text or JSON
/// (`{table: [column, ...]}`).
pub async fn format_schema(backend: &dyn StateBackend, json: bool) -> Result<String> {
    let schema = backend.query_schema().await?;
    if json {
        let map: serde_json::Map<String, serde_json::Value> = schema
            .into_iter()
            .map(|(t, columns)| (t, serde_json::json!(columns)))
            .collect();
        return Ok(serde_json::to_string_pretty(&map)?);
    }
    Ok(schema
        .iter()
        .map(|(t, columns)| format!("{t}: {}", columns.join(", ")))
        .collect::<Vec<_>>()
        .join("\n"))
}

fn format_table(columns: &[String], rows: &[serde_json::Value]) -> Result<String> {
    // Calculate column widths
    let mut widths: Vec<usize> = columns.iter().map(|c| c.len()).collect();
    for row in rows {
        if let Some(obj) = row.as_object() {
            for (i, col) in columns.iter().enumerate() {
                let val = obj.get(col).map(value_to_display).unwrap_or_default();
                widths[i] = widths[i].max(val.len());
            }
        }
    }

    let mut output = String::new();

    // Header
    let header: Vec<String> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| format!("{:width$}", c.to_uppercase(), width = widths[i]))
        .collect();
    output.push_str(&header.join(" | "));
    output.push('\n');

    // Separator
    let sep: Vec<String> = widths.iter().map(|w| "-".repeat(*w)).collect();
    output.push_str(&sep.join("-+-"));
    output.push('\n');

    // Rows
    for row in rows {
        if let Some(obj) = row.as_object() {
            let vals: Vec<String> = columns
                .iter()
                .enumerate()
                .map(|(i, col)| {
                    let val = obj.get(col).map(value_to_display).unwrap_or_default();
                    format!("{:width$}", val, width = widths[i])
                })
                .collect();
            output.push_str(&vals.join(" | "));
            output.push('\n');
        }
    }

    output.push_str(&format!("\n({} rows)", rows.len()));
    Ok(output)
}

fn format_json(columns: &[String], rows: &[serde_json::Value]) -> Result<String> {
    /// A row with its keys in SELECT order.
    struct Ordered<'a>(&'a [String], &'a serde_json::Value);
    impl serde::Serialize for Ordered<'_> {
        fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
            use serde::ser::SerializeMap;
            let mut map = s.serialize_map(Some(self.0.len()))?;
            for col in self.0 {
                map.serialize_entry(col, self.1.get(col).unwrap_or(&serde_json::Value::Null))?;
            }
            map.end()
        }
    }
    let ordered: Vec<_> = rows.iter().map(|r| Ordered(columns, r)).collect();
    Ok(serde_json::to_string_pretty(&ordered)?)
}

fn format_csv(columns: &[String], rows: &[serde_json::Value]) -> Result<String> {
    let mut output = String::new();

    // Header
    output.push_str(&columns.join(","));
    output.push('\n');

    // Rows
    for row in rows {
        if let Some(obj) = row.as_object() {
            let vals: Vec<String> = columns
                .iter()
                .map(|col| {
                    let val = obj.get(col).map(value_to_display).unwrap_or_default();
                    if val.contains(',') || val.contains('"') {
                        format!("\"{}\"", val.replace('"', "\"\""))
                    } else {
                        val
                    }
                })
                .collect();
            output.push_str(&vals.join(","));
            output.push('\n');
        }
    }

    Ok(output)
}

fn value_to_display(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Null => "NULL".to_string(),
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Number(n) => n.to_string(),
        other => serde_json::to_string(other).unwrap_or_default(),
    }
}
