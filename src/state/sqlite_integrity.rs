//! SQLite's integrity check after a run ended uncleanly (design 0010, 10.6): `PRAGMA
//! integrity_check`, once per crashed run, refused `state_corrupt` on any answer but `ok`; and
//! any SQLITE_CORRUPT or SQLITE_NOTADB error refused the same way.

use std::collections::HashSet;
use std::io::Write;
use std::path::Path;

use anyhow::Result;
use rusqlite::{params, Connection};

use super::error::{CommitUnknown, Refused};

/// What `PRAGMA integrity_check` reports wrong with `conn`'s database (none: it is sound).
pub(super) fn problems(conn: &Connection) -> Result<Vec<String>> {
    let rows: Vec<String> = conn
        .prepare("PRAGMA integrity_check")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(rows.into_iter().filter(|r| r != "ok").collect())
}

/// [`problems`] by `PRAGMA quick_check` (no index cross-check): cheap enough for every
/// `oxid state pending inspect`, which only reports it.
pub(super) fn quick_problems(conn: &Connection) -> Result<Vec<String>> {
    let rows: Vec<String> = conn
        .prepare("PRAGMA quick_check")?
        .query_map([], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(rows.into_iter().filter(|r| r != "ok").collect())
}

/// Runs whose process ended without finishing them, on this host or any other (a reboot, a
/// restored copy on a fresh machine): still `running` with no unexpired lock of their holder
/// left, or already closed as `crashed` (a reap or an expired lease, often before any open could
/// see them running).
fn unclean_runs(conn: &Connection) -> Result<Vec<String>> {
    Ok(conn
        .prepare(
            "SELECT id FROM runs r WHERE status = 'crashed' OR (status = 'running' AND NOT EXISTS (
                SELECT 1 FROM resource_locks l WHERE l.locked_by = r.holder
                  AND (l.expires_at IS NULL OR l.expires_at >= ?1)))",
        )?
        .query_map(params![chrono::Utc::now().to_rfc3339()], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

/// At a read-write open of the database at `path`: the integrity check, when a run ended
/// uncleanly that this machine has not checked after. The run ids checked are kept in
/// `<path>.integrity-checked` (owner-only), so a file copied between machines is checked once on
/// each.
pub(super) fn check_after_crash(conn: &Connection, path: &str) -> Result<()> {
    let runs = unclean_runs(conn)?;
    if runs.is_empty() {
        return Ok(());
    }
    let record = format!("{path}.integrity-checked");
    let checked: HashSet<String> = std::fs::read_to_string(&record)
        .unwrap_or_default()
        .lines()
        .map(str::to_string)
        .collect();
    let new: Vec<&String> = runs.iter().filter(|r| !checked.contains(*r)).collect();
    if new.is_empty() {
        return Ok(());
    }
    let found = problems(conn)?;
    if !found.is_empty() {
        return Err(corrupt(path, &found.join("; ")));
    }
    // Best effort: a check that cannot be recorded runs again at the next open.
    if let Ok(mut f) = crate::private_fs::open_append(Path::new(&record)) {
        let lines: String = new.iter().map(|r| format!("{r}\n")).collect();
        let _ = f.write_all(lines.as_bytes());
    }
    Ok(())
}

/// The `state_corrupt` refusal for the database at `path`, `what` being what is wrong.
fn corrupt(path: &str, what: &str) -> anyhow::Error {
    let name = Path::new(path)
        .file_name()
        .map_or_else(|| path.into(), |n| n.to_string_lossy());
    let message = format!(
        "The state database {path} is damaged (integrity_check: {what}). Restore it from your \
         latest backup (`VACUUM INTO` copy; docs/state-and-safety.md, Backups). An \
         `{name}.pre-0.11` copy is older than 0.11 and lacks every later change: restoring it \
         makes plans create objects that exist. Nothing was changed."
    );
    Refused::error("state_corrupt", message)
}

/// `e` as `state_corrupt` when SQLite found the file damaged or not a database (SQLITE_CORRUPT,
/// SQLITE_NOTADB), else unchanged. A commit whose outcome is unknown stays so (`CommitUnknown`):
/// its writes must not be replayed.
pub fn refuse_corrupt(e: anyhow::Error, path: Option<&str>) -> anyhow::Error {
    let damaged = e
        .chain()
        .filter_map(|c| c.downcast_ref::<rusqlite::Error>())
        .find_map(|r| match r {
            rusqlite::Error::SqliteFailure(f, _)
                if matches!(
                    f.code,
                    rusqlite::ErrorCode::DatabaseCorrupt | rusqlite::ErrorCode::NotADatabase
                ) =>
            {
                Some(r.to_string())
            }
            _ => None,
        });
    match damaged {
        Some(what) => {
            let refused = corrupt(path.unwrap_or("(in memory)"), &what);
            match e.downcast_ref::<CommitUnknown>() {
                Some(_) => refused.context(CommitUnknown),
                None => refused,
            }
        }
        None => e,
    }
}
