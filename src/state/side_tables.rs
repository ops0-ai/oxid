//! oxid's side tables (design 0010, 5.1): tables outside the numbered migrations, created
//! `IF NOT EXISTS` by 0.11.4 writers, so 0.11.3 and 0.11.4 share one database. Migration
//! records, plan keys and (PostgreSQL) older clients' sightings, with the queries over runs,
//! the journal and locks that the migration and recovery commands read. The trait methods of
//! both backends delegate here. Filled in by track S1: until then nothing is stored, and every
//! read finds nothing.

use anyhow::Result;
use rusqlite::Connection;

use super::models::{
    ClientSighting, EncryptionEvent, Lock, MigrationRecordRow, PendingOp, RunRecord, RunnerSeen,
};
#[cfg(feature = "postgres")]
use super::postgres::PostgresBackend;
use super::sqlite::SqliteBackend;

/// The side tables, which `harden` takes over with oxid's tables (PostgreSQL).
pub const SIDE_TABLES: &[&str] = &["migration_records", "plan_keys", "client_sightings"];

/// Create the side tables SQLite lacks, in the migration transaction after the numbered
/// migrations (design 0010, 5.1).
pub(super) fn create_sqlite(_tx: &Connection) -> Result<()> {
    Ok(())
}

/// Create the side tables PostgreSQL lacks in `schema`, in `migrate_locked`'s transaction
/// before the write functions are installed (design 0010, 5.1).
#[cfg(feature = "postgres")]
pub(super) async fn create_postgres(_tx: &mut sqlx::PgConnection, _schema: &str) -> Result<()> {
    Ok(())
}

/// SQLite's commit guard (design 0010, 5.3), called inside each state write's transaction next
/// to its fence: refuses a write while the workspace's record is `hand_back_pending` or
/// `source_written` and `holder`'s locks were taken after it moved there.
pub(super) fn sqlite_guard(
    _tx: &Connection,
    _workspace_id: &str,
    _run_id: Option<&str>,
    _holder: &str,
) -> Result<()> {
    Ok(())
}

/// The side-table methods of one backend (the trait's, see `StateBackend`).
macro_rules! side_table_methods {
    () => {
        pub(super) async fn side_migration_record(
            &self,
            _workspace_id: &str,
        ) -> Result<Option<MigrationRecordRow>> {
            Ok(None)
        }

        pub(super) async fn side_put_migration_record(
            &self,
            _row: &MigrationRecordRow,
            _expected_version: Option<i64>,
        ) -> Result<i64> {
            anyhow::bail!("this oxid does not store migration records yet")
        }

        pub(super) async fn side_recent_runners(
            &self,
            _workspace_id: &str,
            _since_secs: u64,
        ) -> Result<Vec<RunnerSeen>> {
            Ok(Vec::new())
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
            _workspace_id: &str,
            _key: &str,
            _limit: usize,
        ) -> Result<Vec<(RunRecord, serde_json::Value)>> {
            Ok(Vec::new())
        }

        pub(super) async fn side_plan_key(&self, _workspace_id: &str) -> Result<Option<Vec<u8>>> {
            Ok(None)
        }

        pub(super) async fn side_all_pending_ops(
            &self,
            _workspace_id: &str,
        ) -> Result<Vec<PendingOp>> {
            Ok(Vec::new())
        }

        pub(super) async fn side_locks_of(&self, _workspace_id: &str) -> Result<Vec<Lock>> {
            Ok(Vec::new())
        }

        pub(super) async fn side_latest_encryption_event(
            &self,
            _workspace_id: &str,
        ) -> Result<Option<EncryptionEvent>> {
            Ok(None)
        }
    };
}

impl SqliteBackend {
    side_table_methods!();
}

#[cfg(feature = "postgres")]
impl PostgresBackend {
    side_table_methods!();
}
