//! A client-side deadline on every PostgreSQL read (design 0009, 9.2).
//!
//! [`Bounded`] delegates every [`StateBackend`] method, those with a default body included (a
//! backend's override must still run). The reads, each checked against `postgres.rs` (no
//! INSERT, UPDATE, DELETE or write function), run within [`read_deadline`]:
//! `functions_update`, `get_workspace`, `list_workspaces`, `deleted_by`, `run_writers`, `workspace_origin`,
//! `workspace_with_lineage`, `workspace_root_identity`, `remote_sensitive_reads`, `exported_after`,
//! `get_resource`, `list_resources`, `count_resources`, `get_dependencies`, `get_dependents`, `is_locked`, `lock_holders`,
//! `holder_renewed_since`, `get_resource_versions`, `locked_by_others`, `list_pending_ops`,
//! `get_output`, `list_outputs`, `workspace_serial`, `get_latest_run`, `list_runs`, `get_runs`,
//! `get_resource_history`, `query_raw`, `query_schema`, `list_providers`, `encryption_keys`,
//! `workspace_has_state`, `holds_sealed_values`, `check_plain_sensitive_outputs`,
//! `pgcrypto_outputs`, `integrity_check`, `migration_record`, `recent_runners`,
//! `older_client_seen`, `provenance_runs`, `all_pending_ops`, `locks_of`,
//! `latest_encryption_event`; and `query_with_columns` (`oxid query`) within its own bound,
//! since it sets its own `statement_timeout`. Everything else delegates unchanged: writes are
//! bounded by `journal::bounded` and `bounded_call` (an unknown outcome stays `CommitUnknown`),
//! `initialize`, `initialize_read` and `migrate` set their own timeouts, and `plan_key` may
//! write (a first key).

use std::collections::HashMap;
use std::future::Future;
use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;

use super::backend::StateBackend;
use super::crypto::{KeyCache, KeyRow, Reseal, ResealReport};
use super::migration::SchemaAccess;
use super::models::{
    BatchWrite, ChangeCommit, ClientSighting, EncryptionEvent, ImportResult, Lock, LockInfo,
    MigrationRecordRow, Move, Origin, OutputValue, PendingOp, Pin, RemoteReads, ResourceFilter,
    ResourceHistory, ResourceResult, ResourceState, Revision, RunProvenance, RunRecord, RunWriter,
    RunnerSeen, SyncResult, Workspace,
};

/// Wrap a PostgreSQL backend so its reads are bounded.
pub fn wrap(backend: Box<dyn StateBackend>) -> Box<dyn StateBackend> {
    Box::new(Bounded(backend))
}

/// How long a read may take: the pool's wait for a connection plus the session's
/// `statement_timeout`, which the server enforces anyway.
pub fn read_deadline() -> Duration {
    crate::executor::journal::acquire_wait() + super::postgres::statement_timeout()
}

/// `5m30s`, `35s`.
fn shown(d: Duration) -> String {
    match (d.as_secs() / 60, d.as_secs() % 60) {
        (0, s) => format!("{s}s"),
        (m, 0) => format!("{m}m"),
        (m, s) => format!("{m}m{s}s"),
    }
}

/// `read` within `limit`, else an error naming the bound.
async fn within<T>(limit: Duration, read: impl Future<Output = Result<T>>) -> Result<T> {
    match tokio::time::timeout(limit, read).await {
        Ok(done) => done,
        Err(_) => anyhow::bail!(
            "the state database did not answer a read within {} ({} plus statement_timeout)",
            shown(limit),
            super::postgres::ACQUIRE_TIMEOUT_ENV
        ),
    }
}

/// A backend whose reads are bounded by [`read_deadline`].
pub struct Bounded(Box<dyn StateBackend>);

impl Bounded {
    async fn read<T>(&self, read: impl Future<Output = Result<T>>) -> Result<T> {
        within(read_deadline(), read).await
    }
}

#[async_trait]
impl StateBackend for Bounded {
    // ─── Setup ──────────────────────────────────────────────────────────────

    async fn initialize(&self) -> Result<()> {
        self.0.initialize().await
    }

    async fn migrate(&self, dry_run: bool) -> Result<Vec<i64>> {
        self.0.migrate(dry_run).await
    }

    async fn initialize_read(&self) -> Result<()> {
        self.0.initialize_read().await
    }

    fn schema_access(&self) -> SchemaAccess {
        self.0.schema_access()
    }

    fn may_write(&self) -> bool {
        self.0.may_write()
    }

    async fn integrity_check(&self) -> Result<Vec<String>> {
        self.read(self.0.integrity_check()).await
    }

    async fn functions_update(&self) -> Result<Option<(i64, i64)>> {
        self.read(self.0.functions_update()).await
    }

    // ─── Workspaces ─────────────────────────────────────────────────────────

    async fn create_workspace(&self, name: &str) -> Result<String> {
        self.0.create_workspace(name).await
    }

    async fn get_workspace(&self, name: &str) -> Result<Option<Workspace>> {
        self.read(self.0.get_workspace(name)).await
    }

    async fn list_workspaces(&self) -> Result<Vec<Workspace>> {
        self.read(self.0.list_workspaces()).await
    }

    async fn delete_workspace(&self, name: &str) -> Result<()> {
        self.0.delete_workspace(name).await
    }

    async fn set_workspace_pin(
        &self,
        workspace_id: &str,
        pin: Option<&Pin>,
        only_if: Option<&str>,
        fence: &str,
    ) -> Result<bool> {
        self.0
            .set_workspace_pin(workspace_id, pin, only_if, fence)
            .await
    }

    async fn set_workspace_lineage(
        &self,
        workspace_id: &str,
        lineage: &str,
        serial: i64,
        fence: &str,
    ) -> Result<()> {
        self.0
            .set_workspace_lineage(workspace_id, lineage, serial, fence)
            .await
    }

    async fn deleted_by(
        &self,
        workspace_id: &str,
        addresses: &[String],
    ) -> Result<HashMap<String, Revision>> {
        self.read(self.0.deleted_by(workspace_id, addresses)).await
    }

    async fn run_writers(&self, run_ids: &[String]) -> Result<HashMap<String, RunWriter>> {
        self.read(self.0.run_writers(run_ids)).await
    }

    async fn workspace_origin(&self, workspace_id: &str) -> Result<Origin> {
        self.read(self.0.workspace_origin(workspace_id)).await
    }

    async fn workspace_with_lineage(&self, lineage: &str, except: &str) -> Result<Option<String>> {
        self.read(self.0.workspace_with_lineage(lineage, except))
            .await
    }

    async fn workspace_root_identity(
        &self,
        workspace_id: &str,
    ) -> Result<Option<serde_json::Value>> {
        self.read(self.0.workspace_root_identity(workspace_id))
            .await
    }

    async fn remote_sensitive_reads(&self, workspace_id: &str) -> Result<RemoteReads> {
        self.read(self.0.remote_sensitive_reads(workspace_id)).await
    }

    async fn exported_after(&self, workspace_id: &str, run_id: &str) -> Result<bool> {
        self.read(self.0.exported_after(workspace_id, run_id)).await
    }

    // ─── Resources ──────────────────────────────────────────────────────────

    async fn get_resource(
        &self,
        workspace_id: &str,
        address: &str,
    ) -> Result<Option<ResourceState>> {
        self.read(self.0.get_resource(workspace_id, address)).await
    }

    async fn list_resources(
        &self,
        workspace_id: &str,
        filter: &ResourceFilter,
    ) -> Result<Vec<ResourceState>> {
        self.read(self.0.list_resources(workspace_id, filter)).await
    }

    async fn count_resources(&self, workspace_id: &str) -> Result<usize> {
        self.read(self.0.count_resources(workspace_id)).await
    }

    async fn set_dependencies(
        &self,
        resource_id: &str,
        depends_on: &[(String, String)],
        fence: &str,
    ) -> Result<()> {
        self.0
            .set_dependencies(resource_id, depends_on, fence)
            .await
    }

    async fn get_dependencies(&self, resource_id: &str) -> Result<Vec<String>> {
        self.read(self.0.get_dependencies(resource_id)).await
    }

    async fn get_dependents(&self, resource_id: &str) -> Result<Vec<String>> {
        self.read(self.0.get_dependents(resource_id)).await
    }

    // ─── Locks ──────────────────────────────────────────────────────────────

    async fn acquire_lock(
        &self,
        address: &str,
        workspace_id: &str,
        info: &LockInfo,
    ) -> Result<Lock> {
        self.0.acquire_lock(address, workspace_id, info).await
    }

    async fn release_lock(&self, lock_id: &str) -> Result<()> {
        self.0.release_lock(lock_id).await
    }

    async fn force_unlock(&self, address: &str, workspace_id: &str) -> Result<bool> {
        self.0.force_unlock(address, workspace_id).await
    }

    async fn is_locked(&self, address: &str, workspace_id: &str) -> Result<Option<Lock>> {
        self.read(self.0.is_locked(address, workspace_id)).await
    }

    async fn acquire_locks(
        &self,
        workspace_id: &str,
        addresses: &[String],
        holder: &str,
        ttl_secs: u64,
    ) -> Result<Vec<Lock>> {
        self.0
            .acquire_locks(workspace_id, addresses, holder, ttl_secs)
            .await
    }

    async fn release_locks(&self, lock_ids: &[String]) -> Result<()> {
        self.0.release_locks(lock_ids).await
    }

    async fn renew_locks(&self, lock_ids: &[String], ttl_secs: u64) -> Result<()> {
        self.0.renew_locks(lock_ids, ttl_secs).await
    }

    async fn lock_holders(&self, workspace_id: &str) -> Result<Vec<String>> {
        self.read(self.0.lock_holders(workspace_id)).await
    }

    async fn release_holder(&self, workspace_id: &str, holder: &str) -> Result<usize> {
        self.0.release_holder(workspace_id, holder).await
    }

    async fn holder_renewed_since(
        &self,
        workspace_id: &str,
        holder: &str,
        ttl_secs: u64,
        within_secs: u64,
    ) -> Result<bool> {
        self.read(
            self.0
                .holder_renewed_since(workspace_id, holder, ttl_secs, within_secs),
        )
        .await
    }

    async fn get_resource_versions(
        &self,
        workspace_id: &str,
        addresses: &[String],
    ) -> Result<HashMap<String, i64>> {
        self.read(self.0.get_resource_versions(workspace_id, addresses))
            .await
    }

    async fn locked_by_others(
        &self,
        workspace_id: &str,
        addresses: &[String],
        holder: &str,
    ) -> Result<Vec<String>> {
        self.read(self.0.locked_by_others(workspace_id, addresses, holder))
            .await
    }

    // ─── Writes ─────────────────────────────────────────────────────────────

    async fn upsert_resource_checked(
        &self,
        resource: &ResourceState,
        expected_version: Option<i64>,
        fence: &str,
    ) -> Result<i64> {
        self.0
            .upsert_resource_checked(resource, expected_version, fence)
            .await
    }

    async fn delete_resource_checked(
        &self,
        workspace_id: &str,
        address: &str,
        expected_version: i64,
        fence: &str,
    ) -> Result<()> {
        self.0
            .delete_resource_checked(workspace_id, address, expected_version, fence)
            .await
    }

    #[allow(clippy::too_many_arguments)] // the trait's signature
    async fn move_resource(
        &self,
        workspace_id: &str,
        from: &str,
        to: &str,
        resource_name: &str,
        index_key: Option<&str>,
        expected_version: i64,
        fence: &str,
    ) -> Result<i64> {
        self.0
            .move_resource(
                workspace_id,
                from,
                to,
                resource_name,
                index_key,
                expected_version,
                fence,
            )
            .await
    }

    async fn move_resources(
        &self,
        workspace_id: &str,
        moves: &[Move],
        fence: &str,
    ) -> Result<Vec<i64>> {
        self.0.move_resources(workspace_id, moves, fence).await
    }

    async fn add_pending_op(&self, op: &PendingOp, fence: &str) -> Result<()> {
        self.0.add_pending_op(op, fence).await
    }

    async fn list_pending_ops(&self, workspace_id: &str, holder: &str) -> Result<Vec<PendingOp>> {
        self.read(self.0.list_pending_ops(workspace_id, holder))
            .await
    }

    async fn clear_pending_ops(
        &self,
        workspace_id: &str,
        address: &str,
        all: bool,
        fence: &str,
    ) -> Result<usize> {
        self.0
            .clear_pending_ops(workspace_id, address, all, fence)
            .await
    }

    async fn remove_pending_op(&self, id: &str, fence: &str) -> Result<()> {
        self.0.remove_pending_op(id, fence).await
    }

    async fn commit_change(&self, change: &ChangeCommit<'_>, fence: &str) -> Result<Option<i64>> {
        self.0.commit_change(change, fence).await
    }

    async fn commit_batch(
        &self,
        writes: &[BatchWrite<'_>],
        fence: &str,
    ) -> Result<Vec<Option<i64>>> {
        self.0.commit_batch(writes, fence).await
    }

    async fn replace_provider(
        &self,
        workspace_id: &str,
        from: &str,
        to: &str,
        run_id: Option<&str>,
        fence: &str,
    ) -> Result<Vec<String>> {
        self.0
            .replace_provider(workspace_id, from, to, run_id, fence)
            .await
    }

    async fn record_resource_provider(
        &self,
        workspace_id: &str,
        address: &str,
        from: &str,
        to: &str,
        fence: &str,
    ) -> Result<()> {
        self.0
            .record_resource_provider(workspace_id, address, from, to, fence)
            .await
    }

    // ─── Outputs ────────────────────────────────────────────────────────────

    async fn set_output(
        &self,
        workspace_id: &str,
        module_path: &str,
        name: &str,
        value: &str,
        sensitive: bool,
        fence: &str,
    ) -> Result<()> {
        self.0
            .set_output(workspace_id, module_path, name, value, sensitive, fence)
            .await
    }

    #[allow(clippy::too_many_arguments)] // the trait's signature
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
        self.0
            .set_output_typed(
                workspace_id,
                module_path,
                name,
                value,
                sensitive,
                output_type,
                fence,
            )
            .await
    }

    async fn get_output(
        &self,
        workspace_id: &str,
        module_path: &str,
        name: &str,
    ) -> Result<Option<OutputValue>> {
        self.read(self.0.get_output(workspace_id, module_path, name))
            .await
    }

    async fn list_outputs(
        &self,
        workspace_id: &str,
        module_path: Option<&str>,
    ) -> Result<Vec<OutputValue>> {
        self.read(self.0.list_outputs(workspace_id, module_path))
            .await
    }

    async fn retain_outputs(
        &self,
        workspace_id: &str,
        module_path: &str,
        keep: &[String],
        fence: &str,
    ) -> Result<()> {
        self.0
            .retain_outputs(workspace_id, module_path, keep, fence)
            .await
    }

    async fn clear_outputs(
        &self,
        workspace_id: &str,
        module_path: &str,
        fence: &str,
    ) -> Result<()> {
        self.0.clear_outputs(workspace_id, module_path, fence).await
    }

    async fn workspace_serial(&self, workspace_id: &str) -> Result<i64> {
        self.read(self.0.workspace_serial(workspace_id)).await
    }

    async fn set_outputs_if_serial(
        &self,
        workspace_id: &str,
        outputs: &[(String, String, bool, String)],
        fence: &str,
        serial: i64,
    ) -> Result<bool> {
        self.0
            .set_outputs_if_serial(workspace_id, outputs, fence, serial)
            .await
    }

    // ─── Runs ───────────────────────────────────────────────────────────────

    async fn start_run(
        &self,
        workspace_id: &str,
        operation: &str,
        resources_planned: i32,
        provenance: &RunProvenance,
    ) -> Result<String> {
        self.0
            .start_run(workspace_id, operation, resources_planned, provenance)
            .await
    }

    async fn start_run_with_id(
        &self,
        workspace_id: &str,
        run_id: &str,
        operation: &str,
        resources_planned: i32,
        provenance: &RunProvenance,
    ) -> Result<String> {
        self.0
            .start_run_with_id(
                workspace_id,
                run_id,
                operation,
                resources_planned,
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
        self.0
            .complete_run(
                run_id,
                status,
                resources_succeeded,
                resources_failed,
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
        self.0
            .record_refused_run(workspace_id, operation, provenance, error_code, message)
            .await
    }

    async fn record_plan_run(
        &self,
        workspace_id: &str,
        provenance: &RunProvenance,
        resources_planned: i32,
    ) -> Result<String> {
        self.0
            .record_plan_run(workspace_id, provenance, resources_planned)
            .await
    }

    async fn record_resource_results(
        &self,
        run_id: &str,
        results: &[ResourceResult],
    ) -> Result<()> {
        self.0.record_resource_results(run_id, results).await
    }

    async fn get_latest_run(&self, workspace_id: &str) -> Result<Option<RunRecord>> {
        self.read(self.0.get_latest_run(workspace_id)).await
    }

    async fn list_runs(&self, workspace_id: &str, limit: usize) -> Result<Vec<RunRecord>> {
        self.read(self.0.list_runs(workspace_id, limit)).await
    }

    async fn get_runs(&self, workspace_id: &str, run_ids: &[String]) -> Result<Vec<RunRecord>> {
        self.read(self.0.get_runs(workspace_id, run_ids)).await
    }

    // ─── History ────────────────────────────────────────────────────────────

    async fn record_resource_history(
        &self,
        workspace_id: &str,
        address: &str,
        action: &str,
        attributes_json: Option<&str>,
        run_id: Option<&str>,
        fence: &str,
    ) -> Result<()> {
        self.0
            .record_resource_history(
                workspace_id,
                address,
                action,
                attributes_json,
                run_id,
                fence,
            )
            .await
    }

    async fn get_resource_history(
        &self,
        workspace_id: &str,
        address: &str,
        limit: usize,
    ) -> Result<Vec<ResourceHistory>> {
        self.read(self.0.get_resource_history(workspace_id, address, limit))
            .await
    }

    // ─── Query ──────────────────────────────────────────────────────────────

    async fn query_raw(&self, sql: &str) -> Result<Vec<serde_json::Value>> {
        Ok(self.query_with_columns(sql).await?.1)
    }

    async fn query_with_columns(&self, sql: &str) -> Result<(Vec<String>, Vec<serde_json::Value>)> {
        // Its own `statement_timeout` (`OXID_QUERY_TIMEOUT`, possibly longer than the
        // session's), so the pool wait plus the larger of the two; none for `0` (no limit).
        // A value this cannot read is left to PostgreSQL to accept or refuse, as before.
        let asked = match super::query::query_timeout() {
            Ok(d) if d != Duration::MAX => d,
            _ => return self.0.query_with_columns(sql).await,
        };
        let statement = super::postgres::statement_timeout().max(asked);
        let limit = crate::executor::journal::acquire_wait() + statement;
        within(limit, self.0.query_with_columns(sql)).await
    }

    async fn query_schema(&self) -> Result<Vec<(String, Vec<String>)>> {
        self.read(self.0.query_schema()).await
    }

    // ─── Import ─────────────────────────────────────────────────────────────

    async fn import_tfstate(
        &self,
        workspace_id: &str,
        state_json: &str,
        run_id: Option<&str>,
        fence: &str,
    ) -> Result<ImportResult> {
        self.0
            .import_tfstate(workspace_id, state_json, run_id, fence)
            .await
    }

    async fn sync_tfstate(
        &self,
        workspace_id: &str,
        state_json: &str,
        run_id: Option<&str>,
        fence: &str,
    ) -> Result<SyncResult> {
        self.0
            .sync_tfstate(workspace_id, state_json, run_id, fence)
            .await
    }

    // ─── Providers ──────────────────────────────────────────────────────────

    async fn register_provider(
        &self,
        workspace_id: &str,
        source: &str,
        version: &str,
    ) -> Result<String> {
        self.0
            .register_provider(workspace_id, source, version)
            .await
    }

    async fn list_providers(&self, workspace_id: &str) -> Result<Vec<(String, String, String)>> {
        self.read(self.0.list_providers(workspace_id)).await
    }

    // ─── Workspace migrations and recovery ──────────────────────────────────

    async fn migration_record(&self, workspace_id: &str) -> Result<Option<MigrationRecordRow>> {
        self.read(self.0.migration_record(workspace_id)).await
    }

    async fn put_migration_record(
        &self,
        row: &MigrationRecordRow,
        expected_version: Option<i64>,
    ) -> Result<i64> {
        self.0.put_migration_record(row, expected_version).await
    }

    async fn recent_runners(&self, workspace_id: &str, since_secs: u64) -> Result<Vec<RunnerSeen>> {
        self.read(self.0.recent_runners(workspace_id, since_secs))
            .await
    }

    async fn older_client_seen(
        &self,
        workspace_id: &str,
        since_secs: u64,
    ) -> Result<Vec<ClientSighting>> {
        self.read(self.0.older_client_seen(workspace_id, since_secs))
            .await
    }

    async fn provenance_runs(
        &self,
        workspace_id: &str,
        key: &str,
        limit: usize,
    ) -> Result<Vec<(RunRecord, serde_json::Value)>> {
        self.read(self.0.provenance_runs(workspace_id, key, limit))
            .await
    }

    async fn plan_key(&self, workspace_id: &str) -> Result<Option<Vec<u8>>> {
        self.0.plan_key(workspace_id).await
    }

    async fn all_pending_ops(&self, workspace_id: &str) -> Result<Vec<PendingOp>> {
        self.read(self.0.all_pending_ops(workspace_id)).await
    }

    async fn locks_of(&self, workspace_id: &str) -> Result<Vec<Lock>> {
        self.read(self.0.locks_of(workspace_id)).await
    }

    async fn latest_encryption_event(&self, workspace_id: &str) -> Result<Option<EncryptionEvent>> {
        self.read(self.0.latest_encryption_event(workspace_id))
            .await
    }

    // ─── Encryption at rest ─────────────────────────────────────────────────

    fn key_cache(&self) -> &KeyCache {
        self.0.key_cache()
    }

    async fn encryption_keys(&self, workspace_id: &str) -> Result<Vec<KeyRow>> {
        self.read(self.0.encryption_keys(workspace_id)).await
    }

    async fn workspace_has_state(&self, workspace_id: &str) -> Result<bool> {
        self.read(self.0.workspace_has_state(workspace_id)).await
    }

    async fn holds_sealed_values(&self, workspace_id: &str) -> Result<bool> {
        self.read(self.0.holds_sealed_values(workspace_id)).await
    }

    async fn holds_values_sealed_with(&self, workspace_id: &str, kid: &str) -> Result<bool> {
        self.read(self.0.holds_values_sealed_with(workspace_id, kid))
            .await
    }

    async fn put_encryption_keys(&self, current: &KeyRow, retired: &[KeyRow]) -> Result<()> {
        self.0.put_encryption_keys(current, retired).await
    }

    async fn update_encryption_keys(&self, rows: &[KeyRow]) -> Result<()> {
        self.0.update_encryption_keys(rows).await
    }

    async fn delete_encryption_keys(&self, workspace_id: &str, kids: &[String]) -> Result<()> {
        self.0.delete_encryption_keys(workspace_id, kids).await
    }

    async fn reseal_workspace(&self, workspace_id: &str, plan: &Reseal) -> Result<ResealReport> {
        self.0.reseal_workspace(workspace_id, plan).await
    }

    async fn compact(&self) -> Result<bool> {
        self.0.compact().await
    }

    async fn check_plain_sensitive_outputs(&self, workspace_id: &str) -> Result<()> {
        self.read(self.0.check_plain_sensitive_outputs(workspace_id))
            .await
    }

    async fn pgcrypto_outputs(&self, workspace_id: &str) -> Result<usize> {
        self.read(self.0.pgcrypto_outputs(workspace_id)).await
    }
}
