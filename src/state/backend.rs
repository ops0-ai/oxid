use anyhow::Result;
use async_trait::async_trait;
use std::collections::HashMap;

use super::crypto::{KeyCache, KeyRow, Reseal, ResealReport};
use super::migration::SchemaAccess;
use super::models::{
    BatchWrite, ChangeCommit, ClientSighting, EncryptionEvent, ImportResult, Lock, LockInfo,
    MigrationRecordRow, Move, Origin, OutputValue, PendingOp, Pin, RemoteReads, ResourceFilter,
    ResourceHistory, ResourceResult, ResourceState, Revision, RunProvenance, RunRecord, RunWriter,
    RunnerSeen, SyncResult, TfState, Workspace,
};

/// Pluggable state backend trait.
/// Implemented by SQLite (local dev) and PostgreSQL (teams/production).
///
/// Every method that writes state (rows, their history, the journal, outputs, the lineage and
/// serial, the pin) takes a `fence`: the lock holder writing (see `lock::process_holder`). The
/// write's transaction first checks that an unexpired lock of that holder covers what it
/// writes (an address: its own lock or the workspace's; a workspace-wide write: the
/// workspace's lock, or for outputs any of its locks), and otherwise fails with
/// `StateError::NotLocked`, writing nothing: once a run's lease is gone, nothing it sends is
/// written. Locks, runs, workspaces, providers and key rows are not state and take none.
#[async_trait]
pub trait StateBackend: Send + Sync {
    // ─── Initialization ─────────────────────────────────────────────────────

    /// Initialize the backend (create tables, run migrations).
    async fn initialize(&self) -> Result<()> {
        self.migrate(false).await.map(drop)
    }

    /// Apply the pending schema migrations in one transaction, under the lock that serializes
    /// migrators, and return their versions in order (empty when the schema is current).
    /// `dry_run` returns the same versions and only reads (opening the backend may still
    /// create an empty SQLite file or PostgreSQL schema). Refuses a database written by a newer
    /// oxid (`StateError::SchemaTooNew`) unless its marker rows let this one read it; it then
    /// applies nothing and [`schema_access`](Self::schema_access) says whether it may write.
    async fn migrate(&self, dry_run: bool) -> Result<Vec<i64>>;

    /// Open for a command that changes no state: never migrates, never makes views or a schema
    /// (design 0010, 4.4).
    async fn initialize_read(&self) -> Result<()> {
        self.initialize().await
    }

    /// Whether this oxid may write the database it opened: read-only when a newer oxid's
    /// migration allows older ones to read only (design 0010, 4.2).
    fn schema_access(&self) -> SchemaAccess {
        SchemaAccess::ReadWrite
    }

    /// Whether this database login may write state (a read-only PostgreSQL login may not):
    /// a read-only command then skips its housekeeping writes (design 0010, 4.4).
    fn may_write(&self) -> bool {
        true
    }

    /// The SQLite file's integrity problems, as `PRAGMA quick_check` lists them (none: it is
    /// sound; design 0010, 10.6).
    async fn integrity_check(&self) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    /// PostgreSQL: the installed and this oxid's version of the write functions when `migrate`
    /// would install them again (no migration number: see `postgres_schema`), else `None`.
    async fn functions_update(&self) -> Result<Option<(i64, i64)>> {
        Ok(None)
    }

    // ─── Workspace Operations ───────────────────────────────────────────────

    /// Create a new workspace. Returns the workspace ID.
    async fn create_workspace(&self, name: &str) -> Result<String>;

    /// Get a workspace by name.
    async fn get_workspace(&self, name: &str) -> Result<Option<Workspace>>;

    /// List all workspaces.
    async fn list_workspaces(&self) -> Result<Vec<Workspace>>;

    /// Delete a workspace and all its resources.
    async fn delete_workspace(&self, name: &str) -> Result<()>;

    /// Set (or with `None` clear) the workspace's revision pin, in one UPDATE; with `only_if`,
    /// only while its pin is still that commit in advance mode (the compare and set of an
    /// advancing apply). Whether the row changed.
    async fn set_workspace_pin(
        &self,
        workspace_id: &str,
        pin: Option<&Pin>,
        only_if: Option<&str>,
        fence: &str,
    ) -> Result<bool>;

    /// Adopt a Terraform state's `lineage` for the workspace and raise its serial to at least
    /// `serial` (design 0008, 10.3; `import tfstate` and `init` do this themselves for an empty
    /// workspace), so `state export` hands it back without `tofu state push -force`.
    async fn set_workspace_lineage(
        &self,
        workspace_id: &str,
        lineage: &str,
        serial: i64,
        fence: &str,
    ) -> Result<()>;

    /// For each of `addresses` whose newest history row is a `delete`, the revision of the run
    /// that wrote it, if that run is an `apply` that recorded a commit (design 0008, 21.3).
    async fn deleted_by(
        &self,
        workspace_id: &str,
        addresses: &[String],
    ) -> Result<HashMap<String, Revision>>;

    /// Who ran each of `run_ids` and when, for the stale-write guard's refusals (design 0008,
    /// 21.5); runs not found are absent.
    async fn run_writers(&self, run_ids: &[String]) -> Result<HashMap<String, RunWriter>>;

    /// Where the workspace's state came from, as its runs recorded it.
    async fn workspace_origin(&self, workspace_id: &str) -> Result<Origin>;

    /// The id of a workspace other than `except` whose newest recorded source has `lineage`.
    async fn workspace_with_lineage(&self, lineage: &str, except: &str) -> Result<Option<String>>;

    /// The `root_identity` provenance entry of the newest state-writing run (filtered as
    /// `Origin::last_write` is) that has one (design 0009, 5.2).
    async fn workspace_root_identity(
        &self,
        workspace_id: &str,
    ) -> Result<Option<serde_json::Value>>;

    /// What the workspace's state-writing runs recorded of `read_remote_sensitive`
    /// (`models::RemoteReads`; agent mode, design 0009, 9.1).
    async fn remote_sensitive_reads(&self, workspace_id: &str) -> Result<RemoteReads>;

    /// Whether a `state export` of the workspace succeeded after run `run_id` started.
    async fn exported_after(&self, workspace_id: &str, run_id: &str) -> Result<bool>;

    // ─── Resource CRUD ──────────────────────────────────────────────────────

    /// Get a resource by workspace and address.
    async fn get_resource(
        &self,
        workspace_id: &str,
        address: &str,
    ) -> Result<Option<ResourceState>>;

    /// List resources with optional filtering.
    async fn list_resources(
        &self,
        workspace_id: &str,
        filter: &ResourceFilter,
    ) -> Result<Vec<ResourceState>>;

    /// Count resources in a workspace.
    async fn count_resources(&self, workspace_id: &str) -> Result<usize>;

    // ─── Dependencies ───────────────────────────────────────────────────────

    /// Set dependencies for a resource (replaces existing).
    async fn set_dependencies(
        &self,
        resource_id: &str,
        depends_on: &[(String, String)], // (depends_on_id, dep_type)
        fence: &str,
    ) -> Result<()>;

    /// Get all resources that the given resource depends on.
    async fn get_dependencies(&self, resource_id: &str) -> Result<Vec<String>>;

    /// Get all resources that depend on the given resource.
    async fn get_dependents(&self, resource_id: &str) -> Result<Vec<String>>;

    // ─── Locking ────────────────────────────────────────────────────────────

    /// Acquire a lock on a resource address. Returns the lock on success.
    async fn acquire_lock(
        &self,
        address: &str,
        workspace_id: &str,
        info: &LockInfo,
    ) -> Result<Lock>;

    /// Release a lock by lock ID.
    async fn release_lock(&self, lock_id: &str) -> Result<()>;

    /// Force-unlock a resource address (admin operation).
    /// Whether there was a lock to remove.
    async fn force_unlock(&self, address: &str, workspace_id: &str) -> Result<bool>;

    /// Check if a resource is locked.
    async fn is_locked(&self, address: &str, workspace_id: &str) -> Result<Option<Lock>>;

    /// Acquire locks on all `addresses` (sorted, de-duplicated) in one transaction,
    /// all-or-nothing. Expired locks are reclaimed. `ttl_secs == 0` means no expiry.
    /// `WORKSPACE_LOCK_ADDRESS` conflicts with every lock in the workspace.
    /// Fails with `StateError::LockHeld` on conflict.
    async fn acquire_locks(
        &self,
        workspace_id: &str,
        addresses: &[String],
        holder: &str,
        ttl_secs: u64,
    ) -> Result<Vec<Lock>>;

    /// Release locks by ID. Unknown IDs are ignored.
    async fn release_locks(&self, lock_ids: &[String]) -> Result<()>;

    /// Move the expiry of the given locks to `ttl_secs` from now (a running command's
    /// heartbeat). Fails with `StateError::LocksLost` if any of them no longer exists or has
    /// expired (a run's writes are fenced off from then on, see `commit_change`).
    async fn renew_locks(&self, lock_ids: &[String], ttl_secs: u64) -> Result<()>;

    /// The distinct holders of the workspace's unexpired locks.
    async fn lock_holders(&self, workspace_id: &str) -> Result<Vec<String>>;

    /// Release every lock `holder` has in the workspace and mark its runs still `running` as
    /// `crashed`, in one transaction (its process is gone). Returns the locks released.
    async fn release_holder(&self, workspace_id: &str, holder: &str) -> Result<usize>;

    /// Whether `holder` renewed an unexpired lock in the workspace within `within_secs`
    /// (`expires_at >= now + ttl_secs - within_secs`, computed in SQL by the clock that wrote
    /// it); or, holding no unexpired lock there, has a `running` run started within `ttl_secs`
    /// (design 0009, 9.4).
    async fn holder_renewed_since(
        &self,
        workspace_id: &str,
        holder: &str,
        ttl_secs: u64,
        within_secs: u64,
    ) -> Result<bool>;

    // ─── Optimistic concurrency ─────────────────────────────────────────────

    /// Current versions of the given addresses; missing resources are absent from the map.
    async fn get_resource_versions(
        &self,
        workspace_id: &str,
        addresses: &[String],
    ) -> Result<HashMap<String, i64>>;

    /// Those of `addresses` another run may be changing right now, sorted: an unexpired lock
    /// of another holder than `holder` is on them, or a run of another holder that still holds
    /// an unexpired lock (it is alive) has an operation journaled there. Rows left by runs
    /// that died or ended, whose locks are gone, do not count.
    async fn locked_by_others(
        &self,
        workspace_id: &str,
        addresses: &[String],
        holder: &str,
    ) -> Result<Vec<String>>;

    /// Write a resource only if its version matches: `None` = must not exist,
    /// `Some(v)` = must currently be `v`. Returns the new version.
    /// Fails with `StateError::StaleResource` on mismatch.
    async fn upsert_resource_checked(
        &self,
        resource: &ResourceState,
        expected_version: Option<i64>,
        fence: &str,
    ) -> Result<i64>;

    /// Delete a resource only if it currently has `expected_version`.
    /// Fails with `StateError::StaleResource` on mismatch.
    async fn delete_resource_checked(
        &self,
        workspace_id: &str,
        address: &str,
        expected_version: i64,
        fence: &str,
    ) -> Result<()>;

    /// Move the resource at `from`, only if it currently has `expected_version`, to `to`,
    /// as [`Self::move_resources`] with one move. `resource_name` and `index_key` are those
    /// of `to`, from which the row's are derived.
    #[allow(clippy::too_many_arguments)]
    async fn move_resource(
        &self,
        workspace_id: &str,
        from: &str,
        to: &str,
        _resource_name: &str,
        _index_key: Option<&str>,
        expected_version: i64,
        fence: &str,
    ) -> Result<i64> {
        let moves = [Move {
            from: from.to_string(),
            to: to.to_string(),
            expected_version,
            revision: None,
        }];
        let versions = self.move_resources(workspace_id, &moves, fence).await?;
        Ok(versions[0])
    }

    /// Move rows in one transaction, all or none, in order: each row at `from`, only if it
    /// currently has `expected_version`, to `to`, taking `to`'s module path, name and index
    /// key; its history moves with it. Locks stay where they are (the caller holds every
    /// address). Fails with `StateError::StaleResource` if a `from` changed or a `to` is taken
    /// (also by an earlier move), and on a `to` that is not an address. Returns each row's
    /// new version.
    async fn move_resources(
        &self,
        workspace_id: &str,
        moves: &[Move],
        fence: &str,
    ) -> Result<Vec<i64>>;

    // ─── Intent journal ─────────────────────────────────────────────────────

    /// Journal a provider operation before it is sent (see [`PendingOp`]).
    async fn add_pending_op(&self, op: &PendingOp, fence: &str) -> Result<()>;

    /// The workspace's pending operations left behind: those whose address (or the
    /// workspace) no unexpired lock of another holder than `holder` covers, i.e. no other
    /// run is working on it.
    async fn list_pending_ops(&self, workspace_id: &str, holder: &str) -> Result<Vec<PendingOp>>;

    /// Remove the pending operations of an address, and with `all` the objects journaled there
    /// too (deposed, replace-destroy: they still exist, and no row tracks them). Returns how
    /// many were removed.
    async fn clear_pending_ops(
        &self,
        workspace_id: &str,
        address: &str,
        all: bool,
        fence: &str,
    ) -> Result<usize>;

    /// Remove one pending operation (its outcome is known: the provider answered).
    async fn remove_pending_op(&self, id: &str, fence: &str) -> Result<()>;

    /// Save the outcome of a provider operation in one transaction (see [`ChangeCommit`]):
    /// the row write is checked as `upsert_resource_checked` / `delete_resource_checked`
    /// (failing with `StateError::StaleResource` and writing nothing). Returns the new row
    /// version of an upsert. Fenced (see the trait's docs) on the address: a run whose locks
    /// expired or were unlocked must not write over another's.
    async fn commit_change(&self, change: &ChangeCommit<'_>, fence: &str) -> Result<Option<i64>>;

    /// Several writes in one transaction, all or none: each change as `commit_change` (a
    /// stale one fails the batch), each journal row as `add_pending_op`, every address
    /// fenced as `commit_change`'s. Returns each write's result in order (a change's new row
    /// version, `None` for the rest).
    async fn commit_batch(
        &self,
        writes: &[BatchWrite<'_>],
        fence: &str,
    ) -> Result<Vec<Option<i64>>>;

    /// `state replace-provider`: in one transaction, every row of the workspace whose provider
    /// is `from` (`[<host>/]<namespace>/<type>`, compared as `models::provider_fqn`) gets `to`
    /// instead, its alias and stored form kept (`models::replaced_provider`), its version
    /// bumped, and a history row (`replace-provider`, `{"from": old, "to": new}`) with
    /// `run_id`. Returns the changed addresses, sorted (none: nothing written). Fails on a
    /// `from` or `to` that is not a provider source. Every changed address is fenced as
    /// `commit_change`'s.
    async fn replace_provider(
        &self,
        workspace_id: &str,
        from: &str,
        to: &str,
        run_id: Option<&str>,
        fence: &str,
    ) -> Result<Vec<String>>;

    /// The row at `address` records the provider instance `to` instead of `from` (its stored
    /// `provider_source`): the configuration now gives the unchanged object another (OpenTofu
    /// records the provider of every instance an apply walks). Its version is bumped, with a
    /// `replace-provider` history row; fails (nothing written) when its provider is no longer
    /// `from`.
    async fn record_resource_provider(
        &self,
        workspace_id: &str,
        address: &str,
        from: &str,
        to: &str,
        fence: &str,
    ) -> Result<()>;

    // ─── Outputs ────────────────────────────────────────────────────────────

    /// Set an output value, fenced by any unexpired lock of the holder in the workspace
    /// (outputs belong to the whole workspace).
    async fn set_output(
        &self,
        workspace_id: &str,
        module_path: &str,
        name: &str,
        value: &str,
        sensitive: bool,
        fence: &str,
    ) -> Result<()> {
        self.set_output_typed(
            workspace_id,
            module_path,
            name,
            value,
            sensitive,
            None,
            fence,
        )
        .await
    }

    /// [`set_output`](Self::set_output) with the value's cty type (JSON), which `state export`
    /// writes; `None` keeps a stored type while the value stays the same.
    #[allow(clippy::too_many_arguments)]
    async fn set_output_typed(
        &self,
        workspace_id: &str,
        module_path: &str,
        name: &str,
        value: &str,
        sensitive: bool,
        output_type: Option<&str>,
        fence: &str,
    ) -> Result<()>;

    /// Get an output value.
    async fn get_output(
        &self,
        workspace_id: &str,
        module_path: &str,
        name: &str,
    ) -> Result<Option<OutputValue>>;

    /// List all outputs for a workspace (optionally filtered by module path).
    async fn list_outputs(
        &self,
        workspace_id: &str,
        module_path: Option<&str>,
    ) -> Result<Vec<OutputValue>>;

    /// Delete the outputs of a module path whose names are not in `keep`, fenced as
    /// `set_output`.
    async fn retain_outputs(
        &self,
        workspace_id: &str,
        module_path: &str,
        keep: &[String],
        fence: &str,
    ) -> Result<()>;

    /// Clear all outputs for a module path, fenced as `set_output`.
    async fn clear_outputs(&self, workspace_id: &str, module_path: &str, fence: &str)
        -> Result<()>;

    /// The workspace's serial, which every state write raises.
    async fn workspace_serial(&self, workspace_id: &str) -> Result<i64>;

    /// Root outputs (name, value, sensitive, cty type), fenced as `set_output`, in one
    /// transaction and only while the workspace's serial is still `serial` (read before the rows
    /// they were evaluated from): `Ok(false)`, nothing written, when another write came in
    /// between, so stored outputs always come from one consistent set of rows.
    async fn set_outputs_if_serial(
        &self,
        workspace_id: &str,
        outputs: &[(String, String, bool, String)],
        fence: &str,
        serial: i64,
    ) -> Result<bool>;

    // ─── Runs ───────────────────────────────────────────────────────────────

    /// Start a new execution run, recording who started it (`provenance`: the holder, as the
    /// process holds locks, and the agent, see `lock::agent_id`).
    async fn start_run(
        &self,
        workspace_id: &str,
        operation: &str,
        resources_planned: i32,
        provenance: &RunProvenance,
    ) -> Result<String> {
        let run_id = uuid::Uuid::new_v4().to_string();
        self.start_run_with_id(
            workspace_id,
            &run_id,
            operation,
            resources_planned,
            provenance,
        )
        .await
    }

    /// [`start_run`](Self::start_run) with the run's id given (a migration's stored run ids,
    /// design 0010, 9.1). Returns it.
    async fn start_run_with_id(
        &self,
        workspace_id: &str,
        run_id: &str,
        operation: &str,
        resources_planned: i32,
        provenance: &RunProvenance,
    ) -> Result<String>;

    /// Complete an execution run; `error_code` says why a failed (or refused) run stopped, and
    /// `error_message` how.
    async fn complete_run(
        &self,
        run_id: &str,
        status: &str,
        resources_succeeded: i32,
        resources_failed: i32,
        error_code: Option<&str>,
        error_message: Option<&str>,
    ) -> Result<()>;

    /// Record a run refused before it changed anything, already completed with status
    /// `refused`, `error_code` and `message`. Returns its id.
    async fn record_refused_run(
        &self,
        workspace_id: &str,
        operation: &str,
        provenance: &RunProvenance,
        error_code: &str,
        message: &str,
    ) -> Result<String>;

    /// Record a `plan -out` run (operation `plan`), already completed (`succeeded`), so no
    /// `running` row is left. Best effort: on SQLite it never waits on a busy database (the
    /// caller bounds it on PostgreSQL). Returns its id.
    async fn record_plan_run(
        &self,
        workspace_id: &str,
        provenance: &RunProvenance,
        resources_planned: i32,
    ) -> Result<String>;

    /// Record per-resource results within a run, in one transaction, as upserts one after
    /// another would (a repeated address keeps its first action and start, and its last
    /// status, completion, error and diff).
    async fn record_resource_results(&self, run_id: &str, results: &[ResourceResult])
        -> Result<()>;

    /// Get the latest run for a workspace (refused and plan runs are not runs here).
    async fn get_latest_run(&self, workspace_id: &str) -> Result<Option<RunRecord>>;

    /// List recent runs for a workspace, newest first, without refused and plan runs.
    async fn list_runs(&self, workspace_id: &str, limit: usize) -> Result<Vec<RunRecord>>;

    /// The runs of the workspace with these ids, in every status (refused and plan runs too),
    /// in no particular order; ids that are not its runs are left out.
    async fn get_runs(&self, workspace_id: &str, run_ids: &[String]) -> Result<Vec<RunRecord>>;

    // ─── Resource History ────────────────────────────────────────────────────

    /// Record a resource change snapshot. `attributes_json` must already be masked
    /// (`engine::history_attributes`): `oxid query` shows the row as stored.
    async fn record_resource_history(
        &self,
        workspace_id: &str,
        address: &str,
        action: &str,
        attributes_json: Option<&str>,
        run_id: Option<&str>,
        fence: &str,
    ) -> Result<()>;

    /// Get change history for a resource.
    async fn get_resource_history(
        &self,
        workspace_id: &str,
        address: &str,
        limit: usize,
    ) -> Result<Vec<ResourceHistory>>;

    // ─── Query ──────────────────────────────────────────────────────────────

    /// Execute a single read-only SQL statement against the state database.
    /// Writes and multiple statements are rejected. Returns rows as JSON values.
    async fn query_raw(&self, sql: &str) -> Result<Vec<serde_json::Value>> {
        Ok(self.query_with_columns(sql).await?.1)
    }

    /// `query_raw`, plus the column names in SELECT order (JSON objects sort their keys).
    async fn query_with_columns(&self, sql: &str) -> Result<(Vec<String>, Vec<serde_json::Value>)>;

    /// The tables `oxid query` can read, sorted, each with its columns in table order.
    async fn query_schema(&self) -> Result<Vec<(String, Vec<String>)>>;

    // ─── Import ─────────────────────────────────────────────────────────────

    /// Import resources from a terraform .tfstate JSON string, fenced by the workspace's lock.
    /// Its deposed objects not journaled yet are journaled in the same transaction, in run
    /// `run_id`.
    async fn import_tfstate(
        &self,
        workspace_id: &str,
        state_json: &str,
        run_id: Option<&str>,
        fence: &str,
    ) -> Result<ImportResult>;

    /// Sync resources from a terraform .tfstate JSON string.
    /// Unlike import, this upserts (overwrites existing) and removes resources, root outputs
    /// and deposed objects that are no longer present in the state file: the workspace's
    /// deposed objects are the state's, journaled in `run_id`. History rows carry `run_id`.
    async fn sync_tfstate(
        &self,
        workspace_id: &str,
        state_json: &str,
        run_id: Option<&str>,
        fence: &str,
    ) -> Result<SyncResult>;

    // ─── Providers ──────────────────────────────────────────────────────────

    /// Register a provider used in this workspace.
    async fn register_provider(
        &self,
        workspace_id: &str,
        source: &str,
        version: &str,
    ) -> Result<String>;

    /// List providers for a workspace.
    async fn list_providers(&self, workspace_id: &str) -> Result<Vec<(String, String, String)>>; // (id, source, version)

    // ─── Workspace migrations and recovery (design 0010) ────────────────────
    //
    // Implemented in `side_tables.rs` for both backends. Records, like locks and runs, are not
    // state and take no fence: they are compare and set.

    /// The workspace's active migration record (none: no migration, or none stored yet).
    async fn migration_record(&self, workspace_id: &str) -> Result<Option<MigrationRecordRow>>;

    /// Insert or update `row` only if the stored record's version is `expected_version` (`None`:
    /// none may exist); returns the new version. Fails `record_changed` on a mismatch and
    /// `migration_precondition` on a state change `migration::record::allowed` refuses.
    async fn put_migration_record(
        &self,
        row: &MigrationRecordRow,
        expected_version: Option<i64>,
    ) -> Result<i64>;

    /// The oxid versions and hosts that started runs in the workspace in the last `since_secs`
    /// (design 0010, 5.5).
    async fn recent_runners(&self, workspace_id: &str, since_secs: u64) -> Result<Vec<RunnerSeen>>;

    /// PostgreSQL: writes by an older oxid the write functions noted in the last `since_secs`
    /// (SQLite: none).
    async fn older_client_seen(
        &self,
        workspace_id: &str,
        since_secs: u64,
    ) -> Result<Vec<ClientSighting>>;

    /// The workspace's runs whose `provenance_json` has `key`, newest first, of every operation,
    /// with that entry.
    async fn provenance_runs(
        &self,
        workspace_id: &str,
        key: &str,
        limit: usize,
    ) -> Result<Vec<(RunRecord, serde_json::Value)>>;

    /// The workspace's plan commitment key when encryption is off (PostgreSQL, made on first
    /// use; SQLite: none, it keeps a key file; design 0010, 12.4).
    async fn plan_key(&self, workspace_id: &str) -> Result<Option<Vec<u8>>>;

    /// Every journal row of the workspace, whoever holds a lock there (unlike
    /// [`list_pending_ops`](Self::list_pending_ops)).
    async fn all_pending_ops(&self, workspace_id: &str) -> Result<Vec<PendingOp>>;

    /// The workspace's unexpired locks.
    async fn locks_of(&self, workspace_id: &str) -> Result<Vec<Lock>>;

    /// The workspace's newest succeeded encryption event (design 0010, 12.1).
    async fn latest_encryption_event(&self, workspace_id: &str) -> Result<Option<EncryptionEvent>>;

    // ─── Encryption at rest (design 0008, section 8) ────────────────────────

    /// This backend's keys, unwrapped for this process (see `state::keys`).
    fn key_cache(&self) -> &KeyCache;

    /// The workspace's `encryption_keys` rows, current and retired, oldest first. Never shown
    /// by `oxid query`.
    async fn encryption_keys(&self, workspace_id: &str) -> Result<Vec<KeyRow>>;

    /// Whether the workspace holds any resource, output or journal row (a key is made for one
    /// that does not, on first use: ).
    async fn workspace_has_state(&self, workspace_id: &str) -> Result<bool>;

    /// Whether any stored value of the workspace is sealed (`oxenc:1:`): a workspace with such
    /// values and no key row was changed by hand, and is refused.
    async fn holds_sealed_values(&self, workspace_id: &str) -> Result<bool>;

    /// Whether any stored value of the workspace is sealed with key `kid` (`oxenc:1:<kid>:`):
    /// a retired `lost_key` row vouches for nothing while one is (design 0010, 12.2).
    async fn holds_values_sealed_with(&self, workspace_id: &str, kid: &str) -> Result<bool>;

    /// In one transaction: each of `retired` written over the row of its kid, then `current`
    /// inserted. Fails, writing nothing, when the workspace already has another current key.
    async fn put_encryption_keys(&self, current: &KeyRow, retired: &[KeyRow]) -> Result<()>;

    /// Replace the key rows' wrapped keys, key providers and metadata (`rotate-key`), all in
    /// one transaction.
    async fn update_encryption_keys(&self, rows: &[KeyRow]) -> Result<()>;

    /// Delete the workspace's key rows of `kids`.
    async fn delete_encryption_keys(&self, workspace_id: &str, kids: &[String]) -> Result<()>;

    /// Rewrite every stored value of the workspace (resources, history, journal, outputs) as
    /// `plan` says, in batches of 500 rows, each batch its own transaction (a killed run
    /// resumes). Row versions and the serial do not change: the values do not.
    async fn reseal_workspace(&self, workspace_id: &str, plan: &Reseal) -> Result<ResealReport>;

    /// Remove the plain copies rewritten rows leave behind: SQLite `VACUUM` and a WAL
    /// truncate; PostgreSQL `VACUUM FULL` of the four tables that hold values. `Ok(false)`
    /// (said in a warning): a step could not be done, so copies may remain.
    async fn compact(&self) -> Result<bool>;

    /// Before `disable` writes sensitive outputs back in plain form: PostgreSQL stores those
    /// with pgcrypto, so it needs `OXID_STATE_ENCRYPTION_KEY` (refused up front, not halfway).
    async fn check_plain_sensitive_outputs(&self, _workspace_id: &str) -> Result<()> {
        Ok(())
    }

    /// Sensitive outputs still encrypted with 0.10's pgcrypto key (`OXID_STATE_ENCRYPTION_KEY`).
    async fn pgcrypto_outputs(&self, _workspace_id: &str) -> Result<usize> {
        Ok(0)
    }
}

/// The root outputs an import or sync of `state` wrote, as plain values (design 0010, 7).
pub(crate) fn written_outputs(workspace_id: &str, state: &TfState) -> Vec<OutputValue> {
    (state.outputs.iter())
        .map(|(name, output)| OutputValue {
            id: String::new(),
            workspace_id: workspace_id.to_string(),
            module_path: String::new(),
            output_name: name.clone(),
            output_value: output.value.to_string(),
            sensitive: output.sensitive.unwrap_or(false),
            output_type: output.type_json(),
            decrypt_error: None,
        })
        .collect()
}
