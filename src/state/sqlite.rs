use anyhow::{Context, Result};
use async_trait::async_trait;
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use super::backend::StateBackend;
use super::crypto::{self, KeyCache, KeyRow, Reseal, ResealReport};
use super::error::{CommitUnknown, Refused, StateError};
use super::keys;
use super::lock::{find_lock_conflict, lock_expiry, normalize_lock_addresses};
use super::migration::{self, SchemaAccess};
use super::models::*;
use super::side_tables;
use super::sqlite_integrity;

/// SQLite-backed state store for local development and single-user workflows (on a local
/// disk: a network file system can stall every call).
pub struct SqliteBackend {
    pub(super) conn: Arc<Mutex<Connection>>,
    keys: KeyCache,
    /// The database file (none in memory): lock renewals open their own connection to it.
    path: Option<String>,
    /// What the last migrate found this oxid may do (design 0010, 4.2).
    access: Arc<Mutex<SchemaAccess>>,
}

impl SqliteBackend {
    /// Open or create the SQLite state database.
    pub fn open(db_path: &str) -> Result<Self> {
        let parent = Path::new(db_path).parent();
        if let Some(dir) = parent {
            if !dir.as_os_str().is_empty() {
                crate::private_fs::create_dir(dir)?;
            }
        }
        // Created owner-only (0600) before SQLite opens it; its -wal and -shm files take the
        // same mode. An existing one is left as it is.
        for suffix in ["", "-wal", "-shm"] {
            crate::private_fs::warn_if_readable_by_others(Path::new(&format!("{db_path}{suffix}")));
        }
        if !Path::new(db_path).exists() {
            crate::private_fs::open_append(Path::new(db_path))
                .with_context(|| format!("Failed to create state database at {}", db_path))?;
        }
        // Windows: SQLite creates -wal and -shm with the directory's inherited permissions
        // (and deletes them on close), so each open creates them owner-only first; empty ones
        // are what SQLite starts from.
        #[cfg(windows)]
        for suffix in ["-wal", "-shm"] {
            crate::private_fs::open_append(Path::new(&format!("{db_path}{suffix}")))
                .with_context(|| format!("Failed to create {db_path}{suffix}"))?;
        }
        let conn = Connection::open(db_path)
            .with_context(|| format!("Failed to open state database at {}", db_path))?;
        // Switching to WAL does not wait on the busy handler: another process opening the
        // database at the same moment (two first inits) makes it fail at once, so it is retried
        // for as long as rusqlite's busy timeout.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            match conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON;") {
                Err(rusqlite::Error::SqliteFailure(e, _))
                    if e.code == rusqlite::ErrorCode::DatabaseBusy
                        && std::time::Instant::now() < deadline =>
                {
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                done => {
                    break done
                        .map_err(|e| sqlite_integrity::refuse_corrupt(e.into(), Some(db_path)))?
                }
            }
        }
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            keys: KeyCache::default(),
            path: Some(db_path.to_string()),
            access: Arc::new(Mutex::new(SchemaAccess::ReadWrite)),
        })
    }

    /// Open an in-memory database (for testing).
    pub fn open_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch("PRAGMA foreign_keys=ON;")?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            keys: KeyCache::default(),
            path: None,
            access: Arc::new(Mutex::new(SchemaAccess::ReadWrite)),
        })
    }

    pub(super) fn now() -> String {
        chrono::Utc::now().to_rfc3339()
    }

    /// Fails `schema_too_new` when a newer oxid's migration lets this one only read.
    fn writable(&self) -> Result<()> {
        self.access
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .refuse_write()
    }

    /// Run `f` on the connection on a blocking thread, one call at a time: a file system that
    /// stalls blocks that thread, never the async runtime (the lock heartbeat's timeout still
    /// fires). A call that panicked leaves the connection usable (its transaction rolled back
    /// as it unwound): the poisoned lock is taken over. A caller that stops waiting (a
    /// timeout) does not stop the call.
    pub(super) async fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let conn = Arc::clone(&self.conn);
        let ran = tokio::task::spawn_blocking(move || {
            f(&mut conn.lock().unwrap_or_else(PoisonError::into_inner))
        })
        .await;
        match ran {
            Ok(r) => r.map_err(|e| sqlite_integrity::refuse_corrupt(e, self.path.as_deref())),
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(e) => Err(anyhow::anyhow!(
                "the state database call was cancelled: {e}"
            )),
        }
    }

    /// All-or-nothing lock acquisition under BEGIN IMMEDIATE (one writer at a time).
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
        let (workspace_id, locked_by) = (workspace_id.to_string(), locked_by.to_string());
        let (operation, info) = (operation.to_string(), info.map(str::to_string));
        self.call(move |conn| {
            let (workspace_id, locked_by) = (workspace_id.as_str(), locked_by.as_str());
            let (operation, info) = (operation.as_str(), info.as_deref());
        let now_dt = chrono::Utc::now();
        let now = now_dt.to_rfc3339();
        let expires_at = lock_expiry(now_dt, ttl_secs).map(|t| t.to_rfc3339());

        // Test hooks (debug builds): the first acquisition (or every one) finds the database
        // locked by another process for longer than the busy timeout.
        static BUSY_ONCE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
        if crate::executor::test_fault("busy-always", "locks")
            || (crate::executor::test_fault("busy-once", "locks")
                && !BUSY_ONCE.swap(true, std::sync::atomic::Ordering::SeqCst))
        {
            return Err(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                Some("database is locked".into()),
            )
            .into());
        }
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        // A run whose locks all expired died, or lost its lease, where no one could tell
        // (another host): crashed with error_code lease_expired (maybe still in flight), its
        // completed_at unknown (NULL).
        tx.execute(
            "UPDATE runs SET status = 'crashed', error_code = 'lease_expired',
                 error_message = 'its state locks expired (its process stopped renewing them) and another run reclaimed them; operations it had sent to providers may still have been running'
             WHERE workspace_id = ?1 AND status = 'running' AND holder IN (
                 SELECT locked_by FROM resource_locks
                 WHERE workspace_id = ?1 AND expires_at IS NOT NULL AND expires_at < ?2)
               AND holder NOT IN (
                 SELECT locked_by FROM resource_locks
                 WHERE workspace_id = ?1 AND (expires_at IS NULL OR expires_at >= ?2))",
            params![workspace_id, now],
        )?;
        tx.execute(
            "DELETE FROM resource_locks
             WHERE workspace_id = ?1 AND expires_at IS NOT NULL AND expires_at < ?2",
            params![workspace_id, now],
        )?;
        let existing = tx
            .prepare(
                "SELECT resource_address, locked_by, locked_at FROM resource_locks
                 WHERE workspace_id = ?1 ORDER BY resource_address",
            )?
            .query_map(params![workspace_id], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })?
            .collect::<Result<Vec<(String, String, String)>, _>>()?;
        if let Some(err) = find_lock_conflict(&existing, &addrs) {
            return Err(err.into());
        }

        let mut locks = Vec::with_capacity(addrs.len());
        for address in addrs {
            let lock_id = uuid::Uuid::new_v4().to_string();
            tx.execute(
                "INSERT INTO resource_locks (resource_address, workspace_id, locked_at, locked_by, lock_id, operation, expires_at, info)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![address, workspace_id, now, locked_by, lock_id, operation, expires_at, info],
            )?;
            locks.push(Lock {
                resource_address: address,
                workspace_id: workspace_id.to_string(),
                locked_at: now.clone(),
                locked_by: locked_by.to_string(),
                lock_id,
                operation: operation.to_string(),
                expires_at: expires_at.clone(),
                info: info.map(str::to_string),
            });
        }
        tx.commit()?;
        Ok(locks)
        })
        .await
    }
}

#[async_trait]
impl StateBackend for SqliteBackend {
    // ─── Initialization ─────────────────────────────────────────────────────

    async fn initialize(&self) -> Result<()> {
        self.migrate(false).await?;
        let Some(path) = self.path.clone().filter(|_| self.writable().is_ok()) else {
            return Ok(());
        };
        self.call(move |conn| sqlite_integrity::check_after_crash(conn, &path))
            .await
    }

    async fn migrate(&self, dry_run: bool) -> Result<Vec<i64>> {
        let (pending, access) = self
            .call(move |conn| migration::migrate_sqlite_access(conn, dry_run))
            .await?;
        *self.access.lock().unwrap_or_else(PoisonError::into_inner) = access;
        Ok(pending)
    }

    fn schema_access(&self) -> SchemaAccess {
        self.access
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    async fn integrity_check(&self) -> Result<Vec<String>> {
        self.call(|conn| sqlite_integrity::quick_problems(conn))
            .await
    }

    // ─── Workspace Operations ───────────────────────────────────────────────

    async fn create_workspace(&self, name: &str) -> Result<String> {
        self.writable()?;
        let id = uuid::Uuid::new_v4().to_string();
        let now = Self::now();
        let name = name.to_string();
        self.call(move |conn| {
            // Another first `init` created it meanwhile: that one is the workspace (as
            // PostgreSQL's).
            conn.execute(
                "INSERT INTO workspaces (id, name, created_at, updated_at, lineage, serial)
                 VALUES (?1, ?2, ?3, ?4, ?5, 0) ON CONFLICT(name) DO NOTHING",
                params![id, name, now, now, uuid::Uuid::new_v4().to_string()],
            )?;
            Ok(conn.query_row(
                "SELECT id FROM workspaces WHERE name = ?1",
                params![name],
                |r| r.get(0),
            )?)
        })
        .await
    }

    async fn get_workspace(&self, name: &str) -> Result<Option<Workspace>> {
        let name = name.to_string();
        self.call(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, name, created_at, updated_at, COALESCE(lineage, ''), serial,
                     pin_commit, pin_tree, pin_advance
                 FROM workspaces WHERE name = ?1",
            )?;
            Ok(stmt
                .query_row(params![name], workspace_from_row)
                .optional()?)
        })
        .await
    }

    async fn list_workspaces(&self) -> Result<Vec<Workspace>> {
        self.call(|conn| {
            let mut stmt = conn.prepare(
                "SELECT id, name, created_at, updated_at, COALESCE(lineage, ''), serial,
                     pin_commit, pin_tree, pin_advance
                 FROM workspaces ORDER BY name",
            )?;
            let rows = stmt
                .query_map([], workspace_from_row)?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .await
    }

    async fn delete_workspace(&self, name: &str) -> Result<()> {
        self.writable()?;
        let name = name.to_string();
        self.call(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            // Its records go with it, unless a migration past `assessed` is under way (their
            // foreign key restricts the delete otherwise; design 0010, 5.1).
            if has_table(&tx, "migration_records")? {
                let active: Option<String> = tx
                    .query_row(
                        "SELECT r.state FROM migration_records r JOIN workspaces w
                           ON w.id = r.workspace_id
                         WHERE w.name = ?1 AND r.active = 1 AND r.state <> 'assessed'",
                        params![name],
                        |r| r.get(0),
                    )
                    .optional()?;
                if let Some(state) = active {
                    return Err(Refused::error(
                        "migration_in_progress",
                        format!(
                            "Workspace {name} is being migrated ({state}): finish or abort the \
                             migration (`oxid migration status`) before deleting it. Nothing was \
                             deleted."
                        ),
                    ));
                }
                tx.execute(
                    "DELETE FROM migration_records
                     WHERE workspace_id IN (SELECT id FROM workspaces WHERE name = ?1)",
                    params![name],
                )?;
            }
            tx.execute("DELETE FROM workspaces WHERE name = ?1", params![name])?;
            tx.commit()?;
            Ok(())
        })
        .await
    }

    async fn set_workspace_pin(
        &self,
        workspace_id: &str,
        pin: Option<&Pin>,
        only_if: Option<&str>,
        fence: &str,
    ) -> Result<bool> {
        self.writable()?;
        let (ws, pin, only_if) = (
            workspace_id.to_string(),
            pin.cloned(),
            only_if.map(str::to_string),
        );
        let fence = fence.to_string();
        self.call(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            check_fence(&tx, &fence, [(ws.as_str(), WORKSPACE_LOCK_ADDRESS)])?;
            side_tables::sqlite_guard(&tx, ws.as_str(), None, &fence)?;
            let n = tx.execute(
                "UPDATE workspaces SET pin_commit = ?1, pin_tree = ?2, pin_advance = ?3, updated_at = ?4
                 WHERE id = ?5 AND (?6 IS NULL OR (pin_commit = ?6 AND pin_advance))",
                params![
                    pin.as_ref().map(|p| &p.commit),
                    pin.as_ref().and_then(|p| p.tree.as_ref()),
                    pin.as_ref().is_some_and(|p| p.advance),
                    Self::now(),
                    ws,
                    only_if
                ],
            )?;
            tx.commit()?;
            Ok(n > 0)
        })
        .await
    }

    async fn set_workspace_lineage(
        &self,
        workspace_id: &str,
        lineage: &str,
        serial: i64,
        fence: &str,
    ) -> Result<()> {
        self.writable()?;
        let (ws, lineage, fence) = (
            workspace_id.to_string(),
            lineage.to_string(),
            fence.to_string(),
        );
        self.call(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            check_fence(&tx, &fence, [(ws.as_str(), WORKSPACE_LOCK_ADDRESS)])?;
            side_tables::sqlite_guard(&tx, ws.as_str(), None, &fence)?;
            tx.execute(
                "UPDATE workspaces SET lineage = COALESCE(NULLIF(?1, ''), lineage), serial = MAX(serial, ?2), updated_at = ?3
                 WHERE id = ?4",
                params![lineage, serial, Self::now(), ws],
            )?;
            tx.commit()?;
            Ok(())
        })
        .await
    }

    async fn deleted_by(
        &self,
        workspace_id: &str,
        addresses: &[String],
    ) -> Result<HashMap<String, Revision>> {
        let (workspace_id, addresses) = (workspace_id.to_string(), addresses.to_vec());
        self.call(move |conn| {
            let mut stmt = conn.prepare_cached(DELETED_BY_SQL)?;
            let mut out = HashMap::new();
            for address in addresses {
                let found = stmt
                    .query_row(params![workspace_id, address], |r| {
                        Ok(Revision {
                            commit: r.get(0)?,
                            dirty: r.get(1)?,
                            tree: r.get(2)?,
                            worktree: r.get(3)?,
                            config_hash: r.get(4)?,
                            run_id: r.get(5)?,
                        })
                    })
                    .optional()?;
                if let Some(revision) = found {
                    out.insert(address, revision);
                }
            }
            Ok(out)
        })
        .await
    }

    async fn workspace_origin(&self, workspace_id: &str) -> Result<Origin> {
        let workspace_id = workspace_id.to_string();
        self.call(move |conn| {
            let source = conn
                .query_row(
                    "SELECT id, provenance_json FROM runs WHERE workspace_id = ?1 AND status = 'succeeded'
                       AND json_extract(provenance_json, '$.state_source') IS NOT NULL
                     ORDER BY started_at DESC, rowid DESC LIMIT 1",
                    params![workspace_id],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                )
                .optional()?
                .map(|(id, json)| (id, serde_json::from_str(&json).unwrap_or_default()));
            let skip = NON_WRITING_OPERATIONS
                .iter()
                .map(|o| format!("'{o}'"))
                .collect::<Vec<_>>()
                .join(", ");
            let last_write = conn
                .query_row(
                    &format!(
                        "SELECT id, operation FROM runs WHERE workspace_id = ?1 AND operation NOT IN ({skip})
                           AND ({RUN_WROTE})
                         ORDER BY started_at DESC, rowid DESC LIMIT 1"
                    ),
                    params![workspace_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            Ok(Origin { source, last_write })
        })
        .await
    }

    async fn workspace_with_lineage(&self, lineage: &str, except: &str) -> Result<Option<String>> {
        let (lineage, except) = (lineage.to_string(), except.to_string());
        self.call(move |conn| {
            Ok(conn
                .query_row(
                    "SELECT workspace_id FROM runs WHERE status = 'succeeded' AND workspace_id <> ?2
                       AND json_extract(provenance_json, '$.state_source.lineage') = ?1
                       AND workspace_id IN (SELECT id FROM workspaces)
                     ORDER BY started_at DESC LIMIT 1",
                    params![lineage, except],
                    |r| r.get(0),
                )
                .optional()?)
        })
        .await
    }

    async fn run_writers(&self, run_ids: &[String]) -> Result<HashMap<String, RunWriter>> {
        let run_ids = run_ids.to_vec();
        self.call(move |conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT started_at, actor, agent, ci_run_url, hostname, config_commit, config_dirty,
                        config_tree, config_worktree, config_hash FROM runs WHERE id = ?1",
            )?;
            let mut out = HashMap::new();
            for id in run_ids {
                let found = stmt
                    .query_row(params![id], |r| {
                        Ok(RunWriter {
                            started_at: r.get(0)?,
                            actor: r.get(1)?,
                            agent: r.get(2)?,
                            ci_run_url: r.get(3)?,
                            hostname: r.get(4)?,
                            revision: Revision {
                                commit: r.get(5)?,
                                dirty: r.get(6)?,
                                tree: r.get(7)?,
                                worktree: r.get(8)?,
                                config_hash: r.get(9)?,
                                run_id: Some(id.clone()),
                            },
                        })
                    })
                    .optional()?;
                if let Some(w) = found {
                    out.insert(id, w);
                }
            }
            Ok(out)
        })
        .await
    }

    // ─── Resource CRUD ──────────────────────────────────────────────────────

    async fn get_resource(
        &self,
        workspace_id: &str,
        address: &str,
    ) -> Result<Option<ResourceState>> {
        let (ws, address) = (workspace_id.to_string(), address.to_string());
        let result = self
            .call(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, workspace_id, module_path, resource_type, resource_name,
                        resource_mode, provider_source, index_key, address, status,
                        attributes_json, sensitive_attrs, schema_version, created_at, updated_at, version, private, skip_destroy,
                     config_commit, config_dirty, config_tree, config_worktree, config_hash, config_run_id
                 FROM resources WHERE workspace_id = ?1 AND address = ?2",
                )?;
                Ok(stmt
                    .query_row(params![ws, address], |row| Ok(resource_from_row(row)))
                    .ok())
            })
            .await?;
        let mut rows: Vec<ResourceState> = result.into_iter().collect();
        keys::open_resources(self, workspace_id, &mut rows).await?;
        Ok(rows.pop())
    }

    async fn list_resources(
        &self,
        workspace_id: &str,
        filter: &ResourceFilter,
    ) -> Result<Vec<ResourceState>> {
        let (ws, filter) = (workspace_id.to_string(), filter.clone());
        let mut rows = self
            .call(move |conn| {
                let mut sql = String::from(
                    "SELECT id, workspace_id, module_path, resource_type, resource_name,
                        resource_mode, provider_source, index_key, address, status,
                        attributes_json, sensitive_attrs, schema_version, created_at, updated_at, version, private, skip_destroy,
                     config_commit, config_dirty, config_tree, config_worktree, config_hash, config_run_id
                 FROM resources WHERE workspace_id = ?1",
                );
                let mut param_values: Vec<String> = vec![ws];
                let mut param_idx = 2;

                if let Some(ref rt) = filter.resource_type {
                    sql.push_str(&format!(" AND resource_type = ?{}", param_idx));
                    param_values.push(rt.clone());
                    param_idx += 1;
                }
                if let Some(ref mp) = filter.module_path {
                    sql.push_str(&format!(" AND module_path = ?{}", param_idx));
                    param_values.push(mp.clone());
                    param_idx += 1;
                }
                if let Some(ref st) = filter.status {
                    sql.push_str(&format!(" AND status = ?{}", param_idx));
                    param_values.push(st.clone());
                    param_idx += 1;
                }
                if let Some(ref pat) = filter.address_pattern {
                    sql.push_str(&format!(" AND address LIKE ?{}", param_idx));
                    param_values.push(pat.clone());
                    // param_idx not needed after last use
                }

                sql.push_str(" ORDER BY address");

                let mut stmt = conn.prepare(&sql)?;
                let param_refs: Vec<&dyn rusqlite::ToSql> = param_values
                    .iter()
                    .map(|v| v as &dyn rusqlite::ToSql)
                    .collect();
                let rows = stmt
                    .query_map(param_refs.as_slice(), |row| Ok(resource_from_row(row)))?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(rows)
            })
            .await?;
        keys::open_resources(self, workspace_id, &mut rows).await?;
        Ok(rows)
    }

    async fn count_resources(&self, workspace_id: &str) -> Result<usize> {
        let ws = workspace_id.to_string();
        self.call(move |conn| {
            let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM resources WHERE workspace_id = ?1",
                params![ws],
                |row| row.get(0),
            )?;
            Ok(count as usize)
        })
        .await
    }

    // ─── Dependencies ───────────────────────────────────────────────────────

    async fn set_dependencies(
        &self,
        resource_id: &str,
        depends_on: &[(String, String)],
        fence: &str,
    ) -> Result<()> {
        self.writable()?;
        let (resource_id, depends_on) = (resource_id.to_string(), depends_on.to_vec());
        let fence = fence.to_string();
        self.call(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let target: (String, String) = tx
                .query_row(
                    "SELECT workspace_id, address FROM resources WHERE id = ?1",
                    params![resource_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?
                .with_context(|| format!("No resource {resource_id} in state"))?;
            check_fence(&tx, &fence, [(target.0.as_str(), target.1.as_str())])?;
            side_tables::sqlite_guard(&tx, target.0.as_str(), None, &fence)?;
            tx.execute(
                "DELETE FROM resource_dependencies WHERE resource_id = ?1",
                params![resource_id],
            )?;
            {
                let mut stmt = tx.prepare(
                    "INSERT INTO resource_dependencies (resource_id, depends_on_id, dependency_type) VALUES (?1, ?2, ?3)",
                )?;
                for (dep_id, dep_type) in &depends_on {
                    stmt.execute(params![resource_id, dep_id, dep_type])?;
                }
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }

    async fn get_dependencies(&self, resource_id: &str) -> Result<Vec<String>> {
        let resource_id = resource_id.to_string();
        self.call(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT depends_on_id FROM resource_dependencies WHERE resource_id = ?1",
            )?;
            let rows = stmt
                .query_map(params![resource_id], |row| row.get(0))?
                .collect::<Result<Vec<String>, _>>()?;
            Ok(rows)
        })
        .await
    }

    async fn get_dependents(&self, resource_id: &str) -> Result<Vec<String>> {
        let resource_id = resource_id.to_string();
        self.call(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT resource_id FROM resource_dependencies WHERE depends_on_id = ?1",
            )?;
            let rows = stmt
                .query_map(params![resource_id], |row| row.get(0))?
                .collect::<Result<Vec<String>, _>>()?;
            Ok(rows)
        })
        .await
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
        let lock_id = lock_id.to_string();
        self.call(move |conn| {
            let rows = conn.execute(
                "DELETE FROM resource_locks WHERE lock_id = ?1",
                params![lock_id],
            )?;
            if rows == 0 {
                anyhow::bail!("Lock {} not found", lock_id);
            }
            Ok(())
        })
        .await
    }

    async fn force_unlock(&self, address: &str, workspace_id: &str) -> Result<bool> {
        self.writable()?;
        let (address, ws) = (address.to_string(), workspace_id.to_string());
        self.call(move |conn| {
            let removed = conn.execute(
                "DELETE FROM resource_locks WHERE resource_address = ?1 AND workspace_id = ?2",
                params![address, ws],
            )?;
            Ok(removed > 0)
        })
        .await
    }

    async fn is_locked(&self, address: &str, workspace_id: &str) -> Result<Option<Lock>> {
        let (address, ws) = (address.to_string(), workspace_id.to_string());
        self.call(move |conn| {
            // A read, as PostgreSQL's: an expired lock is not a lock (taking one reclaims it), and
            // nothing is deleted, so it works on a database this oxid may only read.
            let mut stmt = conn.prepare(
                "SELECT resource_address, workspace_id, locked_at, locked_by, lock_id, operation, expires_at, info
                 FROM resource_locks WHERE resource_address = ?1 AND workspace_id = ?2
                   AND (expires_at IS NULL OR expires_at >= ?3)",
            )?;
            let result = stmt
                .query_row(params![address, ws, Self::now()], |row| {
                    Ok(Lock {
                        resource_address: row.get(0)?,
                        workspace_id: row.get(1)?,
                        locked_at: row.get(2)?,
                        locked_by: row.get(3)?,
                        lock_id: row.get(4)?,
                        operation: row.get(5)?,
                        expires_at: row.get(6)?,
                        info: row.get(7)?,
                    })
                })
                .ok();
            Ok(result)
        })
        .await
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
        let lock_ids = lock_ids.to_vec();
        self.call(move |conn| {
            let tx = conn.transaction()?;
            for id in &lock_ids {
                tx.execute("DELETE FROM resource_locks WHERE lock_id = ?1", params![id])?;
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }

    async fn renew_locks(&self, lock_ids: &[String], ttl_secs: u64) -> Result<()> {
        self.writable()?;
        // A TTL with no expiry (0, out of range) would turn the locks permanent: refused.
        let expires_at = lock_expiry(chrono::Utc::now(), Some(ttl_secs))
            .with_context(|| format!("invalid lock TTL {ttl_secs}s for a renewal"))?
            .to_rfc3339();
        let lock_ids = lock_ids.to_vec();
        let renew = move |conn: &mut Connection| {
            // Test hook (debug builds): this call stalls, as on a hung file system.
            if crate::executor::test_fault("stall-renew", "sqlite") {
                std::thread::sleep(std::time::Duration::from_secs(5));
            }
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let now = Self::now();
            let mut renewed = 0;
            for id in &lock_ids {
                // An expired lock stays lost: the run's writes were fenced off meanwhile.
                renewed += tx.execute(
                    "UPDATE resource_locks SET expires_at = ?1
                     WHERE lock_id = ?2 AND (expires_at IS NULL OR expires_at >= ?3)",
                    params![expires_at, id, now],
                )?;
            }
            tx.commit()?;
            if renewed < lock_ids.len() {
                return Err(StateError::LocksLost {
                    lost: lock_ids.len() - renewed,
                    held: lock_ids.len(),
                }
                .into());
            }
            Ok(())
        };
        let Some(path) = self.path.clone() else {
            return self.call(renew).await;
        };
        // On a connection of its own, never queued behind the shared one: a long call holding
        // that (a slow batch, VACUUM, a busy wait) must not make the lease lapse. SQLite lets it
        // write between other transactions (busy_timeout waits for one to end).
        let ran = tokio::task::spawn_blocking(move || {
            // Never created here: a state database removed meanwhile is an error, not a new one.
            use rusqlite::OpenFlags;
            let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_URI
                | OpenFlags::SQLITE_OPEN_NO_MUTEX;
            let mut conn = Connection::open_with_flags(&path, flags)
                .with_context(|| format!("Failed to open state database at {path}"))?;
            conn.busy_timeout(std::time::Duration::from_secs(5))?;
            renew(&mut conn)
        })
        .await;
        match ran {
            Ok(r) => r,
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(e) => Err(anyhow::anyhow!("the lock renewal was cancelled: {e}")),
        }
    }

    async fn lock_holders(&self, workspace_id: &str) -> Result<Vec<String>> {
        let ws = workspace_id.to_string();
        self.call(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT DISTINCT locked_by FROM resource_locks
                 WHERE workspace_id = ?1 AND (expires_at IS NULL OR expires_at >= ?2)",
            )?;
            let rows = stmt
                .query_map(params![ws, Self::now()], |r| r.get(0))?
                .collect::<Result<Vec<String>, _>>()?;
            Ok(rows)
        })
        .await
    }

    async fn release_holder(&self, workspace_id: &str, holder: &str) -> Result<usize> {
        self.writable()?;
        let (ws, holder) = (workspace_id.to_string(), holder.to_string());
        self.call(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let released = tx.execute(
                "DELETE FROM resource_locks WHERE workspace_id = ?1 AND locked_by = ?2",
                params![ws, holder],
            )?;
            // completed_at stays NULL: the run never completed, and when it stopped is unknown.
            tx.execute(
                "UPDATE runs SET status = ?3
                 WHERE workspace_id = ?1 AND holder = ?2 AND status = ?4",
                params![ws, holder, run_status::CRASHED, run_status::RUNNING],
            )?;
            // Its runs whose lease expired are now known to be gone: no longer possibly in flight.
            tx.execute(
                "UPDATE runs SET error_code = 'unlocked'
                 WHERE workspace_id = ?1 AND holder = ?2 AND status = ?3
                   AND error_code = 'lease_expired'",
                params![ws, holder, run_status::CRASHED],
            )?;
            tx.commit()?;
            Ok(released)
        })
        .await
    }

    async fn workspace_root_identity(
        &self,
        workspace_id: &str,
    ) -> Result<Option<serde_json::Value>> {
        let workspace_id = workspace_id.to_string();
        self.call(move |conn| {
            let skip = NON_WRITING_OPERATIONS
                .iter()
                .map(|o| format!("'{o}'"))
                .collect::<Vec<_>>()
                .join(", ");
            let found: Option<String> = conn
                .query_row(
                    &format!(
                        "SELECT json_extract(provenance_json, '$.root_identity') FROM runs
                         WHERE workspace_id = ?1 AND operation NOT IN ({skip}) AND ({RUN_WROTE})
                           AND json_type(provenance_json, '$.root_identity') = 'object'
                         ORDER BY started_at DESC, rowid DESC LIMIT 1"
                    ),
                    params![workspace_id],
                    |r| r.get(0),
                )
                .optional()?;
            Ok(found.and_then(|j| serde_json::from_str(&j).ok()))
        })
        .await
    }

    async fn remote_sensitive_reads(&self, workspace_id: &str) -> Result<RemoteReads> {
        let workspace_id = workspace_id.to_string();
        self.call(move |conn| {
            let skip = NON_WRITING_OPERATIONS
                .iter()
                .map(|o| format!("'{o}'"))
                .collect::<Vec<_>>()
                .join(", ");
            // Writers, newest first: runs that wrote state (no plan).
            let writers = format!(
                "SELECT json_type(provenance_json, '$.{READ_REMOTE_SENSITIVE}') AS k,
                        json_extract(provenance_json, '$.{READ_REMOTE_SENSITIVE}') AS v
                 FROM runs WHERE workspace_id = ?1 AND operation NOT IN ({skip}) AND ({RUN_WROTE})"
            );
            let (writer_true, writer_absent, writer_bool) = conn.query_row(
                &format!(
                    "WITH w AS ({writers}) SELECT
                       EXISTS (SELECT 1 FROM w WHERE k = 'true'),
                       EXISTS (SELECT 1 FROM w WHERE k IS NULL),
                       EXISTS (SELECT 1 FROM w WHERE k IN ('true', 'false'))"
                ),
                params![workspace_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )?;
            let newest: Option<Option<String>> = conn
                .query_row(
                    &format!("{writers} ORDER BY started_at DESC, rowid DESC LIMIT 1"),
                    params![workspace_id],
                    |r| r.get(0),
                )
                .optional()?;
            Ok(RemoteReads {
                writer_true,
                writer_absent,
                writer_bool,
                newest: match newest.flatten().as_deref() {
                    Some("true") => Some(true),
                    Some("false") => Some(false),
                    _ => None,
                },
            })
        })
        .await
    }

    async fn exported_after(&self, workspace_id: &str, run_id: &str) -> Result<bool> {
        let (workspace_id, run_id) = (workspace_id.to_string(), run_id.to_string());
        self.call(move |conn| {
            Ok(conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM runs e, runs w
                   WHERE w.id = ?2 AND e.workspace_id = ?1 AND e.operation = 'state export'
                     AND e.status = 'succeeded'
                     AND (e.started_at > w.started_at
                          OR (e.started_at = w.started_at AND e.rowid > w.rowid)))",
                params![workspace_id, run_id],
                |r| r.get(0),
            )?)
        })
        .await
    }

    async fn holder_renewed_since(
        &self,
        workspace_id: &str,
        holder: &str,
        ttl_secs: u64,
        within_secs: u64,
    ) -> Result<bool> {
        // This machine's clock stamped the rows (SQLite is local), so it decides.
        let secs = |s: u64| chrono::Duration::seconds(s.min(10 * 365 * 86_400) as i64);
        let now = chrono::Utc::now();
        let renewed = (now + secs(ttl_secs) - secs(within_secs)).to_rfc3339();
        let started = (now - secs(ttl_secs)).to_rfc3339();
        let (ws, holder, now) = (
            workspace_id.to_string(),
            holder.to_string(),
            now.to_rfc3339(),
        );
        self.call(move |conn| {
            Ok(conn.query_row(
                "SELECT CASE WHEN EXISTS (SELECT 1 FROM resource_locks
                     WHERE workspace_id = ?1 AND locked_by = ?2
                       AND (expires_at IS NULL OR expires_at >= ?3))
                   THEN EXISTS (SELECT 1 FROM resource_locks
                     WHERE workspace_id = ?1 AND locked_by = ?2 AND expires_at >= ?4)
                   ELSE EXISTS (SELECT 1 FROM runs
                     WHERE workspace_id = ?1 AND holder = ?2 AND status = 'running'
                       AND started_at >= ?5) END",
                params![ws, holder, now, renewed, started],
                |r| r.get(0),
            )?)
        })
        .await
    }

    // ─── Optimistic concurrency ─────────────────────────────────────────────

    async fn get_resource_versions(
        &self,
        workspace_id: &str,
        addresses: &[String],
    ) -> Result<HashMap<String, i64>> {
        let (ws, addresses) = (workspace_id.to_string(), addresses.to_vec());
        self.call(move |conn| {
            let mut out = HashMap::new();
            // Chunked to stay under SQLite's bound-parameter limit.
            for chunk in addresses.chunks(500) {
                let placeholders = vec!["?"; chunk.len()].join(",");
                let sql = format!(
                    "SELECT address, version FROM resources
                     WHERE workspace_id = ? AND address IN ({placeholders})"
                );
                let mut stmt = conn.prepare(&sql)?;
                let params = std::iter::once(ws.as_str()).chain(chunk.iter().map(String::as_str));
                let rows = stmt.query_map(rusqlite::params_from_iter(params), |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
                })?;
                for row in rows {
                    let (a, v) = row?;
                    out.insert(a, v);
                }
            }
            Ok(out)
        })
        .await
    }

    async fn locked_by_others(
        &self,
        workspace_id: &str,
        addresses: &[String],
        holder: &str,
    ) -> Result<Vec<String>> {
        let (ws, addresses, holder) = (
            workspace_id.to_string(),
            addresses.to_vec(),
            holder.to_string(),
        );
        self.call(move |conn| {
            let now = Self::now();
            let mut out = Vec::new();
            // Chunked to stay under SQLite's bound-parameter limit.
            for chunk in addresses.chunks(500) {
                let placeholders: Vec<String> =
                    (4..4 + chunk.len()).map(|i| format!("?{i}")).collect();
                let placeholders = placeholders.join(",");
                let sql = format!(
                    "SELECT resource_address FROM resource_locks
                     WHERE workspace_id = ?1 AND locked_by <> ?2
                       AND (expires_at IS NULL OR expires_at >= ?3)
                       AND resource_address IN ({placeholders})
                     UNION
                     SELECT p.address FROM pending_ops p JOIN runs r ON r.id = p.run_id
                     WHERE p.workspace_id = ?1 AND r.holder <> ?2 AND p.address IN ({placeholders})
                       AND EXISTS (SELECT 1 FROM resource_locks l
                         WHERE l.workspace_id = ?1 AND l.locked_by = r.holder
                           AND (l.expires_at IS NULL OR l.expires_at >= ?3))"
                );
                let mut stmt = conn.prepare(&sql)?;
                let params = [ws.as_str(), holder.as_str(), now.as_str()]
                    .into_iter()
                    .chain(chunk.iter().map(String::as_str));
                let rows = stmt.query_map(rusqlite::params_from_iter(params), |r| r.get(0))?;
                for row in rows {
                    out.push(row?);
                }
            }
            out.sort();
            out.dedup();
            Ok(out)
        })
        .await
    }

    async fn upsert_resource_checked(
        &self,
        r: &ResourceState,
        expected_version: Option<i64>,
        fence: &str,
    ) -> Result<i64> {
        self.writable()?;
        let k = keys::write_keys(self, &r.workspace_id).await?;
        let r = crypto::seal_resource(k.as_deref(), r)?.into_owned();
        let fence = fence.to_string();
        self.call(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            check_fence(&tx, &fence, [(r.workspace_id.as_str(), r.address.as_str())])?;
            side_tables::sqlite_guard(&tx, r.workspace_id.as_str(), None, &fence)?;
            let version = upsert_checked(&tx, &r, expected_version)?;
            tx.commit()?;
            Ok(version)
        })
        .await
    }

    async fn delete_resource_checked(
        &self,
        workspace_id: &str,
        address: &str,
        expected_version: i64,
        fence: &str,
    ) -> Result<()> {
        self.writable()?;
        let (ws, address, fence) = (
            workspace_id.to_string(),
            address.to_string(),
            fence.to_string(),
        );
        self.call(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            check_fence(&tx, &fence, [(ws.as_str(), address.as_str())])?;
            side_tables::sqlite_guard(&tx, ws.as_str(), None, &fence)?;
            delete_checked(&tx, &ws, &address, expected_version)?;
            tx.commit()?;
            Ok(())
        })
        .await
    }

    async fn move_resources(
        &self,
        workspace_id: &str,
        moves: &[Move],
        fence: &str,
    ) -> Result<Vec<i64>> {
        self.writable()?;
        let k = keys::write_keys(self, workspace_id).await?;
        let (ws, moves, fence) = (workspace_id.to_string(), moves.to_vec(), fence.to_string());
        self.call(move |conn| {
            let workspace_id = ws.as_str();
            let k = k.as_deref();
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let targets = moves.iter().flat_map(|m| [m.from.as_str(), m.to.as_str()]);
            check_fence(&tx, &fence, targets.map(|a| (workspace_id, a)))?;
            side_tables::sqlite_guard(&tx, workspace_id, None, &fence)?;
            let mut versions = Vec::with_capacity(moves.len());
            for m in &moves {
                let (module_path, resource_name, index_key) = move_target(&m.to)?;
                fail_move_row(&m.from)?;
                if let Some(actual) = resource_version(&tx, workspace_id, &m.to)? {
                    return Err(StateError::StaleResource {
                        address: m.to.clone(),
                        expected: None,
                        actual: Some(actual),
                    }
                    .into());
                }
                // A new version above the serial: versions never repeat for an address.
                let version: Option<i64> = tx
                    .query_row(
                        "UPDATE resources SET address = ?1, module_path = ?2, resource_name = ?3, index_key = ?4,
                            updated_at = ?5, version = COALESCE((SELECT serial FROM workspaces WHERE id = ?6), 0) + 1
                         WHERE workspace_id = ?6 AND address = ?7 AND version = ?8
                         RETURNING version",
                        params![
                            m.to,
                            module_path,
                            resource_name,
                            index_key,
                            Self::now(),
                            workspace_id,
                            m.from,
                            m.expected_version
                        ],
                        |row| row.get(0),
                    )
                    .optional()?;
                let Some(version) = version else {
                    let actual = resource_version(&tx, workspace_id, &m.from)?;
                    return Err(StateError::StaleResource {
                        address: m.from.clone(),
                        expected: Some(m.expected_version),
                        actual,
                    }
                    .into());
                };
                if let Some(r) = &m.revision {
                    tx.execute(
                        "UPDATE resources SET config_commit = ?1, config_dirty = ?2, config_tree = ?3,
                            config_worktree = ?4, config_hash = ?5, config_run_id = ?6
                         WHERE workspace_id = ?7 AND address = ?8",
                        params![
                            r.commit,
                            r.dirty,
                            r.tree,
                            r.worktree,
                            r.config_hash,
                            r.run_id,
                            workspace_id,
                            m.to
                        ],
                    )?;
                }
                rebind_moved(&tx, k, workspace_id, &m.from, &m.to)?;
                tx.execute(
                    "UPDATE resource_history SET address = ?1 WHERE workspace_id = ?2 AND address = ?3",
                    params![m.to, workspace_id, m.from],
                )?;
                // The move's own history row, in the mover's running run, as PostgreSQL's
                // `oxid_commit` writes it (design 0008, 22.5 rule 8).
                let run_id: Option<String> = tx
                    .query_row(
                        "SELECT id FROM runs WHERE workspace_id = ?1 AND holder = ?2 AND status = 'running'
                         ORDER BY started_at DESC LIMIT 1",
                        params![workspace_id, fence],
                        |r| r.get(0),
                    )
                    .optional()?;
                insert_history(&tx, workspace_id, &m.to, "move", None, run_id.as_deref())?;
                for address in [&m.from, &m.to] {
                    end_crashed_ops(&tx, workspace_id, address, run_id.as_deref())?;
                }
                versions.push(version);
            }
            bump_serial(&tx, workspace_id)?;
            tx.commit()?;
            Ok(versions)
        })
        .await
    }

    // ─── Intent journal ─────────────────────────────────────────────────────

    async fn add_pending_op(&self, op: &PendingOp, fence: &str) -> Result<()> {
        self.writable()?;
        let k = keys::write_keys(self, &op.workspace_id).await?;
        let op = crypto::seal_op(k.as_deref(), op)?.into_owned();
        let fence = fence.to_string();
        self.call(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            check_fence(
                &tx,
                &fence,
                [(op.workspace_id.as_str(), op.address.as_str())],
            )?;
            side_tables::sqlite_guard(&tx, op.workspace_id.as_str(), op.run_id.as_deref(), &fence)?;
            insert_pending_op(&tx, &op)?;
            tx.commit()?;
            Ok(())
        })
        .await
    }

    async fn list_pending_ops(&self, workspace_id: &str, holder: &str) -> Result<Vec<PendingOp>> {
        let (ws, holder) = (workspace_id.to_string(), holder.to_string());
        let mut rows = self
            .call(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, workspace_id, run_id, address, action, planned_json, created_at
                 FROM pending_ops p WHERE workspace_id = ?1 AND NOT EXISTS (
                    SELECT 1 FROM resource_locks l WHERE l.workspace_id = p.workspace_id
                      AND l.resource_address IN (p.address, ?2) AND l.locked_by <> ?4
                      AND (l.expires_at IS NULL OR l.expires_at >= ?3))
                 ORDER BY address, created_at",
                )?;
                let rows = stmt
                    .query_map(
                        params![ws, WORKSPACE_LOCK_ADDRESS, Self::now(), holder],
                        pending_op_from_row,
                    )?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(rows)
            })
            .await?;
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
        let (ws, address, fence) = (
            workspace_id.to_string(),
            address.to_string(),
            fence.to_string(),
        );
        self.call(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            check_fence(&tx, &fence, [(ws.as_str(), address.as_str())])?;
            // No migration guard: journal clears are exempt (design 0010, 5.3).
            let n = tx.execute(
                "DELETE FROM pending_ops WHERE workspace_id = ?1 AND address = ?2
                   AND (?3 OR action NOT IN ('deposed', 'replace-destroy'))",
                params![ws, address, all],
            )?;
            tx.commit()?;
            Ok(n)
        })
        .await
    }

    async fn remove_pending_op(&self, id: &str, fence: &str) -> Result<()> {
        self.writable()?;
        let (id, fence) = (id.to_string(), fence.to_string());
        self.call(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let target: Option<(String, String)> = tx
                .query_row(
                    "SELECT workspace_id, address FROM pending_ops WHERE id = ?1",
                    params![id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;
            // Gone: nothing to remove.
            if let Some((ws, address)) = target {
                check_fence(&tx, &fence, [(ws.as_str(), address.as_str())])?;
                // No migration guard: journal clears are exempt (design 0010, 5.3).
                tx.execute("DELETE FROM pending_ops WHERE id = ?1", params![id])?;
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }

    async fn commit_change(&self, c: &ChangeCommit<'_>, fence: &str) -> Result<Option<i64>> {
        self.writable()?;
        let sealed = keys::seal_batch(self, &[BatchWrite::Change(*c)]).await?;
        let c = OwnedWrite::all(&[BatchWrite::Change(crypto::sealed_commit(&sealed[0], c))]);
        let fence = fence.to_string();
        self.call(move |conn| {
            let BatchWrite::Change(c) = c[0].borrow() else {
                unreachable!("a change");
            };
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            check_fence(&tx, &fence, [(c.workspace_id, c.address)])?;
            side_tables::sqlite_guard(&tx, c.workspace_id, c.run_id, &fence)?;
            let version = write_change(&tx, &c)?;
            tx.commit()?;
            Ok(version)
        })
        .await
    }

    async fn commit_batch(
        &self,
        writes: &[BatchWrite<'_>],
        fence: &str,
    ) -> Result<Vec<Option<i64>>> {
        self.writable()?;
        let sealed = keys::seal_batch(self, writes).await?;
        let writes = OwnedWrite::all(&crypto::sealed_batch(&sealed, writes));
        let fence = fence.to_string();
        self.call(move |conn| {
            let writes: Vec<BatchWrite<'_>> = writes.iter().map(OwnedWrite::borrow).collect();
            // The guard checks one workspace: the first write's (as PostgreSQL's).
            let ws = writes.first().map(|w| w.target().0);
            anyhow::ensure!(
                writes.iter().all(|w| Some(w.target().0) == ws),
                "a state batch writes one workspace"
            );
            let run_id = writes.iter().find_map(|w| match w {
                BatchWrite::Change(c) => c.run_id,
                BatchWrite::Journal(_) => None,
            });
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            check_fence(&tx, &fence, writes.iter().map(BatchWrite::target))?;
            if let Some(ws) = ws {
                side_tables::sqlite_guard(&tx, ws, run_id, &fence)?;
            }
            let mut out = Vec::with_capacity(writes.len());
            for w in &writes {
                out.push(match w {
                    BatchWrite::Change(c) => write_change(&tx, c)?,
                    BatchWrite::Journal(op) => {
                        insert_pending_op(&tx, op)?;
                        None
                    }
                });
            }
            tx.commit().context(CommitUnknown)?;
            Ok(out)
        })
        .await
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
        let (ws, run_id, fence) = (
            workspace_id.to_string(),
            run_id.map(str::to_string),
            fence.to_string(),
        );
        self.call(move |conn| {
            let workspace_id = ws.as_str();
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let changes: Vec<(String, String, String)> = tx
                .prepare(
                    "SELECT address, provider_source FROM resources WHERE workspace_id = ?1
                     ORDER BY address",
                )?
                .query_map(params![workspace_id], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?
                .into_iter()
                .filter_map(|(a, old)| replaced_provider(&old, &from, &to).map(|new| (a, old, new)))
                .collect();
            check_fence(
                &tx,
                &fence,
                changes.iter().map(|(a, ..)| (workspace_id, a.as_str())),
            )?;
            side_tables::sqlite_guard(&tx, workspace_id, run_id.as_deref(), &fence)?;
            if changes.is_empty() {
                return Ok(vec![]);
            }
            for (address, old, new) in &changes {
                let n = tx.execute(
                    "UPDATE resources SET provider_source = ?1, version = version + 1, updated_at = ?2
                     WHERE workspace_id = ?3 AND address = ?4 AND provider_source = ?5",
                    params![new, SqliteBackend::now(), workspace_id, address, old],
                )?;
                if n != 1 {
                    anyhow::bail!("{}", replace_provider_raced(address));
                }
                let history = replace_provider_history(old, new);
                insert_history(
                    &tx,
                    workspace_id,
                    address,
                    action::REPLACE_PROVIDER,
                    Some(&history),
                    run_id.as_deref(),
                )?;
            }
            bump_serial(&tx, workspace_id)?;
            tx.commit().context(CommitUnknown)?;
            Ok(changes.into_iter().map(|(a, ..)| a).collect())
        })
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
        self.writable()?;
        let (ws, address) = (workspace_id.to_string(), address.to_string());
        let (from, to, fence) = (from.to_string(), to.to_string(), fence.to_string());
        self.call(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            check_fence(&tx, &fence, [(ws.as_str(), address.as_str())])?;
            side_tables::sqlite_guard(&tx, ws.as_str(), None, &fence)?;
            let n = tx.execute(
                "UPDATE resources SET provider_source = ?1, version = version + 1, updated_at = ?2
                 WHERE workspace_id = ?3 AND address = ?4 AND provider_source = ?5",
                params![to, SqliteBackend::now(), ws, address, from],
            )?;
            if n != 1 {
                anyhow::bail!("{}", replace_provider_raced(&address));
            }
            let history = replace_provider_history(&from, &to);
            insert_history(
                &tx,
                &ws,
                &address,
                action::REPLACE_PROVIDER,
                Some(&history),
                None,
            )?;
            bump_serial(&tx, &ws)?;
            tx.commit().context(CommitUnknown)?;
            Ok(())
        })
        .await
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
        let value = crypto::seal_output(k.as_deref(), module_path, name, value, sensitive, &[])?;
        let id = uuid::Uuid::new_v4().to_string();
        let (ws, module_path, name) = (
            workspace_id.to_string(),
            module_path.to_string(),
            name.to_string(),
        );
        let fence = fence.to_string();
        self.call(move |guard| {
            let conn = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
            check_workspace_fence(&conn, &ws, &fence)?;
            side_tables::sqlite_guard(&conn, &ws, None, &fence)?;
            conn.execute(
                "INSERT INTO resource_outputs (id, workspace_id, module_path, output_name, output_value, sensitive, output_type)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(workspace_id, module_path, output_name) DO UPDATE SET
                    output_value = excluded.output_value, sensitive = excluded.sensitive,
                    output_type = excluded.output_type",
                params![id, ws, module_path, name, value, sensitive as i32, kept_type],
            )?;
            bump_serial(&conn, &ws)?;
            conn.commit()?;
            Ok(())
        })
        .await
    }

    async fn get_output(
        &self,
        workspace_id: &str,
        module_path: &str,
        name: &str,
    ) -> Result<Option<OutputValue>> {
        let (ws, module_path, name) = (
            workspace_id.to_string(),
            module_path.to_string(),
            name.to_string(),
        );
        let result = self
            .call(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, workspace_id, module_path, output_name, output_value, sensitive, output_type
                     FROM resource_outputs WHERE workspace_id = ?1 AND module_path = ?2 AND output_name = ?3",
                )?;
                Ok(stmt
                    .query_row(params![ws, module_path, name], output_from_row)
                    .ok())
            })
            .await?;
        let mut rows: Vec<OutputValue> = result.into_iter().collect();
        keys::open_outputs(self, workspace_id, &mut rows).await?;
        Ok(rows.pop())
    }

    async fn list_outputs(
        &self,
        workspace_id: &str,
        module_path: Option<&str>,
    ) -> Result<Vec<OutputValue>> {
        let (ws, module_path) = (workspace_id.to_string(), module_path.map(str::to_string));
        let mut rows = self
            .call(move |conn| {
                let (sql, param_values): (String, Vec<String>) = if let Some(mp) = module_path {
                    (
                        "SELECT id, workspace_id, module_path, output_name, output_value, sensitive, output_type
                         FROM resource_outputs WHERE workspace_id = ?1 AND module_path = ?2 ORDER BY output_name".to_string(),
                        vec![ws, mp],
                    )
                } else {
                    (
                        "SELECT id, workspace_id, module_path, output_name, output_value, sensitive, output_type
                         FROM resource_outputs WHERE workspace_id = ?1 ORDER BY module_path, output_name"
                            .to_string(),
                        vec![ws],
                    )
                };

                let mut stmt = conn.prepare(&sql)?;
                let param_refs: Vec<&dyn rusqlite::ToSql> = param_values
                    .iter()
                    .map(|v| v as &dyn rusqlite::ToSql)
                    .collect();
                let rows = stmt
                    .query_map(param_refs.as_slice(), output_from_row)?
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(rows)
            })
            .await?;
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
        let keep = serde_json::to_string(keep)?;
        let (ws, module_path, fence) = (
            workspace_id.to_string(),
            module_path.to_string(),
            fence.to_string(),
        );
        self.call(move |guard| {
            let conn = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
            check_workspace_fence(&conn, &ws, &fence)?;
            side_tables::sqlite_guard(&conn, &ws, None, &fence)?;
            let n = conn.execute(
                "DELETE FROM resource_outputs WHERE workspace_id = ?1 AND module_path = ?2
                   AND output_name NOT IN (SELECT value FROM json_each(?3))",
                params![ws, module_path, keep],
            )?;
            if n > 0 {
                bump_serial(&conn, &ws)?;
            }
            conn.commit()?;
            Ok(())
        })
        .await
    }

    async fn workspace_serial(&self, workspace_id: &str) -> Result<i64> {
        let ws = workspace_id.to_string();
        self.call(move |conn| {
            Ok(conn.query_row(
                "SELECT serial FROM workspaces WHERE id = ?1",
                params![ws],
                |r| r.get(0),
            )?)
        })
        .await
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
        let sealed = outputs
            .iter()
            .map(|(name, value, sensitive, _)| {
                crypto::seal_output(k.as_deref(), "", name, value, *sensitive, &[])
            })
            .collect::<Result<Vec<_>>>()?;
        let (ws, outputs, fence) = (
            workspace_id.to_string(),
            outputs.to_vec(),
            fence.to_string(),
        );
        self.call(move |guard| {
            let conn = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
            check_workspace_fence(&conn, &ws, &fence)?;
            side_tables::sqlite_guard(&conn, &ws, None, &fence)?;
            let now: i64 = conn.query_row(
                "SELECT serial FROM workspaces WHERE id = ?1",
                params![ws],
                |r| r.get(0),
            )?;
            if now != serial {
                return Ok(false);
            }
            for ((name, _, sensitive, output_type), value) in outputs.iter().zip(&sealed) {
                conn.execute(
                    "INSERT INTO resource_outputs (id, workspace_id, module_path, output_name, output_value, sensitive, output_type)
                     VALUES (?1, ?2, '', ?3, ?4, ?5, ?6)
                     ON CONFLICT(workspace_id, module_path, output_name) DO UPDATE SET
                        output_value = excluded.output_value, sensitive = excluded.sensitive,
                        output_type = excluded.output_type",
                    params![
                        uuid::Uuid::new_v4().to_string(),
                        ws,
                        name,
                        value,
                        *sensitive as i32,
                        output_type
                    ],
                )?;
                bump_serial(&conn, &ws)?;
            }
            conn.commit()?;
            Ok(true)
        })
        .await
    }

    async fn clear_outputs(
        &self,
        workspace_id: &str,
        module_path: &str,
        fence: &str,
    ) -> Result<()> {
        self.writable()?;
        let (ws, module_path, fence) = (
            workspace_id.to_string(),
            module_path.to_string(),
            fence.to_string(),
        );
        self.call(move |guard| {
            let conn = guard.transaction_with_behavior(TransactionBehavior::Immediate)?;
            check_workspace_fence(&conn, &ws, &fence)?;
            side_tables::sqlite_guard(&conn, &ws, None, &fence)?;
            conn.execute(
                "DELETE FROM resource_outputs WHERE workspace_id = ?1 AND module_path = ?2",
                params![ws, module_path],
            )?;
            bump_serial(&conn, &ws)?;
            conn.commit()?;
            Ok(())
        })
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
        let (ws, run_id, operation, provenance) = (
            workspace_id.to_string(),
            run_id.to_string(),
            operation.to_string(),
            provenance.clone(),
        );
        self.call(move |conn| {
            Ok(insert_run(
                conn,
                Some(&run_id),
                &ws,
                &operation,
                run_status::RUNNING,
                resources_planned,
                None,
                &provenance,
            )?)
        })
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
        let now = Self::now();
        let (run_id, status) = (run_id.to_string(), status.to_string());
        let (error_code, error_message) = (
            error_code.map(str::to_string),
            error_message.map(str::to_string),
        );
        self.call(move |conn| {
            // A running run only, as PostgreSQL: a crashed or finished run stays as recorded.
            let n = conn.execute(
                "UPDATE runs SET completed_at = ?2, status = ?3, resources_succeeded = ?4, resources_failed = ?5,
                    error_code = ?6, error_message = ?7
                 WHERE id = ?1 AND status = 'running'",
                params![
                    run_id,
                    now,
                    status,
                    resources_succeeded,
                    resources_failed,
                    error_code,
                    error_message
                ],
            )?;
            if n == 0 {
                return Err(Refused::error(
                    "state_write_failed",
                    format!("run {run_id} is not a running run"),
                ));
            }
            Ok(())
        })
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
        let (ws, operation, provenance) = (
            workspace_id.to_string(),
            operation.to_string(),
            provenance.clone(),
        );
        let (error_code, message) = (error_code.to_string(), message.to_string());
        self.call(move |conn| {
            // Refused because the database stayed busy: one attempt, no waiting for it again.
            let busy = error_code == "state_busy";
            if busy {
                conn.busy_timeout(std::time::Duration::ZERO)?;
            }
            let inserted = insert_run(
                conn,
                None,
                &ws,
                &operation,
                run_status::REFUSED,
                0,
                Some((error_code.as_str(), message.as_str())),
                &provenance,
            );
            if busy {
                // rusqlite's default.
                conn.busy_timeout(std::time::Duration::from_secs(5))?;
            }
            Ok(inserted?)
        })
        .await
    }

    async fn record_plan_run(
        &self,
        workspace_id: &str,
        provenance: &RunProvenance,
        resources_planned: i32,
    ) -> Result<String> {
        self.writable()?;
        let (ws, provenance) = (workspace_id.to_string(), provenance.clone());
        self.call(move |conn| {
            // Best effort (the plan file does not need the row): one attempt, never waiting on a
            // busy database.
            conn.busy_timeout(std::time::Duration::ZERO)?;
            let inserted = insert_run(
                conn,
                None,
                &ws,
                PLAN_OPERATION,
                run_status::SUCCEEDED,
                resources_planned,
                None,
                &provenance,
            );
            // rusqlite's default.
            conn.busy_timeout(std::time::Duration::from_secs(5))?;
            Ok(inserted?)
        })
        .await
    }

    async fn record_resource_results(
        &self,
        run_id: &str,
        results: &[ResourceResult],
    ) -> Result<()> {
        self.writable()?;
        let (run_id, results) = (run_id.to_string(), results.to_vec());
        self.call(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            {
                let mut stmt = tx.prepare(
                    "INSERT INTO run_resources (run_id, resource_address, action, status, started_at, completed_at, error_message, diff_json)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
                     ON CONFLICT(run_id, resource_address) DO UPDATE SET
                        status = excluded.status, completed_at = excluded.completed_at,
                        error_message = excluded.error_message, diff_json = excluded.diff_json",
                )?;
                for result in &results {
                    stmt.execute(params![
                        run_id,
                        result.address,
                        result.action,
                        result.status,
                        result.started_at,
                        result.completed_at,
                        result.error_message,
                        result.diff_json,
                    ])?;
                }
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }

    async fn get_latest_run(&self, workspace_id: &str) -> Result<Option<RunRecord>> {
        Ok(self.list_runs(workspace_id, 1).await?.pop())
    }

    async fn list_runs(&self, workspace_id: &str, limit: usize) -> Result<Vec<RunRecord>> {
        let ws = workspace_id.to_string();
        self.call(move |conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {RUN_COLUMNS} FROM runs
                 WHERE workspace_id = ?1 AND status <> ?3 AND operation <> ?4
                 ORDER BY started_at DESC LIMIT ?2"
            ))?;
            let rows = stmt
                .query_map(
                    params![ws, limit as i64, run_status::REFUSED, PLAN_OPERATION],
                    run_from_row,
                )?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .await
    }

    async fn get_runs(&self, workspace_id: &str, run_ids: &[String]) -> Result<Vec<RunRecord>> {
        if run_ids.is_empty() {
            return Ok(vec![]);
        }
        let (ws, ids) = (workspace_id.to_string(), serde_json::to_string(run_ids)?);
        self.call(move |conn| {
            let mut stmt = conn.prepare(&format!(
                "SELECT {RUN_COLUMNS} FROM runs
                 WHERE workspace_id = ?1 AND id IN (SELECT value FROM json_each(?2))"
            ))?;
            let rows = stmt
                .query_map(params![ws, ids], run_from_row)?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .await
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
        let (ws, address, action) = (
            workspace_id.to_string(),
            address.to_string(),
            action.to_string(),
        );
        let (run_id, fence) = (run_id.map(str::to_string), fence.to_string());
        self.call(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            check_fence(&tx, &fence, [(ws.as_str(), address.as_str())])?;
            side_tables::sqlite_guard(&tx, ws.as_str(), run_id.as_deref(), &fence)?;
            insert_history(
                &tx,
                &ws,
                &address,
                &action,
                attributes_json.as_deref(),
                run_id.as_deref(),
            )?;
            tx.commit()?;
            Ok(())
        })
        .await
    }

    async fn get_resource_history(
        &self,
        workspace_id: &str,
        address: &str,
        limit: usize,
    ) -> Result<Vec<super::models::ResourceHistory>> {
        let (ws, address) = (workspace_id.to_string(), address.to_string());
        let mut rows = self
            .call(move |conn| {
                let mut stmt = conn.prepare(
                    "SELECT id, workspace_id, address, action, attributes_json, run_id, captured_at
                 FROM resource_history
                 WHERE workspace_id = ?1 AND address = ?2
                 ORDER BY captured_at DESC
                 LIMIT ?3",
                )?;
                let rows = stmt
                    .query_map(params![ws, address, limit as i64], |row| {
                        Ok(super::models::ResourceHistory {
                            id: row.get(0)?,
                            workspace_id: row.get(1)?,
                            address: row.get(2)?,
                            action: row.get(3)?,
                            attributes_json: row.get(4)?,
                            run_id: row.get(5)?,
                            captured_at: row.get(6)?,
                        })
                    })?
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                Ok(rows)
            })
            .await?;
        keys::open_history_rows(self, workspace_id, &mut rows).await?;
        Ok(rows)
    }

    // ─── Query ──────────────────────────────────────────────────────────────

    async fn query_with_columns(&self, sql: &str) -> Result<(Vec<String>, Vec<serde_json::Value>)> {
        // The query runs on a separate in-memory database holding copies of the tables it
        // names, secrets redacted: the state database is out of its reach (an authorizer on
        // it cannot stop a read through a JOIN ... USING column, which it is never asked about).
        let sql = sql.to_string();
        self.call(move |conn| {
            let lower = sql.to_ascii_lowercase();
            let mut isolated = Connection::open_in_memory()?;
            {
                // One read transaction: the copies are one snapshot.
                let tx = conn
                    .unchecked_transaction()
                    .context("Failed to start the query")?;
                let tables: Vec<String> = tx
                    .prepare(
                        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
                    )?
                    .query_map([], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?;
                // History is redacted with the marks of its resource and its run's version.
                let wanted = |t: &str| {
                    lower.contains(t)
                        || (matches!(t, "resources" | "runs") && lower.contains("resource_history"))
                };
                // The others as empty tables, so `sqlite_master` lists every table.
                // Wrapped data keys are never for queries : no such table.
                for table in tables.iter().filter(|t| *t != "encryption_keys") {
                    copy_table(&tx, &isolated, table, wanted(table))
                        .with_context(|| format!("Failed to read {table} for the query"))?;
                }
            }
            register_redact(&isolated)?;
            for (table, redact) in QUERY_REDACTIONS {
                if has_table(&isolated, table)? {
                    isolated
                        .execute_batch(redact)
                        .with_context(|| format!("Failed to redact {table} for the query"))?;
                }
            }
            // Deny everything but reads at prepare time (blocks ATTACH, BEGIN, PRAGMA, DML, DDL).
            isolated.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
                AuthAction::Select
                | AuthAction::Read { .. }
                | AuthAction::Function { .. }
                | AuthAction::Recursive => Authorization::Allow,
                _ => Authorization::Deny,
            }))?;
            // A runaway query (a recursive CTE without an end) is interrupted at its deadline.
            let timeout = super::query::query_timeout()?;
            let deadline = std::time::Instant::now().checked_add(timeout); // none: no limit
            isolated.progress_handler(
                10_000,
                Some(move || deadline.is_some_and(|d| std::time::Instant::now() > d)),
            )?;
            query_read_only(&isolated, &sql).map_err(|e| match e.downcast_ref::<rusqlite::Error>() {
                Some(rusqlite::Error::SqliteFailure(f, _))
                    if f.code == rusqlite::ErrorCode::OperationInterrupted =>
                {
                    anyhow::anyhow!(
                        "the query ran longer than {timeout:?} and was stopped (set \
                         {} to allow more)",
                        super::query::QUERY_TIMEOUT_ENV
                    )
                }
                _ => e,
            })
        })
        .await
    }

    async fn query_schema(&self) -> Result<Vec<(String, Vec<String>)>> {
        self.call(|conn| {
            let tables: Vec<String> = conn
                .prepare(
                    "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
                     ORDER BY name",
                )?
                .query_map([], |r| r.get(0))?
                .collect::<rusqlite::Result<_>>()?;
            let mut schema = Vec::new();
            // Not `modules`: a table nothing writes since 0.2, which PostgreSQL never had.
            for table in (tables.into_iter()).filter(|t| t != "encryption_keys" && t != "modules")
            {
                let columns = conn
                    .prepare("SELECT name FROM pragma_table_info(?1) ORDER BY cid")?
                    .query_map([&table], |r| r.get(0))?
                    .collect::<rusqlite::Result<_>>()?;
                schema.push((table, columns));
            }
            Ok(schema)
        })
        .await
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
        let (ws, fence) = (workspace_id.to_string(), fence.to_string());
        let run_id = run_id.map(str::to_string);
        self.call(move |conn| {
        let (workspace_id, k) = (ws.as_str(), k.as_deref());
        let (mut imported, mut skipped, mut warnings) = (0, 0, Vec::new());
        let mut addresses = Vec::new();
        let now = Self::now();
        // One transaction: a row that fails fails the import, which then writes nothing.
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        check_fence(&tx, &fence, [(workspace_id, WORKSPACE_LOCK_ADDRESS)])?;
        side_tables::sqlite_guard(&tx, workspace_id, run_id.as_deref(), &fence)?;
        refuse_lineage_taken(&tx, workspace_id, &state)?;
        let rows: Vec<(String, String, String, String, String)> = tx
            .prepare(
                "SELECT address, module_path, resource_type, provider_source, attributes_json
                 FROM resources WHERE workspace_id = ?1 AND resource_mode = 'managed'",
            )?
            .query_map(params![workspace_id], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })?
            .collect::<Result<_, _>>()?;
        let managed = rows
            .into_iter()
            .map(|(a, m, t, p, j)| {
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
        let adopt = resource_count(&tx, workspace_id)? == 0;
        for (address, r, instance) in state.instances() {
            super::models::fail_tfstate_row(&address)?;
            let marks = instance.marks();
            let (attrs_json, private) = crypto::seal_imported(
                k,
                &address,
                &serde_json::to_string(&instance.attributes)?,
                &marks,
                instance.private_bytes(),
                &extra,
            )?;
            let rows = tx
                .execute(
                    "INSERT INTO resources (id, workspace_id, module_path, resource_type, resource_name,
                        resource_mode, provider_source, index_key, address, status,
                        attributes_json, sensitive_attrs, schema_version, created_at, updated_at, version, private, skip_destroy)
                     VALUES (?1, ?2, ?15, ?3, ?4, ?5, ?6, ?7, ?8, ?14, ?9, ?10, ?11, ?12, ?12, COALESCE((SELECT serial FROM workspaces WHERE id = ?2), 0) + 1, ?13, ?16)
                     ON CONFLICT(workspace_id, address) DO NOTHING",
                    params![
                        uuid::Uuid::new_v4().to_string(),
                        workspace_id,
                        r.resource_type,
                        r.name,
                        r.mode,
                        instance.provider_of(r),
                        super::models::tfstate_index_key(instance.index_key.as_ref()),
                        address,
                        attrs_json,
                        serde_json::to_string(&marks)?,
                        instance.schema_version.unwrap_or(0),
                        now,
                        private,
                        instance.row_status(),
                        r.module_path(),
                        instance.skip_destroy,
                    ],
                )
                .with_context(|| format!("Failed to import {address}"))?;
            if rows == 0 {
                skipped += 1;
                warnings.push(format!("Skipped {} (already exists)", address));
                continue;
            }
            imported += 1;
            addresses.push(address.clone());
            let attrs =
                crypto::seal_history(k, &address, Some(&instance.history(&marks)?), &extra)?;
            insert_history(
                &tx,
                workspace_id,
                &address,
                "import",
                attrs.as_deref(),
                run_id.as_deref(),
            )?;
        }
        for (name, output) in &state.outputs {
            tx.execute(
                "INSERT INTO resource_outputs (id, workspace_id, module_path, output_name, output_value, sensitive, output_type)
                 VALUES (?1, ?2, '', ?3, ?4, ?5, ?6)
                 ON CONFLICT(workspace_id, module_path, output_name) DO UPDATE SET
                    output_value = excluded.output_value, sensitive = excluded.sensitive,
                    output_type = excluded.output_type",
                params![
                    uuid::Uuid::new_v4().to_string(),
                    workspace_id,
                    name,
                    crypto::seal_output(
                        k,
                        "",
                        name,
                        &serde_json::to_string(&output.value)?,
                        output.sensitive.unwrap_or(false),
                        &extra
                    )?,
                    output.sensitive.unwrap_or(false) as i32,
                    output.type_json(),
                ],
            )
            .with_context(|| format!("Failed to import output \"{name}\""))?;
        }
        // Its deposed objects too, those not journaled yet.
        let mut known: Vec<PendingOp> = tx
            .prepare(
                "SELECT id, workspace_id, run_id, address, action, planned_json, created_at
                 FROM pending_ops WHERE workspace_id = ?1 AND action = ?2",
            )?
            .query_map(params![workspace_id, DEPOSED_ACTION], pending_op_from_row)?
            .collect::<Result<_, _>>()?;
        for op in &mut known {
            crypto::open_op(k, op)?;
        }
        let deposed = state.new_deposed_ops(workspace_id, run_id.as_deref(), &known);
        for op in &deposed {
            insert_pending_op(&tx, &*crypto::seal_op(k, op)?)
                .with_context(|| format!("Failed to record the deposed object of {}", op.address))?;
        }
        bump_serial(&tx, workspace_id)?;
        adopt_lineage(&tx, workspace_id, &state, adopt)?;
        let written = written(&tx, workspace_id, &addresses, k, &state, deposed)?;
        tx.commit()?;
        Ok(ImportResult {
            imported,
            skipped,
            warnings,
            written,
        })
        })
        .await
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
        // Also the workspace's stored secrets: an import evaluates no configuration.
        let mut extra = state.sensitive_strings();
        if k.is_some() {
            extra.extend(keys::stored_secrets(self, workspace_id).await?);
        }
        let (ws, run_id, fence) = (
            workspace_id.to_string(),
            run_id.map(str::to_string),
            fence.to_string(),
        );
        self.call(move |conn| {
        let (workspace_id, run_id, k) = (ws.as_str(), run_id.as_deref(), k.as_deref());
        let (mut added, mut removed) = (0, 0);
        let now = Self::now();
        let mut seen = std::collections::HashSet::new();
        // One transaction: a row that fails fails the sync, which then writes nothing.
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        check_fence(&tx, &fence, [(workspace_id, WORKSPACE_LOCK_ADDRESS)])?;
        side_tables::sqlite_guard(&tx, workspace_id, run_id, &fence)?;
        refuse_lineage_taken(&tx, workspace_id, &state)?;
        let adopt = resource_count(&tx, workspace_id)? == 0;
        for (address, r, instance) in state.instances() {
            super::models::fail_tfstate_row(&address)?;
            let attrs_json = serde_json::to_string(&instance.attributes)?;
            let existing: Option<(String, String)> = tx
                .query_row(
                    "SELECT attributes_json, sensitive_attrs FROM resources WHERE workspace_id = ?1 AND address = ?2",
                    params![workspace_id, address],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            let existing = existing
                .map(|(old, stored): (String, String)| {
                    Ok::<_, anyhow::Error>((
                        crypto::open_attrs(k, workspace_id, &address, &old)?,
                        stored,
                    ))
                })
                .transpose()?;
            let action = match &existing {
                None => Some("create"),
                Some((old, _)) if *old != attrs_json => Some("update"),
                _ => None,
            };
            let marks = match existing {
                // State without `sensitive_attributes` (before Terraform 0.15) keeps the marks
                // saved.
                Some((old, stored)) if instance.sensitive_attributes.is_null() => {
                    super::models::read_marks(&stored, &old)
                }
                _ => instance.marks(),
            };
            let (sealed_attrs, private) = crypto::seal_imported(
                k,
                &address,
                &attrs_json,
                &marks,
                instance.private_bytes(),
                &extra,
            )?;
            tx.execute(
                "INSERT INTO resources (id, workspace_id, module_path, resource_type, resource_name,
                    resource_mode, provider_source, index_key, address, status,
                    attributes_json, sensitive_attrs, schema_version, created_at, updated_at, version, private, skip_destroy)
                 VALUES (?1, ?2, ?15, ?3, ?4, ?5, ?6, ?7, ?8, ?14, ?9, ?10, ?11, ?12, ?12, COALESCE((SELECT serial FROM workspaces WHERE id = ?2), 0) + 1, ?13, ?16)
                 ON CONFLICT(workspace_id, address) DO UPDATE SET
                    attributes_json = excluded.attributes_json,
                    sensitive_attrs = excluded.sensitive_attrs,
                    provider_source = excluded.provider_source,
                    status = excluded.status,
                    schema_version = excluded.schema_version,
                    private = excluded.private,
                    skip_destroy = excluded.skip_destroy,
                    updated_at = excluded.updated_at,
                    version = resources.version + 1,
                    config_commit = NULL, config_dirty = NULL, config_tree = NULL,
                    config_worktree = NULL, config_hash = NULL, config_run_id = NULL",
                params![
                    uuid::Uuid::new_v4().to_string(),
                    workspace_id,
                    r.resource_type,
                    r.name,
                    r.mode,
                    instance.provider_of(r),
                    super::models::tfstate_index_key(instance.index_key.as_ref()),
                    address,
                    sealed_attrs,
                    serde_json::to_string(&marks)?,
                    instance.schema_version.unwrap_or(0),
                    now,
                    private,
                    instance.row_status(),
                    r.module_path(),
                    instance.skip_destroy,
                ],
            )
            .with_context(|| format!("Failed to sync {address}"))?;
            if let Some(act) = action {
                added += 1;
                let attrs =
                    crypto::seal_history(k, &address, Some(&instance.history(&marks)?), &extra)?;
                insert_history(&tx, workspace_id, &address, act, attrs.as_deref(), run_id)?;
            }
            end_crashed_ops(&tx, workspace_id, &address, run_id)?;
            seen.insert(address);
        }
        for (name, output) in &state.outputs {
            tx.execute(
                "INSERT INTO resource_outputs (id, workspace_id, module_path, output_name, output_value, sensitive, output_type)
                 VALUES (?1, ?2, '', ?3, ?4, ?5, ?6)
                 ON CONFLICT(workspace_id, module_path, output_name) DO UPDATE SET
                    output_value = excluded.output_value,
                    sensitive = excluded.sensitive,
                    output_type = excluded.output_type",
                params![
                    uuid::Uuid::new_v4().to_string(),
                    workspace_id,
                    name,
                    crypto::seal_output(
                        k,
                        "",
                        name,
                        &serde_json::to_string(&output.value)?,
                        output.sensitive.unwrap_or(false),
                        &extra
                    )?,
                    output.sensitive.unwrap_or(false) as i32,
                    output.type_json(),
                ],
            )
            .with_context(|| format!("Failed to sync output \"{name}\""))?;
        }
        // Outputs and deposed objects no longer in the state file go too: the deposed set is
        // the state's (journaled in this run), not added to.
        let names: Vec<&String> = state.outputs.keys().collect();
        tx.execute(
            "DELETE FROM resource_outputs WHERE workspace_id = ?1 AND module_path = ''
               AND output_name NOT IN (SELECT value FROM json_each(?2))",
            params![workspace_id, serde_json::to_string(&names)?],
        )?;
        tx.execute(
            "DELETE FROM pending_ops WHERE workspace_id = ?1 AND action = ?2",
            params![workspace_id, DEPOSED_ACTION],
        )?;
        let deposed = state.deposed_ops(workspace_id, run_id);
        for op in &deposed {
            insert_pending_op(&tx, &*crypto::seal_op(k, op)?)?;
        }
        // Rows no longer in the state file are removed.
        let stored: Vec<String> = tx
            .prepare("SELECT address FROM resources WHERE workspace_id = ?1")?
            .query_map(params![workspace_id], |r| r.get(0))?
            .collect::<Result<_, _>>()?;
        for address in stored.iter().filter(|a| !seen.contains(*a)) {
            super::models::fail_tfstate_row(address)?;
            tx.execute(
                "DELETE FROM resources WHERE workspace_id = ?1 AND address = ?2",
                params![workspace_id, address],
            )?;
            insert_history(&tx, workspace_id, address, "delete", None, run_id)?;
            end_crashed_ops(&tx, workspace_id, address, run_id)?;
            removed += 1;
        }
        bump_serial(&tx, workspace_id)?;
        adopt_lineage(&tx, workspace_id, &state, adopt)?;
        let seen: Vec<String> = seen.into_iter().collect();
        let written = written(&tx, workspace_id, &seen, k, &state, deposed)?;
        tx.commit()?;
        Ok(SyncResult {
            updated: added,
            added,
            removed,
            written,
        })
        })
        .await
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
        let (ws, source, version) = (
            workspace_id.to_string(),
            source.to_string(),
            version.to_string(),
        );
        self.call(move |conn| {
            conn.execute(
                "INSERT INTO providers (id, workspace_id, source, version)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(workspace_id, source) DO UPDATE SET version = excluded.version",
                params![id, ws, source, version],
            )?;
            Ok(id)
        })
        .await
    }

    async fn list_providers(&self, workspace_id: &str) -> Result<Vec<(String, String, String)>> {
        let ws = workspace_id.to_string();
        self.call(move |conn| {
            let mut stmt = conn.prepare(
                "SELECT id, source, version FROM providers WHERE workspace_id = ?1 ORDER BY source",
            )?;
            let rows = stmt
                .query_map(params![ws], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .await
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

    // ─── Encryption at rest ─────────────────────────────────────────────────

    fn key_cache(&self) -> &KeyCache {
        &self.keys
    }

    async fn encryption_keys(&self, workspace_id: &str) -> Result<Vec<KeyRow>> {
        let ws = workspace_id.to_string();
        self.call(move |conn| {
            let rows = conn
                .prepare(
                    "SELECT workspace_id, kid, wrapped_dek, key_provider, provider_meta, mode,
                        created_at, retired_at
                     FROM encryption_keys WHERE workspace_id = ?1 ORDER BY created_at, kid",
                )?
                .query_map(params![ws], |r| {
                    Ok(KeyRow {
                        workspace_id: r.get(0)?,
                        kid: r.get(1)?,
                        wrapped_dek: r.get(2)?,
                        key_provider: r.get(3)?,
                        provider_meta: r.get(4)?,
                        mode: r.get(5)?,
                        created_at: r.get(6)?,
                        retired_at: r.get(7)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok(rows)
        })
        .await
    }

    async fn workspace_has_state(&self, workspace_id: &str) -> Result<bool> {
        let ws = workspace_id.to_string();
        self.call(move |conn| {
            Ok(conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM resources WHERE workspace_id = ?1)
                     OR EXISTS (SELECT 1 FROM resource_outputs WHERE workspace_id = ?1)
                     OR EXISTS (SELECT 1 FROM pending_ops WHERE workspace_id = ?1)",
                params![ws],
                |r| r.get(0),
            )?)
        })
        .await
    }

    async fn holds_sealed_values(&self, workspace_id: &str) -> Result<bool> {
        let ws = workspace_id.to_string();
        self.call(move |conn| {
            Ok(conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM resources WHERE workspace_id = ?1
                        AND (attributes_json LIKE '%\"oxenc:1:%' OR CAST(private AS TEXT) LIKE 'oxenc:1:%'))
                     OR EXISTS (SELECT 1 FROM resource_history WHERE workspace_id = ?1
                        AND attributes_json LIKE '%\"oxenc:1:%')
                     OR EXISTS (SELECT 1 FROM pending_ops WHERE workspace_id = ?1
                        AND planned_json LIKE '\"oxenc:1:%')
                     OR EXISTS (SELECT 1 FROM resource_outputs WHERE workspace_id = ?1
                        AND output_value LIKE 'oxenc:1:%')",
                params![ws],
                |r| r.get(0),
            )?)
        })
        .await
    }

    async fn holds_values_sealed_with(&self, workspace_id: &str, kid: &str) -> Result<bool> {
        anyhow::ensure!(
            kid.chars().all(|c| c.is_ascii_alphanumeric() || c == '-'),
            "a key id oxid did not make: {kid:?}"
        );
        let (ws, plain) = (workspace_id.to_string(), format!("oxenc:1:{kid}:%"));
        let quoted = format!("%\"{}", plain);
        self.call(move |conn| {
            Ok(conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM resources WHERE workspace_id = ?1
                        AND (attributes_json LIKE ?3 OR CAST(private AS TEXT) LIKE ?2))
                     OR EXISTS (SELECT 1 FROM resource_history WHERE workspace_id = ?1
                        AND attributes_json LIKE ?3)
                     OR EXISTS (SELECT 1 FROM pending_ops WHERE workspace_id = ?1
                        AND planned_json LIKE '\"' || ?2)
                     OR EXISTS (SELECT 1 FROM resource_outputs WHERE workspace_id = ?1
                        AND output_value LIKE ?2)",
                params![ws, plain, quoted],
                |r| r.get(0),
            )?)
        })
        .await
    }

    async fn put_encryption_keys(&self, current: &KeyRow, retired: &[KeyRow]) -> Result<()> {
        self.writable()?;
        let (current, retired) = (current.clone(), retired.to_vec());
        self.call(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            for r in &retired {
                tx.execute(
                    "UPDATE encryption_keys SET wrapped_dek = ?1, key_provider = ?2,
                        provider_meta = ?3, retired_at = ?4
                     WHERE workspace_id = ?5 AND kid = ?6",
                    params![
                        r.wrapped_dek,
                        r.key_provider,
                        r.provider_meta,
                        r.retired_at,
                        r.workspace_id,
                        r.kid
                    ],
                )?;
            }
            tx.execute(
                "INSERT INTO encryption_keys (workspace_id, kid, wrapped_dek, key_provider,
                    provider_meta, mode, created_at, retired_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL)",
                params![
                    current.workspace_id,
                    current.kid,
                    current.wrapped_dek,
                    current.key_provider,
                    current.provider_meta,
                    current.mode,
                    current.created_at
                ],
            )
            .context("Failed to store the workspace's data key")?;
            tx.commit()?;
            Ok(())
        })
        .await
    }

    async fn update_encryption_keys(&self, rows: &[KeyRow]) -> Result<()> {
        self.writable()?;
        let rows = rows.to_vec();
        self.call(move |conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            for row in &rows {
                tx.execute(
                    "UPDATE encryption_keys SET wrapped_dek = ?1, key_provider = ?2, provider_meta = ?3
                     WHERE workspace_id = ?4 AND kid = ?5",
                    params![
                        row.wrapped_dek,
                        row.key_provider,
                        row.provider_meta,
                        row.workspace_id,
                        row.kid
                    ],
                )?;
            }
            tx.commit()?;
            Ok(())
        })
        .await
    }

    async fn delete_encryption_keys(&self, workspace_id: &str, kids: &[String]) -> Result<()> {
        self.writable()?;
        let (ws, kids) = (workspace_id.to_string(), kids.to_vec());
        self.call(move |conn| {
            for kid in &kids {
                conn.execute(
                    "DELETE FROM encryption_keys WHERE workspace_id = ?1 AND kid = ?2",
                    params![ws, kid],
                )?;
            }
            Ok(())
        })
        .await
    }

    async fn reseal_workspace(&self, workspace_id: &str, plan: &Reseal) -> Result<ResealReport> {
        self.writable()?;
        let mut report = ResealReport::default();
        let mut batch = 0;
        let dry_run = plan.dry_run;
        let plan = Arc::new(plan.clone());
        if !dry_run {
            // The plain copies the old pages held are overwritten, not only freed.
            self.call(|conn| Ok(conn.execute_batch("PRAGMA secure_delete = ON")?))
                .await?;
        }
        // Each table in batches of rows by id, one transaction each.
        for table in [
            "resources",
            "resource_history",
            "pending_ops",
            "resource_outputs",
        ] {
            let mut after = String::new();
            loop {
                // The connection is held for the batch only, not across the wait after it.
                let (ws, plan, done) = (workspace_id.to_string(), Arc::clone(&plan), report);
                let (last, done) = self
                    .call(move |conn| {
                        let mut done = done;
                        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
                        let last = reseal_batch(&tx, table, &ws, &after, &plan, &mut done)?;
                        if last.is_some() && !plan.dry_run {
                            // Under the key change's workspace lock, as PostgreSQL's
                            // `oxid_reseal`: a lease lost between batches writes nothing more.
                            let holder = super::lock::process_holder();
                            check_fence(&tx, holder, [(ws.as_str(), WORKSPACE_LOCK_ADDRESS)])?;
                            // No migration guard, as `oxid_reseal` has none (design 0010,
                            // 4.5): a reseal changes how values are sealed, not the values.
                            tx.commit()?;
                        }
                        Ok((last, done))
                    })
                    .await?;
                report = done;
                let Some(last) = last else {
                    break;
                };
                after = last;
                if !dry_run {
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
        self.call(|conn| {
            conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); VACUUM;")
                .context("Failed to compact the state database")?;
            let busy: i64 = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
            if busy != 0 {
                eprintln!(
                    "warning: another process has the state database open, so its write-ahead log \
                     (oxid.db-wal) may still hold old plain copies; run `oxid state encryption \
                     enable` again when nothing else uses it"
                );
            }
            Ok(busy == 0)
        })
        .await
    }
}

/// A [`BatchWrite`], owned: what a write sends to the connection's thread.
enum OwnedWrite {
    Change {
        workspace_id: String,
        address: String,
        run_id: Option<String>,
        write: OwnedRow,
        history_action: String,
        history_attributes: Option<String>,
        clears: OwnedClear,
        journal: Option<PendingOp>,
    },
    Journal(PendingOp),
}

/// [`RowWrite`], owned.
enum OwnedRow {
    Upsert(Box<ResourceState>, Option<i64>),
    Delete(i64),
    Keep,
}

/// [`JournalClear`], owned.
enum OwnedClear {
    Op(String),
    Address,
    Nothing,
}

impl OwnedWrite {
    fn all(writes: &[BatchWrite<'_>]) -> Vec<Self> {
        (writes.iter())
            .map(|w| match w {
                BatchWrite::Journal(op) => OwnedWrite::Journal((*op).clone()),
                BatchWrite::Change(c) => OwnedWrite::Change {
                    workspace_id: c.workspace_id.to_string(),
                    address: c.address.to_string(),
                    run_id: c.run_id.map(str::to_string),
                    write: match c.write {
                        RowWrite::Upsert(r, v) => OwnedRow::Upsert(Box::new(r.clone()), v),
                        RowWrite::Delete(v) => OwnedRow::Delete(v),
                        RowWrite::Keep => OwnedRow::Keep,
                    },
                    history_action: c.history_action.to_string(),
                    history_attributes: c.history_attributes.map(str::to_string),
                    clears: match c.clears {
                        JournalClear::Op(id) => OwnedClear::Op(id.to_string()),
                        JournalClear::Address => OwnedClear::Address,
                        JournalClear::Nothing => OwnedClear::Nothing,
                    },
                    journal: c.journal.cloned(),
                },
            })
            .collect()
    }

    fn borrow(&self) -> BatchWrite<'_> {
        match self {
            OwnedWrite::Journal(op) => BatchWrite::Journal(op),
            OwnedWrite::Change {
                workspace_id,
                address,
                run_id,
                write,
                history_action,
                history_attributes,
                clears,
                journal,
            } => BatchWrite::Change(ChangeCommit {
                workspace_id,
                address,
                run_id: run_id.as_deref(),
                write: match write {
                    OwnedRow::Upsert(r, v) => RowWrite::Upsert(r, *v),
                    OwnedRow::Delete(v) => RowWrite::Delete(*v),
                    OwnedRow::Keep => RowWrite::Keep,
                },
                history_action,
                history_attributes: history_attributes.as_deref(),
                clears: match clears {
                    OwnedClear::Op(id) => JournalClear::Op(id),
                    OwnedClear::Address => JournalClear::Address,
                    OwnedClear::Nothing => JournalClear::Nothing,
                },
                journal: journal.as_ref(),
            }),
        }
    }
}

fn output_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<OutputValue> {
    Ok(OutputValue {
        id: row.get(0)?,
        workspace_id: row.get(1)?,
        module_path: row.get(2)?,
        output_name: row.get(3)?,
        output_value: row.get(4)?,
        sensitive: row.get::<_, i32>(5)? != 0,
        decrypt_error: None,
        output_type: row.get(6)?,
    })
}

/// One batch of [`StateBackend::reseal_workspace`] in `table`: up to 500 rows of workspace `ws`
/// with an id above `after`, rewritten (unless a dry run). The last id, `None` when none is left.
fn reseal_batch(
    tx: &Connection,
    table: &str,
    ws: &str,
    after: &str,
    plan: &Reseal,
    report: &mut ResealReport,
) -> Result<Option<String>> {
    const BATCH: i64 = 500;
    let mut last = None;
    match table {
        "resources" => {
            type Row = (String, String, String, Option<Vec<u8>>, String);
            let rows: Vec<Row> = tx
                .prepare(
                    "SELECT id, address, attributes_json, private, sensitive_attrs FROM resources
                     WHERE workspace_id = ?1 AND id > ?2 ORDER BY id LIMIT ?3",
                )?
                .query_map(params![ws, after, BATCH], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
                })?
                .collect::<rusqlite::Result<_>>()?;
            for (id, address, attrs, private, stored) in rows {
                let marks = super::models::read_marks(&stored, &attrs);
                let mut dropped = false;
                let private = private.unwrap_or_default();
                let new = plan.resource(ws, &address, &attrs, &private, &marks, &mut dropped)?;
                if dropped {
                    report.dropped.push(address.clone());
                }
                if let Some((a, p)) = new {
                    report.rows += 1;
                    if !plan.dry_run {
                        tx.execute(
                            "UPDATE resources SET attributes_json = ?1, private = ?2 WHERE id = ?3",
                            params![a, private_param(&p), id],
                        )?;
                    }
                }
                last = Some(id);
            }
        }
        "resource_history" => {
            let rows: Vec<(String, String, String)> = tx
                .prepare(
                    "SELECT id, address, attributes_json FROM resource_history
                     WHERE workspace_id = ?1 AND id > ?2 AND attributes_json IS NOT NULL
                     ORDER BY id LIMIT ?3",
                )?
                .query_map(params![ws, after, BATCH], |r| {
                    Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                })?
                .collect::<rusqlite::Result<_>>()?;
            for (id, address, attrs) in rows {
                let mut dropped = false;
                if let Some(a) = plan.history(ws, &address, &attrs, &mut dropped)? {
                    report.rows += 1;
                    if !plan.dry_run {
                        tx.execute(
                            "UPDATE resource_history SET attributes_json = ?1 WHERE id = ?2",
                            params![a, id],
                        )?;
                    }
                }
                last = Some(id);
            }
        }
        "pending_ops" => {
            let ops: Vec<PendingOp> = tx
                .prepare(
                    "SELECT id, workspace_id, run_id, address, action, planned_json, created_at
                     FROM pending_ops WHERE workspace_id = ?1 AND id > ?2 ORDER BY id LIMIT ?3",
                )?
                .query_map(params![ws, after, BATCH], pending_op_from_row)?
                .collect::<rusqlite::Result<_>>()?;
            for op in ops {
                let mut dropped = false;
                if let Some(planned) = plan.op(&op, &mut dropped)? {
                    report.rows += 1;
                    if dropped {
                        report
                            .dropped
                            .push(format!("{} (pending operation)", op.address));
                    }
                    if !plan.dry_run {
                        tx.execute(
                            "UPDATE pending_ops SET planned_json = ?1 WHERE id = ?2",
                            params![planned, op.id],
                        )?;
                    }
                }
                last = Some(op.id);
            }
        }
        _ => {
            let outputs: Vec<OutputValue> = tx
                .prepare(
                    "SELECT id, workspace_id, module_path, output_name, output_value, sensitive,
                        output_type
                     FROM resource_outputs WHERE workspace_id = ?1 AND id > ?2 ORDER BY id LIMIT ?3",
                )?
                .query_map(params![ws, after, BATCH], |row| {
                    Ok(OutputValue {
                        id: row.get(0)?,
                        workspace_id: row.get(1)?,
                        module_path: row.get(2)?,
                        output_name: row.get(3)?,
                        output_value: row.get(4)?,
                        sensitive: row.get::<_, i32>(5)? != 0,
                        decrypt_error: None,
                        output_type: row.get(6)?,
                    })
                })?
                .collect::<rusqlite::Result<_>>()?;
            for o in outputs {
                let mut dropped = false;
                if let Some(v) = plan.output(&o, &mut dropped)? {
                    report.rows += 1;
                    if dropped {
                        report.dropped.push(format!("output {}", o.output_name));
                    }
                    // A dropped output is removed: the next apply writes it again.
                    if !plan.dry_run && dropped {
                        tx.execute("DELETE FROM resource_outputs WHERE id = ?1", params![o.id])?;
                    } else if !plan.dry_run {
                        tx.execute(
                            "UPDATE resource_outputs SET output_value = ?1 WHERE id = ?2",
                            params![v, o.id],
                        )?;
                    }
                }
                last = Some(o.id);
            }
        }
    }
    Ok(last)
}

/// A moved row's sealed values (and its history's), re-bound from `from` to `to`, in the move's
/// transaction: values are bound to their row's address (see `state::crypto`).
fn rebind_moved(
    tx: &Connection,
    k: Option<&crypto::WorkspaceKeys>,
    ws: &str,
    from: &str,
    to: &str,
) -> Result<()> {
    let (attrs, private, stored): (String, Option<Vec<u8>>, String) = tx.query_row(
        "SELECT attributes_json, private, sensitive_attrs FROM resources
         WHERE workspace_id = ?1 AND address = ?2",
        params![ws, to],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    let marks = super::models::read_marks(&stored, &attrs);
    let private = private.unwrap_or_default();
    if let Some((a, p)) = crypto::rebind_resource(k, ws, from, to, &attrs, &private, &marks)? {
        tx.execute(
            "UPDATE resources SET attributes_json = ?1, private = ?2
             WHERE workspace_id = ?3 AND address = ?4",
            params![a, private_param(&p), ws, to],
        )?;
    }
    let history: Vec<(String, String)> = tx
        .prepare(
            "SELECT id, attributes_json FROM resource_history
             WHERE workspace_id = ?1 AND address = ?2 AND attributes_json LIKE '%oxenc:1:%'",
        )?
        .query_map(params![ws, from], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?;
    for (id, attrs) in history {
        if let Some(a) = crypto::rebind_history(k, ws, from, to, &attrs)? {
            tx.execute(
                "UPDATE resource_history SET attributes_json = ?1 WHERE id = ?2",
                params![a, id],
            )?;
        }
    }
    Ok(())
}

// ─── Helper functions ───────────────────────────────────────────────────────

/// Whether `e` is SQLite's "database is locked": another process held the write lock past the
/// busy timeout. Worth retrying, as a lock another run holds is.
pub fn is_busy(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        matches!(
            c.downcast_ref::<rusqlite::Error>(),
            Some(rusqlite::Error::SqliteFailure(f, _))
                if matches!(f.code, rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
        )
    })
}

/// `oxid_redact(attrs, marks, source, source_marks)` on the query's copies:
/// [`crate::executor::engine::query_redacted`], so query and history mask the same values.
/// Fails closed: NULL when `attrs` is not a JSON object, or a marks argument is not an array
/// of strings (a NULL `source` has no secrets).
fn register_redact(db: &Connection) -> rusqlite::Result<()> {
    use rusqlite::functions::FunctionFlags;
    let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC;
    db.create_scalar_function("oxid_redact", 4, flags, |ctx| {
        let arg = |i| ctx.get::<Option<String>>(i);
        let (attrs, marks, source, source_marks) = (arg(0)?, arg(1)?, arg(2)?, arg(3)?);
        let json = |t: Option<String>| t.and_then(|t| serde_json::from_str(&t).ok());
        let list = |t: Option<String>| -> Option<Vec<String>> {
            json(t).and_then(|v| serde_json::from_value(v).ok())
        };
        let redacted = (|| {
            let marks = list(marks)?;
            let attrs: serde_json::Value = json(attrs)?;
            let (source, source_marks) = match source {
                None => (serde_json::Value::Null, Vec::new()),
                s => (json(s)?, list(source_marks)?),
            };
            crate::executor::engine::query_redacted(&attrs, &marks, &source, &source_marks)
                .ok()
                .flatten()
        })();
        Ok(redacted.map(|v| v.to_string()))
    })?;
    db.create_scalar_function("oxid_masks_copies", 1, flags, |ctx| {
        Ok(crate::executor::engine::masks_copies(
            ctx.get::<Option<String>>(0)?.as_deref(),
        ))
    })
}

/// What `oxid query` sees of the tables that hold secrets, run on its copies (see
/// `query_with_columns`), with [`register_redact`]: sensitive values (by `sensitive_attrs`, each
/// by its path), the values showing them, and sensitive outputs read `(sensitive value)`, and
/// dynamic values lose their type wrapper; provider private data and the journal's planned
/// objects read NULL. As `postgres::query_view_column`. History first: it reads the
/// resources' values.
const QUERY_REDACTIONS: &[(&str, &str)] = &[
    (
        // History is stored masked (0.5.0 on): rows marked so when written are shown as
        // stored, but for copies of the resource's sensitive values (rows written before
        // 0.11.1 kept them). Older rows, and rows of a run before 0.11.1 (or of no run) whose
        // resource is gone, are masked by the resource's marks (each whole top-level attribute
        // they point into: a mark's path may have moved since), or, once it is gone, show
        // nothing but `id`.
        "resource_history",
        "CREATE INDEX oxid_redact_lookup ON resources (workspace_id, address);
         UPDATE resource_history SET attributes_json = CASE
           WHEN stored_masked IS 1 AND EXISTS (SELECT 1 FROM resources r
                 WHERE r.workspace_id = resource_history.workspace_id
                   AND r.address = resource_history.address) THEN
             (SELECT oxid_redact(resource_history.attributes_json, '[]',
                 r.attributes_json, r.sensitive_attrs) FROM resources r
                 WHERE r.workspace_id = resource_history.workspace_id
                   AND r.address = resource_history.address)
           WHEN stored_masked IS 1 AND oxid_masks_copies((SELECT oxid_version FROM runs
                 WHERE runs.id = resource_history.run_id)) THEN
             oxid_redact(attributes_json, '[]', NULL, NULL)
           ELSE (SELECT oxid_redact(attributes_json, m, attributes_json, m) FROM (SELECT
             COALESCE((SELECT CASE WHEN json_type(r.sensitive_attrs) = 'array' THEN
                   (SELECT json_group_array(DISTINCT CASE WHEN instr(value, '[') > 0
                     THEN substr(value, 1, instr(value, '[') - 1) ELSE value END)
                    FROM json_each(r.sensitive_attrs)) END FROM resources r
                 WHERE r.workspace_id = resource_history.workspace_id
                   AND r.address = resource_history.address),
               CASE WHEN json_valid(attributes_json) THEN (SELECT json_group_array(key)
                 FROM json_each(attributes_json) WHERE key <> 'id') END) AS m))
           END;
         DROP INDEX oxid_redact_lookup;",
    ),
    (
        "resources",
        "UPDATE resources SET private = NULL, attributes_json = oxid_redact(attributes_json, \
         sensitive_attrs, attributes_json, sensitive_attrs)",
    ),
    ("pending_ops", "UPDATE pending_ops SET planned_json = NULL"),
    (
        "resource_outputs",
        "UPDATE resource_outputs SET output_value = '(sensitive value)' WHERE sensitive <> 0",
    ),
];

/// The other workspace (by name) that took lineage `?1`, as `refuse_lineage_taken` says.
const LINEAGE_TAKEN_SQL: &str = "
SELECT w.name FROM workspaces w
WHERE w.id <> ?2 AND EXISTS (
  SELECT 1 FROM runs r WHERE r.workspace_id = w.id
    AND json_extract(r.provenance_json, '$.state_source.lineage') = ?1
    AND (r.status = 'succeeded' OR (r.status = 'running' AND w.lineage = ?1)))
ORDER BY w.name LIMIT 1";

/// `deleted_by` for one address: the newest history row (by insertion), when it is a delete by
/// an apply that recorded a commit (a refresh finding an object gone is not a decision).
const DELETED_BY_SQL: &str = "
SELECT r.config_commit, r.config_dirty, r.config_tree, r.config_worktree, r.config_hash, r.id
FROM (SELECT action, run_id FROM resource_history WHERE workspace_id = ?1 AND address = ?2
      ORDER BY rowid DESC LIMIT 1) h
JOIN runs r ON r.id = h.run_id
WHERE h.action = 'delete' AND r.config_commit IS NOT NULL AND r.operation = 'apply'";

/// Whether `db` holds `table`.
fn has_table(db: &Connection, table: &str) -> rusqlite::Result<bool> {
    db.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        [table],
        |r| r.get(0),
    )
}

/// Copy `table` of `src` into `dst`: the same columns (untyped, so every value keeps its
/// type) and, with `rows`, its rows in rowid order. A table or column a newer oxid added is
/// copied empty: this one does not know what in it to redact (design 0010, 4.3).
// shortcut: copies whole tables into memory per query; for very large states, copy only the
// columns and rows a query needs.
fn copy_table(src: &Connection, dst: &Connection, table: &str, rows: bool) -> rusqlite::Result<()> {
    let quote = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
    let names: Vec<String> = src
        .prepare(&format!("SELECT * FROM main.{} LIMIT 0", quote(table)))?
        .column_names()
        .map(str::to_string)
        .collect();
    let read: Vec<String> = (names.iter())
        .map(|c| match migration::known_column(table, c) {
            true => quote(c),
            false => format!("NULL AS {}", quote(c)),
        })
        .collect();
    let mut select = src.prepare(&format!(
        "SELECT {} FROM main.{}",
        read.join(", "),
        quote(table)
    ))?;
    let rows = rows && migration::known_table(table);
    let columns: Vec<String> = names.iter().map(|c| quote(c)).collect();
    dst.execute_batch(&format!(
        "CREATE TABLE {} ({})",
        quote(table),
        columns.join(", ")
    ))?;
    if !rows {
        return Ok(());
    }
    let tx = dst.unchecked_transaction()?;
    {
        let placeholders = vec!["?"; columns.len()].join(", ");
        let mut insert = tx.prepare(&format!(
            "INSERT INTO {} VALUES ({placeholders})",
            quote(table)
        ))?;
        let mut rows = select.query([])?;
        while let Some(row) = rows.next()? {
            let values = (0..columns.len())
                .map(|i| row.get::<_, rusqlite::types::Value>(i))
                .collect::<rusqlite::Result<Vec<_>>>()?;
            insert.execute(rusqlite::params_from_iter(values))?;
        }
    }
    tx.commit()
}

fn query_read_only(conn: &Connection, sql: &str) -> Result<(Vec<String>, Vec<serde_json::Value>)> {
    use rusqlite::fallible_iterator::FallibleIterator;
    let mut batch = rusqlite::Batch::new(conn, sql);
    let Some(mut stmt) = batch.next()? else {
        anyhow::bail!("Empty query");
    };
    if batch.next()?.is_some() {
        anyhow::bail!("Only a single statement is allowed");
    }
    if !stmt.readonly() {
        anyhow::bail!("Only read-only queries are allowed");
    }
    let column_names =
        super::query::unique_column_names(stmt.column_names().map(|s| s.to_string()).collect());

    let rows = stmt.query_map([], |row| {
        let mut map = serde_json::Map::new();
        for (i, col_name) in column_names.iter().enumerate() {
            use rusqlite::types::ValueRef;
            let value = match row.get_ref(i)? {
                ValueRef::Null => serde_json::Value::Null,
                ValueRef::Integer(n) => serde_json::json!(n),
                ValueRef::Real(f) => serde_json::Number::from_f64(f)
                    .map(serde_json::Value::Number)
                    .unwrap_or_else(|| serde_json::Value::String(f.to_string())),
                ValueRef::Text(t) => {
                    let v = String::from_utf8_lossy(t);
                    // JSON text (attributes_json etc.) is shown as JSON
                    serde_json::from_str::<serde_json::Value>(&v)
                        .unwrap_or_else(|_| serde_json::Value::String(v.into_owned()))
                }
                // Blobs (e.g. `private`) as lowercase hex
                ValueRef::Blob(b) => serde_json::Value::String(hex::encode(b)),
            };
            map.insert(col_name.clone(), value);
        }
        Ok(serde_json::Value::Object(map))
    })?;

    // A row that fails to step (e.g. a function error) fails the query, not drops the row.
    let mut out = Vec::new();
    let mut budget = super::query::ResultBudget::default();
    for row in rows {
        let row = row?;
        budget.add(&row)?;
        out.push(row);
    }
    Ok((column_names, out))
}

/// What an import or sync of `state` wrote, in its transaction `tx`: the rows at `addresses` as
/// stored and opened, the state's root outputs and the `deposed` journal rows (design 0010, 7).
// shortcut: holds every row written in memory (a sync holds the whole state); stream them to the
// fidelity report if states of tens of thousands of rows make that too large.
fn written(
    tx: &Connection,
    workspace_id: &str,
    addresses: &[String],
    k: Option<&crypto::WorkspaceKeys>,
    state: &TfState,
    deposed: Vec<PendingOp>,
) -> Result<Written> {
    let mut rows: Vec<ResourceState> = tx
        .prepare(
            "SELECT id, workspace_id, module_path, resource_type, resource_name,
                resource_mode, provider_source, index_key, address, status,
                attributes_json, sensitive_attrs, schema_version, created_at, updated_at, version, private, skip_destroy,
             config_commit, config_dirty, config_tree, config_worktree, config_hash, config_run_id
             FROM resources WHERE workspace_id = ?1
               AND address IN (SELECT value FROM json_each(?2)) ORDER BY address",
        )?
        .query_map(params![workspace_id, serde_json::to_string(addresses)?], |row| {
            Ok(resource_from_row(row))
        })?
        .collect::<rusqlite::Result<_>>()?;
    for row in &mut rows {
        crypto::open_resource(k, row)?;
    }
    Ok(Written {
        rows,
        outputs: super::backend::written_outputs(workspace_id, state),
        deposed,
    })
}

fn resource_from_row(row: &rusqlite::Row<'_>) -> ResourceState {
    let sensitive_json: String = row.get(11).unwrap_or_default();
    let attributes_json: String = row.get(10).unwrap_or_default();
    let sensitive_attrs = super::models::read_marks(&sensitive_json, &attributes_json);

    ResourceState {
        id: row.get(0).unwrap_or_default(),
        workspace_id: row.get(1).unwrap_or_default(),
        module_path: row.get(2).unwrap_or_default(),
        resource_type: row.get(3).unwrap_or_default(),
        resource_name: row.get(4).unwrap_or_default(),
        resource_mode: row.get(5).unwrap_or_default(),
        provider_source: row.get(6).unwrap_or_default(),
        index_key: row.get(7).unwrap_or_default(),
        address: row.get(8).unwrap_or_default(),
        status: row.get(9).unwrap_or_default(),
        attributes_json,
        sensitive_attrs,
        schema_version: row.get(12).unwrap_or_default(),
        created_at: row.get(13).unwrap_or_default(),
        updated_at: row.get(14).unwrap_or_default(),
        version: row.get(15).unwrap_or_default(),
        private: row
            .get::<_, Option<Vec<u8>>>(16)
            .ok()
            .flatten()
            .unwrap_or_default(),
        skip_destroy: row.get(17).unwrap_or_default(),
        revision: Revision {
            commit: row.get(18).unwrap_or_default(),
            dirty: row.get(19).unwrap_or_default(),
            tree: row.get(20).unwrap_or_default(),
            worktree: row.get(21).unwrap_or_default(),
            config_hash: row.get(22).unwrap_or_default(),
            run_id: row.get(23).unwrap_or_default(),
        },
    }
}

/// Empty private data is stored as NULL.
fn private_param(private: &[u8]) -> Option<&[u8]> {
    (!private.is_empty()).then_some(private)
}

fn workspace_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Workspace> {
    Ok(Workspace {
        id: row.get(0)?,
        name: row.get(1)?,
        created_at: row.get(2)?,
        updated_at: row.get(3)?,
        lineage: row.get(4)?,
        serial: row.get(5)?,
        pin: row.get::<_, Option<String>>(6)?.map(|commit| Pin {
            commit,
            tree: row.get(7).unwrap_or_default(),
            advance: row.get(8).unwrap_or_default(),
        }),
    })
}

fn resource_count(conn: &Connection, workspace_id: &str) -> rusqlite::Result<i64> {
    conn.query_row(
        "SELECT COUNT(*) FROM resources WHERE workspace_id = ?1",
        params![workspace_id],
        |r| r.get(0),
    )
}

/// Refuse, in an import's or sync's transaction (BEGIN IMMEDIATE: one writer at a time, so two
/// imports of one state cannot both pass), a state whose lineage another workspace took: one
/// whose run imported it, or whose import of it committed while its run still runs.
fn refuse_lineage_taken(conn: &Connection, workspace_id: &str, state: &TfState) -> Result<()> {
    let Some(lineage) = state.lineage.as_deref().filter(|l| !l.is_empty()) else {
        return Ok(());
    };
    let other: Option<String> = conn
        .query_row(LINEAGE_TAKEN_SQL, params![lineage, workspace_id], |r| {
            r.get(0)
        })
        .optional()?;
    match other {
        Some(name) => Err(super::error::Refused::lineage_taken(lineage, &name)),
        None => Ok(()),
    }
}

/// After an import or sync (design 0008, 10.3): the workspace's serial is at least the
/// state's, and a workspace that was empty (`adopt`) takes the state's lineage, so `state
/// export` hands it back to Terraform without `-force`.
fn adopt_lineage(
    conn: &Connection,
    workspace_id: &str,
    state: &TfState,
    adopt: bool,
) -> rusqlite::Result<usize> {
    let lineage = state.lineage.as_deref().filter(|l| adopt && !l.is_empty());
    conn.execute(
        "UPDATE workspaces SET lineage = COALESCE(?1, lineage), serial = MAX(serial, ?2)
         WHERE id = ?3",
        params![lineage, state.serial.unwrap_or(0), workspace_id],
    )
}

fn bump_serial(conn: &Connection, workspace_id: &str) -> rusqlite::Result<usize> {
    conn.execute(
        "UPDATE workspaces SET serial = serial + 1 WHERE id = ?1",
        params![workspace_id],
    )
}

/// The checked insert/update of `upsert_resource_checked`, inside the caller's transaction.
fn upsert_checked(
    tx: &Connection,
    r: &ResourceState,
    expected_version: Option<i64>,
) -> Result<i64> {
    let sensitive_json = serde_json::to_string(&r.sensitive_attrs)?;
    let new_version: Option<i64> = match expected_version {
        None => tx
            .query_row(
                "INSERT INTO resources (id, workspace_id, module_path, resource_type, resource_name,
                    resource_mode, provider_source, index_key, address, status,
                    attributes_json, sensitive_attrs, schema_version, created_at, updated_at, version, private, skip_destroy,
                    config_commit, config_dirty, config_tree, config_worktree, config_hash, config_run_id)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, COALESCE((SELECT serial FROM workspaces WHERE id = ?2), 0) + 1, ?16, ?17,
                    ?18, ?19, ?20, ?21, ?22, ?23)
                 ON CONFLICT(workspace_id, address) DO NOTHING
                 RETURNING version",
                params![
                    r.id,
                    r.workspace_id,
                    r.module_path,
                    r.resource_type,
                    r.resource_name,
                    r.resource_mode,
                    r.provider_source,
                    r.index_key,
                    r.address,
                    r.status,
                    r.attributes_json,
                    sensitive_json,
                    r.schema_version,
                    r.created_at,
                    r.updated_at,
                    private_param(&r.private),
                    r.skip_destroy,
                    r.revision.commit,
                    r.revision.dirty,
                    r.revision.tree,
                    r.revision.worktree,
                    r.revision.config_hash,
                    r.revision.run_id,
                ],
                |row| row.get(0),
            )
            .optional()?,
        Some(v) => tx
            .query_row(
                "UPDATE resources SET status = ?1, attributes_json = ?2, sensitive_attrs = ?3,
                    schema_version = ?4, updated_at = ?5, version = version + 1, private = ?9,
                    skip_destroy = ?10, config_commit = ?11, config_dirty = ?12,
                    config_tree = ?13, config_worktree = ?14, config_hash = ?15,
                    config_run_id = ?16
                 WHERE workspace_id = ?6 AND address = ?7 AND version = ?8
                 RETURNING version",
                params![
                    r.status,
                    r.attributes_json,
                    sensitive_json,
                    r.schema_version,
                    r.updated_at,
                    r.workspace_id,
                    r.address,
                    v,
                    private_param(&r.private),
                    r.skip_destroy,
                    r.revision.commit,
                    r.revision.dirty,
                    r.revision.tree,
                    r.revision.worktree,
                    r.revision.config_hash,
                    r.revision.run_id,
                ],
                |row| row.get(0),
            )
            .optional()?,
    };
    let Some(version) = new_version else {
        let actual = resource_version(tx, &r.workspace_id, &r.address)?;
        return Err(StateError::StaleResource {
            address: r.address.clone(),
            expected: expected_version,
            actual,
        }
        .into());
    };
    bump_serial(tx, &r.workspace_id)?;
    Ok(version)
}

/// The checked delete of `delete_resource_checked`, inside the caller's transaction.
fn delete_checked(
    tx: &Connection,
    workspace_id: &str,
    address: &str,
    expected_version: i64,
) -> Result<()> {
    let n = tx.execute(
        "DELETE FROM resources WHERE workspace_id = ?1 AND address = ?2 AND version = ?3",
        params![workspace_id, address, expected_version],
    )?;
    if n == 0 {
        let actual = resource_version(tx, workspace_id, address)?;
        return Err(StateError::StaleResource {
            address: address.to_string(),
            expected: Some(expected_version),
            actual,
        }
        .into());
    }
    bump_serial(tx, workspace_id)?;
    Ok(())
}

/// `commit_change`'s writes, in the caller's transaction `tx`.
fn write_change(tx: &Connection, c: &ChangeCommit<'_>) -> Result<Option<i64>> {
    let version = match c.write {
        RowWrite::Upsert(r, expected) => Some(upsert_checked(tx, r, expected)?),
        RowWrite::Delete(expected) => {
            delete_checked(tx, c.workspace_id, c.address, expected)?;
            None
        }
        RowWrite::Keep => None,
    };
    insert_history(
        tx,
        c.workspace_id,
        c.address,
        c.history_action,
        c.history_attributes,
        c.run_id,
    )?;
    match c.clears {
        JournalClear::Op(id) => {
            tx.execute("DELETE FROM pending_ops WHERE id = ?1", params![id])?;
        }
        JournalClear::Address => {
            tx.execute(
                "DELETE FROM pending_ops WHERE workspace_id = ?1 AND address = ?2
                   AND action NOT IN ('deposed', 'replace-destroy')",
                params![c.workspace_id, c.address],
            )?;
        }
        JournalClear::Nothing => {}
    }
    end_crashed_ops(tx, c.workspace_id, c.address, c.run_id)?;
    if let Some(op) = c.journal {
        insert_pending_op(tx, op)?;
    }
    Ok(version)
}

/// The fence of every state write (see `StateBackend`), inside its `BEGIN IMMEDIATE`
/// transaction (which excludes every other writer until it commits): `holder` has an unexpired
/// lock on each target address, or on the workspace (`WORKSPACE_LOCK_ADDRESS` as a target needs
/// the workspace's).
fn check_fence<'a>(
    tx: &Connection,
    holder: &str,
    targets: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<()> {
    let now = SqliteBackend::now();
    let mut stmt = tx.prepare_cached(
        "SELECT 1 FROM resource_locks
         WHERE workspace_id = ?1 AND locked_by = ?2 AND resource_address IN (?3, ?4)
           AND (expires_at IS NULL OR expires_at >= ?5)",
    )?;
    for (ws, address) in targets {
        let params = params![ws, holder, address, WORKSPACE_LOCK_ADDRESS, now];
        if !stmt.exists(params)? {
            return Err(StateError::NotLocked {
                address: address.to_string(),
            }
            .into());
        }
    }
    Ok(())
}

/// The fence of a workspace-wide write (outputs): `holder` has some unexpired lock there.
fn check_workspace_fence(tx: &Connection, workspace_id: &str, holder: &str) -> Result<()> {
    let held = tx
        .prepare_cached(
            "SELECT 1 FROM resource_locks WHERE workspace_id = ?1 AND locked_by = ?2
               AND (expires_at IS NULL OR expires_at >= ?3)",
        )?
        .exists(params![workspace_id, holder, SqliteBackend::now()])?;
    if !held {
        return Err(StateError::NotLocked {
            address: "the workspace's outputs".to_string(),
        }
        .into());
    }
    Ok(())
}

/// The address is written under this run's lock: the updates and deletes runs that crashed
/// (and are known to be gone) left there are reconciled (#118; a commit's, a sync's and a
/// move's, as PostgreSQL's).
fn end_crashed_ops(
    tx: &Connection,
    workspace_id: &str,
    address: &str,
    run_id: Option<&str>,
) -> Result<()> {
    tx.execute(
        "DELETE FROM pending_ops WHERE workspace_id = ?1 AND address = ?2
           AND action IN ('update', 'delete') AND run_id IS NOT ?3
           AND EXISTS (SELECT 1 FROM runs x WHERE x.id = pending_ops.run_id
                       AND x.status = 'crashed' AND x.error_code IS NOT 'lease_expired')",
        params![workspace_id, address, run_id],
    )?;
    Ok(())
}

fn insert_history(
    conn: &Connection,
    workspace_id: &str,
    address: &str,
    action: &str,
    attributes_json: Option<&str>,
    run_id: Option<&str>,
) -> Result<()> {
    conn.execute(
        "INSERT INTO resource_history (id, workspace_id, address, action, attributes_json, run_id, captured_at, stored_masked)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 1)",
        params![
            uuid::Uuid::new_v4().to_string(),
            workspace_id,
            address,
            action,
            attributes_json,
            run_id,
            SqliteBackend::now()
        ],
    )?;
    Ok(())
}

fn insert_pending_op(conn: &Connection, op: &PendingOp) -> Result<()> {
    conn.execute(
        "INSERT INTO pending_ops (id, workspace_id, run_id, address, action, planned_json, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            op.id,
            op.workspace_id,
            op.run_id,
            op.address,
            op.action,
            op.planned_json,
            op.created_at
        ],
    )?;
    Ok(())
}

pub(super) fn pending_op_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<PendingOp> {
    Ok(PendingOp {
        id: r.get(0)?,
        workspace_id: r.get(1)?,
        run_id: r.get(2)?,
        address: r.get(3)?,
        action: r.get(4)?,
        planned_json: r.get(5)?,
        created_at: r.get(6)?,
    })
}

/// The one INSERT of a run row, and the only write of its provenance columns (design 0006,
/// 3.2). A run that is not `running` is recorded already completed; `refusal` is its error code
/// and message. The JSON columns hold compact JSON text; `db_user` stays NULL.
// The run row's fields.
#[allow(clippy::too_many_arguments)]
fn insert_run(
    conn: &Connection,
    // None: a new UUID
    id: Option<&str>,
    workspace_id: &str,
    operation: &str,
    status: &str,
    resources_planned: i32,
    refusal: Option<(&str, &str)>,
    p: &RunProvenance,
) -> rusqlite::Result<String> {
    let id = id.map_or_else(|| uuid::Uuid::new_v4().to_string(), str::to_string);
    let now = SqliteBackend::now();
    let json = |v: &Option<serde_json::Value>| v.as_ref().map(|v| v.to_string());
    conn.execute(
        "INSERT INTO runs (id, workspace_id, started_at, completed_at, status, operation,
            resources_planned, error_code, error_message, holder, agent_id,
            invocation_id, initiator_kind, actor, actor_source, os_user, hostname, agent,
            agent_session, ci_system, ci_run_url, vcs_commit, reason, plan_sha256, trace_id,
            oxid_version, provenance_json, cloud_identities, config_commit, config_dirty,
            config_tree, config_worktree, config_hash, allow_stale)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17,
            ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26, ?27, ?28, ?29, ?30, ?31, ?32, ?33, ?34)",
        params![
            id,
            workspace_id,
            now,
            (status != run_status::RUNNING).then_some(&now),
            status,
            operation,
            resources_planned,
            refusal.map(|r| r.0),
            refusal.map(|r| r.1),
            p.holder,
            p.agent_id,
            p.invocation_id,
            p.initiator_kind,
            p.actor,
            p.actor_source,
            p.os_user,
            p.hostname,
            p.agent,
            p.agent_session,
            p.ci_system,
            p.ci_run_url,
            p.vcs_commit,
            p.reason,
            p.plan_sha256,
            p.trace_id,
            p.oxid_version,
            json(&p.details),
            json(&p.cloud_identities),
            p.revision.commit,
            p.revision.dirty,
            p.revision.tree,
            p.revision.worktree,
            p.revision.config_hash,
            p.allow_stale,
        ],
    )?;
    Ok(id)
}

pub(super) const RUN_COLUMNS: &str =
    "id, workspace_id, started_at, completed_at, status, operation,
    resources_planned, resources_succeeded, resources_failed, error_message, holder, agent_id,
    error_code";

pub(super) fn run_from_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RunRecord> {
    Ok(RunRecord {
        id: row.get(0)?,
        workspace_id: row.get(1)?,
        started_at: row.get(2)?,
        completed_at: row.get(3)?,
        status: row.get(4)?,
        operation: row.get(5)?,
        resources_planned: row.get(6)?,
        resources_succeeded: row.get(7)?,
        resources_failed: row.get(8)?,
        error_message: row.get(9)?,
        holder: row.get(10)?,
        agent_id: row.get(11)?,
        error_code: row.get(12)?,
    })
}

fn resource_version(conn: &Connection, workspace_id: &str, address: &str) -> Result<Option<i64>> {
    Ok(conn
        .query_row(
            "SELECT version FROM resources WHERE workspace_id = ?1 AND address = ?2",
            params![workspace_id, address],
            |r| r.get(0),
        )
        .optional()?)
}
