//! How apply and destroy save what providers do: each create, update or delete is journaled
//! (`pending_ops`) before the provider is asked, and its outcome saved with the resource row
//! and history in one transaction that clears the journal. A save that fails stops the run
//! (no new operations start) and keeps the object for `.oxid/errored-<run_id>.json`.
//!
//! Journal rows and outcomes go through one writer task that saves what is queued together
//! in one transaction (group commit): a caller hears back only once its write committed.
//! When a batch fails before its COMMIT (nothing of it saved), its writes are saved one at a
//! time, so the one that fails is known and every other one still saves. When its COMMIT
//! fails, whether it saved is unknown: every write of it fails, without a replay.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use anyhow::Result;
use serde::{Deserialize, Serialize};

use crate::provider::protocol::{ApplyFailed, ApplyResult};
use crate::state::backend::StateBackend;
use crate::state::error::CommitUnknown;
use crate::state::models::{
    BatchWrite, ChangeCommit, JournalClear, PendingOp, ResourceState, RowWrite,
};

/// Version of the errored-objects file format ([`ErroredFile`]).
pub const ERRORED_FORMAT_VERSION: u32 = 1;

/// `.oxid/errored-<run_id>.json`: the objects a run changed but could not save. Written
/// owner-only; `oxid state recover <file>` saves them.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErroredFile {
    pub format_version: u32,
    pub oxid_version: String,
    pub run_id: Option<String>,
    pub workspace: String,
    pub workspace_id: String,
    /// The first state write that failed.
    pub error: String,
    pub objects: Vec<UnsavedObject>,
}

/// An object a provider created, changed or deleted whose state could not be saved.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UnsavedObject {
    pub address: String,
    /// `upsert`: the object exists and its row is to be written as below; `delete`: it is
    /// gone and its row is to be removed; `none`: the row stays as it is.
    pub write: String,
    /// The history action (`create`, `update`, `replace-create`, `delete`, ...).
    pub action: String,
    #[serde(default)]
    pub resource_type: String,
    #[serde(default)]
    pub resource_name: String,
    #[serde(default)]
    pub provider_source: String,
    #[serde(default)]
    pub index_key: Option<String>,
    /// `created` or `tainted`.
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub attributes: Option<serde_json::Value>,
    #[serde(default)]
    pub sensitive_attrs: Vec<String>,
    #[serde(default)]
    pub schema_version: Option<i32>,
    /// Provider private data, base64.
    #[serde(default)]
    pub private: String,
    #[serde(default)]
    pub skip_destroy: bool,
    /// The row version the write was checked against (`None`: the address had no row).
    /// `oxid state recover` writes only over that version.
    #[serde(default)]
    pub expected_version: Option<i64>,
    /// A create_before_destroy replacement's old object, still to be destroyed: recover
    /// journals it (`replace-destroy`) so the next run reports it.
    #[serde(default)]
    pub old_object: Option<serde_json::Value>,
    /// Why it was not saved.
    pub error: String,
}

impl UnsavedObject {
    fn new(change: &ChangeCommit<'_>, error: &anyhow::Error) -> Self {
        use base64::Engine;
        let mut o = UnsavedObject {
            address: change.address.to_string(),
            action: change.history_action.to_string(),
            error: format!("{error:#}"),
            ..Default::default()
        };
        match change.write {
            RowWrite::Upsert(r, expected) => {
                o.write = "upsert".into();
                o.expected_version = expected;
                o.resource_type = r.resource_type.clone();
                o.resource_name = r.resource_name.clone();
                o.provider_source = r.provider_source.clone();
                o.index_key = r.index_key.clone();
                o.status = r.status.clone();
                o.attributes = serde_json::from_str(&r.attributes_json).ok();
                o.sensitive_attrs = r.sensitive_attrs.clone();
                o.schema_version = r.schema_version;
                o.private = base64::engine::general_purpose::STANDARD.encode(&r.private);
                o.skip_destroy = r.skip_destroy;
            }
            RowWrite::Delete(expected) => {
                o.write = "delete".into();
                o.expected_version = Some(expected);
            }
            RowWrite::Keep => o.write = "none".into(),
        }
        o
    }

    /// The row to write for an `upsert` (`None` otherwise).
    pub fn resource(&self, workspace_id: &str) -> Result<Option<ResourceState>> {
        use base64::Engine;
        if self.write != "upsert" {
            return Ok(None);
        }
        let mut r = ResourceState::new(
            workspace_id,
            &self.resource_type,
            &self.resource_name,
            &self.address,
        );
        r.provider_source = self.provider_source.clone();
        r.index_key = self.index_key.clone();
        r.status = self.status.clone();
        r.attributes_json = serde_json::to_string(
            self.attributes
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("{}: no attributes", self.address))?,
        )?;
        r.sensitive_attrs = self.sensitive_attrs.clone();
        r.schema_version = self.schema_version;
        r.private = base64::engine::general_purpose::STANDARD.decode(&self.private)?;
        r.skip_destroy = self.skip_destroy;
        Ok(Some(r))
    }
}

/// The first failed state write of a run and the objects left unsaved.
#[derive(Debug, Default)]
pub struct StateFailure {
    pub error: Option<String>,
    pub unsaved: Vec<UnsavedObject>,
}

/// Most writes saved in one transaction.
const MAX_BATCH: usize = 256;

/// A state write queued for the writer task: a journal row, or an outcome
/// ([`ChangeCommit`], owned).
enum Queued {
    Journal(PendingOp),
    Change {
        address: String,
        row: QueuedRow,
        history_action: String,
        history_attributes: Option<String>,
        /// The journal row it ends.
        clears: Option<String>,
        journal: Option<PendingOp>,
    },
}

/// [`RowWrite`], owned.
enum QueuedRow {
    Upsert(Box<ResourceState>, Option<i64>),
    Delete(i64),
    Keep,
}

impl Queued {
    fn write<'a>(&'a self, ws_id: &'a str, run_id: Option<&'a str>) -> BatchWrite<'a> {
        match self {
            Queued::Journal(op) => BatchWrite::Journal(op),
            Queued::Change {
                address,
                row,
                history_action,
                history_attributes,
                clears,
                journal,
            } => BatchWrite::Change(ChangeCommit {
                workspace_id: ws_id,
                address,
                run_id,
                write: match row {
                    QueuedRow::Upsert(r, v) => RowWrite::Upsert(r, *v),
                    QueuedRow::Delete(v) => RowWrite::Delete(*v),
                    QueuedRow::Keep => RowWrite::Keep,
                },
                history_action,
                history_attributes: history_attributes.as_deref(),
                clears: match clears {
                    Some(id) => JournalClear::Op(id),
                    None => JournalClear::Nothing,
                },
                journal: journal.as_ref(),
            }),
        }
    }

    /// `OXID_TEST_FAULT=<kind>:<address>` for this outcome: `fail-save`, the database
    /// refuses it; `fail-commit`, it is saved but its COMMIT reports a failure.
    fn faulted(&self, kind: &str) -> bool {
        matches!(self, Queued::Change { address, .. } if super::test_fault(kind, address))
    }
}

type Reply = tokio::sync::oneshot::Sender<Result<Option<i64>>>;

/// The writer task: saves what is queued, up to [`MAX_BATCH`] at a time, and answers each
/// write only after it committed. Ends when every [`StateWriter`] clone is gone.
async fn save_queued(
    backend: Arc<dyn StateBackend>,
    ws_id: String,
    run_id: Option<String>,
    fence: Option<&'static str>,
    mut queue: tokio::sync::mpsc::UnboundedReceiver<(Queued, Reply)>,
) {
    let run_id = run_id.as_deref();
    while let Some(first) = queue.recv().await {
        let mut batch = vec![first];
        while batch.len() < MAX_BATCH {
            match queue.try_recv() {
                Ok(next) => batch.push(next),
                Err(_) => break,
            }
        }
        let fault = |kind| batch.iter().any(|(q, _)| q.faulted(kind));
        if batch.len() > 1 && !fault("fail-save") {
            let writes: Vec<BatchWrite<'_>> =
                batch.iter().map(|(q, _)| q.write(&ws_id, run_id)).collect();
            let committed = match backend.commit_batch(&writes, fence).await {
                Ok(_) if fault("fail-commit") => Err(anyhow::Error::new(CommitUnknown)),
                committed => committed,
            };
            match committed {
                Ok(versions) => {
                    drop(writes);
                    for ((_, reply), v) in batch.into_iter().zip(versions) {
                        let _ = reply.send(Ok(v));
                    }
                    continue;
                }
                // The batch may have been saved: replaying would duplicate it or find it
                // stale, so every write of it fails (fatal; objects go to the errored file).
                Err(e) if e.downcast_ref::<CommitUnknown>().is_some() => {
                    drop(writes);
                    for (_, reply) in batch {
                        let _ = reply.send(Err(anyhow::anyhow!("{e:#}")));
                    }
                    continue;
                }
                Err(e) => tracing::debug!(
                    error = %format!("{e:#}"),
                    writes = writes.len(),
                    "Batched state write failed; saving its writes one at a time"
                ),
            }
        }
        // One at a time: a failure is that write's own, and the others still save.
        for (q, reply) in batch {
            let saved = match q.write(&ws_id, run_id) {
                _ if q.faulted("fail-save") => Err(anyhow::anyhow!("injected state write failure")),
                BatchWrite::Change(c) => match backend.commit_change(&c, fence).await {
                    Ok(_) if q.faulted("fail-commit") => Err(anyhow::Error::new(CommitUnknown)),
                    saved => saved,
                },
                // A batch of one: fenced like the rest.
                w @ BatchWrite::Journal(_) => backend
                    .commit_batch(std::slice::from_ref(&w), fence)
                    .await
                    .map(|_| None),
            };
            let _ = reply.send(saved);
        }
    }
}

/// Fail when `text` (state, a plan file, an output) holds an ephemeral value this run noted,
/// as shown or JSON-escaped: the backstop of the sink checks. No values are noted yet, so it
/// finds nothing.
pub fn assert_no_ephemeral_bytes(text: &str) -> Result<()> {
    let _ = text;
    Ok(())
}

/// An open journal row: (id, action, old object of a `replace-destroy`).
type OpenOp = (String, String, Option<serde_json::Value>);

/// Saves a run's provider operations (see the module docs). Cheap to clone.
#[derive(Clone)]
pub struct StateWriter {
    backend: Arc<dyn StateBackend>,
    ws_id: String,
    run_id: Option<String>,
    failure: Arc<Mutex<StateFailure>>,
    /// This run's open journal row per address: (id, action, and a `replace-destroy`'s old
    /// object, for the errored file if a later keep-open write fails).
    ops: Arc<Mutex<HashMap<String, OpenOp>>>,
    /// To the writer task ([`save_queued`]).
    queue: tokio::sync::mpsc::UnboundedSender<(Queued, Reply)>,
}

impl StateWriter {
    /// Starts the writer task, so it must be called within a Tokio runtime. A run's writes
    /// (`run_id` given) are fenced by this process's locks (see `StateBackend::commit_change`):
    /// once the run's lock on an address is gone, nothing more is written there, and its
    /// journal writes fail, so no new operation is sent.
    pub fn new(backend: Arc<dyn StateBackend>, ws_id: &str, run_id: Option<&str>) -> Self {
        let (queue, queued) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(save_queued(
            Arc::clone(&backend),
            ws_id.to_string(),
            run_id.map(str::to_string),
            run_id.map(|_| crate::state::lock::process_holder()),
            queued,
        ));
        Self {
            backend,
            ws_id: ws_id.to_string(),
            run_id: run_id.map(str::to_string),
            failure: Arc::default(),
            ops: Arc::default(),
            queue,
        }
    }

    /// Queue a write for the writer task and wait until it committed (or failed).
    async fn save(&self, write: Queued) -> Result<Option<i64>> {
        let (reply, saved) = tokio::sync::oneshot::channel();
        let stopped = || anyhow::anyhow!("the state writer stopped");
        self.queue.send((write, reply)).map_err(|_| stopped())?;
        saved.await.map_err(|_| stopped())?
    }

    /// The failure so far (empty if every write succeeded).
    pub fn take_failure(&self) -> StateFailure {
        std::mem::take(&mut *self.failure.lock().unwrap_or_else(|p| p.into_inner()))
    }

    /// A state write failed: nothing new starts, and `unsaved` is kept for the errored file.
    pub fn failed(&self, error: &anyhow::Error, unsaved: Option<UnsavedObject>) {
        crate::state::lock::request_stop();
        let mut f = self.failure.lock().unwrap_or_else(|p| p.into_inner());
        f.error.get_or_insert_with(|| format!("{error:#}"));
        f.unsaved.extend(unsaved);
    }

    fn ops(&self) -> std::sync::MutexGuard<'_, HashMap<String, OpenOp>> {
        self.ops.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn pending_op(
        &self,
        address: &str,
        action: &str,
        object: Option<&serde_json::Value>,
    ) -> PendingOp {
        PendingOp {
            id: uuid::Uuid::new_v4().to_string(),
            workspace_id: self.ws_id.clone(),
            run_id: self.run_id.clone(),
            address: address.to_string(),
            action: action.to_string(),
            planned_json: object.map(|o| o.to_string()),
            created_at: chrono::Utc::now().to_rfc3339(),
        }
    }

    /// Save an operation's outcome (see [`ChangeCommit`]), ending this run's journal row for
    /// the address. With `then_destroy`, the old object of a create_before_destroy
    /// replacement is journaled (`replace-destroy`) in the same transaction, so it is never
    /// unrecorded. On failure the run stops and the object is kept for the errored file.
    pub async fn commit(
        &self,
        address: &str,
        write: RowWrite<'_>,
        history_action: &str,
        history_attributes: Option<&str>,
        then_destroy: Option<&serde_json::Value>,
    ) -> Result<Option<i64>> {
        self.commit_row(
            address,
            write,
            history_action,
            history_attributes,
            then_destroy,
            false,
        )
        .await
    }

    /// As [`StateWriter::commit`] without `then_destroy`, but the address's open journal row
    /// (and this writer's record of it) is left as it is: the second write of a create whose
    /// first commit opened a create_before_destroy's `replace-destroy` op.
    pub async fn commit_keep_open(
        &self,
        address: &str,
        write: RowWrite<'_>,
        history_action: &str,
        history_attributes: Option<&str>,
    ) -> Result<Option<i64>> {
        self.commit_row(
            address,
            write,
            history_action,
            history_attributes,
            None,
            true,
        )
        .await
    }

    async fn commit_row(
        &self,
        address: &str,
        write: RowWrite<'_>,
        history_action: &str,
        history_attributes: Option<&str>,
        then_destroy: Option<&serde_json::Value>,
        keep_open: bool,
    ) -> Result<Option<i64>> {
        let open = match keep_open {
            true => None,
            false => self.ops().get(address).cloned(),
        };
        let next = then_destroy.map(|old| self.pending_op(address, "replace-destroy", Some(old)));
        let change = ChangeCommit {
            workspace_id: &self.ws_id,
            address,
            run_id: self.run_id.as_deref(),
            write,
            history_action,
            history_attributes,
            clears: match open {
                Some((ref id, ..)) => JournalClear::Op(id),
                None => JournalClear::Nothing,
            },
            journal: next.as_ref(),
        };
        let queued = Queued::Change {
            address: address.to_string(),
            row: match write {
                RowWrite::Upsert(r, v) => QueuedRow::Upsert(Box::new(r.clone()), v),
                RowWrite::Delete(v) => QueuedRow::Delete(v),
                RowWrite::Keep => QueuedRow::Keep,
            },
            history_action: history_action.to_string(),
            history_attributes: history_attributes.map(str::to_string),
            clears: open.as_ref().map(|(id, ..)| id.clone()),
            journal: next.clone(),
        };
        match self.save(queued).await {
            Ok(v) => {
                let mut ops = self.ops();
                match next {
                    Some(op) => {
                        let old = then_destroy.cloned();
                        ops.insert(address.to_string(), (op.id, op.action, old))
                    }
                    None if keep_open => None,
                    None => ops.remove(address),
                };
                Ok(v)
            }
            Err(e) => {
                let mut unsaved = UnsavedObject::new(&change, &e);
                // A keep-open write's old object is still to be destroyed: kept for recover,
                // which journals it again.
                unsaved.old_object = match keep_open {
                    true => self.ops().get(address).and_then(|(.., old)| old.clone()),
                    false => then_destroy.cloned(),
                };
                self.failed(&e, Some(unsaved));
                Err(e.context(format!(
                    "{address}: saving the new state failed; no new operations start"
                )))
            }
        }
    }

    /// Record in history (`deposed`) a create_before_destroy replacement's old object, which
    /// still exists and no row tracks. A failure is fatal like any state write: the object goes
    /// to the errored file (where recover journals it).
    pub async fn record_deposed(
        &self,
        address: &str,
        old: &serde_json::Value,
        history_attributes: &str,
    ) -> Result<()> {
        let saved = if super::test_fault("fail-history", address) {
            Err(anyhow::anyhow!("injected history write failure"))
        } else {
            self.backend
                .record_resource_history(
                    &self.ws_id,
                    address,
                    "deposed",
                    Some(history_attributes),
                    self.run_id.as_deref(),
                )
                .await
        };
        saved.map_err(|e| {
            let unsaved = UnsavedObject {
                address: address.to_string(),
                write: "none".into(),
                action: "deposed".into(),
                old_object: Some(old.clone()),
                error: format!("{e:#}"),
                ..Default::default()
            };
            self.failed(&e, Some(unsaved));
            e.context(format!(
                "{address}: recording the old object in history failed; no new operations start"
            ))
        })
    }

    /// The provider answered and nothing is left to record: end this run's journal row.
    pub async fn forget(&self, address: &str) {
        let Some((id, ..)) = self.ops().remove(address) else {
            return;
        };
        if let Err(e) = self.backend.remove_pending_op(&id).await {
            tracing::warn!(address, error = %format!("{e:#}"), "Failed to clear the intent journal");
        }
    }

    /// Run the provider apply `op` (a `create`, `update`, `replace-create`, `delete`, or
    /// `replace-destroy` of a create_before_destroy replacement's old object, `object`),
    /// journaled first (a `replace-destroy` already is, by the replacement's commit). When the
    /// provider answers with an error that leaves nothing to record (a create with no object,
    /// a delete whose object stays in state), the journal row goes.
    pub async fn provider_apply(
        &self,
        address: &str,
        action: &str,
        object: Option<&serde_json::Value>,
        op: impl std::future::Future<Output = Result<ApplyResult>>,
    ) -> Result<ApplyResult> {
        let journaled = self.ops().get(address).is_some_and(|(_, a, _)| a == action);
        if !journaled {
            let pending = self.pending_op(address, action, object);
            if let Err(e) = self.save(Queued::Journal(pending.clone())).await {
                self.failed(&e, None);
                // Its COMMIT may have landed anyway (`CommitUnknown`): nothing was sent, so
                // the row would only block the next apply. Best effort.
                if let Err(clear) = self.backend.remove_pending_op(&pending.id).await {
                    tracing::warn!(address, error = %format!("{clear:#}"), "Failed to clear the intent journal");
                }
                return Err(e.context(format!(
                    "{address}: saving the intent journal failed (nothing was sent to the provider); no new operations start"
                )));
            }
            self.ops()
                .insert(address.to_string(), (pending.id, pending.action, None));
        }
        let result = op.await;
        #[cfg(all(debug_assertions, unix))]
        if result.is_ok() && super::test_fault("kill-after-apply", address) {
            // SAFETY: signals this process.
            unsafe { libc::kill(libc::getpid(), libc::SIGKILL) };
            // Another thread may take the signal, and this one go on to save the outcome
            // before it lands: wait for it here.
            loop {
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
        }
        if let Err(e) = &result {
            // A failed replace-destroy keeps its row: the old object still exists and is in
            // no state row.
            let answered = e.downcast_ref::<ApplyFailed>().is_some_and(|f| {
                (f.new_state.is_none() && action != "replace-destroy") || action == "delete"
            });
            if answered {
                self.forget(address).await;
            }
        }
        result
    }
}
