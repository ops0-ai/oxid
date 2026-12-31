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

use anyhow::{Context, Result};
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
    /// An ephemeral value was removed from it (see `UnsavedObject::redact`): recover refuses it,
    /// so the journal row that records the object stays.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub redacted: bool,
    /// The configuration revision the object was written with (design 0008, 21.3).
    #[serde(default)]
    pub revision: crate::state::models::Revision,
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
                o.revision = r.revision.clone();
            }
            RowWrite::Delete(expected) => {
                o.write = "delete".into();
                o.expected_version = Some(expected);
            }
            RowWrite::Keep => o.write = "none".into(),
        }
        o
    }

    /// Every ephemeral value of the run in it replaced by [`EPHEMERAL_REMOVED`] (its private data
    /// dropped if it holds one). A redacted object is never written: `write` becomes `none`.
    fn redact(&mut self) {
        // Leaf by leaf (keys too), so the object stays whole for `oxid import`.
        fn json(v: &mut serde_json::Value) -> bool {
            match v {
                serde_json::Value::String(s) => match redacted(s) {
                    Some(r) => {
                        *s = r;
                        true
                    }
                    None => false,
                },
                serde_json::Value::Array(items) => items.iter_mut().fold(false, |h, x| json(x) | h),
                serde_json::Value::Object(m) => {
                    let mut hit = false;
                    for (k, mut x) in std::mem::take(m) {
                        hit |= json(&mut x);
                        let key = redacted(&k).inspect(|_| hit = true).unwrap_or(k);
                        m.insert(key, x);
                    }
                    hit
                }
                _ => false,
            }
        }
        let attributes = self.attributes.as_mut().is_some_and(json);
        let old = self.old_object.as_mut().is_some_and(json);
        let private = {
            use base64::Engine;
            let bytes = base64::engine::general_purpose::STANDARD.decode(&self.private);
            bytes.is_ok_and(|b| redacted(&String::from_utf8_lossy(&b)).is_some())
        };
        if private {
            self.private.clear();
        }
        if let Some(error) = redacted(&self.error) {
            self.error = error;
        }
        if attributes || old || private {
            self.write = "none".into();
            self.redacted = true;
            self.error = format!(
                "{}; it holds an ephemeral value, removed here, so `oxid state recover` does not \
                 write it: bring the object into state with `oxid import resource`",
                self.error
            );
        }
    }

    /// The row to write for an `upsert` (`None` otherwise).
    pub fn resource(&self, workspace_id: &str) -> Result<Option<ResourceState>> {
        use base64::Engine;
        if self.redacted {
            anyhow::bail!(
                "{}: not recovered: {} (its journal row stays, so plans keep reporting it)",
                self.address,
                self.error
            );
        }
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
        r.revision = self.revision.clone();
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

/// How long the PostgreSQL pool waits for a connection (`OXID_PG_ACQUIRE_TIMEOUT_SECS`, 30 s
/// when unset or invalid; also 30 s without PostgreSQL support).
pub fn acquire_wait() -> std::time::Duration {
    #[cfg(feature = "postgres")]
    if let Ok(wait) = crate::state::postgres::acquire_timeout(
        std::env::var(crate::state::postgres::ACQUIRE_TIMEOUT_ENV)
            .ok()
            .as_deref(),
    ) {
        return wait;
    }
    std::time::Duration::from_secs(30)
}

/// Client-side bound on one state write: a little over the PostgreSQL session's
/// `statement_timeout` (5 minutes), or the pool's wait for a connection and 30 s if that is
/// longer, so a database gone silent (a failover, a partition) does not hang the run until the
/// kernel gives up on the connection. Past it, whether the write was saved is unknown
/// ([`CommitUnknown`]).
fn write_deadline() -> std::time::Duration {
    let statement = std::time::Duration::from_secs(5 * 60 + 30);
    statement.max(acquire_wait() + std::time::Duration::from_secs(30))
}

/// Whether `e` says the state database cannot be reached (no connection, a broken one, no
/// answer in time), rather than refusing this write: the writes queued after it then fail at
/// once instead of each waiting for the same timeout.
fn unreachable(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        if c.is::<std::io::Error>() || c.is::<tokio::time::error::Elapsed>() {
            return true;
        }
        #[cfg(feature = "postgres")]
        if let Some(e) = c.downcast_ref::<sqlx::Error>() {
            return matches!(
                e,
                sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed
            );
        }
        false
    })
}

/// Set once a state write found the database unreachable (see [`unreachable`]).
static DOWN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

fn note_down() {
    DOWN.store(true, std::sync::atomic::Ordering::SeqCst);
}

/// Whether this run's state writes found the database unreachable: later calls (the lock
/// release, the run's record) then wait only briefly.
pub fn database_down() -> bool {
    DOWN.load(std::sync::atomic::Ordering::SeqCst)
}

/// `write` bounded by [`write_deadline`].
async fn bounded<T>(write: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    match tokio::time::timeout(write_deadline(), write).await {
        Ok(saved) => saved,
        Err(elapsed) => Err(anyhow::Error::new(elapsed)
            .context(CommitUnknown)
            .context("the state database did not answer in time")),
    }
}

/// Receives a run's [`StateFailure`] each time a write leaves an object unsaved (see
/// [`set_errored_sink`]).
pub type ErroredSink = Box<dyn Fn(&StateFailure) + Send + Sync>;

static ERRORED_SINK: Mutex<Option<ErroredSink>> = Mutex::new(None);

/// Have every object a state write leaves unsaved handed to `sink` at once, with all those
/// so far (the CLI writes the errored file there, so it exists however the run ends); `None`
/// stops it.
pub fn set_errored_sink(sink: Option<ErroredSink>) {
    *ERRORED_SINK.lock().unwrap_or_else(|p| p.into_inner()) = sink;
}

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
    /// `<kind>:<history action>:<address>` names only the write with that history action (the
    /// second write of a create with provisioners is `untaint`).
    fn faulted(&self, kind: &str) -> bool {
        matches!(self, Queued::Change { address, history_action, .. }
            if super::test_fault(kind, address)
                || super::test_fault(kind, &format!("{history_action}:{address}")))
    }
}

type Reply = tokio::sync::oneshot::Sender<Result<Option<i64>>>;

/// The writer task: saves what is queued, up to [`MAX_BATCH`] at a time, and answers each
/// write only after it committed. Ends when every [`StateWriter`] clone is gone.
async fn save_queued(
    backend: Arc<dyn StateBackend>,
    ws_id: String,
    run_id: Option<String>,
    fence: &'static str,
    mut queue: tokio::sync::mpsc::UnboundedReceiver<(Queued, Reply)>,
) {
    let run_id = run_id.as_deref();
    // Set once a write found the database unreachable: every later one fails at once with it.
    let mut down: Option<String> = None;
    let not_tried =
        |down: &str| anyhow::anyhow!("not saved: the state database is unreachable ({down})");
    while let Some(first) = queue.recv().await {
        let mut batch = vec![first];
        while batch.len() < MAX_BATCH {
            match queue.try_recv() {
                Ok(next) => batch.push(next),
                Err(_) => break,
            }
        }
        if let Some(down) = &down {
            for (_, reply) in batch {
                let _ = reply.send(Err(not_tried(down)));
            }
            continue;
        }
        let fault = |kind| batch.iter().any(|(q, _)| q.faulted(kind));
        if batch.len() > 1 && !fault("fail-save") {
            let writes: Vec<BatchWrite<'_>> =
                batch.iter().map(|(q, _)| q.write(&ws_id, run_id)).collect();
            let committed = match bounded(backend.commit_batch(&writes, fence)).await {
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
                    if unreachable(&e) {
                        down = Some(format!("{e:#}"));
                        note_down();
                    }
                    for (_, reply) in batch {
                        let _ = reply.send(Err(anyhow::anyhow!("{e:#}")));
                    }
                    continue;
                }
                // Not one by one either: each would wait for the same timeout.
                Err(e) if unreachable(&e) => {
                    drop(writes);
                    for (_, reply) in batch {
                        let _ = reply.send(Err(anyhow::anyhow!("{e:#}")));
                    }
                    down = Some(format!("{e:#}"));
                    note_down();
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
            if let Some(down) = &down {
                let _ = reply.send(Err(not_tried(down)));
                continue;
            }
            let saved = match q.write(&ws_id, run_id) {
                _ if q.faulted("fail-save") => Err(anyhow::anyhow!("injected state write failure")),
                BatchWrite::Change(c) => match bounded(backend.commit_change(&c, fence)).await {
                    Ok(_) if q.faulted("fail-commit") => Err(anyhow::Error::new(CommitUnknown)),
                    saved => saved,
                },
                // A batch of one: fenced like the rest.
                w @ BatchWrite::Journal(_) => {
                    bounded(backend.commit_batch(std::slice::from_ref(&w), fence))
                        .await
                        .map(|_| None)
                }
            };
            if let Err(e) = &saved {
                if unreachable(e) {
                    down = Some(format!("{e:#}"));
                    note_down();
                }
            }
            let _ = reply.send(saved);
        }
    }
}

/// Values shorter than this are not scanned for (design 0007, 4.1): `true` or a short number
/// would trip on unrelated text; the sink checks cover them.
const MIN_SCANNED: usize = 8;

/// What the scan looks for (see [`scan_for`]): each value as shown and JSON-escaped, longest
/// first (so one that holds a shorter one is replaced whole).
static SCANNED: std::sync::RwLock<Vec<String>> = std::sync::RwLock::new(Vec::new());

/// Set what the scan looks for in this run: the values given to the root module's ephemeral
/// variables (`values`: the run's variable values), the secrets no state or plan may hold,
/// found also inside other strings (`"prefix-${var.e}"`). Not every value marked ephemeral on
/// the way: a stored value passed into an ephemeral child variable (`password_wo =
/// random_password.p.result`) is ephemeral there and stored where it comes from, so scanning
/// for it would refuse that row. A declared default is configuration text, which plan files
/// and plan JSON hold as OpenTofu's do: not scanned for either. Values shorter than 8 bytes are
/// left to the sink checks.
// shortcut: a value derived from an ephemeral variable that does not contain it (`upper()`,
// `base64encode()`) is caught by the sink checks only; scan for those too if a sink is missed.
pub fn scan_for(
    workspace: &crate::config::types::WorkspaceConfig,
    values: &HashMap<String, crate::cty::Value>,
) {
    let mut given = Vec::new();
    for v in workspace
        .variables
        .iter()
        .filter(|v| v.ephemeral && v.from_input)
    {
        if let Some(value) = values.get(&v.name) {
            super::eval::value_string_leaves(value, &mut given);
        }
    }
    if let Ok(mut all) = SCANNED.write() {
        *all = scan_forms(given);
    }
}

/// Each of `values` long enough as shown and JSON-escaped, longest first.
fn scan_forms(values: Vec<String>) -> Vec<String> {
    let mut forms: Vec<String> = (values.into_iter())
        .filter(|v| v.len() >= MIN_SCANNED)
        .flat_map(|v| {
            let escaped = serde_json::to_string(&v).unwrap_or_default();
            [escaped[1..escaped.len() - 1].to_string(), v]
        })
        .collect();
    forms.sort_by_key(|f| std::cmp::Reverse(f.len()));
    forms.dedup();
    forms
}

/// Whether the scan looks for anything this run (most runs: no).
pub(crate) fn scanning() -> bool {
    SCANNED.read().is_ok_and(|s| !s.is_empty())
}

/// See [`SCANNED`].
pub(crate) fn scanned() -> Vec<String> {
    SCANNED.read().map(|s| s.clone()).unwrap_or_default()
}

/// What replaces an ephemeral value in an object that could not be saved.
pub const EPHEMERAL_REMOVED: &str = "(ephemeral value removed)";

/// `text` with every ephemeral value of the run replaced by [`EPHEMERAL_REMOVED`]; `None`
/// when it holds none.
fn redacted(text: &str) -> Option<String> {
    let mut out = text.to_string();
    for form in scanned() {
        out = out.replace(&form, EPHEMERAL_REMOVED);
    }
    (out != text).then_some(out)
}

/// Fail when `text` (state, a plan file, an output) holds an ephemeral value this run noted,
/// as shown or JSON-escaped: the backstop of the sink checks. The error names no value.
pub fn assert_no_ephemeral_bytes(text: &str) -> Result<()> {
    let forms = scanned();
    if !forms.iter().any(|f| text.contains(f.as_str())) {
        return Ok(());
    }
    // The attribute that holds it, when `text` is JSON (a state, a plan's object).
    let at = (serde_json::from_str::<serde_json::Value>(text).ok())
        .and_then(|v| holding_path(&v, &forms))
        .filter(|p| !p.is_empty())
        .map(|p| format!(" (at `{p}`)"))
        .unwrap_or_default();
    anyhow::bail!(
        "an ephemeral value would be written to state or a plan{at} (an internal error, or a \
         provider returning it): nothing was written"
    )
}

/// [`assert_no_ephemeral_bytes`] of `v`'s JSON.
pub fn assert_no_ephemeral_json(v: &serde_json::Value) -> Result<()> {
    match !scanning() {
        true => Ok(()),
        false => assert_no_ephemeral_bytes(&v.to_string()),
    }
}

/// The path (`.tags["Name"]`, `[0]`) of a part of `v` whose text holds one of `forms`.
fn holding_path(v: &serde_json::Value, forms: &[String]) -> Option<String> {
    use serde_json::Value as Json;
    match v {
        Json::Object(m) => m.iter().find_map(|(k, x)| {
            let step = match k.chars().all(|c| c.is_alphanumeric() || c == '_') {
                true => format!(".{k}"),
                false => format!("[{}]", Json::from(k.as_str())),
            };
            let held = forms.iter().any(|f| k.contains(f.as_str()));
            (if held {
                Some(String::new())
            } else {
                holding_path(x, forms)
            })
            .map(|rest| format!("{step}{rest}"))
        }),
        Json::Array(items) => (items.iter().enumerate())
            .find_map(|(i, x)| holding_path(x, forms).map(|rest| format!("[{i}]{rest}"))),
        Json::String(s) => forms
            .iter()
            .any(|f| s.contains(f.as_str()))
            .then(String::new),
        _ => None,
    }
}

/// Debug builds: the fault `<kind>:<address>` kills this process here (`SIGKILL`), as a crash
/// or `kill -9` would.
pub(crate) fn kill_fault(kind: &str, address: &str) {
    #[cfg(all(debug_assertions, unix))]
    if super::test_fault(kind, address) {
        // SAFETY: signals this process.
        unsafe { libc::kill(libc::getpid(), libc::SIGKILL) };
        // Another thread may take the signal, and this one go on to save the outcome
        // before it lands: wait for it here.
        loop {
            std::thread::sleep(std::time::Duration::from_secs(1));
        }
    }
    let _ = (kind, address);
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
    /// Starts the writer task, so it must be called within a Tokio runtime. Its writes are
    /// fenced by this process's locks (see `StateBackend`): once the run's lock on an address
    /// is gone, nothing more is written there, and its journal writes fail, so no new
    /// operation is sent.
    pub fn new(backend: Arc<dyn StateBackend>, ws_id: &str, run_id: Option<&str>) -> Self {
        let (queue, queued) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(save_queued(
            Arc::clone(&backend),
            ws_id.to_string(),
            run_id.map(str::to_string),
            crate::state::lock::process_holder(),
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

    /// The run its writes belong to.
    pub fn run_id(&self) -> Option<&str> {
        self.run_id.as_deref()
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
        let mut f = std::mem::take(&mut *self.failure.lock().unwrap_or_else(|p| p.into_inner()));
        // Redacted objects last: recover stops at one, after saving the others.
        f.unsaved.sort_by_key(|o| o.redacted);
        f
    }

    /// A state write failed: nothing new starts, and `unsaved` is kept for the errored file.
    pub fn failed(&self, error: &anyhow::Error, unsaved: Option<UnsavedObject>) {
        crate::state::lock::request_stop();
        let mut f = self.failure.lock().unwrap_or_else(|p| p.into_inner());
        f.error.get_or_insert_with(|| format!("{error:#}"));
        let more = unsaved.is_some();
        f.unsaved.extend(unsaved);
        // Under the lock, so the last write has every object.
        if let (true, Some(sink)) = (
            more,
            &*ERRORED_SINK.lock().unwrap_or_else(|p| p.into_inner()),
        ) {
            sink(&f);
        }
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
        // What the provider returned is saved whatever its bytes: refusing it here, after the
        // provider made the object, would leave the object out of state. Ephemeral values are
        // kept out by their marks before the provider is called, as OpenTofu keeps them out.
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
                // An errored file holds no ephemeral value either.
                unsaved.redact();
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
            // Not scanned: the old object was in state already (no new data).
            self.backend
                .record_resource_history(
                    &self.ws_id,
                    address,
                    "deposed",
                    Some(history_attributes),
                    self.run_id.as_deref(),
                    crate::state::lock::process_holder(),
                )
                .await
        };
        saved.map_err(|e| {
            let mut unsaved = UnsavedObject {
                address: address.to_string(),
                write: "none".into(),
                action: "deposed".into(),
                old_object: Some(old.clone()),
                error: format!("{e:#}"),
                ..Default::default()
            };
            unsaved.redact();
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
        if let Err(e) = (self
            .backend
            .remove_pending_op(&id, crate::state::lock::process_holder()))
        .await
        {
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
        // After an interrupt (or lost locks, or a failed state write) nothing new is sent, also
        // by a node that started before it: checked before the journal, so nothing is left.
        if crate::state::lock::stop_requested() {
            return Err(anyhow::Error::new(crate::state::lock::Interrupted)
                .context(format!("{address}: not sent: the run is stopping")));
        }
        let journaled = self.ops().get(address).is_some_and(|(_, a, _)| a == action);
        // The journal holds the object: nothing is sent if a new one (a create's planned object)
        // holds an ephemeral value. A stored object (an update's, a delete's) is not new data.
        if let Some(o) = object.filter(|_| matches!(action, "create" | "replace-create")) {
            assert_no_ephemeral_json(o)
                .with_context(|| format!("{address}: refused before the provider was called"))?;
        }
        if !journaled {
            let pending = self.pending_op(address, action, object);
            if let Err(e) = self.save(Queued::Journal(pending.clone())).await {
                self.failed(&e, None);
                // Its COMMIT may have landed anyway (`CommitUnknown`): nothing was sent, so
                // the row would only block the next apply. Best effort.
                let cleared = self
                    .backend
                    .remove_pending_op(&pending.id, crate::state::lock::process_holder());
                if let Err(clear) = cleared.await {
                    tracing::warn!(address, error = %format!("{clear:#}"), "Failed to clear the intent journal");
                }
                return Err(e.context(format!(
                    "{address}: saving the intent journal failed (nothing was sent to the provider); no new operations start"
                )));
            }
            self.ops()
                .insert(address.to_string(), (pending.id, pending.action, None));
        }
        // Journaled, not yet sent (design 0010, 18.1 M5.2).
        kill_fault("kill-before-apply", address);
        let result = op.await;
        if result.is_ok() {
            kill_fault("kill-after-apply", address);
        }
        if let Err(e) = &result {
            // A failed replace-destroy keeps its row: the old object still exists and is in
            // no state row.
            // A create cut short by Stop (a cancelled context) may have made an object it did
            // not return: its row stays, so `state pending inspect` and the next plan name it.
            let cut_short =
                matches!(action, "create" | "replace-create") && crate::state::lock::stop_sent();
            let answered = e.downcast_ref::<ApplyFailed>().is_some_and(|f| {
                (f.new_state.is_none() && action != "replace-destroy" && !cut_short)
                    || action == "delete"
            });
            if answered {
                self.forget(address).await;
            }
        }
        result
    }
}
