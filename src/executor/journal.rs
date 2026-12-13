//! How apply and destroy save what providers do: each create or delete is journaled
//! (`pending_ops`) before the provider is asked, and its outcome saved with the resource row
//! and history in one transaction that clears the journal. A save that fails stops the run
//! (no new operations start) and keeps the object for `.oxid/errored-<run_id>.json`.

use std::sync::{Arc, Mutex};

use anyhow::Result;
use serde::{Deserialize, Serialize};

use crate::provider::protocol::{ApplyFailed, ApplyResult};
use crate::state::backend::StateBackend;
use crate::state::models::{ChangeCommit, PendingOp, ResourceState, RowWrite};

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
    /// The row version the write was checked against (`None`: the address had no row).
    /// `oxid state recover` writes only over that version.
    #[serde(default)]
    pub expected_version: Option<i64>,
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
        Ok(Some(r))
    }
}

/// The first failed state write of a run and the objects left unsaved.
#[derive(Debug, Default)]
pub struct StateFailure {
    pub error: Option<String>,
    pub unsaved: Vec<UnsavedObject>,
}

/// Saves a run's provider operations (see the module docs). Cheap to clone.
#[derive(Clone)]
pub struct StateWriter {
    backend: Arc<dyn StateBackend>,
    ws_id: String,
    run_id: Option<String>,
    failure: Arc<Mutex<StateFailure>>,
}

impl StateWriter {
    pub fn new(backend: Arc<dyn StateBackend>, ws_id: &str, run_id: Option<&str>) -> Self {
        Self {
            backend,
            ws_id: ws_id.to_string(),
            run_id: run_id.map(str::to_string),
            failure: Arc::default(),
        }
    }

    pub fn backend(&self) -> &dyn StateBackend {
        &*self.backend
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

    /// Save an operation's outcome (see [`ChangeCommit`]). On failure the run stops and the
    /// object is kept for the errored file.
    pub async fn commit(
        &self,
        address: &str,
        write: RowWrite<'_>,
        history_action: &str,
        history_attributes: Option<&str>,
    ) -> Result<Option<i64>> {
        let change = ChangeCommit {
            workspace_id: &self.ws_id,
            address,
            run_id: self.run_id.as_deref(),
            write,
            history_action,
            history_attributes,
        };
        let saved = if super::test_fault("fail-save", address) {
            Err(anyhow::anyhow!("injected state write failure"))
        } else {
            self.backend.commit_change(&change).await
        };
        saved.map_err(|e| {
            self.failed(&e, Some(UnsavedObject::new(&change, &e)));
            e.context(format!(
                "{address}: saving the new state failed; no new operations start"
            ))
        })
    }

    /// Run the provider apply `op` (a `create`, `replace-create`, `delete`, or `replace-destroy`
    /// of a create_before_destroy replacement's old object, `object`),
    /// journaled first. When the provider answers with an error and no object to save (or
    /// to a delete), the journal row goes: the outcome is known.
    pub async fn provider_apply(
        &self,
        address: &str,
        action: &str,
        object: Option<&serde_json::Value>,
        op: impl std::future::Future<Output = Result<ApplyResult>>,
    ) -> Result<ApplyResult> {
        let pending = PendingOp {
            id: uuid::Uuid::new_v4().to_string(),
            workspace_id: self.ws_id.clone(),
            run_id: self.run_id.clone(),
            address: address.to_string(),
            action: action.to_string(),
            planned_json: object.map(|o| o.to_string()),
            created_at: chrono::Utc::now().to_rfc3339(),
        };
        if let Err(e) = self.backend.add_pending_op(&pending).await {
            self.failed(&e, None);
            return Err(e.context(format!(
                "{address}: saving the intent journal failed (nothing was sent to the provider); no new operations start"
            )));
        }
        let result = op.await;
        #[cfg(all(debug_assertions, unix))]
        if result.is_ok() && super::test_fault("kill-after-apply", address) {
            // SAFETY: signals this process.
            unsafe { libc::kill(libc::getpid(), libc::SIGKILL) };
        }
        if let Err(e) = &result {
            let answered = e.downcast_ref::<ApplyFailed>().is_some_and(|f| {
                f.new_state.is_none() || action.ends_with("destroy") || action == "delete"
            });
            if answered {
                if let Err(e) = self.backend.clear_pending_ops(&self.ws_id, address).await {
                    tracing::warn!(address, error = %format!("{e:#}"), "Failed to clear the intent journal");
                }
            }
        }
        result
    }
}
