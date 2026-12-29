//! Quarantine (design 0010, 10.2; ADR 0002.5): an address is quarantined while it has a
//! non-deposed journal row of a run that is not alive, and every change there is refused
//! (`quarantined`) until `oxid state pending reconcile`. Filled in by track C.

use anyhow::Result;

use crate::state::backend::StateBackend;
use crate::state::models::{PendingOp, RunRecord};

/// A quarantined address, and the journal row and run that put it there.
#[derive(Debug, Clone)]
pub struct Quarantine {
    pub address: String,
    pub action: String,
    pub run_id: Option<String>,
}

/// The addresses of `pending` (the workspace's journal rows) quarantined by their `runs`.
pub fn quarantined(_pending: &[PendingOp], _runs: &[RunRecord]) -> Vec<Quarantine> {
    Vec::new()
}

/// Refuse (`quarantined`) a plan that changes any of `changing` while it is quarantined;
/// `pending` is the workspace's journal rows other than deposed objects.
pub async fn refuse(
    _backend: &dyn StateBackend,
    _workspace_id: &str,
    _pending: &[PendingOp],
    _changing: &[&str],
) -> Result<()> {
    Ok(())
}
