//! Quarantine (design 0010, 10.2; ADR 0002.5): an address is quarantined while it has a
//! non-deposed journal row of a run that is not alive, and every change there is refused
//! (`quarantined`) until `oxid state pending reconcile`.

use anyhow::Result;

use crate::state::backend::StateBackend;
use crate::state::models::{run_status, PendingOp, RunRecord, DEPOSED_ACTION};

/// A quarantined address, and the journal row and run that put it there.
#[derive(Debug, Clone)]
pub struct Quarantine {
    pub address: String,
    pub action: String,
    pub run_id: Option<String>,
}

/// Whether run `r` may still have operations in flight: marked `running`, or crashed because its
/// locks expired (`lease_expired`: its process may only have been asleep or stopped).
pub fn may_be_in_flight(r: &RunRecord) -> bool {
    r.status == run_status::RUNNING
        || (r.status == run_status::CRASHED && r.error_code.as_deref() == Some("lease_expired"))
}

/// The addresses of `pending` (the workspace's journal rows) quarantined by their `runs`: each
/// row that is not a deposed object and whose run is not alive (crashed, failed, finished
/// without saving it, or gone from `runs`). Rows of a run that may still be in flight
/// ([`may_be_in_flight`]) are not: `refuse_in_flight` refuses changes there, naming `oxid state
/// unlock --run`.
pub fn quarantined(pending: &[PendingOp], runs: &[RunRecord]) -> Vec<Quarantine> {
    let alive = |id: &str| runs.iter().any(|r| r.id == id && may_be_in_flight(r));
    pending
        .iter()
        .filter(|p| p.action != DEPOSED_ACTION)
        .filter(|p| !p.run_id.as_deref().is_some_and(alive))
        .map(|p| Quarantine {
            address: p.address.clone(),
            action: p.action.clone(),
            run_id: p.run_id.clone(),
        })
        .collect()
}

/// Refuse (`quarantined`) a plan that changes any of `changing` while it is quarantined;
/// `pending` is the workspace's journal rows other than deposed objects.
pub async fn refuse(
    backend: &dyn StateBackend,
    workspace_id: &str,
    pending: &[PendingOp],
    changing: &[&str],
) -> Result<()> {
    let touched: Vec<PendingOp> = (pending.iter())
        .filter(|p| changing.contains(&p.address.as_str()))
        .cloned()
        .collect();
    if touched.is_empty() {
        return Ok(());
    }
    let mut ids: Vec<String> = touched.iter().filter_map(|p| p.run_id.clone()).collect();
    ids.sort();
    ids.dedup();
    let runs = backend.get_runs(workspace_id, &ids).await?;
    let found = quarantined(&touched, &runs);
    if found.is_empty() {
        return Ok(());
    }
    Err(error(&found))
}

/// The `quarantined` refusal naming each of `found`.
fn error(found: &[Quarantine]) -> anyhow::Error {
    let ops: Vec<String> = (found.iter())
        .map(|q| {
            let run = q.run_id.as_deref().unwrap_or("unknown");
            format!("{} ({}, run {run})", q.address, q.action)
        })
        .collect();
    let mut addresses: Vec<&str> = found.iter().map(|q| q.address.as_str()).collect();
    addresses.sort();
    addresses.dedup();
    // A create's id never came back: reconcile cannot read it, so name what resolves it.
    let created = |a: &&str| {
        found
            .iter()
            .any(|q| q.address == *a && q.action == "create")
    };
    let (creates, others): (Vec<&str>, Vec<&str>) = addresses.iter().copied().partition(created);
    let mut next: Vec<String> = (creates.iter())
        .map(|a| {
            format!(
                "{a} was being created and its id never came back: if it exists, `oxid import \
                 resource {a} <id>`; if not, `oxid state pending reconcile {a} -absent`."
            )
        })
        .collect();
    if !others.is_empty() {
        let reconcile: Vec<String> = (others.iter())
            .map(|a| format!("`oxid state pending reconcile {a}`"))
            .collect();
        next.push(format!(
            "Run {} to read it back and record what is true (`oxid state pending inspect` lists \
             them).",
            reconcile.join(", ")
        ));
    }
    let details: Vec<serde_json::Value> = (found.iter())
        .map(|q| serde_json::json!({"address": q.address, "action": q.action, "run_id": q.run_id}))
        .collect();
    crate::state::error::Refused::with_details(
        "quarantined",
        format!(
            "Refusing to change {}: an earlier run started a provider operation there and never \
             saved its outcome, so whether the object exists or what it holds is unknown: {}. \
             {} Nothing was changed.",
            addresses.join(", "),
            ops.join(", "),
            next.join(" ")
        ),
        serde_json::json!({ "quarantined": details }),
    )
}
