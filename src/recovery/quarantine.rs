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
/// `pending` is the workspace's journal rows other than deposed objects, `working_dir` where
/// a run leaves its errored file.
pub async fn refuse(
    backend: &dyn StateBackend,
    working_dir: &str,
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
    Err(error(&found, working_dir))
}

/// What resolves a create (or replace-create) at `address` whose id never came back, which
/// reconcile cannot read, as the plan's warning says; `errored` is its run's errored file, which
/// may hold the object. `None` for any other action: reconcile reads it back.
pub fn create_next_step(address: &str, action: &str, errored: Option<&str>) -> Option<String> {
    let a = address;
    let otherwise = format!(
        "if it exists, `oxid import resource {a} <id>`; if not, `oxid state pending reconcile \
         {a} -absent`"
    );
    match (action, errored) {
        ("create" | "replace-create", Some(f)) => Some(format!(
            "its run left {f}, which may hold the object: run `oxid state recover {f}` first"
        )),
        ("create", None) => Some(format!("its id never came back: {otherwise}")),
        ("replace-create", None) => Some(format!(
            "its replacement's id never came back: if the address is still in state \
             (create_before_destroy), remove the extra object by hand; otherwise, {otherwise}"
        )),
        _ => None,
    }
}

/// The `quarantined` refusal naming each of `found`.
fn error(found: &[Quarantine], working_dir: &str) -> anyhow::Error {
    let ops: Vec<String> = (found.iter())
        .map(|q| {
            let run = q.run_id.as_deref().unwrap_or("unknown");
            format!("{} ({}, run {run})", q.address, q.action)
        })
        .collect();
    let mut addresses: Vec<&str> = found.iter().map(|q| q.address.as_str()).collect();
    addresses.sort();
    addresses.dedup();
    let errored = |q: &Quarantine| {
        let f = std::path::Path::new(working_dir)
            .join(format!("errored-{}.json", q.run_id.as_deref()?));
        f.exists().then(|| f.display().to_string())
    };
    // A create's id never came back: reconcile cannot read it, so name what resolves it.
    let mut next: Vec<String> = Vec::new();
    let mut others: Vec<String> = Vec::new();
    for a in &addresses {
        let step = (found.iter().filter(|q| q.address == *a))
            .find_map(|q| create_next_step(a, &q.action, errored(q).as_deref()));
        match step {
            Some(step) => next.push(format!("{a}: {step}.")),
            None => others.push(format!("`oxid state pending reconcile {a}`")),
        }
    }
    if !others.is_empty() {
        next.push(format!(
            "Run {} to read it back and record what is true (`oxid state pending inspect` lists \
             them).",
            others.join(", ")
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
