//! Agent mode (design 0008, 9.1): `OXID_AGENT_ID`, or a detected agent runtime (the run's
//! recorded `agent`: `AI_AGENT`, `CLAUDECODE=1`, ...) unless `OXID_AGENT_DETECT=0`. Not a
//! security boundary: an agent that controls its environment can unset them.

/// Whether this run is in agent mode.
pub fn agent_mode() -> bool {
    if std::env::var("OXID_AGENT_ID").is_ok_and(|v| !v.is_empty()) {
        return true;
    }
    std::env::var("OXID_AGENT_DETECT").map_or(true, |v| v != "0")
        && crate::provenance::current().provenance.agent.is_some()
}

/// Refused with `approval_required` in agent mode: `what` is for a human to run (team-trust
/// T2: overrides of the stale-write guard and pin changes).
pub fn refuse_in_agent_mode(what: &str) -> anyhow::Result<()> {
    if !agent_mode() {
        return Ok(());
    }
    Err(crate::state::error::Refused::error(
        "approval_required",
        format!(
            "{what} is for a human to run: oxid is in agent mode (OXID_AGENT_ID or an agent \
             runtime was detected). Ask a human to run the same command."
        ),
    ))
}
