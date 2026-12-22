//! Agent mode (design 0008, 9.1): `OXID_AGENT_ID`, or a detected agent runtime unless
//! `OXID_AGENT_DETECT=0`. Track E builds detection and the guardrails.

/// Whether this run is in agent mode: never, until track E builds detection.
pub fn agent_mode() -> bool {
    false
}
