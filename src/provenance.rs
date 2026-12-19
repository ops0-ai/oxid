//! Run provenance: who or what started this process, and the cloud identities its providers
//! were configured with (design 0006, sections 4 and 5).
//!
//! Interface stubs: every function returns empty values until capture is built.

use std::sync::{LazyLock, OnceLock};

use crate::state::models::{PlanMaker, RunProvenance};

/// Facts from the OS, passed in so `capture` stays pure.
#[derive(Debug, Clone, Default)]
pub struct OsFacts {
    pub uid: Option<u32>,
    pub hostname: Option<String>,
    pub tty: bool,
}

/// The result of capture. `warnings` are printed once a subscriber is installed.
#[derive(Debug, Clone, Default)]
pub struct Captured {
    pub provenance: RunProvenance,
    pub warnings: Vec<String>,
}

static CAPTURED: OnceLock<Captured> = OnceLock::new();
static EMPTY: LazyLock<Captured> = LazyLock::new(Captured::default);

/// Capture provenance from `env` (a variable lookup), `os` and the `--reason` flag. Pure, and
/// never fails.
pub fn capture(
    _env: impl Fn(&str) -> Option<String>,
    _os: OsFacts,
    _reason: Option<&str>,
) -> Captured {
    Captured::default()
}

/// Capture once from the process; later calls return the first capture.
pub fn init(reason: Option<&str>) -> &'static Captured {
    CAPTURED.get_or_init(|| capture(|k| std::env::var(k).ok(), OsFacts::default(), reason))
}

/// This process's capture, or an empty one before `init` (which this never calls, so a later
/// `init` still takes `--reason`).
pub fn current() -> &'static Captured {
    CAPTURED.get().unwrap_or(&EMPTY)
}

/// This process's invocation id.
pub fn invocation_id() -> &'static str {
    current().provenance.invocation_id.as_deref().unwrap_or("")
}

/// Record the identity a provider instance is configured with, from its evaluated
/// configuration.
pub fn record_cloud(_instance: &str, _source: &str, _config: &serde_json::Value) {}

/// The cloud identities recorded so far.
pub fn cloud_identities() -> Option<serde_json::Value> {
    None
}

/// A provider's environment changes, from the variable lookup `get`: the variables to set,
/// and the names to remove.
pub fn child_env(_get: impl Fn(&str) -> Option<String>) -> (Vec<(String, String)>, Vec<String>) {
    (Vec::new(), Vec::new())
}

/// A plan file's `made_by`, with every field sanitized.
pub fn sanitize_plan_maker(_maker: PlanMaker) -> PlanMaker {
    PlanMaker::default()
}
