//! Which root (repository and directory) a run came from, recorded in its provenance so that
//! one root's run does not write another root's workspace by mistake (design 0009, 5.1). An
//! accident guard, not a security control.

use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::Mutex;

/// The top-level `provenance_json` key holding a run's [`RootIdentity`].
pub const KEY: &str = "root_identity";

/// A root: its normalised repository (`url:<host>/<path>` or `commit:<sha>`) and its path
/// below the repository's top level (git's prefix without the trailing `/`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RootIdentity {
    pub repo: String,
    pub path: String,
}

/// How two identities compare; `Unknown` is treated as no recorded identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compared {
    Same,
    Differs,
    Unknown,
}

static CURRENT: Mutex<Option<RootIdentity>> = Mutex::new(None);

/// The identity of the root in `config_dir`, `None` outside git or when it cannot be told.
// shortcut: always `None` (interface commit); track X reads it from git.
pub async fn detect(config_dir: &Path) -> Option<RootIdentity> {
    let _ = config_dir;
    None
}

/// Set this process's identity (once per process at the start of a command; `None` stops
/// later runs of the process from recording one).
pub fn set_current(identity: Option<RootIdentity>) {
    *CURRENT.lock().unwrap_or_else(|p| p.into_inner()) = identity;
}

/// This process's identity: `None` until set, or when there is none.
pub fn current() -> Option<RootIdentity> {
    CURRENT.lock().unwrap_or_else(|p| p.into_inner()).clone()
}

/// The [`KEY`] entry of a run's provenance, when present and well formed.
pub fn from_provenance(provenance: &serde_json::Value) -> Option<RootIdentity> {
    serde_json::from_value(provenance.get(KEY)?.clone()).ok()
}

/// `Unknown` when the repositories are of different kinds (`url:` and `commit:`); `Differs`
/// when the repository differs or the path differs ignoring ASCII case; else `Same`.
pub fn compare(recorded: &RootIdentity, now: &RootIdentity) -> Compared {
    let kind = |repo: &str| repo.split_once(':').map(|(k, _)| k.to_string());
    if kind(&recorded.repo) != kind(&now.repo) {
        return Compared::Unknown;
    }
    if recorded.repo != now.repo || !recorded.path.eq_ignore_ascii_case(&now.path) {
        return Compared::Differs;
    }
    Compared::Same
}
