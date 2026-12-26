//! What plan or apply would refuse, found from the parsed configuration alone, for
//! `oxid validate` (design 0009, section 8).

use crate::config::types::WorkspaceConfig;

/// One construct a later plan or apply refuses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LazyRefusal {
    pub address: String,
    pub summary: String,
    pub detail: String,
    /// `"plan"` or `"apply"`.
    pub when: &'static str,
}

/// Every construct of `workspace` (through the module tree) that plan or apply would refuse.
// shortcut: finds nothing (interface commit); track X fills the list of design 0009, section 8.
pub fn lazy_refusals(workspace: &WorkspaceConfig) -> Vec<LazyRefusal> {
    let _ = workspace;
    Vec::new()
}
