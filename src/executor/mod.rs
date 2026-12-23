pub mod builtin_provider;
pub mod engine;
pub mod ephemeral;
pub mod eval;
mod funcspec;
pub mod functions;
pub mod journal;
mod libyaml;
pub use crate::cty::number;
pub mod objchange;
pub mod output_parser;
pub mod parallel;
pub mod provider_functions;
pub mod provisioner;
mod regexp_classes;
pub mod retry;
mod ssh;
pub mod terraform;
pub mod unknown;

/// Debug builds only (the regression tests' binary): whether `OXID_TEST_FAULT`, a
/// comma-separated list of `kind:target`, asks for the fault `kind` at `target` (an address
/// or a resource type). Release builds never inject anything.
pub fn test_fault(kind: &str, target: &str) -> bool {
    #[cfg(debug_assertions)]
    if let Ok(faults) = std::env::var("OXID_TEST_FAULT") {
        return faults
            .split(',')
            .any(|f| f.split_once(':') == Some((kind, target)));
    }
    let _ = (kind, target);
    false
}
