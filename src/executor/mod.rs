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
pub mod preflight;
pub mod provider_functions;
pub mod provisioner;
mod regexp_classes;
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

/// Debug builds only: `OXID_TEST_FAULT=kill-at:<operation>:<step>` ends this process here at
/// once, as `kill -9` would (tests/crash_points_test.rs). `operation` is the run's operation (or
/// the key change, the migration); `step` names the commit boundary just passed.
pub fn kill_at(operation: &str, step: &str) {
    #[cfg(debug_assertions)]
    if test_fault("kill-at", &format!("{operation}:{step}")) {
        eprintln!("killed at {operation}:{step} (OXID_TEST_FAULT)");
        #[cfg(unix)]
        loop {
            // SAFETY: signals this process. Another thread may take the signal: wait for it.
            unsafe { libc::kill(libc::getpid(), libc::SIGKILL) };
            std::thread::sleep(std::time::Duration::from_secs(1));
        }
        // No destructor runs and nothing is flushed, as with TerminateProcess.
        #[cfg(not(unix))]
        std::process::abort();
    }
    let _ = (operation, step);
}
