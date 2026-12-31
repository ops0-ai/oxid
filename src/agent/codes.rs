//! The stable error codes (design 0004 section 3.3, with design 0007 section 5.12's), what
//! each tells a caller to do next, and how an error resolves to its code. Codes are API: one
//! is never renamed or reused, only added. `cli_json::ErrorDocument` reads it.

use crate::state::error::{Refused, StateError};

/// A code, what to do next (`none`, `fix`, `retry`, `replan`, `ask_human`, `unknown`) and a hint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Code {
    pub code: &'static str,
    pub next: &'static str,
    pub hint: &'static str,
}

const fn code(code: &'static str, next: &'static str, hint: &'static str) -> Code {
    Code { code, next, hint }
}

/// Every code.
pub const CODES: &[Code] = &[
    code(
        "usage",
        "fix",
        "Fix the command line; see `oxid <command> --help`.",
    ),
    code(
        "agent_id_invalid",
        "fix",
        "Set OXID_AGENT_ID to a valid agent id.",
    ),
    code(
        "input_required",
        "fix",
        "Pass -auto-approve, or run it where it can ask.",
    ),
    code(
        "approval_required",
        "ask_human",
        "A human must approve these changes.",
    ),
    code(
        "human_only_command",
        "ask_human",
        "Only a human may run this command.",
    ),
    code("not_initialized", "fix", "Run `oxid init` first."),
    code(
        "state_dir_ambiguous",
        "fix",
        "Pass -w to name the state directory.",
    ),
    code(
        "lock_held",
        "retry",
        "Another run holds the lock; retry when it has finished.",
    ),
    code("state_busy", "retry", "The state database is busy; retry."),
    code(
        "plan_stale",
        "replan",
        "The state changed since the plan; plan again.",
    ),
    code(
        "saved_plan_mismatch",
        "replan",
        "The saved plan no longer matches; plan again.",
    ),
    code(
        "plan_file_invalid",
        "replan",
        "The plan file cannot be read; plan again.",
    ),
    code(
        "wrong_workspace",
        "fix",
        "Select the plan's workspace, or plan in this one.",
    ),
    code(
        "pending_operations",
        "ask_human",
        "An earlier run left operations unfinished.",
    ),
    code(
        "state_not_imported",
        "ask_human",
        "Import the existing Terraform state first.",
    ),
    code("validation_failed", "fix", "Fix the configuration."),
    code("plan_failed", "fix", "Fix what the plan reports."),
    code(
        "unsupported",
        "ask_human",
        "oxid does not support this yet: the message names what works instead, when something does.",
    ),
    code(
        "sensitive_output",
        "ask_human",
        "A human must read this sensitive output.",
    ),
    code(
        "apply_failed",
        "fix",
        "Fix what the apply reports, then plan again.",
    ),
    code(
        "locks_lost",
        "ask_human",
        "The run lost its state locks; check what was saved.",
    ),
    code(
        "state_write_failed",
        "ask_human",
        "Saving state failed; see the errored file.",
    ),
    code(
        "schema_too_new",
        "ask_human",
        "The state was written by a newer oxid; upgrade.",
    ),
    code(
        "query_unavailable",
        "ask_human",
        "Set up the query role first.",
    ),
    code(
        "interrupted",
        "unknown",
        "The run was interrupted; check what was saved.",
    ),
    code(
        "internal",
        "unknown",
        "Not classified: read the message; if it is an oxid bug, report it.",
    ),
    code(
        "lockfile_readonly",
        "fix",
        "Update .terraform.lock.hcl, or init without -lockfile=readonly.",
    ),
    code("import_failed", "fix", "Fix the import block or the id."),
    code(
        "provisioner_failed",
        "fix",
        "Fix the provisioner; the instance is tainted.",
    ),
    code(
        "ephemeral_value",
        "fix",
        "An ephemeral value cannot be stored there.",
    ),
    code(
        "encryption_enforced",
        "ask_human",
        "The configuration's encryption forbids this write.",
    ),
    code(
        "encryption_key_missing",
        "ask_human",
        "The state is encrypted and no configured key opens it: a human configures the key.",
    ),
    code(
        "encryption_key_invalid",
        "ask_human",
        "The configured key is not the one the state was encrypted with.",
    ),
    code(
        "encryption_key_mismatch",
        "ask_human",
        "The database's key table does not match this runner's key or mode: a human checks it.",
    ),
    code(
        "encryption_value_invalid",
        "ask_human",
        "A stored encrypted value was changed or moved: a human checks the database.",
    ),
    code(
        "stale_config",
        "ask_human",
        "Rebase onto the commits that wrote these resources, or a human passes -allow-stale.",
    ),
    code(
        "write_not_permitted",
        "ask_human",
        "This database login may not write these addresses; an administrator grants a scope with `oxid state grant-writer`.",
    ),
    code(
        "migration_required",
        "ask_human",
        "The state database needs a migration only an administrator may apply: they run `oxid state migrate`.",
    ),
    code(
        "pin_not_satisfied",
        "fix",
        "Merge the pinned commit, commit your changes, or unpin the workspace.",
    ),
    code(
        "state_mismatch",
        "fix",
        "Import this state into a workspace of its own (OXID_WORKSPACE=<name>), or pass -adopt-lineage if its lineage changed on the Terraform side.",
    ),
    code(
        "mirror_workspace",
        "ask_human",
        "This workspace mirrors Terraform state, or oxid owns it: a human decides to take it over (`oxid apply -take-over`) or to stop syncing.",
    ),
    code(
        "backend_changed",
        "ask_human",
        "The Terraform state was written after oxid last read it (or cannot be read): a human decides between `oxid sync` and -force, which overwrites it.",
    ),
    // Design 0010 (0.11.4).
    code(
        "migration_in_progress",
        "ask_human",
        "Workspace migration (`oxid migration ...`): its state refuses this now; the message names the command that ends it.",
    ),
    code(
        "migration_precondition",
        "fix",
        "Workspace migration (`oxid migration ...`): the step's precondition failed (details.precondition); fix it and run the step again.",
    ),
    code(
        "source_written",
        "ask_human",
        "Terraform or OpenTofu wrote the source after the cut-over: a human runs `oxid migration reconfirm`, `handback` or `retire`.",
    ),
    code(
        "verify_reference",
        "fix",
        "Use the pinned OpenTofu reference (-reference-version), or a binary of OpenTofu 1.11 or 1.12.",
    ),
    code(
        "quarantined",
        "ask_human",
        "An earlier run's operation here has an unknown outcome: a human runs `oxid state pending inspect`, which names the step for each (`oxid state pending reconcile <address>`; for a create, `oxid import resource <address> <id>` or `oxid state pending reconcile <address> -absent`).",
    ),
    code(
        "encryption_downgrade",
        "ask_human",
        "The workspace was encrypted and its key rows are gone: a human restores them from a backup.",
    ),
    code(
        "key_succession_unverified",
        "ask_human",
        "The retired key does not vouch for the current one: a human checks the key table and runs `oxid state encryption rekey`.",
    ),
    code(
        "state_corrupt",
        "ask_human",
        "The state database is damaged: a human restores it from a backup.",
    ),
    code(
        "record_changed",
        "retry",
        "The migration record changed meanwhile; run the command again.",
    ),
];

/// The entry of `code`, if it is one.
pub fn lookup(code: &str) -> Option<&'static Code> {
    CODES.iter().find(|c| c.code == code)
}

/// The code of an error, in design 0004's order: `unsupported` by its text first, then the
/// innermost [`Refused`], then the typed state errors and an interrupt; otherwise `internal`.
/// A refusal is found only as the root error of its chain (`Refused::error`), not when given
/// as `.context(...)`, which anyhow does not expose to `downcast_ref` on the chain.
pub fn resolve(e: &anyhow::Error) -> &'static str {
    if e.chain()
        .any(|c| c.to_string().contains("not supported yet"))
    {
        return "unsupported";
    }
    if let Some(r) = e.chain().filter_map(|c| c.downcast_ref::<Refused>()).last() {
        return r.code;
    }
    for c in e.chain() {
        match c.downcast_ref::<StateError>() {
            Some(StateError::LockHeld { .. }) => return "lock_held",
            Some(StateError::LocksLost { .. } | StateError::NotLocked { .. }) => {
                return "locks_lost"
            }
            Some(StateError::SchemaTooNew { .. }) => return "schema_too_new",
            Some(StateError::StaleResource { .. }) => return "plan_stale",
            None => {}
        }
        if c.downcast_ref::<crate::state::lock::Interrupted>()
            .is_some()
        {
            return "interrupted";
        }
    }
    // As `apply` records it on the run.
    if crate::state::sqlite::is_busy(e) {
        return "state_busy";
    }
    "internal"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_resolve_follows_the_order() {
        let refused = Refused::error("plan_stale", "stale");
        assert_eq!(resolve(&refused), "plan_stale");
        let unsupported = refused.context("x is not supported yet");
        assert_eq!(resolve(&unsupported), "unsupported");
        assert_eq!(resolve(&anyhow::anyhow!("boom")), "internal");
        assert!(CODES.iter().all(|c| lookup(c.code) == Some(c)));
    }
}
