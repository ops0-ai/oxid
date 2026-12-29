//! The migration record's hooks in other commands (design 0010, 5.3, 5.6): refusals a record's
//! state makes, the source watch, and the end of a handback. Each returns at once for a
//! workspace without an active record, as 0.11.3 behaves. Filled in by track M; until then
//! no record exists and none refuses.

use anyhow::Result;

use crate::state::backend::StateBackend;
use crate::state::models::Workspace;
use crate::Cli;

/// Before a run that writes state takes its locks: refused (`migration_in_progress`) while the
/// record is `hand_back_pending` or `source_written`; runs the source watch first.
pub async fn refuse_write(_cli: &Cli, _backend: &dyn StateBackend, _ws: &Workspace) -> Result<()> {
    Ok(())
}

/// A bare `apply -take-over`: refused while a record past `assessed` is active (cutover's own
/// take-over passes).
pub async fn refuse_take_over(_backend: &dyn StateBackend, _ws: &Workspace) -> Result<()> {
    Ok(())
}

/// `init -adopt-lineage` and `workspace delete`: refused while a record past `assessed` is
/// active.
pub async fn refuse_lineage_or_delete(_backend: &dyn StateBackend, _ws: &Workspace) -> Result<()> {
    Ok(())
}

/// The source watch (`plan`, `drift`): a Terraform write after the cut-over moves the record to
/// `source_written`, with a warning.
pub async fn watch(_cli: &Cli, _backend: &dyn StateBackend, _ws: &Workspace) -> Result<()> {
    Ok(())
}

/// After a successful `oxid sync` in run `run_id`: a mirrored handback ends the record.
pub async fn after_sync(_backend: &dyn StateBackend, _ws: &Workspace, _run_id: &str) -> Result<()> {
    Ok(())
}
