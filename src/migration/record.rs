//! A workspace migration's states and the edges between them (design 0010, 5.2; ADR 0001.4).
//! The record itself is stored in a side table (`state::side_tables`).

use serde::{Deserialize, Serialize};

/// A migration record's state, as stored (`migration_records.state`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MigrationState {
    Assessed,
    Snapshotted,
    ShadowVerified,
    SourceFrozen,
    FinalSync,
    CutoverVerified,
    OxidOwned,
    SourceWritten,
    HandBackPending,
    SourceOwned,
    Aborted,
    Retired,
}

/// What an active record refuses (design 0010, 5.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Restriction {
    /// No hook refuses anything (no record, `assessed`, or ended).
    Nothing,
    /// A bare `-take-over`, `init -adopt-lineage` and `workspace delete` are refused.
    TakeOverLineageDelete,
    /// Every new write is refused (`hand_back_pending`, `source_written`).
    Writes,
}

/// Whether a record may move from `from` to `to` (the table of design 0010, 5.2).
/// Filled in by track M; until then no edge is allowed (nothing records one).
pub fn allowed(_from: MigrationState, _to: MigrationState) -> bool {
    false
}
