//! `oxid migration verify`'s report (design 0010, 8.3), versioned.

use serde::Serialize;

/// The `report_version` of `oxid-migration-verify` documents.
pub const VERIFY_REPORT_VERSION: u32 = 1;

/// A verify's outcome. Filled in by track V.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct VerifyReport {
    /// `equal`, `accepted`, `differs` or `inconclusive`.
    pub result: String,
}
