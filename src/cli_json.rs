//! The `--json` payloads of the commands that gain it in 0.10 (design 0007 section 5.12), as
//! typed structs in one place, and the error document they print on failure.

use serde::Serialize;

/// What a command of section 5.12 prints on stdout when it fails with `--json`, alone.
#[derive(Debug, Serialize)]
pub struct ErrorDocument {
    /// `"1"`.
    pub format_version: &'static str,
    pub error: ErrorObject,
}

/// The error: its stable code (`agent::codes`), the message, and what to do.
#[derive(Debug, Serialize)]
pub struct ErrorObject {
    pub code: &'static str,
    pub message: String,
    pub hint: &'static str,
    pub next: &'static str,
    pub details: Option<serde_json::Value>,
}
