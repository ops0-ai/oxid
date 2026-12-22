//! Encryption at rest of plan and errored-objects files (design 0008, 8.3 and 8.4). Track X
//! builds it; until then every file is written and read as it is.

use anyhow::Result;

/// What a sealed file holds, bound into its associated data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileKind {
    /// A saved plan (`plan -out`).
    Plan,
    /// An errored-objects file (`errored-<run_id>.json`).
    Errored,
}

/// The bytes to write for a file of `kind` holding `plain`.
pub fn seal_file(kind: FileKind, plain: Vec<u8>) -> Result<Vec<u8>> {
    let _ = kind;
    Ok(plain)
}

/// The plain bytes of a file of `kind` that [`seal_file`] wrote.
pub fn open_file(kind: FileKind, data: Vec<u8>) -> Result<Vec<u8>> {
    let _ = kind;
    Ok(data)
}
