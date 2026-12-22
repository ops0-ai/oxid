//! The `gcs` backend reader (design 0008, 5.2.2; track K1 builds it).

use anyhow::Result;

use super::{Read, Settings};

/// Not read yet: refused as before.
pub async fn read(_settings: &Settings, _workspace: &str) -> Result<Read> {
    Err(super::not_supported("gcs"))
}
