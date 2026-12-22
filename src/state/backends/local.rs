//! The `local` backend reader, for `terraform_remote_state` (design 0008, 5.1; track K1 builds
//! it). Import refuses `local` before dispatching (`remote::fetch_remote_state`).

use anyhow::Result;

use super::{Read, Settings};

/// Not built yet: `terraform_remote_state` still reads local state itself.
pub async fn read(_settings: &Settings, _workspace: &str) -> Result<Read> {
    Err(crate::state::error::Refused::error(
        "unsupported",
        "the local backend reader is not built yet (track K1, design 0008 section 5.1)",
    ))
}
