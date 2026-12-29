//! The key a saved plan's commitments are keyed with (design 0010, 12.4; ADR 0005): from the
//! workspace's data key when its state is encrypted, else a random key kept by the backend
//! (`StateBackend::plan_key`) or, on SQLite, in a file next to the database. Filled in by
//! track K.

use std::path::Path;

use anyhow::Result;
use hmac::{Hmac, Mac};
use sha2::Sha256;

use super::backend::StateBackend;

/// A plan commitment key, and the kid of the key row it was derived from (none: not derived
/// from a data key).
pub struct CommitKey {
    pub key: [u8; 32],
    pub kid: Option<String>,
}

/// The workspace's plan commitment key (none: plans carry unkeyed digests, `oxid-plan-v1`);
/// `database` is the SQLite file, beside which the key file lives (none on PostgreSQL).
pub async fn for_workspace(
    _backend: &dyn StateBackend,
    _workspace_id: &str,
    _database: Option<&Path>,
) -> Result<Option<CommitKey>> {
    Ok(None)
}

/// HKDF-SHA-256 (RFC 5869) with one block of output: 32 bytes.
pub fn hkdf_sha256(ikm: &[u8], salt: &[u8], info: &[u8]) -> [u8; 32] {
    let mac = |key: &[u8], parts: &[&[u8]]| {
        let mut m = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes a key of any length");
        parts.iter().for_each(|p| m.update(p));
        m.finalize().into_bytes()
    };
    let prk = mac(salt, &[ikm]);
    mac(&prk, &[info, &[1]]).into()
}
