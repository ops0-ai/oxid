use anyhow::{bail, Result};
use std::fs;
use std::path::{Path, PathBuf};

/// File-based lock for concurrent safety.
pub struct FileLock {
    lock_path: PathBuf,
}

impl FileLock {
    /// Acquire a lock file. Fails if the lock already exists.
    pub fn acquire(working_dir: &str, module_name: &str) -> Result<Self> {
        let lock_path = Path::new(working_dir)
            .join("locks")
            .join(format!("{}.lock", module_name));
        fs::create_dir_all(lock_path.parent().unwrap())?;

        if lock_path.exists() {
            bail!(
                "Module '{}' is locked. Another process may be running.",
                module_name
            );
        }

        let lock_info = format!(
            "pid={}\ntime={}",
            std::process::id(),
            chrono::Utc::now().to_rfc3339()
        );
        fs::write(&lock_path, lock_info)?;

        Ok(Self { lock_path })
    }

    /// Release the lock file.
    pub fn release(self) -> Result<()> {
        if self.lock_path.exists() {
            fs::remove_file(&self.lock_path)?;
        }
        Ok(())
    }
}

impl Drop for FileLock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.lock_path);
    }
}

use super::error::StateError;
use super::models::WORKSPACE_LOCK_ADDRESS;

/// Sort and de-duplicate lock addresses (fixed order avoids lock-order surprises).
pub(crate) fn normalize_lock_addresses(addresses: &[String]) -> Vec<String> {
    let mut v = addresses.to_vec();
    v.sort();
    v.dedup();
    v
}

/// Given the unexpired locks of a workspace as (address, holder, acquired_at),
/// return the first one that conflicts with `wanted` (sorted). The workspace lock
/// conflicts with everything.
pub(crate) fn find_lock_conflict(
    existing: &[(String, String, String)],
    wanted: &[String],
) -> Option<StateError> {
    let wants_ws = wanted.iter().any(|a| a == WORKSPACE_LOCK_ADDRESS);
    existing
        .iter()
        .find(|(addr, _, _)| {
            wants_ws || addr == WORKSPACE_LOCK_ADDRESS || wanted.binary_search(addr).is_ok()
        })
        .map(|(address, holder, acquired_at)| StateError::LockHeld {
            address: address.clone(),
            holder: holder.clone(),
            acquired_at: acquired_at.clone(),
        })
}

/// Expiry for a lock taken at `now`. `None`, `Some(0)` and out-of-range TTLs
/// mean "no expiry" (never wrap into an already-expired lock).
pub(crate) fn lock_expiry(
    now: chrono::DateTime<chrono::Utc>,
    ttl_secs: Option<u64>,
) -> Option<chrono::DateTime<chrono::Utc>> {
    let secs = i64::try_from(ttl_secs.filter(|t| *t > 0)?).ok()?;
    now.checked_add_signed(chrono::Duration::try_seconds(secs)?)
}
