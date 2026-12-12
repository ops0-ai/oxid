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

/// How long a run lock survives a crashed oxid before another run may reclaim it.
pub const RUN_LOCK_TTL_SECS: u64 = 2 * 60 * 60;

/// The run was stopped with Ctrl-C or SIGTERM (exit status 130).
#[derive(Debug, thiserror::Error)]
#[error("interrupted")]
pub struct Interrupted;

/// Set when the run must not start new resource operations (interrupt, lost locks).
static STOP: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether new resource operations must not start; the DAG walker checks it.
pub fn stop_requested() -> bool {
    STOP.load(std::sync::atomic::Ordering::SeqCst)
}

/// Run `work` while holding the locks `lock_ids` (taken with `ttl_secs`): every `ttl_secs / 4`
/// their expiry is moved `ttl_secs` ahead, so a long run keeps them while a crashed one still
/// loses them after the TTL. Releasing the locks stays with the caller, on every path.
///
/// The first Ctrl-C (or SIGTERM) stops new operations, lets the ones in progress finish and
/// save their state, then returns [`Interrupted`]; a second one returns it at once. If the
/// locks are lost, new operations stop and the lock error is returned after the rest finish.
pub async fn hold_locks<T>(
    backend: &dyn super::backend::StateBackend,
    lock_ids: &[String],
    ttl_secs: u64,
    work: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    use std::sync::atomic::Ordering;

    let lost = std::sync::Mutex::new(None::<anyhow::Error>);
    let heartbeat = async {
        let mut every = tokio::time::interval(std::time::Duration::from_millis(
            ttl_secs.saturating_mul(250).max(1),
        ));
        every.tick().await; // the first tick is immediate
        loop {
            every.tick().await;
            match backend.renew_locks(lock_ids, ttl_secs).await {
                Ok(()) => {}
                Err(e) if e.downcast_ref::<super::error::StateError>().is_some() => {
                    tracing::error!("{e:#}; no new operations will start");
                    STOP.store(true, Ordering::SeqCst);
                    *lost.lock().unwrap_or_else(|p| p.into_inner()) = Some(e);
                    std::future::pending::<()>().await;
                }
                // Transient (e.g. the database briefly unreachable): retried next tick.
                Err(e) => tracing::warn!("failed to renew state locks: {e:#}"),
            }
        }
    };
    // A previous hold in this process (a library caller, a test) must not stop this one.
    STOP.store(false, Ordering::SeqCst);
    let mut interrupts = Interrupts::new()?;
    let mut interrupted = false;
    tokio::pin!(work, heartbeat);
    loop {
        tokio::select! {
            out = &mut work => {
                if interrupted {
                    return Err(Interrupted.into());
                }
                if let Some(e) = lost.lock().unwrap_or_else(|p| p.into_inner()).take() {
                    return Err(e);
                }
                return out;
            }
            _ = &mut heartbeat, if !lock_ids.is_empty() && ttl_secs > 0 => {}
            _ = interrupts.next() => {
                if interrupted {
                    return Err(Interrupted.into());
                }
                interrupted = true;
                STOP.store(true, Ordering::SeqCst);
                eprintln!(
                    "\nInterrupt received: letting operations in progress finish (nothing new starts). \
                     Press Ctrl-C again to stop now, which can leave resources that exist but are not in state."
                );
            }
        }
    }
}

/// Ctrl-C and SIGTERM, listened to for the whole hold so none is missed between polls.
struct Interrupts {
    #[cfg(unix)]
    int: tokio::signal::unix::Signal,
    #[cfg(unix)]
    term: tokio::signal::unix::Signal,
}

impl Interrupts {
    fn new() -> Result<Self> {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            Ok(Self {
                int: signal(SignalKind::interrupt())?,
                term: signal(SignalKind::terminate())?,
            })
        }
        #[cfg(not(unix))]
        Ok(Self {})
    }

    async fn next(&mut self) {
        #[cfg(unix)]
        tokio::select! {
            _ = self.int.recv() => {}
            _ = self.term.recv() => {}
        }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
    }
}
