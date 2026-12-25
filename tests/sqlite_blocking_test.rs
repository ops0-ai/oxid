//! SQLite calls run off the async runtime: one that stalls (a hung file system) does not stop
//! the lock heartbeat's timeout. Its own binary: the fault it sets is process-wide.

use oxid::state::backend::StateBackend;
use oxid::state::sqlite::SqliteBackend;
use std::time::{Duration, Instant};

/// A renewal that stalls (`stall-renew:sqlite`, 5 s) times out after half the lease: new
/// operations stop (as on a first Ctrl-C) and the run returns the renewal's error.
#[tokio::test]
async fn a_stalled_renewal_still_times_out() {
    let dir = tempfile::tempdir().unwrap();
    let b = SqliteBackend::open(dir.path().join("oxid.db").to_str().unwrap()).unwrap();
    b.initialize().await.unwrap();
    let ws = b.create_workspace("ws").await.unwrap();
    let locks = b.acquire_locks(&ws, &["a".into()], "h", 1).await.unwrap();
    let ids: Vec<String> = locks.into_iter().map(|l| l.lock_id).collect();
    std::env::set_var("OXID_TEST_FAULT", "stall-renew:sqlite");
    let started = Instant::now();
    let work = async {
        tokio::select! {
            _ = oxid::state::lock::interrupted() => Ok(()),
            _ = tokio::time::sleep(Duration::from_secs(30)) => Err(anyhow::anyhow!("never stopped")),
        }
    };
    let e = oxid::state::lock::hold_locks(&b, &ids, 1, work)
        .await
        .unwrap_err();
    assert!(format!("{e:#}").contains("timed out"), "{e:#}");
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );
}
