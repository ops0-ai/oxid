//! A SQLite lock renewal never waits behind a long call on the shared connection (a slow
//! batch, VACUUM, a busy wait): before, it queued for the connection and the lease lapsed.

use oxid::state::backend::StateBackend;
use oxid::state::sqlite::SqliteBackend;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_renewal_does_not_wait_for_a_long_call() {
    let dir = tempfile::tempdir().unwrap();
    let b = SqliteBackend::open(dir.path().join("oxid.db").to_str().unwrap()).unwrap();
    b.initialize().await.unwrap();
    let b = Arc::new(b);
    let ws = b.create_workspace("ws").await.unwrap();
    let locks = b.acquire_locks(&ws, &["a".into()], "h", 60).await.unwrap();
    let ids: Vec<String> = locks.into_iter().map(|l| l.lock_id).collect();
    // A query that runs for seconds on the shared connection.
    let slow = {
        let b = Arc::clone(&b);
        tokio::spawn(async move {
            b.query_with_columns(
                "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 50000000)
                 SELECT count(*) FROM c",
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !slow.is_finished(),
        "the slow call ended too soon to test anything"
    );
    tokio::time::timeout(Duration::from_secs(1), b.renew_locks(&ids, 60))
        .await
        .expect("the renewal waited for the slow call")
        .unwrap();
    assert!(
        !slow.is_finished(),
        "the slow call ended before the renewal: not tested"
    );
    // Only how long it held the connection matters: a slow runner may stop it at the query
    // timeout (`OXID_QUERY_TIMEOUT`) first.
    let _ = slow.await.unwrap();
}
