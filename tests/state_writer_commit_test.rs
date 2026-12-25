//! A batch whose COMMIT fails (`OXID_TEST_FAULT=fail-commit`, which saves the batch and then
//! reports a failure) is not replayed: every write of it fails, and each is saved once; a
//! journal row of it is removed again, as its operation is never sent.
//! Its own binary, as it sets the fault for the whole process.

use std::sync::Arc;

use oxid::executor::journal::StateWriter;
use oxid::provider::protocol::ApplyResult;
use oxid::state::backend::StateBackend;
use oxid::state::models::{ResourceState, RowWrite};
use oxid::state::sqlite::SqliteBackend;

#[tokio::test]
async fn failed_batch_commit_fails_every_write_without_a_replay() {
    std::env::set_var("OXID_TEST_FAULT", "fail-commit:t.c[3]");
    let b = SqliteBackend::open_memory().unwrap();
    b.initialize().await.unwrap();
    let b: Arc<dyn StateBackend> = Arc::new(b);
    let ws = b.create_workspace("ws").await.unwrap();
    // The writer's writes are fenced by this process's locks.
    let all = [oxid::state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
    let holder = oxid::state::lock::process_holder();
    b.acquire_locks(&ws, &all, holder, 0).await.unwrap();
    let writer = StateWriter::new(Arc::clone(&b), &ws, None);
    let rows: Vec<ResourceState> = (0..10)
        .map(|i| ResourceState::new(&ws, "t", "c", &format!("t.c[{i}]")))
        .collect();
    // Current-thread runtime: all ten are queued before the writer runs, so one batch.
    let saves = rows.iter().map(|r| {
        let writer = writer.clone();
        async move {
            writer
                .commit(
                    &r.address,
                    RowWrite::Upsert(r, None),
                    "create",
                    Some("{}"),
                    None,
                )
                .await
        }
    });
    // A create journaled in the same batch: its journal write fails, so it is never sent.
    let sent = std::sync::atomic::AtomicBool::new(false);
    let create = writer.provider_apply("t.j", "create", None, async {
        sent.store(true, std::sync::atomic::Ordering::SeqCst);
        Err::<ApplyResult, _>(anyhow::anyhow!("sent to the provider"))
    });
    let (results, created) = futures::join!(futures::future::join_all(saves), create);
    assert!(results.iter().all(|r| r.is_err()), "{results:?}");
    assert!(created.is_err());
    assert!(!sent.load(std::sync::atomic::Ordering::SeqCst));
    // Its row may have been saved by the COMMIT: removed, so it does not block t.j later.
    assert!(b
        .list_pending_ops(&ws, oxid::state::lock::process_holder())
        .await
        .unwrap()
        .is_empty());
    for r in &rows {
        // Saved (the COMMIT went through), and only once: no replayed history row.
        assert!(b.get_resource(&ws, &r.address).await.unwrap().is_some());
        let history = b.get_resource_history(&ws, &r.address, 10).await.unwrap();
        assert_eq!(history.len(), 1, "{}", r.address);
    }
    assert_eq!(writer.take_failure().unsaved.len(), 10);
}
