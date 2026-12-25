//! SQLite re-encryption batches are fenced by the key change's workspace lock. Its own binary:
//! the fault it sets is process-wide.

use oxid::state::backend::StateBackend;
use oxid::state::crypto::Reseal;
use oxid::state::error::StateError;
use oxid::state::lock::process_holder;
use oxid::state::models::{ResourceState, WORKSPACE_LOCK_ADDRESS};
use oxid::state::sqlite::SqliteBackend;

/// Without the workspace lock nothing is rewritten; with one whose lease runs out after the
/// first batch (`slow-encryption-batch`, 2 s against a 1 s lease), the next batch is refused.
#[tokio::test]
async fn a_lost_lease_refuses_the_next_reseal_batch() {
    let dir = tempfile::tempdir().unwrap();
    let b = SqliteBackend::open(dir.path().join("oxid.db").to_str().unwrap()).unwrap();
    b.initialize().await.unwrap();
    let ws = b.create_workspace("ws").await.unwrap();
    let all = [WORKSPACE_LOCK_ADDRESS.to_string()];
    let ids = |l: Vec<oxid::state::models::Lock>| -> Vec<String> {
        l.into_iter().map(|l| l.lock_id).collect()
    };
    let setup = ids(b
        .acquire_locks(&ws, &all, process_holder(), 0)
        .await
        .unwrap());
    let r = ResourceState::new(&ws, "t", "a", "t.a");
    b.upsert_resource_checked(&r, None, process_holder())
        .await
        .unwrap();
    (b.record_resource_history(&ws, "t.a", "create", Some("{}"), None, process_holder()))
        .await
        .unwrap();
    b.release_locks(&setup).await.unwrap();
    let plan = Reseal {
        from: None,
        to: None,
        refuse_plain: false,
        drop_unreadable: false,
        dry_run: false,
        secrets: vec![],
    };
    let not_locked = |e: anyhow::Error| {
        assert!(
            matches!(
                e.downcast_ref::<StateError>(),
                Some(StateError::NotLocked { .. })
            ),
            "{e:#}"
        )
    };
    not_locked(b.reseal_workspace(&ws, &plan).await.unwrap_err());

    b.acquire_locks(&ws, &all, process_holder(), 1)
        .await
        .unwrap();
    std::env::set_var("OXID_TEST_BATCH_SECS", "2");
    std::env::set_var("OXID_TEST_FAULT", "slow-encryption-batch:all");
    not_locked(b.reseal_workspace(&ws, &plan).await.unwrap_err());
}
