//! The batched state writer: concurrent saves share transactions, each caller hears back
//! only after its write committed, and a write the database refuses fails alone (the
//! others in its batch still save, each with its history). Its own binary: a failed write
//! asks the whole process to stop. Postgres runs only when OXID_TEST_PG_URL is set.

#[cfg(feature = "postgres")]
mod common;

use std::sync::Arc;

use oxid::executor::journal::StateWriter;
use oxid::state::backend::StateBackend;
use oxid::state::error::StateError;
use oxid::state::models::{ResourceState, RowWrite};
use oxid::state::sqlite::SqliteBackend;

const N: usize = 40;
const STALE: usize = 17;

async fn check_writer(b: Arc<dyn StateBackend>) {
    let ws = b.create_workspace("ws").await.unwrap();
    // The writer's writes are fenced by this process's locks.
    let all = [oxid::state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
    let holder = oxid::state::lock::process_holder();
    b.acquire_locks(&ws, &all, holder, 0).await.unwrap();
    let writer = StateWriter::new(Arc::clone(&b), &ws, None);
    let rows: Vec<ResourceState> = (0..N)
        .map(|i| ResourceState::new(&ws, "t", "n", &format!("t.n[{i}]")))
        .collect();
    // On a current-thread runtime the first 32 (join_all polls that many before yielding)
    // are queued before the writer task first runs, so they go in one batch; one of them
    // expects a row that is not there (stale), which fails that batch in the database and so
    // exercises the rollback and the one-at-a-time retry.
    let saves = rows.iter().enumerate().map(|(i, r)| {
        let writer = writer.clone();
        async move {
            let expected = (i == STALE).then_some(999);
            writer
                .commit(
                    &r.address,
                    RowWrite::Upsert(r, expected),
                    "create",
                    Some("{}"),
                    None,
                )
                .await
        }
    });
    let results = futures::future::join_all(saves).await;

    for (i, r) in results.iter().enumerate() {
        let address = format!("t.n[{i}]");
        let row = b.get_resource(&ws, &address).await.unwrap();
        let history = b.get_resource_history(&ws, &address, 10).await.unwrap();
        if i == STALE {
            let e = r.as_ref().unwrap_err();
            assert!(
                matches!(
                    e.downcast_ref::<StateError>(),
                    Some(StateError::StaleResource { .. })
                ),
                "{e:#}"
            );
            assert!(row.is_none() && history.is_empty());
        } else {
            // Acknowledged: committed, with the version the caller was given.
            let version = r.as_ref().unwrap().unwrap();
            assert_eq!(row.unwrap().version, version, "{address}");
            assert_eq!(history.len(), 1, "{address}");
        }
    }
    let failure = writer.take_failure();
    assert!(failure.error.is_some());
    let unsaved: Vec<_> = failure.unsaved.iter().map(|o| o.address.as_str()).collect();
    assert_eq!(unsaved, [format!("t.n[{STALE}]")]);
}

#[tokio::test]
async fn sqlite_writer_batches_and_isolates_a_failed_write() {
    let b = SqliteBackend::open_memory().unwrap();
    b.initialize().await.unwrap();
    check_writer(Arc::new(b)).await;
}

/// `commit_keep_open` saves the row but leaves the old object's `replace-destroy` op that
/// the first commit opened; the next plain commit clears it.
#[tokio::test]
async fn test_commit_keep_open_leaves_the_open_op() {
    let b = SqliteBackend::open_memory().unwrap();
    b.initialize().await.unwrap();
    let b: Arc<dyn StateBackend> = Arc::new(b);
    let ws = b.create_workspace("ws").await.unwrap();
    // The writer's writes are fenced by this process's locks.
    let all = [oxid::state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
    let holder = oxid::state::lock::process_holder();
    b.acquire_locks(&ws, &all, holder, 0).await.unwrap();
    let writer = StateWriter::new(Arc::clone(&b), &ws, None);
    let row = ResourceState::new(&ws, "t", "n", "t.n");
    let old = serde_json::json!({"id": "old"});
    let v = writer
        .commit(
            "t.n",
            RowWrite::Upsert(&row, None),
            "create",
            None,
            Some(&old),
        )
        .await
        .unwrap();
    let ops = |b: Arc<dyn StateBackend>, ws: String| async move {
        let ops = b
            .list_pending_ops(&ws, oxid::state::lock::process_holder())
            .await
            .unwrap();
        ops.into_iter().map(|o| o.action).collect::<Vec<_>>()
    };
    assert_eq!(ops(Arc::clone(&b), ws.clone()).await, ["replace-destroy"]);
    let v = writer
        .commit_keep_open("t.n", RowWrite::Upsert(&row, v), "create", None)
        .await
        .unwrap();
    assert_eq!(ops(Arc::clone(&b), ws.clone()).await, ["replace-destroy"]);
    writer
        .commit("t.n", RowWrite::Upsert(&row, v), "update", None, None)
        .await
        .unwrap();
    assert!(ops(Arc::clone(&b), ws.clone()).await.is_empty());
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn pg_writer_batches_and_isolates_a_failed_write() {
    use oxid::state::postgres::PostgresBackend;
    let Some(url) = common::pg_url() else {
        return;
    };
    let schema = format!("oxid_t_{}", uuid::Uuid::new_v4().simple());
    let b = PostgresBackend::connect(&url, &schema).await.unwrap();
    b.initialize().await.unwrap();
    check_writer(Arc::new(b)).await;
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
}
