//! `OXID_PG_POOL_MAX`, read from the environment by `PostgresBackend::connect`. Its own test
//! binary: setting the variable here cannot change the pools of other tests' backends.
#![cfg(feature = "postgres")]

mod common;

use oxid::state::backend::StateBackend;
use oxid::state::postgres::{
    PostgresBackend, ACQUIRE_TIMEOUT_ENV, ENCRYPTION_KEY_ENV, POOL_MAX_ENV,
};

#[tokio::test]
async fn pg_pool_max_from_env() {
    // Refused before any connection is tried.
    std::env::set_var(POOL_MAX_ENV, "0");
    let e = PostgresBackend::connect("postgres://oxid@127.0.0.1:1/oxid", "public")
        .await
        .err()
        .expect("an out-of-range pool size is refused");
    assert!(format!("{e:#}").contains(POOL_MAX_ENV), "{e:#}");

    std::env::set_var(POOL_MAX_ENV, "3");
    // The acquire timeout likewise: 0, too large, or not a number.
    for bad in ["0", "601", "ten"] {
        std::env::set_var(ACQUIRE_TIMEOUT_ENV, bad);
        let e = PostgresBackend::connect("postgres://oxid@127.0.0.1:1/oxid", "public")
            .await
            .err()
            .expect("an invalid acquire timeout is refused");
        assert!(
            format!("{e:#}").contains(ACQUIRE_TIMEOUT_ENV),
            "{bad}: {e:#}"
        );
    }

    let Some(url) = common::pg_url() else {
        return;
    };
    std::env::remove_var(ACQUIRE_TIMEOUT_ENV);
    let b = PostgresBackend::connect(&url, "public").await.unwrap();
    assert_eq!(b.max_connections(), 3);
    assert_eq!(b.acquire_timeout(), std::time::Duration::from_secs(30));
    std::env::set_var(ACQUIRE_TIMEOUT_ENV, " 7 ");
    let b = PostgresBackend::connect(&url, "public").await.unwrap();
    assert_eq!(b.acquire_timeout(), std::time::Duration::from_secs(7));
    std::env::remove_var(ACQUIRE_TIMEOUT_ENV);

    // With one connection, a write that encrypts a sensitive output must not wait for a second.
    std::env::set_var(POOL_MAX_ENV, "1");
    std::env::set_var(ENCRYPTION_KEY_ENV, "pool-test-key");
    let schema = format!("oxid_t_{}", uuid::Uuid::new_v4().simple());
    let b = PostgresBackend::connect(&url, &schema).await.unwrap();
    assert_eq!(b.max_connections(), 1);
    b.initialize().await.unwrap();
    let ws = b.create_workspace("w").await.unwrap();
    b.lock_all(&ws).await;
    let write = b.set_output(&ws, "", "pw", "\"secret\"", true, H);
    tokio::time::timeout(std::time::Duration::from_secs(10), write)
        .await
        .expect("a sensitive output write with one pooled connection finishes")
        .unwrap();
    let got = b.get_output(&ws, "", "pw").await.unwrap().unwrap();
    assert_eq!(got.output_value, "\"secret\"");
    drop(b);
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    for s in [format!("{schema}_redacted"), schema] {
        sqlx::query(&format!("DROP SCHEMA IF EXISTS {s} CASCADE"))
            .execute(&pool)
            .await
            .unwrap();
    }
}

/// The lock holder these tests write as: every state write is fenced by its holder's locks.
#[allow(dead_code)]
const H: &str = "test-writer";

/// Writes that set a test up: each under a lock `H` takes on the address for it (none when it
/// cannot, e.g. `H` holds the workspace's), at the row's current version.
#[allow(dead_code)]
#[async_trait::async_trait]
trait TestWrites {
    async fn upsert(&self, r: &oxid::state::models::ResourceState) -> anyhow::Result<()>;
    async fn delete(&self, ws: &str, address: &str) -> anyhow::Result<()>;
    async fn journal(&self, op: &oxid::state::models::PendingOp) -> anyhow::Result<()>;
    /// `H` takes the workspace's lock, with no expiry.
    async fn lock_all(&self, ws: &str);
}

#[async_trait::async_trait]
impl<T: oxid::state::backend::StateBackend + ?Sized> TestWrites for T {
    async fn upsert(&self, r: &oxid::state::models::ResourceState) -> anyhow::Result<()> {
        let address = std::slice::from_ref(&r.address);
        let lock = self
            .acquire_locks(&r.workspace_id, address, H, 60)
            .await
            .ok();
        let version = self.get_resource_versions(&r.workspace_id, address).await?;
        let done = (self.upsert_resource_checked(r, version.get(&r.address).copied(), H)).await;
        if let Some(lock) = lock {
            let ids: Vec<String> = lock.into_iter().map(|l| l.lock_id).collect();
            self.release_locks(&ids).await?;
        }
        done.map(drop)
    }

    async fn delete(&self, ws: &str, address: &str) -> anyhow::Result<()> {
        let addresses = [address.to_string()];
        let lock = self.acquire_locks(ws, &addresses, H, 60).await.ok();
        let version = self.get_resource_versions(ws, &addresses).await?;
        let done = match version.get(address) {
            Some(&v) => self.delete_resource_checked(ws, address, v, H).await,
            None => Ok(()),
        };
        if let Some(lock) = lock {
            let ids: Vec<String> = lock.into_iter().map(|l| l.lock_id).collect();
            self.release_locks(&ids).await?;
        }
        done
    }

    async fn journal(&self, op: &oxid::state::models::PendingOp) -> anyhow::Result<()> {
        let address = std::slice::from_ref(&op.address);
        let lock = self
            .acquire_locks(&op.workspace_id, address, H, 60)
            .await
            .ok();
        let done = self.add_pending_op(op, H).await;
        if let Some(lock) = lock {
            let ids: Vec<String> = lock.into_iter().map(|l| l.lock_id).collect();
            self.release_locks(&ids).await?;
        }
        done
    }

    async fn lock_all(&self, ws: &str) {
        let all = [oxid::state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
        self.acquire_locks(ws, &all, H, 0).await.unwrap();
    }
}
