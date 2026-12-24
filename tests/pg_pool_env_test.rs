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
    let write = b.set_output(&ws, "", "pw", "\"secret\"", true, None);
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
