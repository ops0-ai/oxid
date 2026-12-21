//! `OXID_PG_POOL_MAX`, read from the environment by `PostgresBackend::connect`. Its own test
//! binary: setting the variable here cannot change the pools of other tests' backends.
#![cfg(feature = "postgres")]

mod common;

use oxid::state::postgres::{PostgresBackend, POOL_MAX_ENV};

#[tokio::test]
async fn pg_pool_max_from_env() {
    // Refused before any connection is tried.
    std::env::set_var(POOL_MAX_ENV, "0");
    let e = PostgresBackend::connect("postgres://oxid@127.0.0.1:1/oxid", "public")
        .await
        .err()
        .expect("an out-of-range pool size is refused");
    assert!(format!("{e:#}").contains(POOL_MAX_ENV), "{e:#}");

    let Some(url) = common::pg_url() else {
        return;
    };
    std::env::set_var(POOL_MAX_ENV, "3");
    let b = PostgresBackend::connect(&url, "public").await.unwrap();
    assert_eq!(b.max_connections(), 3);
}
