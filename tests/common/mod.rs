//! Helpers shared by integration test files (each includes it with `mod common;`).

/// The PostgreSQL URL from `OXID_TEST_PG_URL`, or `None` (said on stderr) so the caller skips.
/// Under CI (`CI` set, as GitHub Actions does) an unset URL panics instead: a skipped test
/// reports "ok", and Postgres-only code would regress unnoticed.
pub fn pg_url() -> Option<String> {
    if let Ok(url) = std::env::var("OXID_TEST_PG_URL") {
        return Some(url);
    }
    let ci = std::env::var("CI").is_ok_and(|v| !v.is_empty() && v != "false");
    assert!(
        !ci,
        "OXID_TEST_PG_URL unset under CI: the Postgres tests must run, not skip"
    );
    eprintln!("skipped: OXID_TEST_PG_URL unset");
    None
}
