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

/// For a command whose environment is cleared: the variables Windows itself needs (sockets
/// and DNS fail without `SystemRoot`; temp files need `TEMP`). None elsewhere.
#[allow(dead_code)] // only the files that clear the environment use it
pub fn system_env() -> Vec<(String, String)> {
    let names = [
        "SystemRoot",
        "SystemDrive",
        "windir",
        "TEMP",
        "TMP",
        "ComSpec",
        "PATHEXT",
    ];
    match cfg!(windows) {
        true => names
            .iter()
            .filter_map(|k| Some((k.to_string(), std::env::var(k).ok()?)))
            .collect(),
        false => Vec::new(),
    }
}
