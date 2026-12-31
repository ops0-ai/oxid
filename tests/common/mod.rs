//! Helpers shared by integration test files (each includes it with `mod common;`).

use std::path::PathBuf;

/// `CI` is set, as GitHub Actions sets it.
pub fn ci() -> bool {
    std::env::var("CI").is_ok_and(|v| !v.is_empty() && v != "false")
}

/// A missing prerequisite: "skipped: <why>" on stderr, or under CI a panic, since a skipped
/// test reports "ok" while testing nothing.
#[track_caller]
pub fn skip(why: &str) {
    assert!(!ci(), "{why} under CI: the test must run, not skip");
    eprintln!("skipped: {why}");
}

/// `tool` on PATH (`tool.exe` on Windows), or `None` after [`skip`] saying it is missing.
#[allow(dead_code)] // only the files with such tests use it
#[track_caller]
pub fn require(tool: &str, why: &str) -> Option<PathBuf> {
    let name = format!("{tool}{}", std::env::consts::EXE_SUFFIX);
    let path = std::env::var_os("PATH").unwrap_or_default();
    let found = std::env::split_paths(&path)
        .map(|d| d.join(&name))
        .find(|p| p.is_file());
    if found.is_none() {
        skip(&format!("{tool} is not on PATH ({why})"));
    }
    found
}

/// [`skip`] for a test that needs Linux containers, except off Linux: Windows and macOS CI
/// runners have none by design (no Docker, or a Windows-containers daemon), so there it is
/// skipped even under CI.
#[allow(dead_code)]
#[track_caller]
pub fn skip_without_linux_containers(why: &str) {
    if cfg!(target_os = "linux") {
        skip(why);
    } else {
        eprintln!("skipped: {why} (no Linux containers on this platform)");
    }
}

/// The PostgreSQL URL from `OXID_TEST_PG_URL`, or `None` (said on stderr) so the caller skips.
/// Under CI an unset URL panics instead (see [`skip`]): Postgres-only code would regress
/// unnoticed.
#[allow(dead_code)]
pub fn pg_url() -> Option<String> {
    if let Ok(url) = std::env::var("OXID_TEST_PG_URL") {
        return Some(url);
    }
    skip("OXID_TEST_PG_URL unset");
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

/// The variables oxid detects a CI system by (`provenance`), with `CI`: removed from a command
/// whose outcome must not depend on whether the tests run under CI (`apply -take-over` on
/// SQLite is refused there, design 0009, 4.6).
#[allow(dead_code)]
pub const CI_VARS: &[&str] = &[
    "CI",
    "GITHUB_ACTIONS",
    "GITLAB_CI",
    "JENKINS_URL",
    "CIRCLECI",
    "BUILDKITE",
    "TF_BUILD",
    "BITBUCKET_BUILD_NUMBER",
    "CODEBUILD_BUILD_ID",
    "BASE_REPO_OWNER",
    "BASE_REPO_NAME",
    "PULL_NUM",
    "HEAD_COMMIT",
    "TF_VAR_spacelift_run_id",
    "ENV0_ENVIRONMENT_ID",
];
