//! The stale-write guard's history windows (`src/revision.rs`) at a lowered limit
//! (`OXID_TEST_HISTORY_LIMIT`, debug builds only). Without the writer's commit a full window
//! never matches (`history_too_long`), whatever it holds: an older commit with the writer's
//! files may lie beyond it. With the writer's commit here, 0.11.0's rule decides. Its own test
//! binary, since the limit is read from the process environment.

use std::path::Path;
use std::process::Command;

use oxid::revision::{detect, Checker, Verdict};

const LIMIT: &str = "20";

fn git_at(dir: &Path, at: i64, args: &[&str]) -> String {
    let date = format!("@{at} +0000");
    let o = Command::new("git")
        .current_dir(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args([
            "-c",
            "commit.gpgsign=false",
            "-c",
            "init.defaultBranch=main",
        ])
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_AUTHOR_DATE", &date)
        .env("GIT_COMMITTER_DATE", &date)
        .output()
        .unwrap();
    assert!(
        o.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&o.stderr)
    );
    String::from_utf8_lossy(&o.stdout).trim().to_string()
}

fn commit_at(dir: &Path, at: i64, file: &str, contents: &str) -> String {
    std::fs::write(dir.join(file), contents).unwrap();
    git_at(dir, at, &["add", "-A"]);
    git_at(dir, at, &["commit", "-q", "-m", file]);
    git_at(dir, at, &["rev-parse", "HEAD"])
}

/// A writer on `feat` adds x.tf; after its run main squashes it, then gets `after` README
/// commits and a configuration change. `before` older commits (changing other.tf) precede the
/// writer. Returns the verdicts with the writer's commit here and without it.
async fn squash_with(before: usize, after: usize) -> (Verdict, Verdict) {
    std::env::set_var("OXID_TEST_HISTORY_LIMIT", LIMIT);
    let d = tempfile::tempdir().unwrap();
    let p = d.path();
    let t = chrono::Utc::now().timestamp() - 100_000;
    git_at(p, t, &["init", "-q"]);
    commit_at(p, t, "main.tf", "resource \"terraform_data\" \"a\" {}\n");
    for i in 0..before {
        commit_at(p, t + 1 + i as i64, "other.tf", &format!("# {i}\n"));
    }
    let t = t + before as i64 + 10;
    git_at(p, t, &["checkout", "-q", "-b", "feat"]);
    let w = commit_at(p, t + 1, "x.tf", "resource \"terraform_data\" \"x\" {}\n");
    let wr = detect(p, &[], &[], false).await.revision;
    git_at(p, t, &["checkout", "-q", "main"]);
    commit_at(p, t + 2, "README", "moved\n");
    let written = t + 5;
    git_at(p, t, &["merge", "-q", "--squash", "feat"]);
    git_at(p, t + 10, &["commit", "-q", "-m", "squash"]);
    for i in 0..after {
        commit_at(p, t + 11 + i as i64, "README", &format!("{i}\n"));
    }
    commit_at(
        p,
        t + 11 + after as i64,
        "later.tf",
        "resource \"terraform_data\" \"l\" {}\n",
    );
    let current = detect(p, &[], &[], false).await;
    let mut c = Checker::new(&current);
    let (tree, hash) = (wr.tree.as_deref(), wr.config_hash.as_deref());
    let here = c.contains_hashed(&w, tree, Some(written), hash).await;
    let absent = "0123456789abcdef0123456789abcdef01234567";
    let gone = c.contains_hashed(absent, tree, Some(written), hash).await;
    (here, gone)
}

/// The window (20) holds the whole history: contained.
#[tokio::test]
async fn test_a_window_with_the_whole_history() {
    assert_eq!(
        squash_with(0, 5).await,
        (Verdict::Contained, Verdict::Contained)
    );
}

/// The window is full but reaches back past the run (older commits in it): with the writer
/// here, decided (0.11.0); without it, unknown (re-review 5, a4: an older twin of the writer's
/// files may lie beyond the window).
#[tokio::test]
async fn test_a_full_window_reaching_past_the_run() {
    assert_eq!(
        squash_with(15, 10).await,
        (Verdict::Contained, Verdict::Unknown("history_too_long"))
    );
}

/// The window stops short of the run (more newer commits than it holds): no match, and the
/// cut tree walk makes it unknown either way (as 0.11.0 does).
#[tokio::test]
async fn test_a_window_stopping_short_of_the_run() {
    assert_eq!(
        squash_with(0, 30).await,
        (
            Verdict::Unknown("history_too_long"),
            Verdict::Unknown("history_too_long")
        )
    );
}
