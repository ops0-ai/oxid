//! `src/revision.rs` (design 0008, 21.4 and 21.5) against real repositories in temp
//! directories: what counts as dirty, and containment cases the end-to-end tests do not reach.

use std::path::Path;
use std::process::Command;

use oxid::revision::{
    classify, detect, guard, is_object_id, resolve, Check, Checker, Item, Kind, Verdict,
};
use oxid::state::models::{Revision, RunWriter};

fn git(dir: &Path, args: &[&str]) -> String {
    let o = Command::new("git")
        .current_dir(dir)
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.com",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .output()
        .unwrap();
    assert!(
        o.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&o.stderr)
    );
    String::from_utf8_lossy(&o.stdout).trim().to_string()
}

fn repo() -> tempfile::TempDir {
    let d = tempfile::tempdir().unwrap();
    git(d.path(), &["init", "-q", "-b", "main"]);
    std::fs::write(
        d.path().join("main.tf"),
        "resource \"terraform_data\" \"a\" {}\n",
    )
    .unwrap();
    std::fs::write(d.path().join(".gitignore"), "override.tf\n.oxid/\n").unwrap();
    std::fs::create_dir(d.path().join("examples")).unwrap();
    std::fs::write(d.path().join("examples/keep"), "").unwrap();
    git(d.path(), &["add", "-A"]);
    git(d.path(), &["commit", "-q", "-m", "base"]);
    d
}

async fn dirty(dir: &Path) -> Option<bool> {
    detect(dir, &[], &[], false).await.revision.dirty
}

#[tokio::test]
async fn test_detect_counts_configuration_files_only() {
    let d = repo();
    let p = d.path();
    let r = detect(p, &[], &[], false).await;
    assert_eq!(
        r.revision.commit.as_deref(),
        Some(git(p, &["rev-parse", "HEAD"]).as_str())
    );
    assert_eq!(
        r.revision.tree.as_deref(),
        Some(git(p, &["rev-parse", "HEAD^{tree}"]).as_str())
    );
    assert_eq!(r.revision.dirty, Some(false));
    // Not configuration: state, a `.tf` in a subdirectory OpenTofu does not load, other files.
    std::fs::create_dir(p.join(".oxid")).unwrap();
    std::fs::write(p.join(".oxid/oxid.db"), "x").unwrap();
    std::fs::write(p.join("examples/x.tf"), "").unwrap();
    std::fs::write(p.join("notes.txt"), "").unwrap();
    assert_eq!(dirty(p).await, Some(false));
    // Configuration: an ignored override file, an untracked `.tf`, a changed tracked file.
    std::fs::write(p.join("override.tf"), "").unwrap();
    assert_eq!(dirty(p).await, Some(true));
    std::fs::remove_file(p.join("override.tf")).unwrap();
    std::fs::write(p.join("extra.tf"), "").unwrap();
    assert_eq!(dirty(p).await, Some(true));
    std::fs::remove_file(p.join("extra.tf")).unwrap();
    std::fs::write(p.join("main.tf"), "# changed\n").unwrap();
    assert_eq!(dirty(p).await, Some(true));
    git(p, &["checkout", "-q", "--", "main.tf"]);
    assert_eq!(dirty(p).await, Some(false));
    // A configuration file renamed away (staged) is a change too.
    git(p, &["mv", "main.tf", "main.tf.bak"]);
    assert_eq!(dirty(p).await, Some(true));
    git(p, &["mv", "main.tf.bak", "main.tf"]);
    // A module directory inside an ignored directory: its files are listed one by one.
    std::fs::write(p.join(".gitignore"), "override.tf\n.oxid/\nvendor/\n").unwrap();
    git(p, &["commit", "-q", "-am", "ignore vendor"]);
    std::fs::create_dir(p.join("vendor")).unwrap();
    std::fs::write(p.join("vendor/main.tf"), "").unwrap();
    let r = detect(p, &[p.join("vendor")], &[], false).await;
    assert_eq!(r.revision.dirty, Some(true));
}

#[tokio::test]
async fn test_detect_in_a_subdirectory_and_outside_a_repository() {
    let d = repo();
    let infra = d.path().join("infra");
    std::fs::create_dir(&infra).unwrap();
    std::fs::write(infra.join("main.tf"), "").unwrap();
    git(d.path(), &["add", "-A"]);
    git(d.path(), &["commit", "-q", "-m", "infra"]);
    assert_eq!(dirty(&infra).await, Some(false));
    std::fs::write(infra.join("main.tf"), "# changed\n").unwrap();
    assert_eq!(dirty(&infra).await, Some(true));
    // A change outside the configuration directory does not count.
    git(d.path(), &["checkout", "-q", "--", "infra/main.tf"]);
    std::fs::write(d.path().join("main.tf"), "# root changed\n").unwrap();
    assert_eq!(dirty(&infra).await, Some(false));

    let plain = tempfile::tempdir().unwrap();
    std::fs::write(plain.path().join("main.tf"), "").unwrap();
    let r = detect(plain.path(), &[], &[], false).await;
    assert_eq!((r.revision.commit, r.revision.dirty), (None, None));
    assert!(r.revision.config_hash.is_some() && r.repo.is_none());
}

#[tokio::test]
async fn test_containment() {
    let d = repo();
    let p = d.path();
    let base = git(p, &["rev-parse", "HEAD"]);
    git(p, &["checkout", "-q", "-b", "side"]);
    std::fs::write(p.join("side.tf"), "").unwrap();
    git(p, &["add", "-A"]);
    git(p, &["commit", "-q", "-m", "side"]);
    let side = git(p, &["rev-parse", "HEAD"]);
    git(p, &["checkout", "-q", "main"]);
    std::fs::write(p.join("main2.tf"), "").unwrap();
    git(p, &["add", "-A"]);
    git(p, &["commit", "-q", "-m", "main"]);
    let current = detect(p, &[], &[], false).await;
    let mut c = Checker::new(&current);
    assert_eq!(c.contains(&base, None, None).await, Verdict::Contained);
    assert_eq!(
        c.contains(&side, None, None).await,
        Verdict::Stale("not_contained")
    );
    // A commit this full clone does not have is not in its history.
    let absent = "0123456789abcdef0123456789abcdef01234567";
    assert_eq!(
        c.contains(absent, None, None).await,
        Verdict::Stale("not_contained")
    );
    // ...unless its tree is one of the history's (a squash or rebase of it), made after the
    // writer's run started; with that time unknown, never.
    let base_tree = git(p, &["rev-parse", &format!("{base}^{{tree}}")]);
    assert_eq!(
        c.contains(absent, Some(&base_tree), Some(0)).await,
        Verdict::Contained
    );
    assert_eq!(
        c.contains(absent, Some(&base_tree), None).await,
        Verdict::Stale("not_contained")
    );
    // Not an id: never passed to git.
    assert!(!is_object_id("--upload-pack=x") && !is_object_id("HEAD"));
    assert_eq!(
        c.contains("--output=x", None, None).await,
        Verdict::Unknown("unknown_commit")
    );
    // A dirty writer is trusted by its own checkout only.
    let own = Revision {
        commit: Some(base.clone()),
        dirty: Some(true),
        worktree: current.revision.worktree.clone(),
        ..Revision::default()
    };
    assert_eq!(c.writer(&own, None).await, Some(Verdict::Contained));
    let other = Revision {
        worktree: Some("elsewhere".into()),
        ..own
    };
    assert_eq!(
        c.writer(&other, None).await,
        Some(Verdict::Stale("dirty_writer"))
    );
    assert_eq!(c.writer(&Revision::default(), None).await, None);
}

#[tokio::test]
async fn test_resolve_refs() {
    let d = repo();
    let (commit, tree) = resolve(d.path(), "main").await.unwrap();
    assert_eq!(commit, git(d.path(), &["rev-parse", "main"]));
    assert_eq!(tree, git(d.path(), &["rev-parse", "main^{tree}"]));
    assert!(resolve(d.path(), "--output=/tmp/x").await.is_err());
    assert!(resolve(d.path(), "nope").await.is_err());
}

/// Team-trust T0: a commit of this history whose tree is the writer's proves nothing when it is
/// older than the writer (the writer returned the configuration to it): a branch that only
/// deletes a block, or sets an attribute back. A squash of the writer still counts.
#[tokio::test]
async fn test_tree_match_of_an_older_commit_is_not_containment() {
    let d = repo();
    let p = d.path();
    let base = git(p, &["rev-parse", "HEAD"]);
    let base_tree = git(p, &["rev-parse", "HEAD^{tree}"]);
    // main adds `gone`; branch `b` (from there) deletes it again: b's tree is base's.
    std::fs::write(
        p.join("gone.tf"),
        "resource \"terraform_data\" \"gone\" {}\n",
    )
    .unwrap();
    git(p, &["add", "-A"]);
    git(p, &["commit", "-q", "-m", "add gone"]);
    let added = git(p, &["rev-parse", "HEAD"]);
    git(p, &["checkout", "-q", "-b", "b"]);
    git(p, &["rm", "-q", "gone.tf"]);
    git(p, &["commit", "-q", "-m", "delete gone"]);
    let b = git(p, &["rev-parse", "HEAD"]);
    assert_eq!(git(p, &["rev-parse", "HEAD^{tree}"]), base_tree);
    git(p, &["checkout", "-q", "main"]);
    let current = detect(p, &[], &[], false).await;
    assert_eq!(current.revision.commit.as_deref(), Some(added.as_str()));
    // b is here: the base commit is b's ancestor, so its tree proves nothing.
    let mut c = Checker::new(&current);
    assert_eq!(
        c.contains(&b, Some(&base_tree), None).await,
        Verdict::Stale("not_contained")
    );
    // b missing (another clone): a match counts only if made at or after b's run started.
    let absent = "0123456789abcdef0123456789abcdef01234567";
    let base_time: i64 = git(p, &["show", "-s", "--format=%ct", &base])
        .parse()
        .unwrap();
    assert_eq!(
        c.contains(absent, Some(&base_tree), Some(base_time + 3600))
            .await,
        Verdict::Stale("not_contained")
    );
    // Strictly later only: the same second as the writer's run cannot be ordered after it.
    assert_eq!(
        c.contains(absent, Some(&base_tree), Some(base_time)).await,
        Verdict::Stale("not_contained")
    );
    assert_eq!(
        c.contains(absent, Some(&base_tree), Some(base_time - 1))
            .await,
        Verdict::Contained
    );

    // A squash of a branch writer (present), merged after it: still contained.
    git(p, &["checkout", "-q", "-b", "feat"]);
    std::fs::write(p.join("feat.tf"), "").unwrap();
    git(p, &["add", "-A"]);
    git(p, &["commit", "-q", "-m", "feat"]);
    let feat = git(p, &["rev-parse", "HEAD"]);
    let feat_tree = git(p, &["rev-parse", "HEAD^{tree}"]);
    git(p, &["checkout", "-q", "main"]);
    git(p, &["merge", "-q", "--squash", "feat"]);
    git(p, &["commit", "-q", "-m", "squash"]);
    std::fs::write(p.join("later.tf"), "").unwrap();
    git(p, &["add", "-A"]);
    git(p, &["commit", "-q", "-m", "later"]);
    let current = detect(p, &[], &[], false).await;
    let mut c = Checker::new(&current);
    assert_eq!(
        c.contains(&feat, Some(&feat_tree), None).await,
        Verdict::Contained
    );
}

/// Cold review: a revert on another line has the writer's (reverted-to) tree too; a merge after
/// it brings back what the writer deleted. No coincidental match counts once the writer's tree
/// is one of its own ancestors'.
#[tokio::test]
async fn test_a_coincidental_revert_and_a_merge_are_not_containment() {
    let d = repo();
    let p = d.path();
    // main: A (tree T1), M adds `x` (T2); branch w from M deletes `x` again (tree T1).
    git(p, &["checkout", "-q", "-b", "m"]);
    std::fs::write(p.join("x.tf"), "resource \"terraform_data\" \"x\" {}\n").unwrap();
    git(p, &["add", "-A"]);
    git(p, &["commit", "-q", "-m", "M adds x"]);
    git(p, &["checkout", "-q", "-b", "w"]);
    git(p, &["rm", "-q", "x.tf"]);
    git(p, &["commit", "-q", "-m", "w deletes x"]);
    let w = git(p, &["rev-parse", "HEAD"]);
    let w_tree = git(p, &["rev-parse", "HEAD^{tree}"]);
    // Another line from A: D, E reverts D (tree T1 again), then merges M (x is back).
    git(p, &["checkout", "-q", "main"]);
    git(p, &["checkout", "-q", "-b", "other"]);
    std::fs::write(p.join("d.tf"), "").unwrap();
    git(p, &["add", "-A"]);
    git(p, &["commit", "-q", "-m", "D"]);
    git(p, &["rm", "-q", "d.tf"]);
    git(p, &["commit", "-q", "-m", "E reverts D"]);
    assert_eq!(git(p, &["rev-parse", "HEAD^{tree}"]), w_tree);
    git(p, &["merge", "-q", "--no-edit", "m"]);
    let current = detect(p, &[], &[], false).await;
    let mut c = Checker::new(&current);
    assert_eq!(
        c.contains(&w, Some(&w_tree), Some(0)).await,
        Verdict::Stale("not_contained")
    );
    // The same without w's commit (another clone): its tree is in this history twice (A and E),
    // an old tree that came back, so neither counts, whatever the times.
    let absent = "0123456789abcdef0123456789abcdef01234567";
    assert_eq!(
        c.contains(absent, Some(&w_tree), Some(0)).await,
        Verdict::Stale("not_contained")
    );
}

/// `git` with its author and committer dates at Unix second `at`.
fn git_at(dir: &Path, at: i64, args: &[&str]) -> String {
    let date = format!("@{at} +0000");
    let o = Command::new("git")
        .current_dir(dir)
        .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
        .args(["-c", "commit.gpgsign=false"])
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

/// All of `dir` committed at second `at`; the commit.
fn commit_at(dir: &Path, at: i64, message: &str) -> String {
    git(dir, &["add", "-A"]);
    git_at(dir, at, &["commit", "-q", "-m", message]);
    git(dir, &["rev-parse", "HEAD"])
}

/// A second well before now, so the runs' and commits' times are all given here.
fn t0() -> i64 {
    chrono::Utc::now().timestamp() - 100_000
}

/// The writer `w`'s revision as its run records it: checked out, detected, checked back out.
async fn writer_at(p: &Path, w: &str, back: &str) -> Revision {
    git(p, &["checkout", "-q", w]);
    let r = detect(p, &[], &[], false).await.revision;
    git(p, &["checkout", "-q", back]);
    r
}

/// A squash of the writer's branch committed in the same second its run started, after the main
/// line moved outside the configuration: contained when the writer's commit is here (it is not
/// one of the writer's ancestors, so it came after); without it the second cannot be ordered.
#[tokio::test]
async fn test_same_second_squash_after_main_moved_is_refused_once() {
    let d = repo();
    let p = d.path();
    let t = t0();
    git_at(p, t, &["commit", "-q", "--amend", "--no-edit"]);
    git(p, &["checkout", "-q", "-b", "feat"]);
    std::fs::write(p.join("feat.tf"), "resource \"terraform_data\" \"f\" {}\n").unwrap();
    let w = commit_at(p, t + 10, "feat");
    git(p, &["checkout", "-q", "main"]);
    std::fs::create_dir(p.join("docs")).unwrap();
    std::fs::write(p.join("docs/notes"), "moved\n").unwrap();
    commit_at(p, t + 15, "docs");
    let written = t + 20; // the writer's run started
    git(p, &["merge", "-q", "--squash", "feat"]);
    git_at(p, written, &["commit", "-q", "-m", "squash"]);
    // The main line changes its configuration after: only the squash can match the writer.
    std::fs::write(p.join("later.tf"), "resource \"terraform_data\" \"l\" {}\n").unwrap();
    commit_at(p, t + 30, "later");
    let wr = writer_at(p, &w, "main").await;
    let current = detect(p, &[], &[], false).await;
    let mut c = Checker::new(&current);
    let (tree, hash) = (wr.tree.as_deref(), wr.config_hash.as_deref());
    // Committed in the second the run started: it cannot be shown to come after it. Refused
    // (once: `-allow-stale-for` takes the resource over).
    assert_eq!(
        c.contains_hashed(&w, tree, Some(written), hash).await,
        Verdict::Stale("not_contained")
    );
    // One second later is not the same second: contained.
    assert_eq!(
        c.contains_hashed(&w, tree, Some(written - 1), hash).await,
        Verdict::Contained
    );
    let absent = "0123456789abcdef0123456789abcdef01234567";
    assert_eq!(
        c.contains_hashed(absent, tree, Some(written), hash).await,
        Verdict::Stale("not_contained")
    );
}

/// A writer that returned the configuration files to an older commit's in the same second its
/// run started (and that commit too): still refused, the files being an old state that came back.
#[tokio::test]
async fn test_same_second_revert_refused() {
    let d = repo();
    let p = d.path();
    let t = t0();
    git_at(p, t, &["commit", "-q", "--amend", "--no-edit"]);
    let old = git(p, &["rev-parse", "HEAD"]);
    std::fs::write(p.join("main.tf"), "resource \"terraform_data\" \"b\" {}\n").unwrap();
    let changed = commit_at(p, t, "b");
    // The writer sets main.tf back to the old commit's, with a file outside the configuration
    // (so its tree is no ancestor's), all in the second its run starts.
    git(p, &["checkout", "-q", "-b", "w"]);
    git(p, &["checkout", "-q", &old, "--", "main.tf"]);
    std::fs::create_dir(p.join("docs")).unwrap();
    std::fs::write(p.join("docs/notes"), "w\n").unwrap();
    let w = commit_at(p, t, "back to a");
    git(p, &["checkout", "-q", "main"]);
    std::fs::write(p.join("other.txt"), "later\n").unwrap();
    commit_at(p, t + 5, "outside the configuration");
    let wr = writer_at(p, &w, "main").await;
    let current = detect(p, &[], &[], false).await;
    assert_ne!(current.revision.config_hash, wr.config_hash);
    assert_eq!(
        git(p, &["rev-parse", "HEAD~1"]),
        changed,
        "main is at the change w reverted"
    );
    let mut c = Checker::new(&current);
    let (tree, hash) = (wr.tree.as_deref(), wr.config_hash.as_deref());
    assert_eq!(
        c.contains_hashed(&w, tree, Some(t), hash).await,
        Verdict::Stale("not_contained")
    );
    let absent = "0123456789abcdef0123456789abcdef01234567";
    assert_eq!(
        c.contains_hashed(absent, tree, Some(t), hash).await,
        Verdict::Stale("not_contained")
    );
}

/// Atlantis's merge checkout: the writer is its local merge of the pull request's branch (never
/// pushed, so absent here), then the forge merges the branch with a merge commit. The main
/// line then holds the writer's tree twice, at the branch head (before the run) and at the
/// forge's merge (after), and an older commit with the writer's tree proves nothing: refused
/// (once; a human's `-allow-stale-for` takes the resource over), also when the main line moved
/// outside the configuration before the forge's merge. Recognising it is future work.
#[tokio::test]
async fn test_atlantis_merge_checkout() {
    for moved in [false, true] {
        let d = repo();
        let p = d.path();
        let t = t0();
        git_at(p, t, &["commit", "-q", "--amend", "--no-edit"]);
        git(p, &["checkout", "-q", "-b", "pr"]);
        std::fs::write(p.join("pr.tf"), "resource \"terraform_data\" \"p\" {}\n").unwrap();
        let head = commit_at(p, t + 10, "pr");
        // Atlantis's merge of pr into main (main has not moved: its tree is pr's).
        git(p, &["checkout", "-q", "main"]);
        git_at(
            p,
            t + 20,
            &["merge", "-q", "--no-ff", "-m", "atlantis-merge", "pr"],
        );
        let atlantis = git(p, &["rev-parse", "HEAD"]);
        let wr = detect(p, &[], &[], false).await.revision;
        assert_eq!(
            wr.tree.as_deref().unwrap(),
            git(p, &["rev-parse", &format!("{head}^{{tree}}")])
        );
        git(p, &["reset", "-q", "--hard", "HEAD~1"]);
        let written = t + 21; // its run
        if moved {
            std::fs::create_dir(p.join("docs")).unwrap();
            std::fs::write(p.join("docs/notes"), "moved\n").unwrap();
            commit_at(p, t + 22, "docs");
        }
        git_at(
            p,
            t + 24,
            &["merge", "-q", "--no-ff", "-m", "forge merge", "pr"],
        );
        // The main line changes its configuration after: only the history can match the writer.
        std::fs::write(p.join("later.tf"), "resource \"terraform_data\" \"l\" {}\n").unwrap();
        commit_at(p, t + 30, "later");
        // The local merge commit is gone (Atlantis never pushes it).
        git(p, &["reflog", "expire", "--expire=now", "--all"]);
        git(p, &["gc", "-q", "--prune=now"]);
        assert!(Command::new("git")
            .current_dir(p)
            .args(["cat-file", "-e", &format!("{atlantis}^{{commit}}")])
            .status()
            .map(|s| !s.success())
            .unwrap());
        let current = detect(p, &[], &[], false).await;
        let mut c = Checker::new(&current);
        let (tree, hash) = (wr.tree.as_deref(), wr.config_hash.as_deref());
        assert_eq!(
            c.contains_hashed(&atlantis, tree, Some(written), hash)
                .await,
            Verdict::Stale("not_contained"),
            "moved: {moved}"
        );
    }
}

/// Main at `o` (keep); `feat` adds `gone` (B). The writer R reverts B locally (o's tree and files)
/// and is applied at `written`, destroying `gone`. Returns (o, B, R's tree, R's hash).
async fn revert_after_feature(p: &Path, t: i64) -> (String, String, String, String) {
    git_at(p, t, &["commit", "-q", "--amend", "--no-edit"]);
    let o = git(p, &["rev-parse", "HEAD"]);
    let r = detect(p, &[], &[], false).await.revision;
    git(p, &["checkout", "-q", "-b", "feat"]);
    std::fs::write(
        p.join("gone.tf"),
        "resource \"terraform_data\" \"gone\" {}\n",
    )
    .unwrap();
    let b = commit_at(p, t + 10, "add gone");
    git(p, &["checkout", "-q", "main"]);
    (o, b, r.tree.unwrap(), r.config_hash.unwrap())
}

/// Cold-review blocker, scenario 1: R (never pushed) put back o's files; after its run Carol
/// commits a README on main (o's files again, a later commit), and Bob merges `feat` (which
/// declares `gone`). That later commit is no merge of R's branch: re-creating `gone` is refused.
#[tokio::test]
async fn test_a_later_unrelated_commit_does_not_match_a_revert() {
    let d = repo();
    let p = d.path();
    let t = t0();
    let (_, _, r_tree, r_hash) = revert_after_feature(p, t).await;
    let written = t + 20;
    std::fs::write(p.join("README"), "hello\n").unwrap();
    commit_at(p, t + 30, "readme");
    git_at(
        p,
        t + 40,
        &["merge", "-q", "--no-ff", "-m", "merge feat", "feat"],
    );
    let current = detect(p, &[], &[], false).await;
    let mut c = Checker::new(&current);
    let absent = "0123456789abcdef0123456789abcdef01234567";
    assert_eq!(
        c.contains_hashed(absent, Some(&r_tree), Some(written), Some(&r_hash))
            .await,
        Verdict::Stale("not_contained")
    );
}

/// Scenario 2: R pushed (here), touching a file outside the configuration too (so its tree is no
/// ancestor's): o, one of R's own ancestors, has R's files, which proves nothing.
#[tokio::test]
async fn test_a_present_revert_is_not_matched_by_its_ancestor() {
    let d = repo();
    let p = d.path();
    let t = t0();
    revert_after_feature(p, t).await;
    git(p, &["checkout", "-q", "-b", "r", "feat"]);
    git(p, &["rm", "-q", "gone.tf"]);
    std::fs::write(p.join("notes.txt"), "r\n").unwrap();
    let r = commit_at(p, t + 15, "revert gone");
    let wr = writer_at(p, &r, "main").await;
    let written = t + 20;
    std::fs::write(p.join("README"), "hello\n").unwrap();
    commit_at(p, t + 30, "readme");
    git_at(
        p,
        t + 40,
        &["merge", "-q", "--no-ff", "-m", "merge feat", "feat"],
    );
    let current = detect(p, &[], &[], false).await;
    let mut c = Checker::new(&current);
    let (tree, hash) = (wr.tree.as_deref(), wr.config_hash.as_deref());
    assert_eq!(
        c.contains_hashed(&r, tree, Some(written), hash).await,
        Verdict::Stale("not_contained")
    );
}

/// Scenario 3: Carol's later commit is empty, so it has R's (o's) tree exactly: still no merge of
/// R's branch, refused (as the single-match rule did before).
#[tokio::test]
async fn test_a_later_empty_commit_does_not_match_a_revert() {
    let d = repo();
    let p = d.path();
    let t = t0();
    let (_, _, r_tree, r_hash) = revert_after_feature(p, t).await;
    let written = t + 20;
    git_at(p, t + 30, &["commit", "-q", "--allow-empty", "-m", "empty"]);
    git_at(
        p,
        t + 40,
        &["merge", "-q", "--no-ff", "-m", "merge feat", "feat"],
    );
    let current = detect(p, &[], &[], false).await;
    let mut c = Checker::new(&current);
    let absent = "0123456789abcdef0123456789abcdef01234567";
    assert_eq!(
        c.contains_hashed(absent, Some(&r_tree), Some(written), Some(&r_hash))
            .await,
        Verdict::Stale("not_contained")
    );
    // The same history in a depth-2 clone (o, R's files before the run, is not in it): the
    // empty commit is a lone match, which proves nothing there.
    let shallow = tempfile::tempdir().unwrap();
    let url = format!("file://{}", p.display());
    let dest = shallow.path().join("c");
    git(
        shallow.path(),
        &["clone", "-q", "--depth", "2", &url, dest.to_str().unwrap()],
    );
    let current = detect(&dest, &[], &[], false).await;
    assert!(current.repo.as_ref().unwrap().shallow);
    let mut c = Checker::new(&current);
    assert_eq!(
        c.contains_hashed(absent, Some(&r_tree), Some(written), Some(&r_hash))
            .await,
        Verdict::Unknown("shallow")
    );
}

/// A branch stacked on another (re-reviews 2 and 3). Main R; A (a branch base, R + a.tf); B on
/// A adds `gone` and is applied; the writer (absent, parent B as its run recorded) reverts B to
/// A's tree; after its run main takes A (by a merge, a squash, or a cherry-pick as "rebase and
/// merge" does), then `feat` (B, `gone`). A, made before the run with the writer's tree, is an
/// old state: refused, however A landed.
#[tokio::test]
async fn test_a_stacked_branch_landed_later_does_not_match() {
    for how in ["merge", "squash", "cherry-pick"] {
        let d = repo();
        let p = d.path();
        let t = t0();
        git_at(p, t, &["commit", "-q", "--amend", "--no-edit"]);
        git(p, &["checkout", "-q", "-b", "base"]);
        std::fs::write(p.join("a.tf"), "resource \"terraform_data\" \"a\" {}\n").unwrap();
        let a = commit_at(p, t + 5, "a");
        let wr = detect(p, &[], &[], false).await.revision;
        git(p, &["checkout", "-q", "-b", "feat"]);
        std::fs::write(
            p.join("gone.tf"),
            "resource \"terraform_data\" \"gone\" {}\n",
        )
        .unwrap();
        commit_at(p, t + 10, "gone");
        let written = t + 20; // the writer's run (a revert of B, never pushed)
        git(p, &["checkout", "-q", "main"]);
        match how {
            "merge" => {
                git_at(p, t + 30, &["merge", "-q", "--no-ff", "-m", "base", "base"]);
            }
            "squash" => {
                git(p, &["merge", "-q", "--squash", "base"]);
                git_at(p, t + 30, &["commit", "-q", "-m", "base (squash)"]);
            }
            _ => {
                git_at(p, t + 30, &["cherry-pick", &a]);
            }
        }
        assert_eq!(
            git(p, &["rev-parse", "HEAD^{tree}"]),
            wr.tree.clone().unwrap()
        );
        git_at(p, t + 40, &["merge", "-q", "--no-ff", "-m", "feat", "feat"]);
        let current = detect(p, &[], &[], false).await;
        let mut c = Checker::new(&current);
        let absent = "0123456789abcdef0123456789abcdef01234567";
        let (tree, hash) = (wr.tree.as_deref(), wr.config_hash.as_deref());
        assert_eq!(
            c.contains_hashed(absent, tree, Some(written), hash).await,
            Verdict::Stale("not_contained"),
            "{how}"
        );
    }
}

/// Re-review 3, a2: the writer is here, and a commit with its exact tree made before its run
/// (on a parallel line, not one of its ancestors) is in this history: an old state, refused.
#[tokio::test]
async fn test_a_present_writer_is_not_matched_by_an_older_parallel_commit() {
    let d = repo();
    let p = d.path();
    let t = t0();
    git_at(p, t, &["commit", "-q", "--amend", "--no-edit"]);
    // A parallel line adds a.tf: tree {main, a}.
    git(p, &["checkout", "-q", "-b", "side"]);
    std::fs::write(p.join("a.tf"), "resource \"terraform_data\" \"a\" {}\n").unwrap();
    commit_at(p, t + 1, "side a");
    // feat adds a.tf and gone; the writer W removes gone again: W's tree is side's.
    git(p, &["checkout", "-q", "-b", "feat", "main"]);
    std::fs::write(p.join("a.tf"), "resource \"terraform_data\" \"a\" {}\n").unwrap();
    std::fs::write(
        p.join("gone.tf"),
        "resource \"terraform_data\" \"gone\" {}\n",
    )
    .unwrap();
    commit_at(p, t + 5, "a and gone");
    git(p, &["rm", "-q", "gone.tf"]);
    let w = commit_at(p, t + 10, "remove gone");
    let wr = writer_at(p, &w, "main").await;
    let written = t + 20;
    // C: main merges side, then feat's first commit (gone) only.
    git_at(p, t + 30, &["merge", "-q", "--no-ff", "-m", "side", "side"]);
    git_at(
        p,
        t + 40,
        &["merge", "-q", "--no-ff", "-m", "feat~1", "feat~1"],
    );
    let current = detect(p, &[], &[], false).await;
    let mut c = Checker::new(&current);
    let (tree, hash) = (wr.tree.as_deref(), wr.config_hash.as_deref());
    assert_eq!(
        c.contains_hashed(&w, tree, Some(written), hash).await,
        Verdict::Stale("not_contained")
    );
}

/// Re-review 3, a3: more commits than the history limit since the run, all with the writer's
/// files (a revert of its change on the main line, then unrelated commits), hide whether an
/// older commit has them: no match. In this full clone the missing writer is no ancestor
/// either: not contained (0.11.0 said `history_too_long`, which only warned for an update).
#[tokio::test]
async fn test_a_cut_window_is_unknown() {
    let d = repo();
    let p = d.path();
    let t = t0();
    git_at(p, t, &["commit", "-q", "--amend", "--no-edit"]);
    let o_tree = git(p, &["rev-parse", "HEAD^{tree}"]);
    let wr = detect(p, &[], &[], false).await.revision;
    std::fs::write(
        p.join("gone.tf"),
        "resource \"terraform_data\" \"gone\" {}\n",
    )
    .unwrap();
    commit_at(p, t + 10, "gone");
    let written = t + 20; // the writer (absent) reverted `change`
    git(p, &["rm", "-q", "gone.tf"]);
    commit_at(p, t + 30, "revert gone");
    // 2001 commits touching only README, fast.
    let mut stream = String::new();
    for i in 0..2001 {
        let at = t + 31 + i;
        let body = format!("{i}\n");
        stream += &format!(
            "commit refs/heads/main\ncommitter t <t@example.com> {at} +0000\ndata 1\nx\n\
             {}M 100644 inline README\ndata {}\n{body}\n",
            if i == 0 {
                "from refs/heads/main^0\n"
            } else {
                ""
            },
            body.len()
        );
    }
    let mut child = Command::new("git")
        .current_dir(p)
        .args(["fast-import", "--quiet"])
        .stdin(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    use std::io::Write;
    child
        .stdin
        .take()
        .unwrap()
        .write_all(stream.as_bytes())
        .unwrap();
    assert!(child.wait().unwrap().success());
    git(p, &["reset", "-q", "--hard", "main"]);
    // This configuration then changes its files (so it is not the writer's own).
    std::fs::write(p.join("later.tf"), "resource \"terraform_data\" \"l\" {}\n").unwrap();
    commit_at(p, t + 3000, "later");
    let current = detect(p, &[], &[], false).await;
    let mut c = Checker::new(&current);
    let absent = "0123456789abcdef0123456789abcdef01234567";
    assert_eq!(
        c.contains_hashed(
            absent,
            Some(&o_tree),
            Some(written),
            wr.config_hash.as_deref()
        )
        .await,
        Verdict::Stale("not_contained")
    );
}

/// The batched configuration hashes of a configuration in a subdirectory with a `-var-file`
/// outside it are the working tree's: a squash of the writer made after its run, the main line
/// having moved outside the configuration, is matched by them; with the variable file changed
/// in the squash, it is not.
#[tokio::test]
async fn test_hashes_of_a_subdirectory_and_a_var_file() {
    for changed_var in [false, true] {
        let d = repo();
        let p = d.path();
        let t = t0();
        std::fs::create_dir_all(p.join("infra")).unwrap();
        std::fs::create_dir_all(p.join("vars")).unwrap();
        std::fs::write(
            p.join("infra/main.tf"),
            "resource \"terraform_data\" \"a\" {}\n",
        )
        .unwrap();
        std::fs::write(p.join("vars/prod.tfvars"), "x = 1\n").unwrap();
        git(p, &["add", "-A"]);
        git_at(p, t, &["commit", "-q", "--amend", "--no-edit"]);
        let infra = p.join("infra");
        let vars = [p.join("vars/prod.tfvars")];
        git(p, &["checkout", "-q", "-b", "feat"]);
        std::fs::write(
            p.join("infra/b.tf"),
            "resource \"terraform_data\" \"b\" {}\n",
        )
        .unwrap();
        std::fs::write(p.join("vars/prod.tfvars"), "x = 2\n").unwrap();
        commit_at(p, t + 10, "feat");
        let wr = detect(&infra, &[], &vars, false).await.revision;
        git(p, &["checkout", "-q", "main"]);
        let written = t + 20;
        std::fs::create_dir_all(p.join("docs")).unwrap();
        std::fs::write(p.join("docs/notes"), "moved\n").unwrap();
        commit_at(p, t + 15, "docs");
        git(p, &["merge", "-q", "--squash", "feat"]);
        if changed_var {
            std::fs::write(p.join("vars/prod.tfvars"), "x = 3\n").unwrap();
            git(p, &["add", "-A"]);
        }
        git_at(p, t + 25, &["commit", "-q", "-m", "squash"]);
        std::fs::write(
            p.join("infra/later.tf"),
            "resource \"terraform_data\" \"l\" {}\n",
        )
        .unwrap();
        commit_at(p, t + 30, "later");
        git(p, &["branch", "-q", "-D", "feat"]);
        let current = detect(&infra, &[], &vars, false).await;
        assert_ne!(current.revision.config_hash, wr.config_hash);
        let mut c = Checker::new(&current);
        let absent = "0123456789abcdef0123456789abcdef01234567";
        let (tree, hash) = (wr.tree.as_deref(), wr.config_hash.as_deref());
        let want = match changed_var {
            false => Verdict::Contained,
            true => Verdict::Stale("not_contained"),
        };
        assert_eq!(
            c.contains_hashed(absent, tree, Some(written), hash).await,
            want,
            "changed var: {changed_var}"
        );
    }
}

/// Re-review 3, b4: an octopus merge, after the run, of branches that each have the writer's
/// tree (made before its run) is no proof: an older commit with the writer's tree.
#[tokio::test]
async fn test_an_octopus_merge_of_older_branches_does_not_match() {
    for (k, want) in [
        (2, Verdict::Stale("not_contained")),
        (3, Verdict::Stale("not_contained")),
    ] {
        let d = repo();
        let p = d.path();
        let t = t0();
        git_at(p, t, &["commit", "-q", "--amend", "--no-edit"]);
        let mut branches = Vec::new();
        let mut w_tree = String::new();
        for i in 0..k {
            let b = format!("b{i}");
            git(p, &["checkout", "-q", "-b", &b, "main"]);
            std::fs::write(p.join("pr.tf"), "resource \"terraform_data\" \"p\" {}\n").unwrap();
            git(p, &["add", "-A"]);
            git_at(p, t + 10, &["commit", "-q", "-m", &format!("branch {i}")]);
            w_tree = git(p, &["rev-parse", "HEAD^{tree}"]);
            branches.push(b);
        }
        git(p, &["checkout", "-q", "main"]);
        let written = t + 20;
        let mut args = vec!["merge", "-q", "--no-ff", "-m", "octopus"];
        args.extend(branches.iter().map(String::as_str));
        git_at(p, t + 30, &args);
        assert_eq!(git(p, &["rev-parse", "HEAD^{tree}"]), w_tree);
        std::fs::write(p.join("later.tf"), "resource \"terraform_data\" \"l\" {}\n").unwrap();
        commit_at(p, t + 40, "later");
        let current = detect(p, &[], &[], false).await;
        let mut c = Checker::new(&current);
        let absent = "0123456789abcdef0123456789abcdef01234567";
        assert_eq!(
            c.contains_hashed(absent, Some(&w_tree), Some(written), None)
                .await,
            want,
            "{k} branches"
        );
    }
}

/// A saved plan's carried override lets through only the change over the writer it was made
/// over: another run's write at that address since is refused again.
#[test]
fn test_carried_override_names_its_writer() {
    use oxid::revision::{allow_stale_writers, stale_allowed};
    allow_stale_writers(vec![("terraform_data.b".into(), Some("run-1".into()))]);
    assert!(stale_allowed("terraform_data.b", Some("run-1")));
    assert!(!stale_allowed("terraform_data.b", Some("run-2")));
    assert!(!stale_allowed("terraform_data.c", Some("run-1")));
    // A writer with no recorded run names no writer: such an entry lets nothing through.
    allow_stale_writers(vec![("terraform_data.b".into(), None)]);
    assert!(!stale_allowed("terraform_data.b", None));
    allow_stale_writers(Vec::new());
}

/// Re-review 4, s2: the writer is a `merge -s ours` that keeps an older commit A's tree over a
/// newer main B (deleting what B added). A is an old state: a later empty commit with A's tree
/// on a side branch, merged into main, does not make the writer contained.
#[tokio::test]
async fn test_a_merge_keeping_an_older_side_does_not_match() {
    let d = repo();
    let p = d.path();
    let t = t0();
    git_at(p, t, &["commit", "-q", "--amend", "--no-edit"]);
    let a = git(p, &["rev-parse", "HEAD"]);
    std::fs::write(p.join("b.tf"), "resource \"terraform_data\" \"b\" {}\n").unwrap();
    commit_at(p, t + 5, "b");
    git(p, &["checkout", "-q", "--detach", &a]);
    git_at(
        p,
        t + 10,
        &["merge", "-q", "-s", "ours", "--no-edit", "main"],
    );
    let wr = detect(p, &[], &[], false).await.revision;
    let written = t + 20;
    git(p, &["checkout", "-q", "-b", "side", &a]);
    git_at(p, t + 30, &["commit", "-q", "--allow-empty", "-m", "empty"]);
    git(p, &["checkout", "-q", "main"]);
    std::fs::write(p.join("c.tf"), "resource \"terraform_data\" \"c\" {}\n").unwrap();
    commit_at(p, t + 35, "c");
    git_at(p, t + 40, &["merge", "-q", "--no-ff", "-m", "side", "side"]);
    let current = detect(p, &[], &[], false).await;
    let mut c = Checker::new(&current);
    let absent = "0123456789abcdef0123456789abcdef01234567";
    let (tree, hash) = (wr.tree.as_deref(), wr.config_hash.as_deref());
    assert_eq!(
        c.contains_hashed(absent, tree, Some(written), hash).await,
        Verdict::Stale("not_contained")
    );
}

/// Re-review 4, s1: an Atlantis pull request of two commits, the last touching no configuration
/// (P1 adds b, P2 docs only); the main line moves outside the configuration before the forge's
/// merge. P1 and P2 have the writer's files too, before the run: refused once (recognising it
/// is future work), also with the configuration changed and put back between P1 and P2.
#[tokio::test]
async fn test_a_pull_request_whose_last_commit_touches_no_configuration() {
    for changed_between in [false, true] {
        let d = repo();
        let p = d.path();
        let t = t0();
        git_at(p, t, &["commit", "-q", "--amend", "--no-edit"]);
        let main_tf = std::fs::read_to_string(p.join("main.tf")).unwrap();
        git(p, &["checkout", "-q", "-b", "pr"]);
        std::fs::write(p.join("b.tf"), "resource \"terraform_data\" \"b\" {}\n").unwrap();
        commit_at(p, t + 10, "p1");
        if changed_between {
            std::fs::write(p.join("main.tf"), "# changed\n").unwrap();
            commit_at(p, t + 11, "p1b");
            std::fs::write(p.join("main.tf"), &main_tf).unwrap();
        }
        std::fs::create_dir(p.join("docs")).unwrap();
        std::fs::write(p.join("docs/pr"), "docs\n").unwrap();
        commit_at(p, t + 12, "p2");
        // Atlantis's local merge (main has not moved), never pushed.
        git(p, &["checkout", "-q", "--detach", "main"]);
        git_at(
            p,
            t + 15,
            &["merge", "-q", "--no-ff", "-m", "atlantis", "pr"],
        );
        let wr = detect(p, &[], &[], false).await.revision;
        git(p, &["checkout", "-q", "main"]);
        let written = t + 20;
        std::fs::write(p.join("README"), "moved\n").unwrap();
        commit_at(p, t + 22, "readme");
        git_at(p, t + 24, &["merge", "-q", "--no-ff", "-m", "forge", "pr"]);
        std::fs::write(p.join("later.tf"), "resource \"terraform_data\" \"l\" {}\n").unwrap();
        commit_at(p, t + 30, "later");
        let current = detect(p, &[], &[], false).await;
        let mut c = Checker::new(&current);
        let absent = "0123456789abcdef0123456789abcdef01234567";
        let (tree, hash) = (wr.tree.as_deref(), wr.config_hash.as_deref());
        assert_eq!(
            c.contains_hashed(absent, tree, Some(written), hash).await,
            Verdict::Stale("not_contained"),
            "changed between: {changed_between}"
        );
    }
}

/// A promisor remote is detected (git 2.50 does not always set `extensions.partialClone`),
/// apart from 0.11.0's `partial` flag, which it leaves alone; `false` is read as git reads it.
#[tokio::test]
async fn test_promisor_remote_is_detected() {
    let d = repo();
    let p = d.path();
    let r = detect(p, &[], &[], false).await;
    assert!(!r.repo.as_ref().unwrap().promisor);
    git(p, &["config", "remote.origin.promisor", "no"]);
    let r = detect(p, &[], &[], false).await;
    assert!(!r.repo.as_ref().unwrap().promisor);
    git(p, &["config", "remote.origin.promisor", "yes"]);
    let r = detect(p, &[], &[], false).await;
    let info = r.repo.as_ref().unwrap();
    assert!(info.promisor && !info.partial);
}

/// A grafts file (`.git/info/grafts`) that makes a writer on another branch look like this
/// commit's parent is ignored, as replace objects are: still not contained.
#[tokio::test]
async fn test_a_grafts_file_is_ignored() {
    let d = repo();
    let p = d.path();
    git(p, &["checkout", "-q", "-b", "side"]);
    std::fs::write(p.join("side.tf"), "resource \"terraform_data\" \"s\" {}\n").unwrap();
    let w = commit_at(p, t0() + 10, "side");
    let wr = writer_at(p, &w, "main").await;
    std::fs::write(p.join("main2.tf"), "resource \"terraform_data\" \"m\" {}\n").unwrap();
    let c_commit = commit_at(p, t0() + 20, "main");
    let base = git(p, &["rev-parse", "HEAD~1"]);
    std::fs::write(
        p.join(".git/info/grafts"),
        format!("{c_commit} {base} {w}\n"),
    )
    .unwrap();
    let current = detect(p, &[], &[], false).await;
    let mut c = Checker::new(&current);
    let (tree, hash) = (wr.tree.as_deref(), wr.config_hash.as_deref());
    assert_eq!(
        c.contains_hashed(&w, tree, Some(t0() + 15), hash).await,
        Verdict::Stale("not_contained")
    );
}

/// Re-review 5, a1: the writer (absent) is a merge that keeps the pull request's side (its
/// tree) and discards main's change; the pull request then gets an empty "retrigger" commit
/// after the run, and the forge merges it. The writer's tree is in this history twice, before
/// and after the run: an old tree, refused.
#[tokio::test]
async fn test_a_merge_discarding_main_then_a_retrigger_does_not_match() {
    let d = repo();
    let p = d.path();
    let t = t0();
    git_at(p, t, &["commit", "-q", "--amend", "--no-edit"]);
    git(p, &["checkout", "-q", "-b", "pr"]);
    std::fs::write(p.join("README"), "pr\n").unwrap();
    commit_at(p, t + 5, "p");
    let w_tree = git(p, &["rev-parse", "HEAD^{tree}"]);
    let wr = detect(p, &[], &[], false).await.revision;
    git(p, &["checkout", "-q", "main"]);
    std::fs::write(p.join("main.tf"), "resource \"terraform_data\" \"m1\" {}\n").unwrap();
    commit_at(p, t + 10, "m1");
    let written = t + 20;
    git(p, &["checkout", "-q", "pr"]);
    git_at(
        p,
        t + 50,
        &["commit", "-q", "--allow-empty", "-m", "retrigger"],
    );
    git(p, &["checkout", "-q", "main"]);
    git_at(
        p,
        t + 60,
        &["merge", "-q", "--no-ff", "-m", "forge merge", "pr"],
    );
    let current = detect(p, &[], &[], false).await;
    let mut c = Checker::new(&current);
    let absent = "0123456789abcdef0123456789abcdef01234567";
    assert_eq!(
        c.contains_hashed(
            absent,
            Some(&w_tree),
            Some(written),
            wr.config_hash.as_deref()
        )
        .await,
        Verdict::Stale("not_contained")
    );
}

/// An update over the writer `wr` (its commit absent, run started at `written`) through the
/// guard, as an apply checks it: (refused reasons, warned reasons).
async fn guard_update(
    current: &oxid::revision::Current,
    wr: &Revision,
    written: i64,
) -> (Vec<&'static str>, Vec<&'static str>) {
    let item = Item {
        address: "terraform_data.x".into(),
        action: "update",
        kind: Kind::Update,
        writer: Revision {
            commit: Some("0123456789abcdef0123456789abcdef01234567".into()),
            dirty: Some(false),
            worktree: Some("elsewhere".into()),
            run_id: Some("run-w".into()),
            ..wr.clone()
        },
        run: Some(RunWriter {
            started_at: chrono::DateTime::from_timestamp(written, 0)
                .unwrap()
                .to_rfc3339(),
            ..RunWriter::default()
        }),
        last_write: None,
    };
    let out = guard(current, vec![item]).await;
    (
        out.refused.iter().map(|f| f.reason).collect(),
        out.warned.iter().map(|f| f.reason).collect(),
    )
}

/// A writer on a branch since deleted (absent here) added x.tf; the main line then changed its
/// configuration otherwise: no commit here has the writer's tree or files, so 0.11.0 says not
/// contained. A clone with only a promisor remote (git 2.50's partial clone mark) says the
/// same, and the update is refused. So does a clone with `extensions.partialClone`: it holds
/// every commit, so a missing writer is no ancestor (0.11.0 warned there). A shallow clone
/// keeps 0.11.0's verdict (warned for an update): its missing writer may be an ancestor.
#[tokio::test]
async fn test_guard_on_an_update_in_promisor_shallow_and_partial_clones() {
    let d = repo();
    let p = d.path();
    let t = t0();
    git_at(p, t, &["commit", "-q", "--amend", "--no-edit"]);
    git(p, &["checkout", "-q", "-b", "feat"]);
    std::fs::write(p.join("x.tf"), "resource \"terraform_data\" \"x\" {}\n").unwrap();
    commit_at(p, t + 10, "x");
    let wr = detect(p, &[], &[], false).await.revision;
    git(p, &["checkout", "-q", "main"]);
    git(p, &["branch", "-q", "-D", "feat"]);
    let written = t + 20;
    std::fs::write(p.join("y.tf"), "resource \"terraform_data\" \"y\" {}\n").unwrap();
    commit_at(p, t + 30, "y");
    std::fs::write(p.join("z.tf"), "resource \"terraform_data\" \"z\" {}\n").unwrap();
    commit_at(p, t + 40, "z");
    // A full clone: not contained, refused.
    let current = detect(p, &[], &[], false).await;
    assert_eq!(
        guard_update(&current, &wr, written).await,
        (vec!["not_contained"], vec![])
    );
    // Only a promisor remote: the same verdict, refused.
    git(p, &["config", "remote.origin.promisor", "true"]);
    let current = detect(p, &[], &[], false).await;
    let info = current.repo.as_ref().unwrap();
    assert!(info.promisor && !info.partial);
    assert_eq!(
        guard_update(&current, &wr, written).await,
        (vec!["not_contained"], vec![])
    );
    git(p, &["config", "--unset", "remote.origin.promisor"]);
    // extensions.partialClone: every commit is here, refused.
    git(p, &["config", "extensions.partialClone", "origin"]);
    let current = detect(p, &[], &[], false).await;
    assert!(current.repo.as_ref().unwrap().partial);
    assert_eq!(
        guard_update(&current, &wr, written).await,
        (vec!["not_contained"], vec![])
    );
    git(p, &["config", "--unset", "extensions.partialClone"]);
    // A depth-1 clone: 0.11.0's shallow, warned.
    let shallow = tempfile::tempdir().unwrap();
    let url = format!("file://{}", p.display());
    let dest = shallow.path().join("c");
    git(
        shallow.path(),
        &["clone", "-q", "--depth", "1", &url, dest.to_str().unwrap()],
    );
    let mut current = detect(&dest, &[], &[], false).await;
    assert_eq!(
        guard_update(&current, &wr, written).await,
        (vec![], vec!["shallow"])
    );
    // `OXID_STALE_GUARD=strict` (#59): refused.
    current.strict = true;
    assert_eq!(
        guard_update(&current, &wr, written).await,
        (vec!["shallow"], vec![])
    );
}

/// A configuration file that is not UTF-8 hashes as 0.11.0 read it from history (lossily),
/// while the writer's own hash is of its working tree's bytes: a squash of it is not matched
/// by its files, as in 0.11.0.
#[tokio::test]
async fn test_a_non_utf8_configuration_file_hashes_as_0_11_0() {
    let d = repo();
    let p = d.path();
    let t = t0();
    git_at(p, t, &["commit", "-q", "--amend", "--no-edit"]);
    git(p, &["checkout", "-q", "-b", "feat"]);
    std::fs::write(p.join("bin.tfvars"), b"x = \"\xff\"\n").unwrap();
    let w = commit_at(p, t + 10, "binary");
    let wr = writer_at(p, &w, "main").await;
    std::fs::create_dir(p.join("docs")).unwrap();
    std::fs::write(p.join("docs/notes"), "moved\n").unwrap();
    commit_at(p, t + 15, "docs");
    let written = t + 20;
    git(p, &["merge", "-q", "--squash", "feat"]);
    git_at(p, t + 25, &["commit", "-q", "-m", "squash"]);
    std::fs::write(p.join("later.tf"), "resource \"terraform_data\" \"l\" {}\n").unwrap();
    commit_at(p, t + 30, "later");
    let current = detect(p, &[], &[], false).await;
    let mut c = Checker::new(&current);
    let absent = "0123456789abcdef0123456789abcdef01234567";
    let (tree, hash) = (wr.tree.as_deref(), wr.config_hash.as_deref());
    assert_eq!(
        c.contains_hashed(absent, tree, Some(written), hash).await,
        Verdict::Stale("not_contained")
    );
}

/// #127: the writer's run deleted (run retention): only commits made after the row's last
/// write count as containing its writer, never a weaker check than with the run. A parallel
/// commit made before the run has the writer's tree: with the run's start unknown it matched
/// (0.11.1 let the update through); now refused, and the row is named as having no run.
#[tokio::test]
async fn test_a_deleted_writer_run_does_not_weaken_the_guard() {
    let d = repo();
    let p = d.path();
    let t = t0();
    git_at(p, t, &["commit", "-q", "--amend", "--no-edit"]);
    git(p, &["checkout", "-q", "-b", "side"]);
    std::fs::write(p.join("a.tf"), "resource \"terraform_data\" \"a\" {}\n").unwrap();
    commit_at(p, t + 1, "side a");
    git(p, &["checkout", "-q", "-b", "feat", "main"]);
    std::fs::write(p.join("a.tf"), "resource \"terraform_data\" \"a\" {}\n").unwrap();
    std::fs::write(
        p.join("gone.tf"),
        "resource \"terraform_data\" \"gone\" {}\n",
    )
    .unwrap();
    commit_at(p, t + 5, "a and gone");
    git(p, &["rm", "-q", "gone.tf"]);
    let w = commit_at(p, t + 10, "remove gone");
    let wr = writer_at(p, &w, "main").await;
    let written = t + 20;
    // C: main merges side, then feat's first commit (gone) only.
    git_at(p, t + 30, &["merge", "-q", "--no-ff", "-m", "side", "side"]);
    git_at(
        p,
        t + 40,
        &["merge", "-q", "--no-ff", "-m", "feat~1", "feat~1"],
    );
    let at = |s: i64| chrono::DateTime::from_timestamp(s, 0).unwrap().to_rfc3339();
    let current = detect(p, &[], &[], false).await;
    let item = |run: Option<RunWriter>| Item {
        address: "terraform_data.x".into(),
        action: "update",
        kind: Kind::Update,
        writer: Revision {
            run_id: Some("deleted-run".into()),
            ..wr.clone()
        },
        run,
        last_write: Some(at(written)),
    };
    let reasons =
        |o: &oxid::revision::Outcome| o.refused.iter().map(|f| f.reason).collect::<Vec<_>>();
    // With the run: refused.
    let run = RunWriter {
        started_at: at(written),
        ..RunWriter::default()
    };
    let out = guard(&current, vec![item(Some(run))]).await;
    assert_eq!(reasons(&out), ["not_contained"]);
    assert!(out.runs_gone.is_empty());
    // Without it: refused too, and named.
    let out = guard(&current, vec![item(None)]).await;
    assert_eq!(reasons(&out), ["not_contained"]);
    assert_eq!(out.runs_gone, ["terraform_data.x"]);
    // A re-create over a deleting run that is gone, with no last write: no match counts.
    let recreate = Item {
        action: "re-create",
        kind: Kind::Removal,
        last_write: None,
        ..item(None)
    };
    let out = guard(&current, vec![recreate]).await;
    assert_eq!(reasons(&out), ["not_contained"]);
}

/// #82: every planned action, with and without a stored row, and every reason the engine gives
/// one, has its guard treatment. A new `ResourceAction` fails to compile here; a new
/// `*_because_*` reason in the engine without a row in `REASONS` fails the test.
#[test]
fn test_classify_covers_every_action_and_reason() {
    use oxid::executor::engine::ResourceAction as A;
    // Compile-time: every variant is named.
    fn every(a: &A) {
        match a {
            A::Create | A::Update | A::Delete | A::Replace | A::Read | A::NoOp | A::Forget => {}
        }
    }
    let row = |w, k| Check::Row(w, k);
    // (action, row stored, importing, rewrites the writer) -> treatment
    let table: Vec<((A, bool, bool, bool), Check)> = vec![
        ((A::Create, false, false, false), Check::Recreate),
        ((A::Create, false, true, false), Check::Recreate),
        ((A::Create, true, false, false), row("create", Kind::Update)),
        ((A::Update, true, false, false), row("update", Kind::Update)),
        (
            (A::Update, false, false, false),
            Check::Exempt("nothing is stored at the address"),
        ),
        ((A::NoOp, false, true, false), Check::Recreate),
        (
            (A::Replace, true, false, false),
            row("replace", Kind::Removal),
        ),
        (
            (A::Delete, true, false, false),
            row("delete", Kind::Removal),
        ),
        (
            (A::Delete, false, false, false),
            Check::Exempt("nothing is stored at the address"),
        ),
        (
            (A::Forget, true, false, false),
            row("forget", Kind::Removal),
        ),
        ((A::Forget, true, false, true), row("forget", Kind::Removal)),
        ((A::NoOp, true, false, true), row("update", Kind::Update)),
        (
            (A::NoOp, true, false, false),
            Check::Exempt("nothing changes"),
        ),
        (
            (A::Read, true, false, false),
            Check::Exempt("a read writes no resource"),
        ),
        (
            (A::Read, false, false, false),
            Check::Exempt("nothing is stored at the address"),
        ),
    ];
    for ((a, stored, importing, rewrites), want) in &table {
        every(a);
        assert_eq!(
            classify(a, *stored, *importing, *rewrites),
            *want,
            "{a:?} {stored} {importing} {rewrites}"
        );
    }
    // Each reason the engine can give, with the action it goes with: a removal or update is
    // checked whatever the reason.
    const REASONS: &[(&str, A)] = &[
        ("delete_because_no_resource_config", A::Delete),
        ("delete_because_no_module", A::Delete),
        ("delete_because_enabled_false", A::Delete),
        ("delete_because_count_index", A::Delete),
        ("delete_because_each_key", A::Delete),
        ("delete_because_wrong_repetition", A::Delete),
        ("delete_because_no_move_target", A::Delete),
        ("replace_because_tainted", A::Replace),
        ("replace_because_cannot_update", A::Replace),
        ("forgot_because_lifecycle_destroy_in_config", A::Forget),
        ("forgot_because_lifecycle_destroy_in_state", A::Forget),
        ("read_because_config_unknown", A::Read),
        ("read_because_dependency_pending", A::Read),
        ("read_because_check_nested", A::Read),
    ];
    let source = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/src/executor/engine.rs"
    ))
    .unwrap();
    let re = regex::Regex::new(r#""([a-z]+_because_[a-z_]+)""#).unwrap();
    let mut found: Vec<&str> = re
        .captures_iter(&source)
        .map(|c| c.get(1).unwrap().as_str())
        .collect();
    found.sort();
    found.dedup();
    let mut listed: Vec<&str> = REASONS.iter().map(|(r, _)| *r).collect();
    listed.sort();
    assert_eq!(
        found, listed,
        "a reason without a row in REASONS (or a row for a reason gone)"
    );
    for (reason, a) in REASONS {
        let want = match a {
            A::Delete => row("delete", Kind::Removal),
            A::Replace => row("replace", Kind::Removal),
            A::Forget => row("forget", Kind::Removal),
            _ => Check::Exempt("a read writes no resource"),
        };
        assert_eq!(classify(a, true, false, false), want, "{reason}");
    }
}

/// #58: a `.git` that git cannot open (here a worktree file pointing nowhere; in CI, often
/// `dubious ownership`) is not "no repository": git's error is kept for the warning.
#[tokio::test]
async fn test_git_failure_inside_a_repository_is_reported() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path();
    std::fs::write(p.join("main.tf"), "resource \"terraform_data\" \"a\" {}\n").unwrap();
    let plain = detect(p, &[], &[], false).await;
    assert!(plain.git_error.is_none() && plain.revision.commit.is_none());
    std::fs::write(p.join(".git"), "gitdir: /nonexistent/oxid-test\n").unwrap();
    let broken = detect(p, &[], &[], false).await;
    assert!(broken.revision.commit.is_none());
    let e = broken.git_error.expect("git's error");
    // Worded differently across git versions.
    assert!(
        e.contains("not a git repository") || e.contains("does not point to a valid repository"),
        "{e}"
    );
}

/// #60: `git status` does not show edits to files marked skip-worktree or assume-unchanged;
/// they are dirty all the same.
#[tokio::test]
async fn test_skip_worktree_and_assume_unchanged_edits_are_dirty() {
    let d = repo();
    let p = d.path();
    assert_eq!(dirty(p).await, Some(false));
    for flag in ["--skip-worktree", "--assume-unchanged"] {
        git(p, &["update-index", flag, "main.tf"]);
        assert_eq!(dirty(p).await, Some(false), "{flag}, unchanged");
        std::fs::write(p.join("main.tf"), "resource \"terraform_data\" \"b\" {}\n").unwrap();
        assert_eq!(dirty(p).await, Some(true), "{flag}, edited");
        git(
            p,
            &["update-index", &flag.replace("--", "--no-"), "main.tf"],
        );
        git(p, &["checkout", "-q", "--", "main.tf"]);
    }
}

/// #60: a checkout between loading the configuration and detecting its revision is seen: the
/// revision would describe other files than those loaded.
#[tokio::test]
async fn test_a_checkout_between_load_and_detection_is_seen() {
    let d = repo();
    let p = d.path();
    let first = git(p, &["rev-parse", "HEAD"]);
    std::fs::write(p.join("main.tf"), "resource \"terraform_data\" \"b\" {}\n").unwrap();
    git(p, &["commit", "-q", "-am", "b"]);
    oxid::config::loader::load_workspace(p).unwrap();
    assert!(detect(p, &[], &[], false)
        .await
        .changed_since_load
        .is_empty());
    oxid::config::loader::load_workspace(p).unwrap();
    git(p, &["checkout", "-q", &first]);
    let current = detect(p, &[], &[], false).await;
    assert_eq!(current.revision.commit.as_deref(), Some(first.as_str()));
    assert_eq!(
        current.changed_since_load,
        [p.canonicalize().unwrap().join("main.tf")]
    );
    // A file added since the load is seen too.
    oxid::config::loader::load_workspace(p).unwrap();
    std::fs::write(p.join("new.tf"), "").unwrap();
    let current = detect(p, &[], &[], false).await;
    assert_eq!(current.changed_since_load, [p.canonicalize().unwrap()]);
}

/// 0.11.4 (design 0010, 10.4): an update over a writer a depth-1 clone cannot check is warned
/// by default, naming the fix, `OXID_STALE_GUARD=strict` and the 0.12.0 default, and the
/// warning is recorded in the run (`provenance.details.stale_guard_warning`, the run's `provenance_json`); `strict` refuses.
#[test]
fn test_a_shallow_update_is_warned_and_recorded() {
    let root = tempfile::tempdir().unwrap();
    let state = root.path().join("state");
    let oxid = |dir: &Path, args: &[&str], env: &[(&str, &str)]| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
        cmd.current_dir(dir)
            .args(["-c", ".", "-w", state.to_str().unwrap()])
            .args(args)
            .env("NO_COLOR", "1")
            .env("OXID_AGENT_DETECT", "0")
            .env("GIT_CEILING_DIRECTORIES", root.path())
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .stdin(std::process::Stdio::null());
        for k in [
            "OXID_DATABASE_URL",
            "OXID_DATABASE_SCHEMA",
            "OXID_STALE_GUARD",
            "CI",
        ] {
            cmd.env_remove(k);
        }
        cmd.envs(env.iter().copied());
        let o = cmd.output().unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&o.stdout),
            String::from_utf8_lossy(&o.stderr)
        );
        (o.status.success(), text)
    };
    let tf = |old: &str, new: &str| {
        format!(
            "resource \"terraform_data\" \"old\" {{\n  input = \"{old}\"\n}}\n\
             resource \"terraform_data\" \"new\" {{\n  input = \"{new}\"\n}}\n"
        )
    };
    let main = root.path().join("main");
    std::fs::create_dir_all(&main).unwrap();
    git(&main, &["init", "-q", "-b", "main"]);
    let commit = |config: &str| {
        std::fs::write(main.join("main.tf"), config).unwrap();
        git(&main, &["add", "-A"]);
        git(&main, &["commit", "-q", "-m", "c"]);
    };
    commit(&tf("1", "1"));
    for args in [&["init"][..], &["apply", "-auto-approve"]] {
        let (ok, t) = oxid(&main, args, &[]);
        assert!(ok, "{t}");
    }
    commit(&tf("1", "2"));
    let (ok, t) = oxid(&main, &["apply", "-auto-approve"], &[]);
    assert!(ok, "{t}");
    // A later commit changing both: `old`'s writer is two commits back.
    std::thread::sleep(std::time::Duration::from_millis(1100));
    commit(&tf("2", "3"));
    let shallow = root.path().join("shallow");
    let url = format!("file://{}", main.display());
    git(
        root.path(),
        &["clone", "-q", "--depth=1", &url, shallow.to_str().unwrap()],
    );
    let (ok, t) = oxid(&shallow, &["init"], &[]);
    assert!(ok, "{t}");
    let (ok, t) = oxid(
        &shallow,
        &["apply", "-auto-approve"],
        &[("OXID_STALE_GUARD", "strict")],
    );
    assert!(!ok && t.contains("Refusing to change resources"), "{t}");
    let (ok, t) = oxid(&shallow, &["apply", "-auto-approve"], &[]);
    assert!(ok, "{t}");
    for hint in ["git fetch --unshallow", "OXID_STALE_GUARD=strict", "0.12.0"] {
        assert!(t.contains(hint), "{hint}: {t}");
    }
    let db = rusqlite::Connection::open(state.join("oxid.db")).unwrap();
    let provenance: String = db
        .query_row(
            "SELECT provenance_json FROM runs WHERE operation = 'apply' AND status = 'succeeded' \
             ORDER BY started_at DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let p: serde_json::Value = serde_json::from_str(&provenance).unwrap();
    assert_eq!(
        p["stale_guard_warning"],
        serde_json::json!([{"address": "terraform_data.old", "reason": "shallow"}]),
        "{p}"
    );
}
