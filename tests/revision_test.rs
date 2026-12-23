//! `src/revision.rs` (design 0008, 21.4 and 21.5) against real repositories in temp
//! directories: what counts as dirty, and containment cases the end-to-end tests do not reach.

use std::path::Path;
use std::process::Command;

use oxid::revision::{detect, is_object_id, resolve, Checker, Verdict};
use oxid::state::models::Revision;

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
