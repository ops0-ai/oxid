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
    assert_eq!(c.contains(&base, None).await, Verdict::Contained);
    assert_eq!(
        c.contains(&side, None).await,
        Verdict::Stale("not_contained")
    );
    // A commit this full clone does not have is not in its history.
    let absent = "0123456789abcdef0123456789abcdef01234567";
    assert_eq!(
        c.contains(absent, None).await,
        Verdict::Stale("not_contained")
    );
    // ...unless its tree is one of the history's (a squash or rebase of it).
    let base_tree = git(p, &["rev-parse", &format!("{base}^{{tree}}")]);
    assert_eq!(
        c.contains(absent, Some(&base_tree)).await,
        Verdict::Contained
    );
    // Not an id: never passed to git.
    assert!(!is_object_id("--upload-pack=x") && !is_object_id("HEAD"));
    assert_eq!(
        c.contains("--output=x", None).await,
        Verdict::Unknown("unknown_commit")
    );
    // A dirty writer is trusted by its own checkout only.
    let own = Revision {
        commit: Some(base.clone()),
        dirty: Some(true),
        worktree: current.revision.worktree.clone(),
        ..Revision::default()
    };
    assert_eq!(c.writer(&own).await, Some(Verdict::Contained));
    let other = Revision {
        worktree: Some("elsewhere".into()),
        ..own
    };
    assert_eq!(c.writer(&other).await, Some(Verdict::Stale("dirty_writer")));
    assert_eq!(c.writer(&Revision::default()).await, None);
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
