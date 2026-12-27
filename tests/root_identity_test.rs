//! The root identity of the cross-root guard (design 0009, 5.1): remote URLs normalised, the
//! root commit without a remote, none where it cannot be told, git's prefix as the path, and
//! the comparison that folds the path's case.

use std::path::Path;
use std::process::Command;

use oxid::root_identity::{
    compare, detect, normalise_remote, path_tracked, Compared, Remote, RootIdentity,
};

fn url(s: &str) -> Remote {
    Remote::Url(s.to_string())
}

#[test]
fn remote_urls_are_normalised() {
    let cases = [
        (
            "https://github.com/ops0-ai/oxid.git",
            url("url:github.com/ops0-ai/oxid"),
        ),
        (
            "https://github.com/ops0-ai/oxid",
            url("url:github.com/ops0-ai/oxid"),
        ),
        (
            "https://github.com/ops0-ai/oxid/",
            url("url:github.com/ops0-ai/oxid"),
        ),
        (
            "http://git.example.com:8080/a/b.git",
            url("url:git.example.com/a/b"),
        ),
        ("git://git.example.com/a/b", url("url:git.example.com/a/b")),
        (
            "ssh://git@github.com/ops0-ai/oxid.git",
            url("url:github.com/ops0-ai/oxid"),
        ),
        (
            "ssh://git@github.com:22/ops0-ai/oxid.git",
            url("url:github.com/ops0-ai/oxid"),
        ),
        (
            "git@github.com:ops0-ai/oxid.git",
            url("url:github.com/ops0-ai/oxid"),
        ),
        (
            "github.com:ops0-ai/oxid",
            url("url:github.com/ops0-ai/oxid"),
        ),
        (
            "git@github.com:/ops0-ai/oxid.git/",
            url("url:github.com/ops0-ai/oxid"),
        ),
        // Case: host and path folded, `.GIT` too.
        (
            "HTTPS://GitHub.COM/Ops0-AI/Oxid.GIT",
            url("url:github.com/ops0-ai/oxid"),
        ),
        ("ssh://[::1]:2222/a/b", url("url:[::1]/a/b")),
        // Query and fragment dropped.
        (
            "https://git.example.com/a/b.git?ref=x#frag",
            url("url:git.example.com/a/b"),
        ),
        // Azure DevOps: the ssh form is written as the https one.
        (
            "git@ssh.dev.azure.com:v3/Org/Proj/Repo",
            url("url:dev.azure.com/org/proj/_git/repo"),
        ),
        (
            "ssh://git@ssh.dev.azure.com/v3/org/proj/repo",
            url("url:dev.azure.com/org/proj/_git/repo"),
        ),
        (
            "https://org@dev.azure.com/org/proj/_git/repo",
            url("url:dev.azure.com/org/proj/_git/repo"),
        ),
        // Local paths, Windows ones included, and `file:` URLs: no remote.
        ("/srv/git/repo.git", Remote::Local),
        ("../repo", Remote::Local),
        ("./a:b", Remote::Local),
        ("C:\\repos\\oxid", Remote::Local),
        ("C:/repos/oxid", Remote::Local),
        ("\\\\server\\share\\oxid", Remote::Local),
        ("file:///C:/repos/oxid", Remote::Local),
        ("FILE:///srv/repo", Remote::Local),
        // Forms not read: no identity rather than a wrong one.
        ("ftp://example.com/a/b", Remote::Unparsable),
        ("https:///a/b", Remote::Unparsable),
        ("https://example.com", Remote::Unparsable),
        ("host:", Remote::Unparsable),
        ("https://example.com/a b", Remote::Unparsable),
    ];
    for (raw, want) in cases {
        assert_eq!(normalise_remote(raw), want, "{raw}");
    }
}

/// User information is never kept: a CI token in the URL (GitLab's `gitlab-ci-token`), and a
/// token holding a `/` that would otherwise leave its tail in the path.
#[test]
fn credentials_in_remote_urls_are_never_kept() {
    let secret = "glcbt-64_SECRETxyz";
    let cases = [
        format!("https://gitlab-ci-token:{secret}@gitlab.com/group/app.git"),
        format!("https://oauth2:{secret}@gitlab.com/group/app.git"),
        format!("https://{secret}@gitlab.com/group/app.git"),
        format!("ssh://user:{secret}@gitlab.com:2222/group/app.git"),
        format!("https://gitlab.com/group/app.git?private_token={secret}"),
    ];
    for (i, raw) in cases.iter().enumerate() {
        assert_eq!(
            normalise_remote(raw),
            url("url:gitlab.com/group/app"),
            "case {i}"
        );
    }
    // The messages name the case, not the URL: it holds the token.
    for (i, raw) in [
        format!("https://u:{secret}/tail@gitlab.com/group/app.git"),
        format!("user:{secret}@gitlab.com:group/app.git"),
    ]
    .iter()
    .enumerate()
    {
        assert_eq!(normalise_remote(raw), Remote::Unparsable, "case {i}");
    }
    // A one-letter user before the colon reads as a drive letter: a path, no token kept.
    let raw = format!("u:{secret}@gitlab.com:group/app.git");
    assert_eq!(
        normalise_remote(&raw),
        Remote::Local,
        "the drive-letter case"
    );
}

/// A local remote with a multi-byte character in its first bytes is a path; before, oxid
/// panicked slicing it by byte.
#[test]
fn a_multibyte_local_remote_does_not_panic() {
    for raw in ["../Jörg-repo", "Bü", "ö"] {
        assert_eq!(normalise_remote(raw), Remote::Local, "{raw}");
    }
}

#[test]
fn identities_compare() {
    let id = |repo: &str, path: &str| RootIdentity {
        repo: repo.into(),
        path: path.into(),
    };
    let net = id("url:github.com/ops0-ai/oxid", "infra/net");
    assert_eq!(compare(&net, &net.clone()), Compared::Same);
    // A shell on Windows or macOS typing the directory in another case.
    assert_eq!(
        compare(&net, &id("url:github.com/ops0-ai/oxid", "Infra/NET")),
        Compared::Same
    );
    assert_eq!(
        compare(&net, &id("url:github.com/ops0-ai/oxid", "infra/app")),
        Compared::Differs
    );
    // A fork's clone names the fork.
    assert_eq!(
        compare(&net, &id("url:github.com/me/oxid", "infra/net")),
        Compared::Differs
    );
    assert_eq!(
        compare(&net, &id("commit:abc", "infra/net")),
        Compared::Unknown
    );
    // The same repository through https and ssh.
    let (Remote::Url(a), Remote::Url(b)) = (
        normalise_remote("https://github.com/ops0-ai/oxid.git"),
        normalise_remote("git@github.com:ops0-ai/oxid.git"),
    ) else {
        panic!("not URLs");
    };
    assert_eq!(compare(&id(&a, "net"), &id(&b, "net")), Compared::Same);
}

fn git(dir: &Path, args: &[&str]) -> String {
    let o = Command::new("git")
        .current_dir(dir)
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.com",
            "-c",
            "init.defaultBranch=main",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        o.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&o.stderr)
    );
    String::from_utf8_lossy(&o.stdout).trim().to_string()
}

/// A repository with `infra/net/main.tf` committed, and its root commit.
fn repo(dir: &Path) -> String {
    git(dir, &["init", "-q"]);
    std::fs::create_dir_all(dir.join("infra/net")).unwrap();
    std::fs::write(dir.join("infra/net/main.tf"), "").unwrap();
    git(dir, &["add", "."]);
    git(dir, &["commit", "-qm", "first"]);
    std::fs::write(dir.join("README"), "").unwrap();
    git(dir, &["add", "."]);
    git(dir, &["commit", "-qm", "second"]);
    git(dir, &["rev-list", "--max-parents=0", "HEAD"])
}

#[tokio::test]
async fn detect_reads_the_remote_and_the_prefix() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let root = repo(dir);
    // No remote: the root commit, git's prefix without its `/` (none at the top).
    let at = |repo: &str, path: &str| RootIdentity {
        repo: repo.into(),
        path: path.into(),
    };
    let commit = format!("commit:{root}");
    assert_eq!(detect(dir).await, Some(at(&commit, "")));
    assert_eq!(
        detect(&dir.join("infra/net")).await,
        Some(at(&commit, "infra/net"))
    );
    // A local remote counts as none.
    git(dir, &["remote", "add", "origin", "/srv/git/x.git"]);
    assert_eq!(detect(dir).await, Some(at(&commit, "")));
    // A CI origin with a token: normalised, the token nowhere.
    git(
        dir,
        &[
            "remote",
            "set-url",
            "origin",
            "https://gitlab-ci-token:tok123@GitLab.com/Group/Net.git",
        ],
    );
    let id = detect(&dir.join("infra/net")).await.unwrap();
    assert_eq!(id, at("url:gitlab.com/group/net", "infra/net"));
    assert!(!serde_json::to_string(&id).unwrap().contains("tok123"));
    // An origin the normaliser cannot read: no identity (not the root commit).
    git(dir, &["remote", "set-url", "origin", "ftp://example.com/x"]);
    assert_eq!(detect(dir).await, None);
}

#[tokio::test]
async fn detect_gives_none_where_it_cannot_tell() {
    let tmp = tempfile::tempdir().unwrap();
    // Unborn branch, no remote.
    let unborn = tmp.path().join("unborn");
    std::fs::create_dir_all(&unborn).unwrap();
    git(&unborn, &["init", "-q"]);
    assert_eq!(detect(&unborn).await, None);
    // A shallow clone without a remote.
    let full = tmp.path().join("full");
    std::fs::create_dir_all(&full).unwrap();
    repo(&full);
    // A `file://` URL on Windows too (`file:///C:/...`): a plain path clones in full.
    let slashed = full.to_string_lossy().replace('\\', "/");
    let source = match slashed.starts_with('/') {
        true => format!("file://{slashed}"),
        false => format!("file:///{slashed}"),
    };
    git(
        tmp.path(),
        &["clone", "-q", "--depth", "1", &source, "shallow"],
    );
    let shallow = tmp.path().join("shallow");
    git(&shallow, &["remote", "remove", "origin"]);
    assert_eq!(detect(&shallow).await, None);
    // Not a repository (when the temporary directory is in none).
    let plain = tmp.path().join("plain");
    std::fs::create_dir_all(&plain).unwrap();
    let outside = !Command::new("git")
        .current_dir(&plain)
        .args(["rev-parse", "--git-dir"])
        .output()
        .unwrap()
        .status
        .success();
    if outside {
        assert_eq!(detect(&plain).await, None);
        assert_eq!(path_tracked(&plain, "x").await, None);
    }
}

/// A committed `git mv` leaves the old path untracked (the move rule of 5.2).
#[tokio::test]
async fn path_tracked_follows_a_committed_move() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    repo(dir);
    let net = dir.join("infra/net");
    assert_eq!(path_tracked(&net, "infra/net").await, Some(true));
    assert_eq!(path_tracked(dir, "").await, Some(true));
    assert_eq!(path_tracked(dir, "infra/app").await, Some(false));
    git(dir, &["mv", "infra/net", "infra/network"]);
    git(dir, &["commit", "-qm", "move"]);
    let network = dir.join("infra/network");
    assert_eq!(path_tracked(&network, "infra/net").await, Some(false));
    assert_eq!(path_tracked(&network, "infra/network").await, Some(true));
    // A pathspec character is taken literally.
    assert_eq!(path_tracked(&network, "infra/*").await, Some(false));
}
