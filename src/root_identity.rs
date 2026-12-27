//! Which root (repository and directory) a run came from, recorded in its provenance so that
//! one root's run does not write another root's workspace by mistake (design 0009, 5.1). An
//! accident guard, not a security control.

use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::Mutex;

/// The top-level `provenance_json` key holding a run's [`RootIdentity`].
pub const KEY: &str = "root_identity";

/// A root: its normalised repository (`url:<host>/<path>` or `commit:<sha>`) and its path
/// below the repository's top level (git's prefix without the trailing `/`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RootIdentity {
    pub repo: String,
    pub path: String,
}

/// How two identities compare; `Unknown` is treated as no recorded identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compared {
    Same,
    Differs,
    Unknown,
}

static CURRENT: Mutex<Option<RootIdentity>> = Mutex::new(None);

/// The identity of the root in `config_dir`, `None` outside git or when it cannot be told
/// (design 0009, 5.1). The origin's raw URL is never returned, printed or logged: it can hold
/// a token.
pub async fn detect(config_dir: &Path) -> Option<RootIdentity> {
    use crate::revision::git;
    let (0, prefix) = git(config_dir, &["rev-parse", "--show-prefix"]).await? else {
        return None;
    };
    let path = prefix.trim_end_matches(['\r', '\n']).trim_end_matches('/');
    if path.chars().any(char::is_control) {
        return None; // it is echoed in refusals; a path with control characters is not compared
    }
    let remote = match git(config_dir, &["remote", "get-url", "origin"]).await? {
        (0, url) => normalise_remote(url.trim()),
        _ => Remote::Local,
    };
    let repo = match remote {
        Remote::Url(repo) => repo,
        Remote::Unparsable => {
            tracing::debug!("the origin remote's URL is not one oxid reads: no root identity");
            return None;
        }
        Remote::Local => {
            match git(config_dir, &["rev-parse", "--is-shallow-repository"]).await? {
                (0, s) if s.trim() == "false" => {}
                _ => return None,
            }
            let (0, roots) = git(config_dir, &["rev-list", "--max-parents=0", "HEAD"]).await?
            else {
                return None; // an unborn branch
            };
            format!("commit:{}", roots.split_whitespace().min()?)
        }
    };
    Some(RootIdentity {
        repo,
        path: path.to_string(),
    })
}

/// What [`normalise_remote`] made of a remote URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Remote {
    /// `url:<host>/<path>`.
    Url(String),
    /// A local path or a `file:` URL: no remote.
    Local,
    /// A form oxid does not read: no identity.
    Unparsable,
}

/// A remote URL as [`RootIdentity::repo`] records it (design 0009, 5.1, step 3): no scheme,
/// user information, port, query or fragment; lower case; no leading or trailing `/` or
/// trailing `.git`; Azure DevOps' ssh form written as its https form.
pub fn normalise_remote(url: &str) -> Remote {
    let url = url.split(['?', '#']).next().unwrap_or_default();
    if url
        .get(..5)
        .is_some_and(|p| p.eq_ignore_ascii_case("file:"))
    {
        return Remote::Local;
    }
    let (authority, path) = match url.split_once("://") {
        Some((scheme, rest)) => {
            if !["https", "http", "ssh", "git"].contains(&scheme.to_ascii_lowercase().as_str()) {
                return Remote::Unparsable;
            }
            let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
            let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
            let host = match host.strip_prefix('[') {
                Some(v6) => match v6.split_once(']') {
                    Some((addr, _)) => &host[..addr.len() + 2],
                    None => return Remote::Unparsable,
                },
                None => host.split(':').next().unwrap_or_default(),
            };
            (host, path)
        }
        // git's scp form `[user@]host:path`: no `/` or `\` before the colon, and a host of
        // more than one character (so `C:\repo` and `C:/repo` stay paths).
        None => match url.split_once(':') {
            Some((before, path)) if !before.contains(['/', '\\']) => {
                let host = before.rsplit_once('@').map_or(before, |(_, h)| h);
                if host.chars().count() <= 1 {
                    return Remote::Local;
                }
                (host, path)
            }
            _ => return Remote::Local,
        },
    };
    // Lower case before `.git` is dropped, so `Repo.GIT` and `repo` are one repository.
    let path = path.trim_matches('/').to_lowercase();
    let path = path
        .strip_suffix(".git")
        .unwrap_or(&path)
        .trim_end_matches('/');
    // A token in user information that holds a `/` would leave its tail in the path.
    let bad =
        |s: &str| s.is_empty() || s.contains(['@', '\\']) || s.chars().any(char::is_whitespace);
    if bad(authority) || bad(path) || authority.chars().any(char::is_control) {
        return Remote::Unparsable;
    }
    let host = authority.to_ascii_lowercase();
    let path = match (host.as_str(), path.strip_prefix("v3/")) {
        ("ssh.dev.azure.com", Some(rest)) => match rest.split('/').collect::<Vec<_>>()[..] {
            [org, project, repo] => {
                return Remote::Url(format!("url:dev.azure.com/{org}/{project}/_git/{repo}"))
            }
            _ => path,
        },
        _ => path,
    };
    Remote::Url(format!("url:{host}/{path}"))
}

/// Whether `path` (a [`RootIdentity::path`]) holds a file git tracks in the repository of
/// `config_dir`: `None` when git fails (design 0009, 5.1, step 5).
pub async fn path_tracked(config_dir: &Path, path: &str) -> Option<bool> {
    let spec = format!(":(top,literal){path}");
    match crate::revision::git(config_dir, &["ls-files", "-z", "--", &spec]).await? {
        (0, out) => Some(!out.is_empty()),
        _ => None,
    }
}

/// Set this process's identity (once per process at the start of a command; `None` stops
/// later runs of the process from recording one).
pub fn set_current(identity: Option<RootIdentity>) {
    *CURRENT.lock().unwrap_or_else(|p| p.into_inner()) = identity;
}

/// This process's identity: `None` until set, or when there is none.
pub fn current() -> Option<RootIdentity> {
    CURRENT.lock().unwrap_or_else(|p| p.into_inner()).clone()
}

/// The [`KEY`] entry of a run's provenance, when present and well formed.
pub fn from_provenance(provenance: &serde_json::Value) -> Option<RootIdentity> {
    serde_json::from_value(provenance.get(KEY)?.clone()).ok()
}

/// `Unknown` when the repositories are of different kinds (`url:` and `commit:`); `Differs`
/// when the repository differs or the path differs ignoring ASCII case; else `Same`.
pub fn compare(recorded: &RootIdentity, now: &RootIdentity) -> Compared {
    let kind = |repo: &str| repo.split_once(':').map(|(k, _)| k.to_string());
    if kind(&recorded.repo) != kind(&now.repo) {
        return Compared::Unknown;
    }
    if recorded.repo != now.repo || !recorded.path.eq_ignore_ascii_case(&now.path) {
        return Compared::Differs;
    }
    Compared::Same
}
