//! Configuration revisions and the stale-write guard (design 0008, section 21): which commit a
//! run applies, whether a row's last writer is contained in it, and the workspace pin's check.
//! git is run read-only, without network, hooks or prompts, each call under a timeout.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use sha2::{Digest, Sha256};

use crate::state::models::{Pin, Revision, RunWriter};

const GIT_TIMEOUT: Duration = Duration::from_secs(10);
/// Commits of C's history the tree search reads at most (design 0008, 21.5 step 5).
const HISTORY_LIMIT: usize = 2000;

/// [`HISTORY_LIMIT`]; debug builds take `OXID_TEST_HISTORY_LIMIT` instead (the tests' way to
/// reach it with few commits).
fn history_limit() -> usize {
    #[cfg(debug_assertions)]
    if let Some(n) = std::env::var("OXID_TEST_HISTORY_LIMIT")
        .ok()
        .and_then(|v| v.parse().ok())
    {
        return n;
    }
    HISTORY_LIMIT
}

/// This run's revision, and the repository that answers containment questions.
#[derive(Debug, Clone, Default)]
pub struct Current {
    /// `run_id` is never set here.
    pub revision: Revision,
    pub repo: Option<Repo>,
    /// The parents of `revision.commit` (`HEAD^@` when detected), recorded with the run in its
    /// provenance (`config_parents`); `None` when not known (another commit's plan).
    pub parents: Option<Vec<String>>,
}

#[derive(Debug, Clone)]
pub struct Repo {
    pub top: PathBuf,
    pub shallow: bool,
    pub partial: bool,
    /// The configuration directories and variable files, relative to `top` (21.4 step 4).
    pub dirs: Vec<PathBuf>,
    pub vars: Vec<PathBuf>,
    pub yaml: bool,
}

/// How a writer's revision relates to this run's commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Contained,
    /// Refused for every change; the reason code.
    Stale(&'static str),
    /// Refused for removals, warned for updates; the reason code.
    Unknown(&'static str),
}

// ─── Process state ───

#[derive(Default)]
struct Process {
    current: Option<Current>,
    /// Rows written with a warning only: they keep their stored writer (21.3).
    keep: HashMap<String, Revision>,
    /// Addresses `-allow-stale` let through, for the run row.
    overridden: Vec<String>,
    allow_stale: bool,
    /// `-allow-stale-for` addresses: only these are let through (TT-5).
    allow_stale_for: Vec<String>,
    /// A saved plan's overrides: (address, the writer's run it was let through over); only
    /// that writer's change is let through again.
    allow_stale_writers: Vec<(String, Option<String>)>,
    /// What this run let through: (address, writer's run), for a saved plan to carry.
    overridden_writers: Vec<(String, Option<String>)>,
}

static PROCESS: Mutex<Option<Process>> = Mutex::new(None);

fn with<T>(f: impl FnOnce(&mut Process) -> T) -> T {
    let mut p = PROCESS.lock().unwrap();
    f(p.get_or_insert_with(Process::default))
}

pub fn set_current(current: Current) {
    with(|p| p.current = Some(current));
}

/// This run's revision, once `set_current` was called.
pub fn current() -> Option<Current> {
    with(|p| p.current.clone())
}

/// `-allow-stale` (every refused address) and `-allow-stale-for` (only these).
pub fn set_allow_stale(all: bool, only: Vec<String>) {
    with(|p| {
        p.allow_stale = all;
        p.allow_stale_for = only;
    });
}

/// What this run's overrides let through: (address, the writer's run), as a saved plan
/// records them.
pub fn overridden_writers() -> Vec<(String, Option<String>)> {
    with(|p| p.overridden_writers.clone())
}

/// A saved plan's overrides (see [`overridden_writers`]), which its apply carries: each lets
/// through only the change over the writer it was made over.
pub fn allow_stale_writers(overrides: Vec<(String, Option<String>)>) {
    with(|p| p.allow_stale_writers = overrides);
}

/// Whether either override was given (recorded as `runs.allow_stale`).
pub fn allow_stale() -> bool {
    with(|p| p.allow_stale || !p.allow_stale_for.is_empty() || !p.allow_stale_writers.is_empty())
}

/// Whether an override lets the refused change at `address`, last written by run `writer`,
/// through.
pub fn stale_allowed(address: &str, writer: Option<&str>) -> bool {
    with(|p| {
        p.allow_stale
            || p.allow_stale_for.iter().any(|a| a == address)
            // A writer without a recorded run is no writer to name: never carried.
            || (p.allow_stale_writers.iter())
                .any(|(a, w)| a == address && w.is_some() && w.as_deref() == writer)
    })
}

pub fn set_keep(keep: HashMap<String, Revision>) {
    with(|p| p.keep = keep);
}

/// What the overrides let through: (address, the writer's run).
pub fn set_overridden(overridden: Vec<(String, Option<String>)>) {
    with(|p| {
        p.overridden = overridden.iter().map(|(a, _)| a.clone()).collect();
        p.overridden_writers = overridden;
    });
}

pub fn overridden() -> Vec<String> {
    with(|p| p.overridden.clone())
}

/// The revision a row written at `address` by this run takes: the stored one when the guard
/// let the change through with a warning only, else this run's (empty outside a run that
/// detected one).
pub fn stamp(address: &str, run_id: Option<&str>) -> Revision {
    with(|p| match p.keep.get(address) {
        // The writer it could not check stays; the run that wrote the row is recorded, so a
        // later run must contain that run's commit too (see `guard`).
        Some(kept) => Revision {
            run_id: run_id.map(str::to_string).or_else(|| kept.run_id.clone()),
            ..kept.clone()
        },
        None => {
            let mut r = p
                .current
                .as_ref()
                .map(|c| c.revision.clone())
                .unwrap_or_default();
            r.run_id = run_id.map(str::to_string);
            r
        }
    })
}

// ─── git ───

/// A full commit or tree id (SHA-1 or SHA-256): only these reach git from stored values.
pub fn is_object_id(s: &str) -> bool {
    matches!(s.len(), 40 | 64) && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// `git -C dir args`: its exit code and stdout, `None` when it could not run or timed out.
async fn git(dir: &Path, args: &[&str]) -> Option<(i32, String)> {
    let (code, out) = git_raw(dir, args, None).await?;
    Some((code, String::from_utf8_lossy(&out).into_owned()))
}

/// [`git`] with `input` on its stdin, and its stdout as bytes.
async fn git_raw(dir: &Path, args: &[&str], input: Option<&[u8]>) -> Option<(i32, Vec<u8>)> {
    let mut cmd = tokio::process::Command::new("git");
    // None of oxid's own secrets for git, its ssh and credential helpers.
    for name in crate::provenance::child_env(|k| std::env::var(k).ok()).1 {
        cmd.env_remove(name);
    }
    for c in [
        "protocol.allow=never",
        "core.hooksPath=/dev/null",
        "core.fsmonitor=false",
        "color.ui=never",
    ] {
        cmd.arg("-c").arg(c);
    }
    cmd.arg("-C")
        .arg(dir)
        .args(args)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        // No grafts file either: it would rewrite history as replace objects do.
        .env("GIT_GRAFT_FILE", "/nonexistent/oxid-no-grafts")
        .env_remove("GIT_DIR")
        .env_remove("GIT_COMMON_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env_remove("GIT_OBJECT_DIRECTORY")
        .env_remove("GIT_ALTERNATE_OBJECT_DIRECTORIES")
        .stdin(match input {
            Some(_) => std::process::Stdio::piped(),
            None => std::process::Stdio::null(),
        })
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    let run = async {
        let mut child = cmd.spawn().ok()?;
        let stdin = child.stdin.take();
        // Written while stdout is read, so a large input and output cannot block each other.
        let feed = async move {
            if let (Some(data), Some(mut stdin)) = (input, stdin) {
                use tokio::io::AsyncWriteExt;
                let _ = stdin.write_all(data).await;
            } // dropped: end of input
        };
        let (_, out) = tokio::join!(feed, child.wait_with_output());
        out.ok()
    };
    let out = tokio::time::timeout(GIT_TIMEOUT, run).await.ok()??;
    let code = out.status.code()?;
    Some((code, out.stdout))
}

/// stdout of a git call that succeeded.
async fn git_ok(dir: &Path, args: &[&str]) -> Option<String> {
    match git(dir, args).await? {
        (0, out) => Some(out),
        _ => None,
    }
}

// ─── Detection (21.4) ───

/// Whether a file name is one of the configuration files 21.4 step 4 counts.
fn is_config_file(name: &str, yaml: bool) -> bool {
    crate::hcl::is_config_file(name)
        || name.ends_with(".tfvars")
        || name.ends_with(".tfvars.json")
        || (yaml && (name.ends_with(".yaml") || name.ends_with(".yml")))
}

/// The revision of the configuration in `config_dir` (with its local module directories and
/// `-var-file`s), and its repository.
pub async fn detect(
    config_dir: &Path,
    module_dirs: &[PathBuf],
    var_files: &[PathBuf],
    yaml: bool,
) -> Current {
    let canonical = |p: &Path| std::fs::canonicalize(p).ok();
    let mut dirs: Vec<PathBuf> = std::iter::once(config_dir)
        .chain(module_dirs.iter().map(PathBuf::as_path))
        .filter_map(canonical)
        .collect();
    dirs.sort();
    dirs.dedup();
    let vars: Vec<PathBuf> = var_files.iter().filter_map(|p| canonical(p)).collect();
    let top = git_ok(config_dir, &["rev-parse", "--show-toplevel"])
        .await
        .and_then(|t| canonical(Path::new(t.trim())));
    let head = match &top {
        Some(top) => git_ok(top, &["rev-parse", "HEAD^{commit}", "HEAD^{tree}"]).await,
        None => None,
    };
    let ids: Vec<&str> = head.as_deref().map_or(vec![], |h| h.lines().collect());
    let (Some(top), [commit, tree]) = (top.clone(), ids.as_slice()) else {
        let base = canonical(config_dir).unwrap_or_else(|| config_dir.to_path_buf());
        return Current {
            revision: Revision {
                config_hash: Some(files_hash(&base, &dirs, &vars, yaml)),
                ..Revision::default()
            },
            repo: None,
            parents: None,
        };
    };
    if !is_object_id(commit) || !is_object_id(tree) {
        return Current::default();
    }
    let inside = |p: &PathBuf| p.strip_prefix(&top).ok().map(Path::to_path_buf);
    let rel_dirs: Vec<PathBuf> = dirs.iter().filter_map(inside).collect();
    let rel_vars: Vec<PathBuf> = vars.iter().filter_map(inside).collect();
    let dirty = is_dirty(&top, &rel_dirs, &rel_vars, yaml).await;
    let shallow = git_ok(&top, &["rev-parse", "--is-shallow-repository"])
        .await
        .is_some_and(|s| s.trim() == "true");
    // git 2.50 marks a partial clone's remote (`remote.<name>.promisor`), not always
    // `extensions.partialClone`.
    let partial = git_ok(&top, &["config", "--get", "extensions.partialClone"])
        .await
        .is_some_and(|s| !s.trim().is_empty())
        || git_ok(
            &top,
            &[
                "config",
                "--type=bool",
                "--get-regexp",
                r"^remote\..*\.promisor$",
            ],
        )
        .await
        .is_some_and(|s| s.lines().any(|l| l.trim_end().ends_with(" true")));
    let parents = git_ok(&top, &["rev-parse", "HEAD^@"]).await.map(|out| {
        (out.lines().map(str::trim))
            .filter(|l| is_object_id(l))
            .map(str::to_string)
            .collect()
    });
    let worktree = {
        let mut h = Sha256::new();
        h.update(crate::state::lock::hostname().as_bytes());
        h.update([0]);
        h.update(top.as_os_str().as_encoded_bytes());
        hex::encode(h.finalize())
    };
    // Hashed relative to the top level, so the hash is the same on every machine.
    let inside_top = |v: &Vec<PathBuf>| -> Vec<PathBuf> {
        v.iter().filter(|d| d.starts_with(&top)).cloned().collect()
    };
    let (dirs_inside, vars_inside) = (inside_top(&dirs), inside_top(&vars));
    Current {
        revision: Revision {
            commit: Some(commit.to_string()),
            dirty: Some(dirty),
            tree: Some(tree.to_string()),
            worktree: Some(worktree),
            config_hash: Some(files_hash(&top, &dirs_inside, &vars_inside, yaml)),
            run_id: None,
        },
        repo: Some(Repo {
            top,
            shallow,
            partial,
            dirs: rel_dirs,
            vars: rel_vars,
            yaml,
        }),
        parents,
    }
}

/// Whether a configuration file directly in `dirs`, or one of `vars`, is changed, untracked or
/// ignored but present (all relative to the top level). A git failure is dirty.
async fn is_dirty(top: &Path, dirs: &[PathBuf], vars: &[PathBuf], yaml: bool) -> bool {
    let mut args: Vec<String> = [
        "status",
        "--porcelain=v1",
        "-z",
        "--untracked-files=all",
        // Files in ignored directories one by one (`matching` would show only the directory).
        "--ignored=traditional",
        "--",
    ]
    .map(String::from)
    .to_vec();
    // Only the files directly in each directory (`*` does not cross `/` in glob magic), so a
    // large tree under the configuration is never walked; names are escaped, never globs.
    let escape = |p: &Path| {
        let s = p.to_string_lossy();
        s.chars()
            .flat_map(|c| match c {
                '*' | '?' | '[' | ']' | '\\' => vec!['\\', c],
                c => vec![c],
            })
            .collect::<String>()
    };
    let mut exts = vec![
        "tf",
        "tf.json",
        "tofu",
        "tofu.json",
        "tfvars",
        "tfvars.json",
    ];
    if yaml {
        exts.extend(["yaml", "yml"]);
    }
    for dir in dirs {
        let prefix = match dir.as_os_str().is_empty() {
            true => String::new(),
            false => format!("{}/", escape(dir)),
        };
        args.extend(exts.iter().map(|e| format!(":(glob){prefix}*.{e}")));
    }
    args.extend(vars.iter().map(|v| format!(":(literal){}", v.display())));
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let Some(out) = git_ok(top, &args).await else {
        return true;
    };
    let counts = |path: &str| {
        let path = Path::new(path.trim_end_matches('/'));
        let parent = path.parent().unwrap_or(Path::new(""));
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        vars.iter().any(|v| v == path)
            || (dirs.iter().any(|d| d == parent) && is_config_file(name, yaml))
    };
    let mut tokens = out.split('\0');
    while let Some(entry) = tokens.next() {
        if entry.len() < 4 {
            continue;
        }
        let (status, path) = entry.split_at(3);
        // A rename or copy, in either column, is followed by its original path.
        let original = match status.contains('R') || status.contains('C') {
            true => tokens.next(),
            false => None,
        };
        if counts(path) || original.is_some_and(counts) {
            return true;
        }
    }
    false
}

/// SHA-256 over each configuration file directly in `dirs` and each of `vars`: its path
/// relative to `base` and its contents.
fn files_hash(base: &Path, dirs: &[PathBuf], vars: &[PathBuf], yaml: bool) -> String {
    let mut files: Vec<PathBuf> = dirs
        .iter()
        .filter_map(|d| std::fs::read_dir(d).ok())
        .flatten()
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.is_file()
                && p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| is_config_file(n, yaml))
        })
        .chain(vars.iter().cloned())
        .collect();
    files.sort();
    files.dedup();
    let mut h = Sha256::new();
    for file in files {
        let rel = file.strip_prefix(base).unwrap_or(&file);
        let data = std::fs::read(&file).unwrap_or_default();
        h.update(rel.as_os_str().as_encoded_bytes());
        h.update([0]);
        h.update((data.len() as u64).to_le_bytes());
        h.update(&data);
    }
    hex::encode(h.finalize())
}

/// The commit `reference` names in the repository of `config_dir`, and its tree.
pub async fn resolve(config_dir: &Path, reference: &str) -> anyhow::Result<(String, String)> {
    if reference.starts_with('-') || reference.is_empty() {
        anyhow::bail!("{reference:?} is not a commit or ref");
    }
    let (commit, tree) = (
        format!("{reference}^{{commit}}"),
        format!("{reference}^{{tree}}"),
    );
    let out = git_ok(config_dir, &["rev-parse", "--verify", "-q", &commit])
        .await
        .zip(git_ok(config_dir, &["rev-parse", "--verify", "-q", &tree]).await);
    match out {
        Some((c, t)) if is_object_id(c.trim()) && is_object_id(t.trim()) => {
            Ok((c.trim().to_string(), t.trim().to_string()))
        }
        _ => {
            let remote = match reference.contains('/') {
                true => String::new(),
                false => format!(", or a remote branch such as `origin/{reference}`"),
            };
            anyhow::bail!(
                "{reference:?} names no commit in the repository of {} (or it is not a git \
                 repository). A CI checkout is often detached with no local branches: pin `HEAD` \
                 or a full commit id{remote}.",
                config_dir.display()
            )
        }
    }
}

// ─── Containment (21.5) ───

/// A containment question: the writer's commit, tree, run start and configuration hash.
type CacheKey = (
    String,
    Option<String>,
    Option<i64>,
    Option<String>,
    Option<Vec<String>>,
);

/// Answers "does this run's commit contain W", each W once.
pub struct Checker<'a> {
    current: &'a Current,
    cache: HashMap<CacheKey, Verdict>,
}

impl<'a> Checker<'a> {
    pub fn new(current: &'a Current) -> Self {
        Self {
            current,
            cache: HashMap::new(),
        }
    }

    /// The verdict on a row's writer, whose run started at `written` (Unix seconds, if known)
    /// and recorded its commit's `parents` (if it did); `None` when it recorded no commit.
    pub async fn writer(
        &mut self,
        w: &Revision,
        written: Option<i64>,
        parents: Option<&[String]>,
    ) -> Option<Verdict> {
        let commit = w.commit.as_deref()?;
        if self.current.revision.commit.is_none() {
            return Some(Verdict::Unknown("unknown_commit"));
        }
        let own = w.worktree.is_some() && w.worktree == self.current.revision.worktree;
        if w.dirty != Some(false) && !own {
            return Some(Verdict::Stale("dirty_writer"));
        }
        let hash = w.config_hash.as_deref();
        Some(
            self.contains_recorded(commit, w.tree.as_deref(), written, hash, parents)
                .await,
        )
    }

    /// Whether this run's commit contains `commit` (whose root tree is `tree`, if known), written
    /// by a run that started at `written`.
    pub async fn contains(
        &mut self,
        commit: &str,
        tree: Option<&str>,
        written: Option<i64>,
    ) -> Verdict {
        self.contains_hashed(commit, tree, written, None).await
    }

    /// As [`Self::contains`], with the writer's configuration hash (21.4 step 6), which also
    /// finds a squash or rebase of it after the main line moved in other directories.
    pub async fn contains_hashed(
        &mut self,
        commit: &str,
        tree: Option<&str>,
        written: Option<i64>,
        hash: Option<&str>,
    ) -> Verdict {
        self.contains_recorded(commit, tree, written, hash, None)
            .await
    }

    /// As [`Self::contains_hashed`], with the parents W's run recorded for its commit: with W
    /// absent, an older commit with W's tree or files counts only when it is one of them
    /// (Atlantis's local merge commit has the branch head as a parent).
    pub async fn contains_recorded(
        &mut self,
        commit: &str,
        tree: Option<&str>,
        written: Option<i64>,
        hash: Option<&str>,
        parents: Option<&[String]>,
    ) -> Verdict {
        let key = (
            commit.to_string(),
            tree.map(str::to_string),
            written,
            hash.map(str::to_string),
            parents.map(<[String]>::to_vec),
        );
        if let Some(v) = self.cache.get(&key) {
            return *v;
        }
        let v = contains(self.current, commit, tree, written, hash, parents).await;
        self.cache.insert(key, v);
        v
    }
}

async fn contains(
    current: &Current,
    w: &str,
    w_tree: Option<&str>,
    written: Option<i64>,
    w_hash: Option<&str>,
    // W's parents as its run recorded them (`None`: not recorded)
    parents: Option<&[String]>,
) -> Verdict {
    let (Some(c), Some(repo)) = (current.revision.commit.as_deref(), &current.repo) else {
        return Verdict::Unknown("unknown_commit");
    };
    // Only ids reach git: C may come from a plan file.
    if !is_object_id(w) || !is_object_id(c) {
        return Verdict::Unknown("unknown_commit");
    }
    let w_tree = w_tree.filter(|t| is_object_id(t));
    if w == c || (w_tree.is_some() && w_tree == current.revision.tree.as_deref()) {
        return Verdict::Contained;
    }
    // Exactly W's configuration files: applying it undoes nothing W applied.
    if w_hash.is_some() && w_hash == current.revision.config_hash.as_deref() {
        return Verdict::Contained;
    }
    let top = repo.top.as_path();
    // The parents of C, listed even in a depth-1 clone. Without C (a saved plan applied in
    // another clone) nothing here can be decided.
    let Some(body) = git_ok(top, &["cat-file", "commit", c]).await else {
        return Verdict::Unknown("git_failed");
    };
    let c_parents = body.lines().take_while(|l| !l.is_empty());
    if c_parents
        .filter_map(|l| l.strip_prefix("parent "))
        .any(|p| p == w)
    {
        return Verdict::Contained;
    }
    let exists = git(top, &["cat-file", "-e", &format!("{w}^{{commit}}")])
        .await
        .is_some_and(|(code, _)| code == 0);
    if exists {
        match git(top, &["merge-base", "--is-ancestor", w, c]).await {
            Some((0, _)) => return Verdict::Contained,
            Some((1, _)) => {}
            _ => return Verdict::Unknown("git_failed"),
        }
    }
    // The tree search: a commit of C's history holding exactly what W applied. It proves C saw
    // W only if W's tree was new: when W returned the configuration to an earlier tree (a
    // branch that only deletes a block, an attribute set back), any commit with that tree, an
    // ancestor of W or a revert on another line, holds it by coincidence, and counting it
    // would let C undo W (team-trust T0). With W here: no match counts when one of W's
    // ancestors has its tree, and W's ancestors are left out of the walk. Without W: only a
    // commit made at or after W's run started counts (a squash or Atlantis merge of W is made
    // after W was applied; what W reverted to, before), and none when that time is unknown.
    // Committer times come from the committers' clocks (21.9).
    let reverted = match (exists, w_tree) {
        (true, Some(w_tree)) => {
            let limit = format!("--max-count={}", history_limit());
            let parents = format!("{w}^@");
            match git_ok(
                top,
                &[
                    "log",
                    "--no-show-signature",
                    "--format=%T",
                    &limit,
                    &parents,
                ],
            )
            .await
            {
                Some(trees) => trees.lines().any(|t| t == w_tree),
                // A root commit has no parents to list.
                None => false,
            }
        }
        _ => false,
    };
    let mut too_long = false;
    // The recorded parents that can stand for W's branch (see [`trusted_parents`]); only
    // without W.
    let trusted = match exists {
        true => Vec::new(),
        false => trusted_parents(top, parents).await,
    };
    // An older commit with exactly W's tree that is not a trusted parent: W's files are an
    // old state that came back, which the configuration files cannot prove otherwise.
    let mut old_tree = false;
    if let Some(w_tree) = w_tree.filter(|_| !reverted) {
        let limit = format!("--max-count={}", history_limit() + 1);
        let mut args = vec![
            "log",
            "--no-show-signature",
            "--format=%H %T %ct",
            &limit,
            c,
        ];
        if exists {
            args.extend(["--not", w]);
        }
        match git_ok(top, &args).await {
            Some(log) => {
                let commits: Vec<(&str, &str, Option<i64>)> = (log.lines())
                    .filter_map(|l| {
                        let mut parts = l.split(' ');
                        let (id, tree) = (parts.next()?, parts.next()?);
                        Some((id, tree, parts.next().and_then(|t| t.trim().parse().ok())))
                    })
                    .collect();
                // Cut only when the commits read stop short of W's run: one reaching back
                // past it is decided with what it holds.
                let reached = match (commits.last().and_then(|(_, _, t)| *t), written) {
                    (Some(t), Some(w_at)) => t <= w_at,
                    _ => false,
                };
                let cut = commits.len() > history_limit() && !reached;
                let matches: Vec<(&str, Option<i64>)> = (commits.iter())
                    .filter(|(_, tree, _)| *tree == w_tree)
                    .map(|(id, _, time)| (*id, *time))
                    .collect();
                let (newer, older) = by_time(top, &matches, written, (w, exists)).await;
                let found = match (exists, written) {
                    // W here, its run's time unknown: any match outside W's ancestors (0.11.0).
                    (true, None) => !matches.is_empty(),
                    // A cut history may hide an older match.
                    _ if cut => false,
                    // W here: only matches made after its run, and none before.
                    (true, Some(_)) => !newer.is_empty() && older.is_empty(),
                    // Without W, a shallow or partial clone may not hold the older commits
                    // with W's tree (what W reverted to): a match there proves nothing.
                    (false, _) if repo.shallow || repo.partial => false,
                    // Without W: one match made after its run (a tree the history had twice
                    // since is an old tree that came back), and before it only W's own recorded
                    // parents (Atlantis's local merge of the branch head).
                    (false, _) => {
                        newer.len() == 1 && older.iter().all(|o| trusted.iter().any(|t| t == o))
                    }
                };
                if found {
                    return Verdict::Contained;
                }
                too_long = cut;
                old_tree = older.iter().any(|o| !trusted.iter().any(|t| t == o));
            }
            None => return Verdict::Unknown("git_failed"),
        }
    }
    // The configuration files of C's commits since W's run, by hash, find a squash or rebase
    // of W made after the main line moved elsewhere in the repository (W's branch may still be
    // here); the same files at a commit older than W's run mean W returned them to an older
    // state. Only on a whole history: a shallow or partial one cannot show those older commits.
    let whole = !repo.shallow && !repo.partial;
    // Not when W returned the configuration to one of its ancestors' trees, or to an older
    // commit's tree (see above).
    if let (true, false, false, Some(hash), Some(written)) =
        (whole, reverted, old_tree, w_hash, written)
    {
        match config_hash_match(repo, c, (w, exists), hash, written, &trusted).await {
            HashMatch::Yes => return Verdict::Contained,
            // A window that stops short of W's run may hide an older match: unknown.
            HashMatch::Cut => too_long = true,
            HashMatch::No => {}
        }
    }
    if repo.shallow {
        Verdict::Unknown("shallow")
    } else if repo.partial {
        Verdict::Unknown("partial_clone")
    } else if too_long {
        Verdict::Unknown("history_too_long")
    } else {
        // Every ancestor of C is present: a W missing or not an ancestor is not in C.
        Verdict::Stale("not_contained")
    }
}

/// The parents W's run recorded that can stand for the branch W merged: only for a merge (2 or
/// more parents), and only one that is not an ancestor of another recorded parent. In
/// Atlantis's local merge (main tip, pull request head) the head is never an ancestor of the
/// main tip; a merge that keeps an older side (`merge -s ours` of a newer main) has that side as
/// an ancestor of the other parent, an old state (team-trust T0).
async fn trusted_parents(top: &Path, parents: Option<&[String]>) -> Vec<String> {
    let Some(parents) = parents.filter(|p| p.len() >= 2) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    'p: for p in parents {
        if !is_object_id(p) {
            continue;
        }
        for q in parents.iter().filter(|q| *q != p) {
            if is_ancestor(top, p, q).await != Some(false) {
                continue 'p;
            }
        }
        out.push(p.clone());
    }
    out
}

/// `matches` (commit, committer time) split into those made after W's run started at
/// `written` and the others. One made in that second counts as made after only when W is here
/// (`w_here`) and it is not one of W's ancestors; with the time unknown, none does.
async fn by_time<'m>(
    top: &Path,
    matches: &[(&'m str, Option<i64>)],
    written: Option<i64>,
    (w, w_here): (&str, bool),
) -> (Vec<&'m str>, Vec<&'m str>) {
    let (mut newer, mut older) = (Vec::new(), Vec::new());
    for (m, time) in matches {
        let is_newer = match (written, time) {
            (Some(w_at), Some(t)) => match t.cmp(&w_at) {
                std::cmp::Ordering::Greater => true,
                std::cmp::Ordering::Less => false,
                std::cmp::Ordering::Equal => w_here && is_ancestor(top, m, w).await == Some(false),
            },
            _ => false,
        };
        match is_newer {
            true => newer.push(*m),
            false => older.push(*m),
        }
    }
    (newer, older)
}

/// What [`config_hash_match`] found.
enum HashMatch {
    Yes,
    No,
    /// The window of commits read was full: older ones may be missing from it.
    Cut,
}

/// Whether a commit of C's history made after `written` has exactly the configuration files
/// whose hash is `hash`, among the newest [`HISTORY_LIMIT`] commits that touch them (merges
/// too, so a forge's merge of W's branch is one). A match made at or before `written` means W
/// returned the files to an older state, unless W is absent and it is one of the `trusted`
/// parents W's run recorded, or an ancestor of one with the same files on every commit between
/// (a pull request whose last commits touched no configuration); with W here, any. A window
/// that stops short of W's run may hide such a match ([`HashMatch::Cut`]). `w_here`: W's commit
/// is in this repository.
async fn config_hash_match(
    repo: &Repo,
    c: &str,
    (w, w_here): (&str, bool),
    hash: &str,
    written: i64,
    trusted: &[String],
) -> HashMatch {
    let window = history_limit();
    let mut args = vec![
        "log".to_string(),
        "--no-show-signature".into(),
        "--full-history".into(),
        "--format=%H %ct".into(),
        format!("--max-count={window}"),
        c.to_string(),
        "--".into(),
    ];
    for d in &repo.dirs {
        args.push(match d.as_os_str().is_empty() {
            true => ".".into(),
            false => format!(":(literal){}", d.display()),
        });
    }
    args.extend(
        repo.vars
            .iter()
            .map(|v| format!(":(literal){}", v.display())),
    );
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let Some(log) = git_ok(&repo.top, &args).await else {
        return HashMatch::No;
    };
    let commits: Vec<(&str, i64)> = (log.lines())
        .filter_map(|l| {
            let (commit, time) = l.split_once(' ')?;
            Some((commit, time.trim().parse().ok()?))
        })
        .filter(|(commit, _)| is_object_id(commit))
        .collect();
    let ids: Vec<&str> = commits.iter().map(|(c, _)| *c).collect();
    let hashes = config_hashes(repo, &ids).await;
    let matches: Vec<(&str, Option<i64>)> = (commits.iter())
        .filter(|(c, _)| hashes.get(*c).and_then(Option::as_deref) == Some(hash))
        .map(|(c, t)| (*c, Some(*t)))
        .collect();
    let (newer, older) = by_time(&repo.top, &matches, Some(written), (w, w_here)).await;
    let mut old_state = w_here && !older.is_empty();
    if !w_here {
        for o in &older {
            let mut ok = trusted.iter().any(|t| t == o);
            for t in trusted {
                if ok {
                    break;
                }
                ok = same_files_since(repo, o, t, hash).await;
            }
            if !ok {
                old_state = true;
                break;
            }
        }
    }
    // A full window that reached back past W's run is decided with what it holds.
    let reached = commits.last().is_some_and(|(_, t)| *t <= written);
    if old_state {
        HashMatch::No
    } else if log.lines().count() >= window && !reached {
        HashMatch::Cut
    } else if newer.is_empty() {
        HashMatch::No
    } else {
        HashMatch::Yes
    }
}

/// Whether `o` is an ancestor of `p` with the configuration files `hash` on every commit of
/// `o..p` (the configuration did not change between them).
async fn same_files_since(repo: &Repo, o: &str, p: &str, hash: &str) -> bool {
    if is_ancestor(&repo.top, o, p).await != Some(true) {
        return false;
    }
    let limit = format!("--max-count={}", history_limit() + 1);
    let range = format!("{o}..{p}");
    let Some(list) = git_ok(&repo.top, &["rev-list", &limit, &range]).await else {
        return false;
    };
    let ids: Vec<&str> = list.lines().filter(|l| is_object_id(l)).collect();
    if ids.len() > history_limit() {
        return false;
    }
    let hashes = config_hashes(repo, &ids).await;
    ids.iter()
        .all(|c| hashes.get(*c).and_then(Option::as_deref) == Some(hash))
}

/// Whether `a` is an ancestor of (or is) `b`; `None` when git cannot say.
async fn is_ancestor(top: &Path, a: &str, b: &str) -> Option<bool> {
    match git(top, &["merge-base", "--is-ancestor", a, b]).await? {
        (0, _) => Some(true),
        (1, _) => Some(false),
        _ => None,
    }
}

/// Configuration hashes already worked out in this process, by repository, configuration
/// paths and commit: a commit's files never change.
static HASHES: std::sync::LazyLock<Mutex<HashMap<String, Option<String>>>> =
    std::sync::LazyLock::new(Default::default);

/// The configuration hash (21.4 step 6) of the files committed at each of `commits` (`None`
/// for one git cannot read), with two `git cat-file --batch` calls for all of them: their
/// configuration directories' trees and variable files, then the files in those trees.
async fn config_hashes(repo: &Repo, commits: &[&str]) -> HashMap<String, Option<String>> {
    let scope = format!(
        "{:?}\0{:?}\0{:?}\0{}\0",
        repo.top, repo.dirs, repo.vars, repo.yaml
    );
    let mut out = HashMap::new();
    let mut todo: Vec<&str> = Vec::new();
    {
        let cache = HASHES.lock().unwrap_or_else(|e| e.into_inner());
        for c in commits {
            match cache.get(&format!("{scope}{c}")) {
                Some(h) => {
                    out.insert(c.to_string(), h.clone());
                }
                None if !todo.contains(c) => todo.push(c),
                None => {}
            }
        }
    }
    if todo.is_empty() {
        return out;
    }
    let dir_spec = |c: &str, d: &Path| match d.as_os_str().is_empty() {
        true => format!("{c}^{{tree}}"),
        false => format!("{c}:{}", d.display()),
    };
    let mut specs = Vec::new();
    for c in &todo {
        specs.extend(repo.dirs.iter().map(|d| dir_spec(c, d)));
        specs.extend(repo.vars.iter().map(|v| format!("{c}:{}", v.display())));
    }
    let computed = match cat_file_batch(&repo.top, &specs).await {
        Some(objects) => hashes_of(repo, &todo, objects).await,
        None => HashMap::new(),
    };
    let mut cache = HASHES.lock().unwrap_or_else(|e| e.into_inner());
    for c in todo {
        let h = computed.get(c).cloned().flatten();
        cache.insert(format!("{scope}{c}"), h.clone());
        out.insert(c.to_string(), h);
    }
    out
}

/// One commit's configuration hash per commit of `commits`, from `objects`: for each commit in
/// turn, its configuration directories' objects then its variable files' (as
/// [`config_hashes`] asks for them).
async fn hashes_of(
    repo: &Repo,
    commits: &[&str],
    objects: Vec<Option<(String, String, Vec<u8>)>>,
) -> HashMap<String, Option<String>> {
    let per = repo.dirs.len() + repo.vars.len();
    // (path, blob id) per commit, `None` for one that cannot be hashed.
    let mut files: Vec<Option<Vec<(String, String)>>> = Vec::new();
    let mut contents: HashMap<String, Vec<u8>> = HashMap::new();
    for (i, c) in commits.iter().enumerate() {
        let oid_len = if c.len() == 64 { 32 } else { 20 };
        let mut list = Some(Vec::new());
        for (j, object) in objects[i * per..(i + 1) * per].iter().enumerate() {
            let Some((id, kind, data)) = object else {
                continue; // not in this commit
            };
            if let Some(dir) = repo.dirs.get(j) {
                if kind != "tree" {
                    continue; // a file where the directory is: no configuration files in it
                }
                for (mode, name, blob) in tree_entries(data, oid_len) {
                    // Blobs and symbolic links, as `ls-tree` lists them; not trees or submodules.
                    let blob_kind = mode != "40000" && mode != "160000";
                    if blob_kind && is_config_file(&name, repo.yaml) {
                        let path = match dir.as_os_str().is_empty() {
                            true => name,
                            false => format!("{}/{name}", dir.display()),
                        };
                        if let Some(l) = list.as_mut() {
                            l.push((path, blob));
                        }
                    }
                }
            } else if kind == "blob" {
                let var = &repo.vars[j - repo.dirs.len()];
                contents.insert(id.clone(), data.clone());
                if let Some(l) = list.as_mut() {
                    l.push((var.display().to_string(), id.clone()));
                }
            } else {
                list = None; // a variable file that is not a file: git cannot read it
            }
        }
        files.push(list);
    }
    let mut wanted: Vec<String> = (files.iter().flatten().flatten())
        .map(|(_, blob)| blob.clone())
        .filter(|b| !contents.contains_key(b))
        .collect();
    wanted.sort();
    wanted.dedup();
    if !wanted.is_empty() {
        let Some(blobs) = cat_file_batch(&repo.top, &wanted).await else {
            return HashMap::new();
        };
        for (id, blob) in wanted.iter().zip(blobs) {
            if let Some((_, _, data)) = blob {
                contents.insert(id.clone(), data);
            }
        }
    }
    let mut out = HashMap::new();
    for (c, list) in commits.iter().zip(files) {
        let hash = list.and_then(|mut list| {
            list.sort();
            list.dedup();
            let mut h = Sha256::new();
            for (path, blob) in list {
                let data = contents.get(&blob)?;
                h.update(path.as_bytes());
                h.update([0]);
                h.update((data.len() as u64).to_le_bytes());
                h.update(data);
            }
            Some(hex::encode(h.finalize()))
        });
        out.insert(c.to_string(), hash);
    }
    out
}

/// `git cat-file --batch` of `specs`: for each, its (id, type, contents), or `None` when it is
/// missing. `None` when git fails, or a spec cannot be passed on one line.
async fn cat_file_batch(
    top: &Path,
    specs: &[String],
) -> Option<Vec<Option<(String, String, Vec<u8>)>>> {
    if specs.iter().any(|s| s.contains(['\n', '\r'])) {
        return None;
    }
    let input: String = specs.iter().map(|s| format!("{s}\n")).collect();
    let (0, out) = git_raw(top, &["cat-file", "--batch"], Some(input.as_bytes())).await? else {
        return None;
    };
    let mut objects = Vec::with_capacity(specs.len());
    let mut rest = out.as_slice();
    for _ in specs {
        let end = rest.iter().position(|&b| b == b'\n')?;
        let header = std::str::from_utf8(&rest[..end]).ok()?;
        rest = &rest[end + 1..];
        let parts: Vec<&str> = header.split(' ').collect();
        match parts[..] {
            [id, kind, size] if is_object_id(id) => {
                let size: usize = size.parse().ok()?;
                let data = rest.get(..size)?.to_vec();
                rest = rest.get(size + 1..)?; // the newline after the contents
                objects.push(Some((id.to_string(), kind.to_string(), data)));
            }
            _ => objects.push(None), // `<spec> missing` (or ambiguous)
        }
    }
    Some(objects)
}

/// A tree object's entries: (mode, name, blob id in hex), as `git cat-file` gives its contents.
fn tree_entries(data: &[u8], oid_len: usize) -> Vec<(String, String, String)> {
    let mut out = Vec::new();
    let mut rest = data;
    while let Some(space) = rest.iter().position(|&b| b == b' ') {
        let Some(nul) = rest.iter().position(|&b| b == 0) else {
            break;
        };
        let Some(oid) = rest.get(nul + 1..nul + 1 + oid_len) else {
            break;
        };
        let mode = String::from_utf8_lossy(&rest[..space]).into_owned();
        let name = String::from_utf8_lossy(&rest[space + 1..nul]).into_owned();
        out.push((mode, name, hex::encode(oid)));
        rest = &rest[nul + 1 + oid_len..];
    }
    out
}

/// Why `pin` is not satisfied by this run (`None`: it is). An `apply` also needs a clean tree.
pub async fn check_pin(current: &Current, pin: &Pin, apply: bool) -> Option<String> {
    let Some(c) = current.revision.commit.as_deref() else {
        return Some(
            ", and this configuration is not in a git repository with a commit: run from a git \
             checkout that contains it"
                .into(),
        );
    };
    if apply && current.revision.dirty != Some(false) {
        return Some(" and applies only committed configuration: commit your changes first".into());
    }
    // A pin's commit may be squash-merged or never pushed: its tree is matched without the time
    // rule (no run time to compare), the one-match rule still applies.
    match Checker::new(current)
        .contains(&pin.commit, pin.tree.as_deref(), Some(i64::MIN))
        .await
    {
        Verdict::Contained => None,
        Verdict::Stale(_) => Some(format!(
            ", and this configuration's commit {} does not contain the pinned commit {}: merge \
             or rebase onto it",
            short(c),
            short(&pin.commit)
        )),
        Verdict::Unknown(why) => Some(format!(
            ", and whether commit {} contains the pinned commit {} cannot be checked ({}): fetch \
             the full history",
            short(c),
            short(&pin.commit),
            reason_text(why)
        )),
    }
}

// ─── The guard's decision (21.5) ───

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Update,
    Removal,
}

/// A planned change the guard checks: the action word shown, and the writer it is checked
/// against (the row's, or for a re-create the deleting run's).
#[derive(Debug, Clone)]
pub struct Item {
    pub address: String,
    pub action: &'static str,
    pub kind: Kind,
    pub writer: Revision,
    /// The writer's run, as recorded (`StateBackend::run_writers`).
    pub run: Option<RunWriter>,
    /// When the row was last written (RFC 3339), by whichever run: a depth-1 update keeps an
    /// older writer, so this can be newer than the writer's run.
    pub last_write: Option<String>,
}

#[derive(Debug, Clone)]
pub struct Finding {
    pub address: String,
    pub action: &'static str,
    pub kind: Kind,
    pub writer: Revision,
    pub run: Option<RunWriter>,
    pub reason: &'static str,
}

#[derive(Debug, Default)]
pub struct Outcome {
    pub refused: Vec<Finding>,
    pub warned: Vec<Finding>,
    /// Changes over rows that recorded no commit.
    pub unrecorded: usize,
    /// Rows written with a warning only, with the writer they keep.
    pub keep: HashMap<String, Revision>,
}

pub async fn guard(current: &Current, items: Vec<Item>) -> Outcome {
    let mut checker = Checker::new(current);
    let mut out = Outcome::default();
    let mut commit_time = None;
    for item in items {
        let finding = |reason| Finding {
            address: item.address.clone(),
            action: item.action,
            kind: item.kind,
            writer: item.writer.clone(),
            run: item.run.clone(),
            reason,
        };
        let written = item.run.as_ref().and_then(|r| unix_seconds(&r.started_at));
        // The parents the writer's run recorded, when that run applied the writer's commit.
        let parents = (item.run.as_ref())
            .filter(|r| r.revision.commit == item.writer.commit)
            .and_then(|r| r.parents.as_deref());
        let mut verdict = checker.writer(&item.writer, written, parents).await;
        // A row whose last run kept an older writer (a depth-1 update that could not check
        // it): this configuration must contain that run's commit too, or it would undo that
        // run's change. Not when that run applied exactly the writer's files (an uncommitted
        // hotfix since committed: the writer is its commit).
        let last = (item.run.as_ref().map(|r| &r.revision)).filter(|r| {
            r.commit.is_some()
                && r.commit != item.writer.commit
                && (r.config_hash.is_none() || r.config_hash != item.writer.config_hash)
        });
        if let (Some(v), Some(last)) = (verdict, last) {
            let last_parents = item.run.as_ref().and_then(|r| r.parents.as_deref());
            let last_verdict = match checker.writer(last, written, last_parents).await {
                Some(Verdict::Stale("not_contained")) => {
                    Some(Verdict::Stale("last_change_not_contained"))
                }
                other => other,
            };
            verdict = Some(match (v, last_verdict) {
                (Verdict::Stale(r), _) => Verdict::Stale(r),
                (_, Some(Verdict::Stale(r))) => Verdict::Stale(r),
                (Verdict::Unknown(r), _) => Verdict::Unknown(r),
                (_, Some(Verdict::Unknown(r))) => Verdict::Unknown(r),
                _ => Verdict::Contained,
            });
        }
        // A run without a commit never replaces a recorded writer, overridden or not.
        if verdict.is_some() && current.revision.commit.is_none() {
            out.keep.insert(item.address.clone(), item.writer.clone());
        }
        match verdict {
            None => out.unrecorded += 1,
            Some(Verdict::Contained) => {}
            Some(Verdict::Stale(r)) => out.refused.push(finding(r)),
            // Only a missing history is warned for an update (a depth-1 CI clone), and the row
            // keeps its writer; no repository, or git failing, refuses.
            Some(Verdict::Unknown(r)) if item.kind == Kind::Update && history_missing(r) => {
                // A writer that ran after this commit was made (or in the same second: the order
                // is unknown) may hold a newer change this one would revert (an old CI job
                // re-run in a depth-1 clone): refused.
                if commit_time.is_none() {
                    commit_time = Some(committed_at(current).await);
                }
                let last = (item.last_write.as_deref().and_then(unix_seconds)).max(written);
                match (commit_time.flatten(), last) {
                    (Some(c), Some(w)) if c <= w => out.refused.push(finding("newer_writer")),
                    _ => {
                        out.warned.push(finding(r));
                        out.keep.insert(item.address.clone(), item.writer.clone());
                    }
                }
            }
            Some(Verdict::Unknown(r)) => out.refused.push(finding(r)),
        }
    }
    out
}

fn history_missing(reason: &str) -> bool {
    matches!(reason, "shallow" | "partial_clone" | "history_too_long")
}

/// When this run's commit was made (its committer time, Unix seconds).
async fn committed_at(current: &Current) -> Option<i64> {
    let (Some(c), Some(repo)) = (current.revision.commit.as_deref(), &current.repo) else {
        return None;
    };
    if !is_object_id(c) {
        return None;
    }
    let args = ["show", "-s", "--no-show-signature", "--format=%ct", c];
    git_ok(&repo.top, &args).await?.trim().parse().ok()
}

/// An RFC 3339 time as Unix seconds.
fn unix_seconds(time: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc3339(time)
        .ok()
        .map(|t| t.timestamp())
}

/// How long ago `time` (RFC 3339) was, in words.
fn ago(time: &str) -> Option<String> {
    let secs = chrono::Utc::now().timestamp() - unix_seconds(time)?;
    let (n, unit) = match secs {
        s if s < 60 => return Some("just now".into()),
        s if s < 3600 => (s / 60, "minute"),
        s if s < 86400 => (s / 3600, "hour"),
        s => (s / 86400, "day"),
    };
    Some(format!("{n} {unit}{} ago", if n == 1 { "" } else { "s" }))
}

/// Who wrote a row (agent, else actor), when, and the CI run, as a refusal names them.
fn writer_text(run: &RunWriter) -> String {
    let mut parts = Vec::new();
    if let Some(who) = run.agent.as_deref().or(run.actor.as_deref()) {
        parts.push(format!("by {who}"));
    }
    if let Some(ago) = ago(&run.started_at) {
        parts.push(ago);
    }
    if let Some(url) = &run.ci_run_url {
        parts.push(format!("in {url}"));
    }
    match parts.is_empty() {
        true => String::new(),
        false => format!(" {}", parts.join(", ")),
    }
}

/// The first 12 characters of an id.
pub fn short(id: &str) -> &str {
    &id[..id.len().min(12)]
}

pub fn reason_text(reason: &str) -> &'static str {
    match reason {
        "not_contained" => "it is not in this configuration's history",
        "dirty_writer" => "it was applied with uncommitted changes from another checkout",
        "shallow" => {
            "this clone is shallow, so only its parent commit can be checked: rebase the branch \
             onto the main line, or fetch the full history (`git fetch --unshallow`; in GitHub \
             Actions `fetch-depth: 0`)"
        }
        "partial_clone" => "this clone is partial; fetch the full history",
        "history_too_long" => "it is not among the last 2000 commits",
        "git_failed" => "git could not answer",
        "last_change_not_contained" => {
            "it was last changed by a run whose commit this configuration does not contain (a \
             shallow clone that could not check the writer); merge or rebase onto that commit, \
             or fetch the full history there"
        }
        "newer_writer" => {
            "it was written (or last changed) after this configuration's commit was made, and \
             this clone is shallow, so whether this commit is older cannot be checked; fetch the \
             full history (`git fetch --unshallow`; in GitHub Actions `fetch-depth: 0`)"
        }
        _ => "oxid cannot check that it contains that commit",
    }
}

/// One line per finding, for errors and warnings.
pub fn describe(current: &Current, findings: &[Finding]) -> String {
    let here = match current.revision.commit.as_deref() {
        Some(c) => format!("this configuration is at {}", short(c)),
        None => "this configuration is not in a git repository".to_string(),
    };
    findings
        .iter()
        .map(|f| {
            let commit = f.writer.commit.as_deref().map_or("?", short);
            let run = f.writer.run_id.as_deref().unwrap_or("?");
            let mut by = f.run.as_ref().map(writer_text).unwrap_or_default();
            // The last run's own commit, when it kept an older writer.
            if let Some(last) = (f.run.as_ref())
                .and_then(|r| r.revision.commit.as_deref())
                .filter(|l| Some(*l) != f.writer.commit.as_deref())
            {
                by.push_str(&format!(" at commit {}, keeping the writer", short(last)));
            }
            format!(
                "  - {} ({}): last written{by} from commit {commit} (run {run}); {here}: {}",
                f.address,
                f.action,
                reason_text(f.reason)
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The error document's `details` of a refusal.
pub fn details(current: &Current, findings: &[Finding]) -> serde_json::Value {
    let stale: Vec<serde_json::Value> = findings
        .iter()
        .map(|f| {
            serde_json::json!({
                "address": f.address,
                "action": f.action,
                "last_commit": f.writer.commit,
                "last_run_id": f.writer.run_id,
                "last_writer": f.run.as_ref().and_then(|r| r.agent.clone().or(r.actor.clone())),
                "last_written_at": f.run.as_ref().map(|r| &r.started_at),
                "last_ci_run_url": f.run.as_ref().and_then(|r| r.ci_run_url.clone()),
                "current_commit": current.revision.commit,
                "reason": f.reason,
            })
        })
        .collect();
    serde_json::json!({ "stale": stale })
}
