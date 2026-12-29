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
    /// git failed in a directory that is inside a repository (a `.git` at or above it): git's
    /// error. The run then records no commit, so it is warned on every run.
    pub git_error: Option<String>,
    /// Configuration files (or directories) whose contents changed between the loader reading
    /// them and this detection (a checkout in between): the revision does not describe them.
    pub changed_since_load: Vec<PathBuf>,
    /// `OXID_STALE_GUARD=strict`: an update over a writer a shallow or partial clone cannot
    /// check is refused, not warned.
    pub strict: bool,
}

/// What the guard does with an update over a writer a shallow or partial clone cannot check
/// (`OXID_STALE_GUARD`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StaleGuard {
    /// Unset or empty: warned.
    Default,
    /// `strict`: refused.
    Strict,
}

/// `OXID_STALE_GUARD`, refused when it is not a value oxid accepts.
pub fn stale_guard() -> anyhow::Result<StaleGuard> {
    match std::env::var("OXID_STALE_GUARD").ok().as_deref() {
        None | Some("") => Ok(StaleGuard::Default),
        Some("strict") => Ok(StaleGuard::Strict),
        Some(other) => anyhow::bail!(
            "OXID_STALE_GUARD={other:?} is not a value oxid accepts: set it to `strict`, or leave \
             it unset (or empty) for the default."
        ),
    }
}

#[derive(Debug, Clone)]
pub struct Repo {
    pub top: PathBuf,
    pub shallow: bool,
    /// `extensions.partialClone` is set (0.11.0's test, which the verdict keeps).
    pub partial: bool,
    /// A remote is a promisor (`remote.<name>.promisor`; git 2.50 sets only that): objects may
    /// be missing, so no match is taken from history, but the verdict is not changed by it.
    pub promisor: bool,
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
    /// Updates warned over a writer this clone cannot check: (address, reason), for the run
    /// row (design 0010, 10.4).
    warned: Vec<(String, &'static str)>,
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

/// The warning's describe text, with what a shallow or partial clone's warning adds (design
/// 0010, 10.4; each line already names the fetch): the strict setting and the 0.12.0 default.
pub fn warned_text(current: &Current, warned: &[Finding]) -> String {
    let text = describe(current, warned);
    match warned
        .iter()
        .any(|f| matches!(f.reason, "shallow" | "partial_clone"))
    {
        true => format!(
            "{text}\nSet OXID_STALE_GUARD=strict to refuse such updates now: from oxid 0.12.0 \
             they are refused by default."
        ),
        false => text,
    }
}

/// The updates this run warned over a writer it could not check.
pub fn set_warned(findings: &[Finding]) {
    with(|p| {
        p.warned = findings
            .iter()
            .map(|f| (f.address.clone(), f.reason))
            .collect()
    });
}

/// `provenance.details.stale_guard_warning` (design 0010, 10.4): the warned updates, `None`
/// when there were none.
pub fn stale_guard_warning() -> Option<serde_json::Value> {
    with(|p| {
        let warned: Vec<serde_json::Value> = (p.warned.iter())
            .map(|(a, r)| serde_json::json!({"address": a, "reason": r}))
            .collect();
        (!warned.is_empty()).then(|| serde_json::json!(warned))
    })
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
pub(crate) async fn git(dir: &Path, args: &[&str]) -> Option<(i32, String)> {
    let (code, out) = git_raw(dir, args, None).await?;
    Some((code, String::from_utf8_lossy(&out).into_owned()))
}

/// [`git`] with `input` on its stdin, and its stdout as bytes.
async fn git_raw(dir: &Path, args: &[&str], input: Option<&[u8]>) -> Option<(i32, Vec<u8>)> {
    let out = git_output(dir, args, input).await.ok()?;
    Some((out.status.code()?, out.stdout))
}

/// git's whole output (stderr too), or why it did not run to the end.
async fn git_output(
    dir: &Path,
    args: &[&str],
    input: Option<&[u8]>,
) -> Result<std::process::Output, String> {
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
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    let run = async {
        let mut child = cmd
            .spawn()
            .map_err(|e| format!("git could not be run: {e}"))?;
        let stdin = child.stdin.take();
        // Written while stdout is read, so a large input and output cannot block each other.
        let feed = async move {
            if let (Some(data), Some(mut stdin)) = (input, stdin) {
                use tokio::io::AsyncWriteExt;
                let _ = stdin.write_all(data).await;
            } // dropped: end of input
        };
        let (_, out) = tokio::join!(feed, child.wait_with_output());
        out.map_err(|e| format!("git failed: {e}"))
    };
    match tokio::time::timeout(GIT_TIMEOUT, run).await {
        Ok(out) => out,
        Err(_) => Err(format!(
            "git did not answer within {} seconds",
            GIT_TIMEOUT.as_secs()
        )),
    }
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
    let found = git_output(config_dir, &["rev-parse", "--show-toplevel"], None).await;
    let top = match &found {
        Ok(o) if o.status.success() => {
            canonical(Path::new(String::from_utf8_lossy(&o.stdout).trim()))
        }
        _ => None,
    };
    // Not a repository, unless a `.git` says it is: then git itself failed (missing, timed out,
    // `dubious ownership`), which must not pass for "no repository" unnoticed.
    let git_error = match found {
        Ok(o) if o.status.success() => None,
        _ if !in_repository(config_dir) => None,
        Ok(o) => Some(first_line(&o)),
        Err(e) => Some(e),
    };
    let (head, git_error) = match &top {
        Some(top) => {
            let args = ["rev-parse", "HEAD^{commit}", "HEAD^{tree}"];
            match git_output(top, &args, None).await {
                Ok(o) if o.status.success() => (
                    Some(String::from_utf8_lossy(&o.stdout).into_owned()),
                    git_error,
                ),
                // No commit yet (an unborn branch): nothing to record, nothing failed.
                _ if unborn(top).await => (None, git_error),
                Ok(o) => (None, Some(first_line(&o))),
                Err(e) => (None, Some(e)),
            }
        }
        None => (None, git_error),
    };
    let ids: Vec<&str> = head.as_deref().map_or(vec![], |h| h.lines().collect());
    let (Some(top), [commit, tree]) = (top.clone(), ids.as_slice()) else {
        let base = canonical(config_dir).unwrap_or_else(|| config_dir.to_path_buf());
        return Current {
            revision: Revision {
                config_hash: Some(files_hash(&base, &dirs, &vars, yaml)),
                ..Revision::default()
            },
            git_error,
            ..Current::default()
        };
    };
    if !is_object_id(commit) || !is_object_id(tree) {
        return Current {
            git_error: Some(format!(
                "git named HEAD {commit:?}, which is not a commit id"
            )),
            ..Current::default()
        };
    }
    let inside = |p: &PathBuf| p.strip_prefix(&top).ok().map(slash);
    let rel_dirs: Vec<PathBuf> = dirs.iter().filter_map(inside).collect();
    let rel_vars: Vec<PathBuf> = vars.iter().filter_map(inside).collect();
    let dirty = is_dirty(&top, &rel_dirs, &rel_vars, yaml).await;
    let shallow = git_ok(&top, &["rev-parse", "--is-shallow-repository"])
        .await
        .is_some_and(|s| s.trim() == "true");
    let partial = git_ok(&top, &["config", "--get", "extensions.partialClone"])
        .await
        .is_some_and(|s| !s.trim().is_empty());
    // git 2.50 marks a partial clone's remote (`remote.<name>.promisor`), not always
    // `extensions.partialClone`.
    let promisor = git_ok(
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
    let config_hash = files_hash(&top, &dirs_inside, &vars_inside, yaml);
    // Last, so a checkout at any point since the load shows here.
    let changed_since_load = changed_since_load(&dirs, &vars);
    Current {
        revision: Revision {
            commit: Some(commit.to_string()),
            dirty: Some(dirty),
            tree: Some(tree.to_string()),
            worktree: Some(worktree),
            config_hash: Some(config_hash),
            run_id: None,
        },
        git_error: None,
        changed_since_load,
        strict: false,
        repo: Some(Repo {
            top,
            shallow,
            partial,
            promisor,
            dirs: rel_dirs,
            vars: rel_vars,
            yaml,
        }),
    }
}

/// Whether the repository at `top` has no commit yet (`HEAD` names an unborn branch).
async fn unborn(top: &Path) -> bool {
    matches!(git(top, &["rev-parse", "--verify", "-q", "HEAD"]).await, Some((1, out)) if out.trim().is_empty())
}

/// The first line git wrote to stderr, or its exit status.
fn first_line(o: &std::process::Output) -> String {
    String::from_utf8_lossy(&o.stderr)
        .lines()
        .find(|l| !l.trim().is_empty())
        .map_or_else(
            || format!("git exited with {}", o.status),
            |l| l.trim().to_string(),
        )
}

/// Whether `dir` or a directory above it holds a `.git` (a directory, or a file of a worktree
/// or submodule), up to a `GIT_CEILING_DIRECTORIES` entry, as git looks for one.
fn in_repository(dir: &Path) -> bool {
    let ceilings: Vec<PathBuf> = std::env::var_os("GIT_CEILING_DIRECTORIES")
        .map(|v| {
            std::env::split_paths(&v)
                .filter_map(|p| p.canonicalize().ok())
                .collect()
        })
        .unwrap_or_default();
    let Ok(start) = dir.canonicalize() else {
        return false;
    };
    for d in start.ancestors() {
        if d != start && ceilings.iter().any(|c| c == d) {
            return false;
        }
        if d.join(".git").exists() {
            return true;
        }
    }
    false
}

/// The configuration files the loader read in this process (SHA-256 of their bytes), and the
/// configuration file names each directory it listed held then: what the detected revision is
/// checked against (a checkout between the load and the detection).
#[derive(Default)]
struct Loaded {
    files: HashMap<PathBuf, Vec<u8>>,
    dirs: HashMap<PathBuf, (bool, Vec<String>)>,
}

static LOADED: Mutex<Option<Loaded>> = Mutex::new(None);

fn loaded<T>(f: impl FnOnce(&mut Loaded) -> T) -> T {
    let mut l = LOADED.lock().unwrap_or_else(|e| e.into_inner());
    f(l.get_or_insert_with(Loaded::default))
}

/// The loader read `data` from `path`.
pub fn note_read(path: &Path, data: &[u8]) {
    // Its directory made canonical, not the file: a symbolic link stays in the directory that
    // holds it, where the detection looks for it.
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty());
    let dir = parent.unwrap_or(Path::new(".")).canonicalize();
    if let (Ok(dir), Some(name)) = (dir, path.file_name()) {
        let sha = Sha256::digest(data).to_vec();
        loaded(|l| l.files.insert(dir.join(name), sha));
    }
}

/// The loader listed `dir`, of `yaml` configuration files or not.
pub fn note_dir(dir: &Path, yaml: bool) {
    if let Ok(dir) = dir.canonicalize() {
        let names = config_names(&dir, yaml);
        loaded(|l| l.dirs.insert(dir, (yaml, names)));
    }
}

/// A new load starts: what an earlier one read is forgotten.
pub fn reset_loaded() {
    loaded(|l| *l = Loaded::default());
}

/// The configuration file names directly in `dir`, sorted.
fn config_names(dir: &Path, yaml: bool) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| e.file_name().into_string().ok())
        .filter(|n| is_config_file(n, yaml))
        .collect();
    names.sort();
    names
}

/// The files read (or directories listed) by the loader, among `dirs` and `vars`, that differ
/// now from what it read: changed, removed, or a configuration file added or removed.
fn changed_since_load(dirs: &[PathBuf], vars: &[PathBuf]) -> Vec<PathBuf> {
    loaded(|l| {
        let mut changed: Vec<PathBuf> = (l.files.iter())
            .filter(|(p, _)| {
                vars.contains(p) || p.parent().is_some_and(|d| dirs.iter().any(|x| x == d))
            })
            .filter(|(p, sha)| {
                std::fs::read(p)
                    .map(|d| Sha256::digest(&d).to_vec())
                    .ok()
                    .as_ref()
                    != Some(*sha)
            })
            .map(|(p, _)| p.clone())
            .collect();
        changed.extend(
            (l.dirs.iter())
                .filter(|(d, (yaml, names))| dirs.contains(d) && config_names(d, *yaml) != *names)
                .map(|(d, _)| d.clone()),
        );
        changed.sort();
        changed
    })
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
    // The pathspecs, after `--` (which stays with the status arguments).
    let specs = args.split_off(
        args.iter()
            .position(|a| a == "--")
            .map_or(args.len(), |i| i + 1),
    );
    let args: Vec<&str> = (args.iter().chain(&specs)).map(String::as_str).collect();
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
    // `git status` trusts files marked skip-worktree or assume-unchanged: each is compared with
    // its index entry by hashing it as `git add` would.
    let mut ls: Vec<&str> = vec!["ls-files", "-v", "-s", "-z", "--"];
    ls.extend(specs.iter().map(String::as_str));
    let Some(listed) = git_ok(top, &ls).await else {
        return true;
    };
    // `<tag> <mode> <blob> <stage>\t<path>`: `S` is skip-worktree, a lowercase tag assume-unchanged.
    let marked: Vec<(&str, &str)> = (listed.split('\0'))
        .filter_map(|e| {
            let (meta, path) = e.split_once('\t')?;
            let mut f = meta.split(' ');
            let (tag, mode, blob) = (f.next()?, f.next()?, f.next()?);
            // A symbolic link's blob is its target's name, which `hash-object` does not read.
            let marked =
                mode != "120000" && (tag == "S" || tag.chars().all(|c| c.is_ascii_lowercase()));
            (marked && counts(path)).then_some((path, blob))
        })
        .collect();
    if marked.is_empty() {
        return false;
    }
    let mut hash: Vec<&str> = vec!["hash-object", "--"];
    hash.extend(marked.iter().map(|(p, _)| *p));
    match git_ok(top, &hash).await {
        Some(ids) => !ids.lines().eq(marked.iter().map(|(_, b)| *b)),
        None => true, // removed, or unreadable
    }
}

/// `path` with `/` separators: as git names paths in a tree (`<commit>:<path>` takes no `\\`),
/// and as the configuration hash covers them, so it is the same on every platform.
fn slash(path: &Path) -> PathBuf {
    match cfg!(windows) {
        true => PathBuf::from(path.to_string_lossy().replace('\\', "/")),
        false => path.to_path_buf(),
    }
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
        let rel = slash(file.strip_prefix(base).unwrap_or(&file));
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

/// What the verdict reads of a repository's history: a checkout's [`Repo`] asks git, a test
/// asks an in-memory model (`tests/revision_model_test.rs`). Each answers as git does, `None`
/// or `false` where git fails or an object is missing.
#[async_trait::async_trait]
pub trait History: Sync {
    fn shallow(&self) -> bool;
    /// `extensions.partialClone` is set.
    fn partial(&self) -> bool;
    /// A remote is a promisor: no match is taken from history.
    fn promisor(&self) -> bool;
    /// Commits of C's history the tree search reads at most.
    fn history_limit(&self) -> usize {
        history_limit()
    }
    /// Commits that touch the configuration [`config_hash_match`] reads at most.
    fn config_window(&self) -> usize {
        config_window()
    }
    /// The parents commit `c`'s object lists (also in a depth-1 clone).
    async fn parents(&self, c: &str) -> Option<Vec<String>>;
    /// Whether commit `w` is here.
    async fn has_commit(&self, w: &str) -> bool;
    /// Whether `a` is an ancestor of (or is) `b`.
    async fn is_ancestor(&self, a: &str, b: &str) -> Option<bool>;
    /// The root trees of at most `max` (`usize::MAX`: all) commits of the history of `w`'s
    /// parents (`w` left out), newest first (none for a root commit); `None` when git fails.
    async fn ancestor_trees(&self, w: &str, max: usize) -> Option<Vec<String>>;
    /// At most `max` commits of `c`'s history (`c` included) that are not in `not`'s, newest
    /// first: (commit, root tree, committer time).
    async fn log(
        &self,
        c: &str,
        not: Option<&str>,
        max: usize,
    ) -> Option<Vec<(String, String, Option<i64>)>>;
    /// At most `max` commits of `c`'s history that change the configuration files, as
    /// `git log -- <paths>` lists them, newest first: (commit, committer time).
    async fn config_log(&self, c: &str, max: usize) -> Option<Vec<(String, i64)>>;
    /// The configuration hash (21.4 step 6) of the files committed at each of `commits`.
    async fn config_hashes(&self, commits: &[&str]) -> HashMap<String, Option<String>>;
    /// Commit `c`'s committer time.
    async fn commit_time(&self, c: &str) -> Option<i64>;
}

#[async_trait::async_trait]
impl History for Repo {
    fn shallow(&self) -> bool {
        self.shallow
    }

    fn partial(&self) -> bool {
        self.partial
    }

    fn promisor(&self) -> bool {
        self.promisor
    }

    async fn parents(&self, c: &str) -> Option<Vec<String>> {
        let body = git_ok(&self.top, &["cat-file", "commit", c]).await?;
        Some(
            (body.lines().take_while(|l| !l.is_empty()))
                .filter_map(|l| l.strip_prefix("parent "))
                .map(str::to_string)
                .collect(),
        )
    }

    async fn has_commit(&self, w: &str) -> bool {
        git(&self.top, &["cat-file", "-e", &format!("{w}^{{commit}}")])
            .await
            .is_some_and(|(code, _)| code == 0)
    }

    async fn is_ancestor(&self, a: &str, b: &str) -> Option<bool> {
        match git(&self.top, &["merge-base", "--is-ancestor", a, b]).await? {
            (0, _) => Some(true),
            (1, _) => Some(false),
            _ => None,
        }
    }

    async fn ancestor_trees(&self, w: &str, max: usize) -> Option<Vec<String>> {
        let (limit, parents) = (format!("--max-count={max}"), format!("{w}^@"));
        let mut args = vec!["log", "--no-show-signature", "--format=%T", &parents];
        if max != usize::MAX {
            args.push(&limit);
        }
        Some(
            git_ok(&self.top, &args)
                .await?
                .lines()
                .map(str::to_string)
                .collect(),
        )
    }

    async fn log(
        &self,
        c: &str,
        not: Option<&str>,
        max: usize,
    ) -> Option<Vec<(String, String, Option<i64>)>> {
        let limit = format!("--max-count={max}");
        let mut args = vec![
            "log",
            "--no-show-signature",
            "--format=%H %T %ct",
            &limit,
            c,
        ];
        if let Some(not) = not {
            args.extend(["--not", not]);
        }
        let log = git_ok(&self.top, &args).await?;
        Some(
            (log.lines())
                .filter_map(|l| {
                    let mut parts = l.split(' ');
                    let (id, tree) = (parts.next()?, parts.next()?);
                    let time = parts.next().and_then(|t| t.trim().parse().ok());
                    Some((id.to_string(), tree.to_string(), time))
                })
                .collect(),
        )
    }

    async fn config_log(&self, c: &str, max: usize) -> Option<Vec<(String, i64)>> {
        let mut args = vec![
            "log".to_string(),
            "--no-show-signature".into(),
            "--format=%H %ct".into(),
            format!("--max-count={max}"),
            c.to_string(),
            "--".into(),
        ];
        for d in &self.dirs {
            args.push(match d.as_os_str().is_empty() {
                true => ".".into(),
                false => format!(":(literal){}", d.display()),
            });
        }
        args.extend(
            self.vars
                .iter()
                .map(|v| format!(":(literal){}", v.display())),
        );
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let log = git_ok(&self.top, &args).await?;
        Some(
            (log.lines())
                .filter_map(|l| {
                    let (commit, time) = l.split_once(' ')?;
                    Some((commit.to_string(), time.trim().parse().ok()?))
                })
                .filter(|(commit, _)| is_object_id(commit))
                .collect(),
        )
    }

    async fn config_hashes(&self, commits: &[&str]) -> HashMap<String, Option<String>> {
        config_hashes(self, commits).await
    }

    async fn commit_time(&self, c: &str) -> Option<i64> {
        let args = ["show", "-s", "--no-show-signature", "--format=%ct", c];
        git_ok(&self.top, &args).await?.trim().parse().ok()
    }
}

/// A containment question: the writer's commit, tree, run start and configuration hash.
type CacheKey = (String, Option<String>, Option<i64>, Option<String>);

/// Answers "does this run's commit contain W", each W once.
pub struct Checker<'a> {
    current: &'a Current,
    history: Option<&'a dyn History>,
    cache: HashMap<CacheKey, Verdict>,
}

impl<'a> Checker<'a> {
    /// Answered by `current`'s repository.
    pub fn new(current: &'a Current) -> Self {
        Self::with_history(current, current.repo.as_ref().map(|r| r as &dyn History))
    }

    /// Answered by `history` (`None`: no repository).
    pub fn with_history(current: &'a Current, history: Option<&'a dyn History>) -> Self {
        Self {
            current,
            history,
            cache: HashMap::new(),
        }
    }

    /// The verdict on a row's writer, whose run started at `written` (Unix seconds, if known);
    /// `None` when it recorded no commit.
    pub async fn writer(&mut self, w: &Revision, written: Option<i64>) -> Option<Verdict> {
        let commit = w.commit.as_deref()?;
        if self.current.revision.commit.is_none() {
            return Some(Verdict::Unknown(no_commit(self.current)));
        }
        let own = w.worktree.is_some() && w.worktree == self.current.revision.worktree;
        if w.dirty != Some(false) && !own {
            return Some(Verdict::Stale("dirty_writer"));
        }
        let hash = w.config_hash.as_deref();
        Some(
            self.contains_hashed(commit, w.tree.as_deref(), written, hash)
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
        let key = (
            commit.to_string(),
            tree.map(str::to_string),
            written,
            hash.map(str::to_string),
        );
        if let Some(v) = self.cache.get(&key) {
            return *v;
        }
        let v = contains(self.current, self.history, commit, tree, written, hash).await;
        self.cache.insert(key, v);
        v
    }
}

async fn contains(
    current: &Current,
    history: Option<&dyn History>,
    w: &str,
    w_tree: Option<&str>,
    written: Option<i64>,
    w_hash: Option<&str>,
) -> Verdict {
    let (Some(c), Some(h)) = (current.revision.commit.as_deref(), history) else {
        return Verdict::Unknown(no_commit(current));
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
    // The parents of C, listed even in a depth-1 clone. Without C (a saved plan applied in
    // another clone) nothing here can be decided.
    let Some(parents) = h.parents(c).await else {
        return Verdict::Unknown("git_failed");
    };
    if parents.iter().any(|p| p == w) {
        return Verdict::Contained;
    }
    let exists = h.has_commit(w).await;
    if exists {
        match h.is_ancestor(w, c).await {
            Some(true) => return Verdict::Contained,
            Some(false) => {}
            None => return Verdict::Unknown("git_failed"),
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
    // Only the newest ancestors are read first; when that walk was cut, a match is confirmed
    // over all of them (only when something would match).
    let (reverted, mut cut) = match (exists, w_tree) {
        (true, Some(w_tree)) => match h.ancestor_trees(w, h.history_limit()).await {
            Some(trees) => (
                trees.iter().any(|t| t == w_tree),
                trees.len() >= h.history_limit(),
            ),
            None => return Verdict::Unknown("git_failed"),
        },
        _ => (false, false),
    };
    let mut too_long = false;
    // Read once, only when a match needs it: whether a walk of all W's ancestors finds W's
    // tree; one git cannot finish leaves the answer unknown (`history_too_long`).
    let mut beyond: Option<Option<bool>> = None;
    if let Some(w_tree) = w_tree.filter(|_| !reverted) {
        let not = exists.then_some(w);
        match h.log(c, not, h.history_limit() + 1).await {
            Some(commits) => {
                too_long = commits.len() > h.history_limit();
                // Strictly later: a commit of the same second as W's run cannot be ordered after it.
                let after = |time: Option<i64>| match (written, time) {
                    (Some(w), Some(t)) => t > w,
                    _ => false,
                };
                let matches: Vec<(&str, Option<i64>)> = (commits.iter())
                    .filter(|(_, tree, _)| tree == w_tree)
                    .map(|(id, _, time)| (id.as_str(), *time))
                    .collect();
                let found = match exists {
                    // W here, its run's time unknown: any match outside W's ancestors.
                    true if written.is_none() => !matches.is_empty(),
                    // W here: only matches made after its run (in its second, only one that is
                    // not W's ancestor, as none listed here is), and none made before it.
                    true => {
                        let (newer, older) = by_time(h, &matches, written, (w, true)).await;
                        !newer.is_empty() && older.is_empty()
                    }
                    // Without W, a shallow or partial clone may not hold the older commits
                    // with W's tree (what W reverted to), and a cut walk may not reach them: a
                    // match proves nothing there.
                    false if h.shallow() || h.partial() || h.promisor() || too_long => false,
                    // Without W: a tree that C's history had more than once is an old tree
                    // that came back (a revert), not W's.
                    false => matches.len() == 1 && after(matches[0].1),
                };
                if found && cut {
                    beyond = Some(reverted_beyond(h, w, Some(w_tree)).await);
                    cut = false;
                }
                match (found, beyond) {
                    (true, None | Some(Some(false))) => return Verdict::Contained,
                    (true, Some(None)) => too_long = true,
                    _ => {}
                }
            }
            None => return Verdict::Unknown("git_failed"),
        }
    }
    // The configuration files of C's commits since W's run, by hash, find a squash or rebase
    // of W made after the main line moved elsewhere in the repository (W's branch may still be
    // here); the same files at a commit older than W's run mean W returned them to an older
    // state. Only on a whole history: a shallow or partial one cannot show those older commits.
    let whole = !h.shallow() && !h.partial() && !h.promisor();
    // Not when W returned the configuration to one of its ancestors' trees (see above).
    if let (true, false, Some(hash), Some(written)) = (whole, reverted, w_hash, written) {
        if config_hash_match(h, c, hash, written, exists).await {
            if cut {
                beyond = Some(reverted_beyond(h, w, w_tree).await);
            }
            match beyond {
                None | Some(Some(false)) => return Verdict::Contained,
                Some(None) => too_long = true,
                Some(Some(true)) => {}
            }
        }
    }
    if h.shallow() {
        Verdict::Unknown("shallow")
    } else if !exists {
        // Every commit is here (a partial clone leaves out blobs or trees, never commits): a W
        // that is missing is no ancestor of C, however long its history (0.11.0 said
        // `partial_clone` or `history_too_long` here, which only warned for an update).
        Verdict::Stale("not_contained")
    } else if h.partial() {
        Verdict::Unknown("partial_clone")
    } else if too_long {
        Verdict::Unknown("history_too_long")
    } else {
        // Every ancestor of C is present: a W missing or not an ancestor is not in C.
        Verdict::Stale("not_contained")
    }
}

/// Whether any ancestor of `w` has the tree `w_tree`, all of them read; `None` when git cannot
/// finish the walk.
async fn reverted_beyond(h: &dyn History, w: &str, w_tree: Option<&str>) -> Option<bool> {
    let trees = h.ancestor_trees(w, usize::MAX).await?;
    Some(trees.iter().any(|t| Some(t.as_str()) == w_tree))
}

/// `matches` (commit, committer time) split into those made after W's run started at
/// `written` and the others. One made in that second counts as made after only when W is here
/// (`w_here`) and it is not one of W's ancestors; with the time unknown, none does.
async fn by_time<'m>(
    h: &dyn History,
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
                std::cmp::Ordering::Equal => w_here && h.is_ancestor(m, w).await == Some(false),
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

/// The commits that touch the configuration [`config_hash_match`] reads at most (0.11.0's);
/// debug builds take `OXID_TEST_CONFIG_WINDOW` instead.
fn config_window() -> usize {
    #[cfg(debug_assertions)]
    if let Some(n) = std::env::var("OXID_TEST_CONFIG_WINDOW")
        .ok()
        .and_then(|v| v.parse().ok())
    {
        return n;
    }
    100
}

/// Whether a commit of C's history made after `written` has exactly the configuration files
/// whose hash is `hash`, and none made at or before it, among the newest commits that touch
/// them ([`History::config_window`]); when those are all newer, the older ones are unknown: no
/// match. A full window without W (`w_here` false) is no match whatever it holds (an older
/// commit with the files may lie beyond it); with W here it is decided as 0.11.0 decides it.
async fn config_hash_match(
    h: &dyn History,
    c: &str,
    hash: &str,
    written: i64,
    w_here: bool,
) -> bool {
    let window = h.config_window();
    let Some(commits) = h.config_log(c, window).await else {
        return false;
    };
    let cut = commits.len() >= window;
    if cut && !w_here {
        return false;
    }
    let ids: Vec<&str> = commits.iter().map(|(c, _)| c.as_str()).collect();
    let hashes = h.config_hashes(&ids).await;
    let (mut newer, mut reached_older) = (false, !cut);
    for (commit, time) in &commits {
        reached_older |= *time <= written;
        if hashes.get(commit).and_then(Option::as_deref) != Some(hash) {
            continue;
        }
        match *time > written {
            true => newer = true,
            false => return false,
        }
    }
    newer && reached_older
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
                // As 0.11.0 read it (text, lossily): a non-UTF-8 file hashes as it did then.
                let data = String::from_utf8_lossy(contents.get(&blob)?);
                h.update(path.as_bytes());
                h.update([0]);
                h.update((data.len() as u64).to_le_bytes());
                h.update(data.as_bytes());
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

/// Why this run has no commit to check against: git failed inside a repository (`git_failed`),
/// or there is none (`unknown_commit`).
fn no_commit(current: &Current) -> &'static str {
    match current.git_error {
        Some(_) => "git_failed",
        None => "unknown_commit",
    }
}

/// Why `pin` is not satisfied by this run (`None`: it is). An `apply` also needs a clean tree.
pub async fn check_pin(current: &Current, pin: &Pin, apply: bool) -> Option<String> {
    let Some(c) = current.revision.commit.as_deref() else {
        return Some(match &current.git_error {
            Some(e) => format!(
                ", and git failed in this configuration's repository ({e}): fix git, then run \
                 again"
            ),
            None => ", and this configuration is not in a git repository with a commit: run \
                     from a git checkout that contains it"
                .into(),
        });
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

/// How the guard treats a planned change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Check {
    /// Checked against the stored row's writer: the action word shown, and its kind.
    Row(&'static str, Kind),
    /// A create or import where no row is stored: checked against the run that deleted the
    /// address, if one did (a re-create, a removal).
    Recreate,
    /// Not checked, and why.
    Exempt(&'static str),
}

/// The guard's treatment of a planned `action` of a managed resource: `row` is whether a row
/// is stored at its address (its old one for a move), `rewrites_writer` whether the change
/// rewrites that row's writer although nothing changes (a `moved` block, a changed
/// `lifecycle { destroy }`). Every action is matched by name, so a new one cannot skip the
/// guard unnoticed.
pub fn classify(
    action: &crate::executor::engine::ResourceAction,
    row: bool,
    importing: bool,
    rewrites_writer: bool,
) -> Check {
    use crate::executor::engine::ResourceAction as A;
    match (action, row) {
        (A::Create, false) => Check::Recreate,
        (_, false) if importing => Check::Recreate,
        (_, false) => Check::Exempt("nothing is stored at the address"),
        (A::Update, true) => Check::Row("update", Kind::Update),
        (A::Replace, true) => Check::Row("replace", Kind::Removal),
        (A::Delete, true) => Check::Row("delete", Kind::Removal),
        // Whatever the reason (a `removed` block, `lifecycle { destroy = false }` in the
        // configuration or only in state), the object is no longer managed: a removal.
        (A::Forget, true) => Check::Row("forget", Kind::Removal),
        // Its stored object is gone: created again from this configuration, over the row.
        (A::Create, true) => Check::Row("create", Kind::Update),
        (A::NoOp, true) if rewrites_writer => Check::Row("update", Kind::Update),
        (A::NoOp, true) => Check::Exempt("nothing changes"),
        (A::Read, true) => Check::Exempt("a read writes no resource"),
    }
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
    /// Checked rows whose writer's run is no longer recorded (deleted runs): whether a later
    /// run changed them cannot be checked, and only matches made after their last write count.
    pub runs_gone: Vec<String>,
}

pub async fn guard(current: &Current, items: Vec<Item>) -> Outcome {
    guard_with(
        current,
        current.repo.as_ref().map(|r| r as &dyn History),
        items,
    )
    .await
}

/// [`guard`], answered by `history`.
pub async fn guard_with(
    current: &Current,
    history: Option<&dyn History>,
    items: Vec<Item>,
) -> Outcome {
    let mut checker = Checker::with_history(current, history);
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
        // The writer's run deleted (`DELETE FROM runs`): its start is unknown. The row's last
        // write is no earlier, so only what was made after it counts (none for a re-create,
        // whose row is gone too), and not the configuration hash search, whose window needs
        // the run's own start. What the deleted run itself changed over a kept writer (a
        // shallow update) cannot be checked any more: warned (`runs_gone`).
        let gone =
            item.run.is_none() && item.writer.run_id.is_some() && item.writer.commit.is_some();
        let (written, writer) = match &item.run {
            Some(r) => (unix_seconds(&r.started_at), item.writer.clone()),
            None if gone => {
                out.runs_gone.push(item.address.clone());
                let last = item.last_write.as_deref().and_then(unix_seconds);
                let writer = Revision {
                    config_hash: None,
                    ..item.writer.clone()
                };
                (Some(last.unwrap_or(i64::MAX)), writer)
            }
            None => (None, item.writer.clone()),
        };
        let mut verdict = checker.writer(&writer, written).await;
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
            let last_verdict = match checker.writer(last, written).await {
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
            // `OXID_STALE_GUARD=strict` refuses it too.
            Some(Verdict::Unknown(r))
                if item.kind == Kind::Update && history_missing(r) && !current.strict =>
            {
                // A writer that ran after this commit was made (or in the same second: the order
                // is unknown) may hold a newer change this one would revert (an old CI job
                // re-run in a depth-1 clone): refused.
                if commit_time.is_none() {
                    commit_time = Some(committed_at(current, history).await);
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
async fn committed_at(current: &Current, history: Option<&dyn History>) -> Option<i64> {
    let (Some(c), Some(h)) = (current.revision.commit.as_deref(), history) else {
        return None;
    };
    if !is_object_id(c) {
        return None;
    }
    h.commit_time(c).await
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
        "history_too_long" => {
            "it is not among the last 2000 commits, or git could not read the whole history in time"
        }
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
        None => match &current.git_error {
            Some(e) => format!("git failed in this configuration's repository ({e})"),
            None => "this configuration is not in a git repository".to_string(),
        },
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
