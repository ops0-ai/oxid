//! `oxid init`'s module installer (design 0002, 4.7): registry discovery and download, git
//! (through the `git` command, as OpenTofu), https archives with safe extraction, the
//! Terraform-compatible `.terraform/modules/modules.json` manifest, and Oxid's own pins in
//! `<working dir>/modules.lock.json`. Nothing fetched is ever executed.
//!
//! Every other command only looks installed packages up ([`installed_dir`], through
//! `module_source::resolve_module`): a package missing, installed for another source or
//! version, or whose tree no longer matches its pin is refused with "run oxid init".

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use colored::Colorize;
use serde::{Deserialize, Serialize};

use crate::config::module_source::{
    allow_local_fetch, parse_source, redact, resolve_source, valid_ref, Archive, GitSource,
    HttpSource, ModuleSource, RegistrySource,
};
use crate::provider::registry::{
    select_version, sha256_hex, tree_h1, HTTP_CONNECT_TIMEOUT, HTTP_READ_TIMEOUT,
};

/// Where packages are installed, relative to the working directory (as Terraform's data
/// directory, beside `.terraform.lock.hcl`).
pub const MODULES_DIR: &str = ".terraform/modules";
const MANIFEST: &str = ".terraform/modules/modules.json";
/// Oxid's pins, in its working directory (`-w`, default `.oxid`).
pub const LOCK_FILE: &str = "modules.lock.json";

const MAX_DOWNLOAD: u64 = 256 << 20;
const MAX_EXTRACTED: u64 = 1 << 30;
const MAX_ENTRIES: usize = 100_000;
const MAX_API_RESPONSE: u64 = 16 << 20;
const GIT_TIMEOUT: Duration = Duration::from_secs(600);
const HTTP_TIMEOUT: Duration = Duration::from_secs(600);
const MAX_DEPTH: usize = 64;
/// Module calls one install visits, against calls that fan out (each module calling several).
const MAX_CALLS: usize = 10_000;
/// As OpenTofu's `XTerraformGetLimit`.
const MAX_TERRAFORM_GET: usize = 10;
const RUN_INIT: &str = "not installed (or changed since oxid init); run oxid init";

static WORKING_DIR: OnceLock<PathBuf> = OnceLock::new();

/// Oxid's working directory (`-w`), where `modules.lock.json` lives. Set once by the CLI;
/// `.oxid` when unset.
pub fn set_working_dir(dir: &str) {
    let _ = WORKING_DIR.set(PathBuf::from(dir));
}

fn lock_path() -> PathBuf {
    WORKING_DIR
        .get()
        .map_or_else(|| PathBuf::from(".oxid"), PathBuf::clone)
        .join(LOCK_FILE)
}

// ─── Manifest and lock ───────────────────────────────────────────────────────

/// A `modules.json` record, in Terraform's field names and order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Record {
    #[serde(rename = "Key")]
    key: String,
    #[serde(rename = "Source")]
    source: String,
    #[serde(rename = "Version", default, skip_serializing_if = "Option::is_none")]
    version: Option<String>,
    #[serde(rename = "Dir")]
    dir: String,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Manifest {
    #[serde(rename = "Modules", default)]
    modules: Vec<Record>,
}

/// What `oxid init` installed for a module key.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Pin {
    /// The configured source, normalized as in `modules.json`.
    source: String,
    /// The registry version selected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    version: Option<String>,
    /// The package fetched, a git source or an archive URL, without credentials or secret
    /// query values (for people: pins are checked by content).
    location: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    commit: Option<String>,
    /// SHA-256 of the archive.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sha256: Option<String>,
    /// The module's directory inside the package.
    #[serde(default)]
    subdir: String,
    /// [`tree_h1`] of the installed package.
    h1: String,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Lock {
    version: u32,
    modules: BTreeMap<String, Pin>,
}

fn read_lock() -> Result<Lock> {
    let path = lock_path();
    match std::fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .with_context(|| format!("{} is not valid; run oxid init", path.display())),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Lock::default()),
        Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
    }
}

fn write_lock(lock: &Lock) -> Result<()> {
    let path = lock_path();
    if let Some(dir) = path.parent() {
        crate::private_fs::create_dir(dir)?;
    }
    let mut json = serde_json::to_vec_pretty(lock)?;
    json.push(b'\n');
    write_replace(&path, &json, true)
}

fn read_manifest() -> Result<Manifest> {
    match std::fs::read(MANIFEST) {
        Ok(bytes) => serde_json::from_slice(&bytes).with_context(|| format!("reading {MANIFEST}")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Manifest::default()),
        Err(e) => Err(e).with_context(|| format!("reading {MANIFEST}")),
    }
}

fn write_manifest(records: Vec<Record>) -> Result<()> {
    let json = serde_json::to_string(&Manifest { modules: records })?;
    // As Go's encoding/json, so the file is byte for byte what OpenTofu writes.
    let json = json
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('&', "\\u0026")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029");
    write_replace(Path::new(MANIFEST), json.as_bytes(), false)
}

/// Write `path` through a temporary file beside it, so a reader never sees half a file.
fn write_replace(path: &Path, bytes: &[u8], private: bool) -> Result<()> {
    use std::io::Write;
    let dir = path.parent().filter(|p| !p.as_os_str().is_empty());
    let mut tmp = tempfile::NamedTempFile::new_in(dir.unwrap_or(Path::new(".")))
        .with_context(|| format!("writing {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = if private { 0o600 } else { 0o644 };
        tmp.as_file()
            .set_permissions(std::fs::Permissions::from_mode(mode))?;
    }
    let _ = private;
    tmp.write_all(bytes)?;
    tmp.persist(path)
        .with_context(|| format!("writing {}", path.display()))?;
    Ok(())
}

/// Module keys are call names joined by `.`; each is an identifier, so a key is one safe
/// directory name under [`MODULES_DIR`].
fn check_key(key: &str) -> Result<()> {
    let ident = |n: &str| {
        let mut c = n.chars();
        c.next()
            .is_some_and(|f| f.is_ascii_alphabetic() || f == '_')
            && c.all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-')
    };
    if !key.split('.').all(ident) {
        bail!("module name {key:?} is not a valid identifier");
    }
    Ok(())
}

/// Two clean subdirectories, the first outermost.
fn join_subdirs(outer: &str, inner: &str) -> String {
    match (outer, inner) {
        ("", s) | (s, "") => s.to_string(),
        (a, b) => format!("{a}/{b}"),
    }
}

/// `root/subdir`, refusing a subdirectory that is absolute or leaves `root`.
fn join_subdir(root: &Path, subdir: &str) -> Result<PathBuf> {
    let sub = Path::new(subdir);
    if sub.components().any(|c| {
        !matches!(
            c,
            std::path::Component::Normal(_) | std::path::Component::CurDir
        )
    }) {
        bail!("invalid module subdirectory {subdir:?}");
    }
    Ok(crate::config::module_source::normalize(&root.join(sub)))
}

fn slash(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

/// Whether the recorded registry `version` is still allowed by `constraint`.
fn version_ok(version: Option<&str>, constraint: Option<&str>) -> bool {
    match (version, constraint) {
        (_, None) => true,
        (Some(v), Some(c)) => select_version(&[v.to_string()], c, None).is_ok(),
        (None, Some(_)) => false,
    }
}

/// The directory of the installed remote module `key` and its package root, after checking
/// that `oxid init` installed it for this source and version and that its tree still matches
/// the pin. Never fetches.
pub(crate) fn installed_dir(
    key: &str,
    source: &ModuleSource,
    version: Option<&str>,
) -> Result<(PathBuf, PathBuf)> {
    check_key(key)?;
    if version.is_some() && !matches!(source, ModuleSource::Registry(_)) {
        bail!("`version` applies only to registry modules");
    }
    let source_str = source.to_string();
    let lock = read_lock()?;
    let pin = lock
        .modules
        .get(key)
        .filter(|p| p.source == source_str && version_ok(p.version.as_deref(), version))
        .with_context(|| format!("source \"{}\": {RUN_INIT}", redact(&source_str)))?;
    let root = Path::new(MODULES_DIR).join(key);
    let dir = join_subdir(&root, &pin.subdir)?;
    let recorded = read_manifest()?
        .modules
        .into_iter()
        .find(|r| r.key == key)
        .is_some_and(|r| {
            r.source == pin.source && r.version == pin.version && r.dir == slash(&dir)
        });
    let intact =
        recorded && is_real_dir(&root) && tree_h1(&root).is_ok_and(|h| h == pin.h1) && dir.is_dir();
    if !intact {
        bail!("source \"{}\": {RUN_INIT}", redact(&source_str));
    }
    Ok((dir, root))
}

/// A directory, not a symlink to one.
fn is_real_dir(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_ok_and(|m| m.is_dir())
}

// ─── Installing ──────────────────────────────────────────────────────────────

/// Install the modules the configuration at `root` (a directory or one file) calls, recursively: parse the root,
/// install its calls, then parse each installed child and install its calls (4.7). Writes
/// `.terraform/modules/modules.json` and Oxid's `modules.lock.json`. `upgrade` re-resolves
/// registry versions and git refs. A configuration without module calls installs nothing.
pub async fn install(root: &Path, upgrade: bool) -> Result<()> {
    let root_ws = crate::hcl::parse_module_dir(root)?;
    if root_ws.modules.is_empty() {
        return Ok(());
    }
    println!("{}", "Initializing modules...".bold());
    for p in [".terraform", MODULES_DIR] {
        if std::fs::symlink_metadata(p).is_ok_and(|m| m.file_type().is_symlink()) {
            bail!("{p} is a symlink; oxid installs modules only into a real directory");
        }
        std::fs::create_dir_all(p).with_context(|| format!("creating {p}"))?;
    }
    // A damaged lock only loses its pins: everything is fetched again, as on a first install.
    let old = read_lock().unwrap_or_else(|e| {
        eprintln!("{} {e:#}: fetching every module again", "warning:".yellow());
        Lock::default()
    });
    let mut lock = Lock {
        version: 1,
        ..Lock::default()
    };
    let installer = Installer::new(upgrade)?;
    // `root` may be a single configuration file; its calls resolve from its directory.
    let root_dir = match root.is_file() {
        true => root.parent().unwrap_or(Path::new("")).to_path_buf(),
        false => root.to_path_buf(),
    };
    let root_dir = match root_dir.as_os_str().is_empty() {
        true => PathBuf::from("."),
        false => root_dir,
    };
    let mut records = vec![Record {
        key: String::new(),
        source: String::new(),
        version: None,
        dir: slash(&root_dir),
    }];
    // Each entry carries the chain of modules above it (canonical directories, and source and
    // version for remote packages) to refuse a cycle, as the loader does.
    let root_id = root_dir
        .canonicalize()
        .with_context(|| format!("reading {}", root_dir.display()))?
        .to_string_lossy()
        .into_owned();
    let mut queue = VecDeque::from([(
        root_ws.modules,
        root_dir,
        String::new(),
        None,
        vec![root_id],
        0usize,
    )]);
    let mut visited = 0usize;
    while let Some((mut calls, dir, parent, package, chain, depth)) = queue.pop_front() {
        calls.sort_by(|a, b| a.name.cmp(&b.name));
        for m in calls {
            visited += 1;
            if visited > MAX_CALLS {
                bail!("the configuration calls more than {MAX_CALLS} modules");
            }
            let key = match parent.as_str() {
                "" => m.name.clone(),
                p => format!("{p}.{}", m.name),
            };
            let addr = format!("module.{}", key.replace('.', ".module."));
            if depth >= MAX_DEPTH {
                bail!("{addr}: module calls nest deeper than {MAX_DEPTH}");
            }
            if m.name.contains('.') {
                bail!("{addr}: module name {:?} is not a valid identifier", m.name);
            }
            check_key(&key).with_context(|| addr.clone())?;
            let source = parse_source(&m.source).with_context(|| addr.clone())?;
            let (child_dir, child_package, version) = match &source {
                ModuleSource::Local(_) => {
                    let local = m.source.replace('\\', "/");
                    let d = resolve_source(&local, m.version.as_deref(), &dir, package.as_deref())
                        .with_context(|| addr.clone())?;
                    println!("- {key} in {}", d.display());
                    (d, package.clone(), None)
                }
                _ => {
                    let pin = installer
                        .install(&key, &source, m.version.as_deref(), old.modules.get(&key))
                        .await
                        .with_context(|| addr.clone())?;
                    let root = Path::new(MODULES_DIR).join(&key);
                    let d = join_subdir(&root, &pin.subdir)?;
                    let v = pin.version.clone();
                    lock.modules.insert(key.clone(), pin);
                    (d, Some(root), v)
                }
            };
            let dir_id = child_dir
                .canonicalize()
                .ok()
                .filter(|d| d.is_dir())
                .with_context(|| {
                    format!(
                        "{addr}: source \"{}\": no module directory at {}",
                        redact(&m.source),
                        child_dir.display()
                    )
                })?
                .to_string_lossy()
                .into_owned();
            // A remote package is new on disk for every key: it also counts by its source.
            let mut ids = vec![dir_id];
            if !matches!(source, ModuleSource::Local(_)) {
                ids.push(format!("{source} {version:?}"));
            }
            if ids.iter().any(|id| chain.contains(id)) {
                bail!(
                    "{addr}: source \"{}\": module cycle: a calling module is this one",
                    redact(&m.source)
                );
            }
            records.push(Record {
                key: key.clone(),
                source: source.to_string(),
                version,
                dir: slash(&child_dir),
            });
            let child = crate::hcl::parse_module_dir(&child_dir).with_context(|| addr.clone())?;
            let mut chain = chain.clone();
            chain.extend(ids);
            queue.push_back((
                child.modules,
                child_dir,
                key,
                child_package,
                chain,
                depth + 1,
            ));
        }
    }
    records.sort_by(|a, b| a.key.cmp(&b.key));
    write_manifest(records)?;
    write_lock(&lock)?;
    println!();
    Ok(())
}

struct Installer {
    http: reqwest::Client,
    upgrade: bool,
    allow_local: bool,
    /// Registry host to its `modules.v1` URL.
    services: tokio::sync::Mutex<HashMap<String, reqwest::Url>>,
}

/// A fetched package, before it is moved into place.
struct Fetched {
    location: String,
    commit: Option<String>,
    sha256: Option<String>,
    subdir: String,
}

impl Installer {
    fn new(upgrade: bool) -> Result<Self> {
        let allow_local = allow_local_fetch();
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::custom(move |a| {
                if a.previous().len() >= 10 {
                    a.error("too many redirects")
                } else if a.url().scheme() != "https" && !allow_local {
                    a.error("redirect to a URL that is not https")
                } else {
                    a.follow()
                }
            }))
            .connect_timeout(HTTP_CONNECT_TIMEOUT)
            .read_timeout(HTTP_READ_TIMEOUT)
            .timeout(HTTP_TIMEOUT)
            .build()
            .context("creating the HTTP client")?;
        Ok(Self {
            http,
            upgrade,
            allow_local,
            services: Default::default(),
        })
    }

    /// Install the remote module `key` into `.terraform/modules/<key>`, or keep what is there
    /// when it still matches its pin; returns the new pin.
    async fn install(
        &self,
        key: &str,
        source: &ModuleSource,
        constraint: Option<&str>,
        old: Option<&Pin>,
    ) -> Result<Pin> {
        let source_str = source.to_string();
        if constraint.is_some() && !matches!(source, ModuleSource::Registry(_)) {
            bail!("`version` applies only to registry modules");
        }
        // A pin binds while the source and version constraint still allow it, until -upgrade.
        let pin = old.filter(|p| {
            !self.upgrade && p.source == source_str && version_ok(p.version.as_deref(), constraint)
        });
        let root = Path::new(MODULES_DIR).join(key);
        if let Some(p) = pin {
            let at = root.clone();
            let intact = tokio::task::spawn_blocking(move || {
                is_real_dir(&at).then(|| tree_h1(&at).ok()).flatten()
            })
            .await?;
            if intact.as_ref() == Some(&p.h1) {
                println!("- {key} in {} (installed)", root.display());
                return Ok(p.clone());
            }
        }
        let (package, version) = match source {
            ModuleSource::Registry(r) => {
                let locked = pin.and_then(|p| p.version.as_deref());
                let (package, version) = self.resolve_registry(r, constraint, locked).await?;
                (package, Some(version))
            }
            other => (other.clone(), None),
        };
        match &version {
            Some(v) => println!("Downloading {source_str} {v} for {key}..."),
            None => println!("Downloading {} for {key}...", redact(&source_str)),
        }
        let tmp = tempfile::Builder::new()
            .prefix(".oxid-tmp-")
            .tempdir_in(MODULES_DIR)
            .with_context(|| format!("creating a directory in {MODULES_DIR}"))?;
        let package_dir = tmp.path().join("package");
        let fetched = self.fetch(package, pin, &package_dir).await?;
        let dir = package_dir.clone();
        let h1 = tokio::task::spawn_blocking(move || -> Result<String> {
            remove_git_dirs(&dir)?;
            check_tree(&dir)?;
            tree_h1(&dir)
        })
        .await??;
        if let Some(p) = pin {
            // The location may differ per request (a private registry's signed URL): the
            // content decides.
            if fetched.commit != p.commit
                || fetched.sha256 != p.sha256
                || fetched.subdir != p.subdir
                || h1 != p.h1
            {
                bail!(
                    "the package fetched for {} does not match its pin in {} (installed tree \
                     {}): run oxid init -upgrade to accept the new one",
                    redact(&source_str),
                    lock_path().display(),
                    p.h1
                );
            }
        }
        let (module_dir, at) = (join_subdir(&package_dir, &fetched.subdir)?, root.clone());
        let location = redact(&fetched.location);
        let subdir = fetched.subdir.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            if !module_dir.is_dir() {
                bail!("the package {location} has no directory {subdir:?}");
            }
            if let Ok(meta) = std::fs::symlink_metadata(&at) {
                match meta.file_type().is_symlink() || !meta.is_dir() {
                    true => std::fs::remove_file(&at),
                    false => std::fs::remove_dir_all(&at),
                }
                .with_context(|| format!("removing the old {}", at.display()))?;
            }
            std::fs::rename(&package_dir, &at)
                .with_context(|| format!("moving the package into {}", at.display()))?;
            // Symlinks resolve against where the package now is.
            check_tree(&at).inspect_err(|_| {
                let _ = std::fs::remove_dir_all(&at);
            })
        })
        .await??;
        println!(
            "- {key} in {}",
            join_subdir(&root, &fetched.subdir)?.display()
        );
        Ok(Pin {
            source: source_str,
            version,
            location: redact(&fetched.location),
            commit: fetched.commit,
            sha256: fetched.sha256,
            subdir: fetched.subdir,
            h1,
        })
    }

    /// Fetch a git or https package into `dest` (which must not exist), following
    /// `X-Terraform-Get` answers. A `pin` fixes the git commit and archive hash. As go-getter,
    /// the `//subdir` of a package reached through `X-Terraform-Get` becomes the package root;
    /// the module's own subdirectory (`package`'s) is kept.
    async fn fetch(
        &self,
        mut package: ModuleSource,
        pin: Option<&Pin>,
        dest: &Path,
    ) -> Result<Fetched> {
        let subdir = package.subdir().to_string();
        let raw = dest.with_file_name("fetched");
        let mut root = String::new();
        for hop in 0..=MAX_TERRAFORM_GET {
            if hop > 0 {
                root = join_subdirs(package.subdir(), &root);
            }
            let (location, commit, sha256) = match &package {
                ModuleSource::Git(g) => {
                    let pinned = pin.and_then(|p| p.commit.as_deref());
                    let commit = git_fetch(g, pinned, &raw, self.allow_local).await?;
                    (package.to_string(), Some(commit), None)
                }
                ModuleSource::Http(h) if h.archive.is_some() => {
                    let sha256 = self.fetch_archive(h, pin, &raw).await?;
                    (package.to_string(), None, Some(sha256))
                }
                ModuleSource::Http(h) => {
                    let next = self.terraform_get(h).await?;
                    package = match parse_source(&next)
                        .with_context(|| format!("X-Terraform-Get of {}", redact(&h.url)))?
                    {
                        p @ (ModuleSource::Git(_) | ModuleSource::Http(_)) => p,
                        _ => bail!(
                            "X-Terraform-Get of {} must name a git or https package",
                            redact(&h.url)
                        ),
                    };
                    continue;
                }
                _ => bail!("not a remote package"),
            };
            let from = join_subdir(&raw, &root)?;
            if !is_real_dir(&from) {
                bail!(
                    "the package {} has no directory {root:?}",
                    redact(&location)
                );
            }
            std::fs::rename(&from, dest)?;
            if raw.exists() {
                std::fs::remove_dir_all(&raw)?;
            }
            return Ok(Fetched {
                location,
                commit,
                sha256,
                subdir,
            });
        }
        bail!("too many X-Terraform-Get redirections (more than {MAX_TERRAFORM_GET})")
    }

    /// Download and extract an archive into `dest`; returns its SHA-256.
    async fn fetch_archive(
        &self,
        h: &HttpSource,
        pin: Option<&Pin>,
        dest: &Path,
    ) -> Result<String> {
        let url = reqwest::Url::parse(&h.url)?;
        let resp = self
            .send(self.http.get(url.clone()), &url, false)
            .await
            .with_context(|| format!("downloading {}", redact(&h.url)))?;
        let bytes = read_capped(resp, MAX_DOWNLOAD)
            .await
            .with_context(|| format!("downloading {}", redact(&h.url)))?;
        let sha256 = sha256_hex(&bytes);
        if let Some(want) = &h.sha256 {
            if *want != sha256 {
                bail!(
                    "checksum mismatch for {}: expected sha256:{want}, got sha256:{sha256}",
                    redact(&h.url)
                );
            }
        }
        if let Some(want) = pin.and_then(|p| p.sha256.as_ref()) {
            if *want != sha256 {
                bail!(
                    "{} changed since it was pinned (sha256 {want}, now {sha256}): run oxid \
                     init -upgrade to accept it",
                    redact(&h.url)
                );
            }
        }
        let kind = h.archive.context("not an archive")?;
        let dest = dest.to_path_buf();
        tokio::task::spawn_blocking(move || extract_archive(&bytes, kind, &dest)).await??;
        Ok(sha256)
    }

    /// go-getter's HTTP getter: ask `url?terraform-get=1` for the real source.
    async fn terraform_get(&self, h: &HttpSource) -> Result<String> {
        let mut url = reqwest::Url::parse(&h.url)?;
        url.query_pairs_mut().append_pair("terraform-get", "1");
        let resp = self
            .send(self.http.get(url.clone()), &url, false)
            .await
            .with_context(|| format!("requesting {}", redact(&h.url)))?;
        let location = resp
            .headers()
            .get("X-Terraform-Get")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
            .with_context(|| {
                format!(
                    "{} answered without an X-Terraform-Get header (oxid does not read HTML \
                     meta tags): use the archive's URL (.zip, .tar.gz) or a git source",
                    redact(&h.url)
                )
            })?;
        Ok(resolve_relative(&url, &location))
    }

    /// Find `r`'s version for `constraint` (the `locked` one while it is allowed) and the
    /// package it downloads from.
    async fn resolve_registry(
        &self,
        r: &RegistrySource,
        constraint: Option<&str>,
        locked: Option<&str>,
    ) -> Result<(ModuleSource, String)> {
        let base = self.modules_service(&r.host).await?;
        let path = format!("{}/{}/{}/", r.namespace, r.name, r.system);
        let versions_url = base.join(&format!("{path}versions"))?;
        let resp = self
            .send(self.http.get(versions_url.clone()), &versions_url, true)
            .await
            .with_context(|| format!("listing the versions of {path} on {}", r.host))?;
        #[derive(Deserialize)]
        struct Versions {
            modules: Vec<Module>,
        }
        #[derive(Deserialize)]
        struct Module {
            versions: Vec<Version>,
        }
        #[derive(Deserialize)]
        struct Version {
            version: String,
        }
        let body: Versions = serde_json::from_slice(&read_capped(resp, MAX_API_RESPONSE).await?)
            .with_context(|| format!("the registry at {} answered invalid versions", r.host))?;
        let versions: Vec<String> = body
            .modules
            .into_iter()
            .next()
            .with_context(|| format!("the registry at {} lists no module {path}", r.host))?
            .versions
            .into_iter()
            .map(|v| v.version.trim_start_matches('v').to_string())
            .filter(|v| crate::provider::registry::is_safe_version(v))
            .collect();
        let version = select_version(&versions, constraint.unwrap_or(">= 0"), locked)
            .with_context(|| format!("selecting a version of {}", r.host.clone() + "/" + &path))?;
        let download = base.join(&format!("{path}{version}/download"))?;
        let resp = self
            .send(self.http.get(download.clone()), &download, true)
            .await
            .with_context(|| format!("finding the download of {path}{version}"))?;
        let header = resp
            .headers()
            .get("X-Terraform-Get")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let status = resp.status();
        let body = read_capped(resp, MAX_API_RESPONSE).await?;
        let location = match status.as_u16() {
            200 => serde_json::from_slice::<serde_json::Value>(&body)
                .ok()
                .and_then(|v| v.get("location")?.as_str().map(str::to_string))
                .filter(|l| !l.is_empty())
                .or(header),
            _ => header,
        }
        .with_context(|| {
            format!(
                "the registry at {} gave no download location for {path}{version}",
                r.host
            )
        })?;
        let location = resolve_relative(&download, &location);
        let package = match parse_source(&location)
            .with_context(|| format!("the registry at {} returned an unusable location", r.host))?
        {
            p @ (ModuleSource::Git(_) | ModuleSource::Http(_)) => p.with_subdir(&r.subdir)?,
            _ => bail!(
                "the registry at {} returned {:?}, which is not a git or https package",
                r.host,
                redact(&location)
            ),
        };
        Ok((package, version))
    }

    /// The `modules.v1` service of a registry host, from its `/.well-known/terraform.json`.
    async fn modules_service(&self, host: &str) -> Result<reqwest::Url> {
        let mut services = self.services.lock().await;
        if let Some(u) = services.get(host) {
            return Ok(u.clone());
        }
        let scheme = if self.allow_local { "http" } else { "https" };
        let disco = reqwest::Url::parse(&format!("{scheme}://{host}/.well-known/terraform.json"))
            .with_context(|| format!("invalid registry host {host:?}"))?;
        let resp = self
            .send(self.http.get(disco.clone()), &disco, true)
            .await
            .with_context(|| format!("discovering the module registry at {host}"))?;
        let doc: serde_json::Value =
            serde_json::from_slice(&read_capped(resp, MAX_API_RESPONSE).await?)
                .with_context(|| format!("{host} answered invalid service discovery"))?;
        let rel = doc
            .get("modules.v1")
            .and_then(|v| v.as_str())
            .with_context(|| format!("{host} does not offer a module registry (modules.v1)"))?;
        let mut url = disco.join(rel)?;
        if url.scheme() != "https" && !self.allow_local {
            bail!("{host}'s module registry is not served over https");
        }
        if !url.path().ends_with('/') {
            url.set_path(&format!("{}/", url.path()));
        }
        services.insert(host.to_string(), url.clone());
        Ok(url)
    }

    /// Send a request with the credentials for its host: a registry API call (`registry`)
    /// carries the host's token, a download its ~/.netrc login. Fails on a non-2xx status.
    async fn send(
        &self,
        req: reqwest::RequestBuilder,
        url: &reqwest::Url,
        registry: bool,
    ) -> Result<reqwest::Response> {
        let secure = url.scheme() == "https" || self.allow_local;
        let host = host_port(url);
        let req = match (registry, secure) {
            (true, true) => match registry_token(&host) {
                Some(token) => req.bearer_auth(token),
                None => req,
            },
            (false, true) => match netrc_login(&host) {
                Some((login, password)) => req.basic_auth(login, Some(password)),
                None => req,
            },
            _ => req,
        };
        // Without the URL: it may hold a pre-signed query.
        let resp = req
            .send()
            .await
            .map_err(|e| e.without_url())
            .with_context(|| format!("requesting {}", redact(url.as_str())))?;
        let status = resp.status();
        if !status.is_success() {
            bail!("{} answered HTTP {status}", redact(url.as_str()));
        }
        Ok(resp)
    }
}

/// `host[:port]` of `url`, as credentials are keyed.
fn host_port(url: &reqwest::Url) -> String {
    let host = url.host_str().unwrap_or("").to_ascii_lowercase();
    match url.port() {
        Some(p) => format!("{host}:{p}"),
        None => host,
    }
}

/// A location relative to the URL that returned it (`/x`, `./x`, `../x`), made absolute.
fn resolve_relative(base: &reqwest::Url, location: &str) -> String {
    if ["/", "./", "../"].iter().any(|p| location.starts_with(p)) {
        if let Ok(u) = base.join(location) {
            return u.to_string();
        }
    }
    location.to_string()
}

async fn read_capped(mut resp: reqwest::Response, cap: u64) -> Result<Vec<u8>> {
    if resp.content_length().is_some_and(|l| l > cap) {
        bail!("the response is larger than {} MiB", cap >> 20);
    }
    let url = redact(resp.url().as_str());
    let mut buf = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| e.without_url())
        .with_context(|| format!("reading {url}"))?
    {
        if buf.len() as u64 + chunk.len() as u64 > cap {
            bail!("the response is larger than {} MiB", cap >> 20);
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

// ─── Credentials ─────────────────────────────────────────────────────────────

/// The registry token for `host`, as OpenTofu finds it: `TF_TOKEN_<host>` (dots as `_`,
/// hyphens as `__`), then `credentials "<host>" { token = … }` in the CLI configuration and
/// its directory's `*.tfrc` / `*.tfrc.json` files (`credentials.tfrc.json` among them).
fn registry_token(host: &str) -> Option<String> {
    for (name, value) in std::env::vars_os() {
        let (Some(name), Some(value)) = (name.to_str(), value.to_str()) else {
            continue;
        };
        if let Some(h) = name.strip_prefix("TF_TOKEN_") {
            if token_env_host(h).eq_ignore_ascii_case(host) && !value.is_empty() {
                return Some(value.to_string());
            }
        }
    }
    // Later files override earlier ones, as OpenTofu merges them.
    cli_config_files()
        .into_iter()
        .rev()
        .find_map(|f| credentials_in(&f, host))
}

/// The host a `TF_TOKEN_` variable names: `__` is `-`, `_` is `.`.
pub fn token_env_host(name: &str) -> String {
    name.replace("__", "\u{0}")
        .replace('_', ".")
        .replace('\u{0}', "-")
}

fn home() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|h| !h.is_empty())
        .map(PathBuf::from)
}

/// The CLI configuration file, then the configuration directory's `*.tfrc` and `*.tfrc.json`
/// (`credentials.tfrc.json` among them), which OpenTofu skips when `TF_CLI_CONFIG_FILE` or
/// `TERRAFORM_CONFIG` names the file.
pub(crate) fn cli_config_files() -> Vec<PathBuf> {
    let env = |k: &str| {
        std::env::var_os(k)
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
    };
    let mut files = Vec::new();
    let xdg = env("XDG_CONFIG_HOME");
    if let Some(f) = env("TF_CLI_CONFIG_FILE").or_else(|| env("TERRAFORM_CONFIG")) {
        return vec![f];
    }
    if let Some(home) = home() {
        let (new, legacy) = (home.join(".tofurc"), home.join(".terraformrc"));
        files.push(match &xdg {
            Some(x) if !new.exists() && !legacy.exists() => x.join("opentofu").join("tofurc"),
            _ if !new.exists() && legacy.exists() => legacy,
            _ => new,
        });
    }
    let dir = home()
        .map(|h| h.join(".terraform.d"))
        .map(|d| match (&xdg, d.exists()) {
            (Some(x), false) => x.join("opentofu"),
            _ => d,
        });
    if let Some(Ok(entries)) = dir.map(std::fs::read_dir) {
        let mut found: Vec<PathBuf> = entries
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.ends_with(".tfrc") || n.ends_with(".tfrc.json"))
            })
            .collect();
        found.sort();
        files.extend(found);
    }
    files
}

/// The token of a `credentials "<host>"` block in an HCL or JSON CLI configuration file.
fn credentials_in(file: &Path, host: &str) -> Option<String> {
    let text = std::fs::read_to_string(file).ok()?;
    let matches = |h: &str| h.eq_ignore_ascii_case(host);
    if file.to_string_lossy().ends_with(".json") {
        let doc: serde_json::Value = serde_json::from_str(&text).ok()?;
        let creds = doc.get("credentials")?.as_object()?;
        return creds
            .iter()
            .find(|(h, _)| matches(h))
            .and_then(|(_, v)| v.get("token")?.as_str().map(str::to_string));
    }
    let body = parse_cli_config_hcl(&text).ok()?;
    body.blocks()
        .filter(|b| b.identifier() == "credentials" && b.labels().len() == 1)
        .find(|b| matches(b.labels()[0].as_str()))
        .and_then(|b| {
            b.body()
                .attributes()
                .find(|a| a.key() == "token")
                .and_then(|a| match a.expr() {
                    hcl::Expression::String(s) => Some(s.clone()),
                    _ => None,
                })
        })
}

/// Prefix of the identifier [`parse_cli_config_hcl`] gives a quoted attribute name.
pub(crate) const QUOTED_KEY_PREFIX: &str = "__oxid_quoted_";

/// Parse a CLI configuration file in HCL syntax. It is HCL 1, which also allows a quoted
/// attribute name (`"hashicorp/null" = "/path"` in `dev_overrides`): such a name at the start
/// of a line is read as an identifier, [`QUOTED_KEY_PREFIX`] and the name's bytes in hex
/// (see [`quoted_key`]).
pub(crate) fn parse_cli_config_hcl(text: &str) -> Result<hcl::Body> {
    let mut out = String::with_capacity(text.len());
    for line in text.split_inclusive('\n') {
        let trimmed = line.trim_start();
        let quoted = trimmed
            .strip_prefix('"')
            .and_then(|rest| rest.split_once('"'))
            .filter(|(name, after)| !name.contains('\\') && after.trim_start().starts_with('='));
        match quoted {
            Some((name, after)) => {
                out.push_str(&line[..line.len() - trimmed.len()]);
                out.push_str(QUOTED_KEY_PREFIX);
                out.push_str(&hex::encode(name));
                out.push_str(after);
            }
            None => out.push_str(line),
        }
    }
    hcl::from_str(&out).map_err(|e| anyhow::anyhow!("{e}"))
}

/// The attribute name `key` of a body [`parse_cli_config_hcl`] parsed, unquoted.
pub(crate) fn quoted_key(key: &str) -> String {
    key.strip_prefix(QUOTED_KEY_PREFIX)
        .and_then(|h| hex::decode(h).ok())
        .and_then(|b| String::from_utf8(b).ok())
        .unwrap_or_else(|| key.to_string())
}

/// The `login` and `password` of `~/.netrc` (or `$NETRC`) for `host` (with its port, as
/// go-getter matches), else of its `default` entry.
fn netrc_login(host: &str) -> Option<(String, String)> {
    let path = std::env::var_os("NETRC")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| home().map(|h| h.join(".netrc")))?;
    parse_netrc(&std::fs::read_to_string(path).ok()?, host)
}

/// The login for `host` in netrc text.
pub fn parse_netrc(text: &str, host: &str) -> Option<(String, String)> {
    #[derive(PartialEq)]
    enum Machine {
        Host,
        Default,
        Other,
    }
    let mut entries: Vec<(Machine, Option<String>, Option<String>)> = Vec::new();
    let mut tokens = text.split_whitespace();
    while let Some(t) = tokens.next() {
        match t {
            "machine" => {
                let kind = match tokens.next()?.eq_ignore_ascii_case(host) {
                    true => Machine::Host,
                    false => Machine::Other,
                };
                entries.push((kind, None, None));
            }
            "default" => entries.push((Machine::Default, None, None)),
            "login" | "password" | "account" => {
                let v = tokens.next()?.to_string();
                if let Some(e) = entries.last_mut() {
                    match t {
                        "login" => e.1 = Some(v),
                        "password" => e.2 = Some(v),
                        _ => {}
                    }
                }
            }
            // A macro runs to the next blank line, which split_whitespace cannot see: stop.
            "macdef" => break,
            _ => {}
        }
    }
    let login = |kind: Machine| {
        entries
            .iter()
            .find_map(|(k, l, p)| match (*k == kind, l, p) {
                (true, Some(l), Some(p)) => Some((l.clone(), p.clone())),
                _ => None,
            })
    };
    login(Machine::Host).or_else(|| login(Machine::Default))
}

// ─── git ─────────────────────────────────────────────────────────────────────

/// Fetch `g` (at `pinned`, else its ref, else the default branch) into `dest` and check it
/// out; returns the commit. Only https and ssh transports are allowed, for submodules too.
async fn git_fetch(
    g: &GitSource,
    pinned: Option<&str>,
    dest: &Path,
    allow_local: bool,
) -> Result<String> {
    let want = pinned.or(g.git_ref.as_deref());
    if let Some(w) = want {
        if !valid_ref(w) {
            bail!("invalid git ref {w:?}");
        }
    }
    std::fs::create_dir(dest).with_context(|| format!("creating {}", dest.display()))?;
    git(dest, &["init", "-q"], allow_local).await?;
    // As a clone: relative submodule URLs resolve against origin.
    git(dest, &["remote", "add", "origin", &g.url], allow_local).await?;
    let url = "origin";
    let fetched = match want {
        None => {
            git(
                dest,
                &["fetch", "-q", "--depth", "1", "--", url, "HEAD"],
                allow_local,
            )
            .await?;
            "FETCH_HEAD".to_string()
        }
        Some(r) => {
            let shallow = git(
                dest,
                &["fetch", "-q", "--depth", "1", "--", url, r],
                allow_local,
            )
            .await;
            match shallow {
                Ok(_) => "FETCH_HEAD".to_string(),
                // Servers that refuse a commit by id: fetch every branch and tag, then find it.
                Err(_) if is_hex_id(r) => {
                    git(
                        dest,
                        &[
                            "fetch",
                            "-q",
                            "--",
                            url,
                            "+refs/heads/*:refs/remotes/origin/*",
                            "+refs/tags/*:refs/tags/*",
                        ],
                        allow_local,
                    )
                    .await?;
                    r.to_string()
                }
                Err(e) => return Err(e),
            }
        }
    };
    let commit = git(
        dest,
        &[
            "rev-parse",
            "--verify",
            "--end-of-options",
            &format!("{fetched}^{{commit}}"),
        ],
        allow_local,
    )
    .await
    .with_context(|| format!("finding the commit of {}", want.unwrap_or("HEAD")))?
    .trim()
    .to_string();
    if !(commit.len() == 40 || commit.len() == 64) || !is_hex_id(&commit) {
        bail!("git returned an unexpected commit id {commit:?}");
    }
    if let Some(p) = pinned {
        if !commit.starts_with(&p.to_ascii_lowercase()) {
            bail!("the pinned commit {p} resolved to {commit}");
        }
    }
    git(dest, &["checkout", "-q", "--detach", &commit], allow_local).await?;
    if dest.join(".gitmodules").exists() {
        // Submodules never get the test switch's file:// transport.
        git(
            dest,
            &["submodule", "update", "-q", "--init", "--recursive"],
            false,
        )
        .await?;
    }
    Ok(commit)
}

fn is_hex_id(s: &str) -> bool {
    (7..=64).contains(&s.len()) && s.bytes().all(|c| c.is_ascii_hexdigit())
}

/// Run `git -C dir args` with transports limited to https and ssh (and file:// under the
/// test switch), no prompts, no hooks, and a timeout. Returns stdout.
async fn git(dir: &Path, args: &[&str], allow_file: bool) -> Result<String> {
    let file = if allow_file { "always" } else { "never" };
    let mut cmd = tokio::process::Command::new("git");
    for c in [
        "protocol.allow=never",
        "protocol.https.allow=always",
        "protocol.ssh.allow=always",
        &format!("protocol.file.allow={file}"),
        "protocol.ext.allow=never",
        "protocol.git.allow=never",
        "protocol.http.allow=never",
        "core.hooksPath=/dev/null",
        // git-lfs would download from any URL a repository names, outside these rules.
        "filter.lfs.process=",
        "filter.lfs.smudge=",
        "filter.lfs.required=false",
        "advice.detachedHead=false",
        // A stalled https transfer (under 1 byte/s for 60 s) fails, as the HTTP client's.
        "http.lowSpeedLimit=1",
        "http.lowSpeedTime=60",
    ] {
        cmd.arg("-c").arg(c);
    }
    cmd.arg("-C").arg(dir).args(args);
    // GIT_ALLOW_PROTOCOL overrides protocol.*.allow, so it must say the same.
    let allowed = if allow_file {
        "https:ssh:file"
    } else {
        "https:ssh"
    };
    cmd.env("GIT_ALLOW_PROTOCOL", allowed)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_LFS_SKIP_SMUDGE", "1")
        .env_remove("GIT_DIR")
        .env_remove("GIT_WORK_TREE")
        .env_remove("GIT_INDEX_FILE")
        .env_remove("GIT_OBJECT_DIRECTORY")
        .env_remove("GIT_ALTERNATE_OBJECT_DIRECTORIES");
    if std::env::var_os("GIT_SSH_COMMAND").is_none() && std::env::var_os("GIT_SSH").is_none() {
        cmd.env("GIT_SSH_COMMAND", "ssh -o BatchMode=yes");
    }
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    let child = cmd.spawn().map_err(|e| match e.kind() {
        std::io::ErrorKind::NotFound => anyhow!(
            "git is not installed (or not on PATH): git sources, and registry modules, which \
             resolve to git repositories, need it; install git and run oxid init again"
        ),
        _ => anyhow!(e).context("running git"),
    })?;
    let out = tokio::time::timeout(GIT_TIMEOUT, child.wait_with_output())
        .await
        .map_err(|_| anyhow!("git {} timed out after 10 minutes", args[0]))?
        .context("running git")?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        let tail: Vec<&str> = stderr.lines().rev().take(10).collect();
        let tail: Vec<&str> = tail.into_iter().rev().collect();
        bail!("git {} failed: {}", args[0], tail.join("\n").trim());
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// Remove every `.git` (repository directory, or submodule link file) below `root`.
fn remove_git_dirs(root: &Path) -> Result<()> {
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for e in std::fs::read_dir(&dir)? {
            let e = e?;
            let kind = e.file_type()?;
            if e.file_name() == ".git" {
                match kind.is_dir() {
                    true => std::fs::remove_dir_all(e.path())?,
                    false => std::fs::remove_file(e.path())?,
                }
            } else if kind.is_dir() {
                stack.push(e.path());
            }
        }
    }
    Ok(())
}

// ─── Package checks and archives ─────────────────────────────────────────────

/// Refuse a package with more than the archive caps, anything but files, directories and
/// symlinks, or a symlink that does not resolve inside it.
fn check_tree(root: &Path) -> Result<()> {
    let canonical_root = root.canonicalize()?;
    let (mut entries, mut bytes) = (0usize, 0u64);
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for e in std::fs::read_dir(&dir)? {
            let e = e?;
            let path = e.path();
            let rel = path
                .strip_prefix(root)
                .unwrap_or(&path)
                .display()
                .to_string();
            entries += 1;
            if entries > MAX_ENTRIES {
                bail!("the package has more than {MAX_ENTRIES} files");
            }
            let kind = e.file_type()?;
            if kind.is_symlink() {
                let target = std::fs::read_link(&path)?;
                // Lexically from the link's directory, and where it really resolves.
                let lexical = crate::config::module_source::normalize(
                    &Path::new(&rel)
                        .parent()
                        .unwrap_or(Path::new(""))
                        .join(&target),
                );
                let inside = !target.is_absolute()
                    && !lexical.starts_with("..")
                    && path
                        .canonicalize()
                        .is_ok_and(|t| t.starts_with(&canonical_root));
                if !inside {
                    bail!("symlink {rel} points outside the module package (or to nothing)");
                }
            } else if kind.is_dir() {
                stack.push(path);
            } else if kind.is_file() {
                bytes += e.metadata()?.len();
                if bytes > MAX_EXTRACTED {
                    bail!("the package is larger than {} MiB", MAX_EXTRACTED >> 20);
                }
            } else {
                bail!("{rel} is not a regular file, directory or symlink");
            }
        }
    }
    Ok(())
}

/// An archive entry's path, checked: relative, no `..`, drive prefixes, backslashes or
/// control characters. `None` for the archive's root itself.
fn entry_path(name: &str) -> Result<Option<String>> {
    if name.contains(|c: char| c == '\\' || c.is_control()) {
        bail!("unsafe archive entry {name:?}");
    }
    if name.starts_with('/') || name.as_bytes().get(1) == Some(&b':') {
        bail!("archive entry {name:?} has an absolute path");
    }
    let parts: Vec<&str> = name
        .split('/')
        .filter(|p| !p.is_empty() && *p != ".")
        .collect();
    if parts.iter().any(|p| *p == ".." || p.ends_with(':')) {
        bail!("archive entry {name:?} leads outside the package");
    }
    Ok((!parts.is_empty()).then(|| parts.join("/")))
}

enum Entry {
    Dir,
    File { executable: bool },
    Symlink(String),
}

/// Extract a zip or tar.gz into `dest` (created here) under the caps: no device files, FIFOs
/// or hard links, no duplicate names (also ignoring case), modes clamped to 0644/0755, and
/// symlinks created last, only where no other symlink is on the way, then checked.
fn extract_archive(bytes: &[u8], kind: Archive, dest: &Path) -> Result<()> {
    std::fs::create_dir(dest)?;
    let mut x = Extractor {
        dest,
        seen: HashMap::new(),
        links: Vec::new(),
        left: MAX_EXTRACTED,
        count: 0,
    };
    match kind {
        Archive::Zip => {
            let mut zip = zip::ZipArchive::new(std::io::Cursor::new(bytes))
                .context("the archive is not a valid zip")?;
            for i in 0..zip.len() {
                let mut e = zip.by_index(i)?;
                let name = e.name()?.to_string();
                let mode = e.unix_mode().unwrap_or(0);
                let entry = match mode & 0o170000 {
                    0o120000 => {
                        let mut target = String::new();
                        (&mut e).take(4096).read_to_string(&mut target)?;
                        Entry::Symlink(target)
                    }
                    _ if e.is_dir() => Entry::Dir,
                    0 | 0o100000 => Entry::File {
                        executable: mode & 0o111 != 0,
                    },
                    _ => bail!("archive entry {name:?} is not a file, directory or symlink"),
                };
                x.add(&name, entry, &mut e)?;
            }
        }
        Archive::TarGz => {
            // tar reads long names and pax headers whole: bound everything it decompresses.
            let budget = MAX_EXTRACTED + (MAX_ENTRIES as u64) * 2048;
            let gz = flate2::read::GzDecoder::new(bytes).take(budget + 1);
            let mut tar = tar::Archive::new(Budget(gz));
            for e in tar.entries().context("the archive is not a valid tar.gz")? {
                let mut e = e.context("the archive is not a valid tar.gz")?;
                let ty = e.header().entry_type();
                if ty.is_pax_global_extensions() || ty.is_pax_local_extensions() {
                    continue;
                }
                let name = e
                    .path()?
                    .to_str()
                    .context("archive entry name is not UTF-8")?
                    .to_string();
                let entry = match ty {
                    tar::EntryType::Regular | tar::EntryType::Continuous => Entry::File {
                        executable: e.header().mode().unwrap_or(0) & 0o111 != 0,
                    },
                    tar::EntryType::Directory => Entry::Dir,
                    tar::EntryType::Symlink => Entry::Symlink(
                        e.link_name()?
                            .context("symlink without a target")?
                            .to_str()
                            .context("symlink target is not UTF-8")?
                            .to_string(),
                    ),
                    _ => bail!(
                        "archive entry {name:?} is not a file, directory or symlink \
                         (hard links and devices are refused)"
                    ),
                };
                x.add(&name, entry, &mut e)?;
            }
        }
    }
    x.finish()
}

/// A reader that fails once its `Take` is exhausted, so an over-budget archive errors rather
/// than looking truncated.
struct Budget<R>(std::io::Take<R>);

impl<R: Read> Read for Budget<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.0.limit() == 0 {
            return Err(std::io::Error::other(format!(
                "the archive expands to more than {} MiB",
                MAX_EXTRACTED >> 20
            )));
        }
        self.0.read(buf)
    }
}

struct Extractor<'a> {
    dest: &'a Path,
    /// Lowercased path to whether it is a directory.
    seen: HashMap<String, bool>,
    links: Vec<(String, String)>,
    left: u64,
    count: usize,
}

impl Extractor<'_> {
    fn add(&mut self, name: &str, entry: Entry, data: &mut dyn Read) -> Result<()> {
        self.count += 1;
        if self.count > MAX_ENTRIES {
            bail!("the archive has more than {MAX_ENTRIES} entries");
        }
        let Some(rel) = entry_path(name)? else {
            return Ok(());
        };
        let is_dir = matches!(entry, Entry::Dir);
        if let Some(was_dir) = self.seen.insert(rel.to_lowercase(), is_dir) {
            if !(was_dir && is_dir) {
                bail!("archive entry {name:?} appears twice (names are compared ignoring case)");
            }
        }
        let path = self.dest.join(&rel);
        match entry {
            Entry::Dir => std::fs::create_dir_all(&path)?,
            Entry::Symlink(target) => self.links.push((rel, target)),
            Entry::File { executable } => {
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                let mut opts = std::fs::OpenOptions::new();
                opts.write(true).create_new(true);
                #[cfg(unix)]
                std::os::unix::fs::OpenOptionsExt::mode(
                    &mut opts,
                    if executable { 0o755 } else { 0o644 },
                );
                let _ = executable;
                let mut file = opts
                    .open(&path)
                    .with_context(|| format!("extracting {rel}"))?;
                let n = std::io::copy(&mut data.take(self.left + 1), &mut file)?;
                if n > self.left {
                    bail!(
                        "the archive expands to more than {} MiB",
                        MAX_EXTRACTED >> 20
                    );
                }
                self.left -= n;
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<()> {
        for (rel, target) in &self.links {
            if target.is_empty()
                || target.starts_with('/')
                || target.contains(|c: char| c == '\\' || c.is_control())
            {
                bail!("symlink {rel} -> {target:?} is not a relative path inside the package");
            }
            // Nothing may be created through another symlink.
            let mut at = self.dest.to_path_buf();
            for part in Path::new(rel)
                .parent()
                .into_iter()
                .flat_map(Path::components)
            {
                at.push(part);
                if std::fs::symlink_metadata(&at).is_ok_and(|m| m.file_type().is_symlink()) {
                    bail!("symlink {rel} is inside another symlink");
                }
            }
            let path = self.dest.join(rel);
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            #[cfg(unix)]
            std::os::unix::fs::symlink(target, &path)
                .with_context(|| format!("extracting symlink {rel}"))?;
            #[cfg(not(unix))]
            bail!("symlink {rel}: symlinks in module archives are supported on Unix only");
        }
        // Every symlink must resolve inside the package.
        check_tree(self.dest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_netrc_matches_host_then_default() {
        let text = "machine a.example login u1 password p1\n\
                    machine b.example:8443 login u2 password p2\n\
                    default login d password dp\n";
        assert_eq!(
            parse_netrc(text, "a.example"),
            Some(("u1".into(), "p1".into()))
        );
        assert_eq!(
            parse_netrc(text, "b.example:8443"),
            Some(("u2".into(), "p2".into()))
        );
        assert_eq!(
            parse_netrc(text, "c.example"),
            Some(("d".into(), "dp".into()))
        );
        assert_eq!(parse_netrc("machine x login a password b", "y"), None);
    }

    #[test]
    fn test_budget_reader_fails_past_its_limit() {
        let mut r = Budget(std::io::Cursor::new(vec![0u8; 10]).take(5));
        let mut out = Vec::new();
        assert!(r.read_to_end(&mut out).is_err());
        assert_eq!(out.len(), 5);
    }

    #[test]
    fn test_exact_constraint_matches_shorter_version() {
        let versions = ["6.9.0".to_string(), "6.10.0".to_string()];
        assert_eq!(select_version(&versions, "6.9", None).unwrap(), "6.9.0");
        assert_eq!(select_version(&versions, "= 6.9", None).unwrap(), "6.9.0");
        assert!(version_ok(Some("6.9.0"), Some("6.9")));
    }

    #[test]
    fn test_token_env_names() {
        assert_eq!(token_env_host("app_terraform_io"), "app.terraform.io");
        assert_eq!(
            token_env_host("my__registry_example_com"),
            "my-registry.example.com"
        );
    }

    #[test]
    fn test_entry_paths() {
        assert_eq!(entry_path("./a/b").unwrap(), Some("a/b".into()));
        assert_eq!(entry_path("./").unwrap(), None);
        for bad in ["../x", "a/../../x", "/etc/passwd", "C:/x", "a\\b", "a/b\n"] {
            assert!(entry_path(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn test_redact_hides_query_and_credentials() {
        assert_eq!(
            redact("https://u:p@h.example/m.zip?X-Amz-Signature=s"),
            "https://h.example/m.zip?…"
        );
        assert_eq!(
            redact("git::https://h.example/r.git?ref=v1"),
            "git::https://h.example/r.git?ref=v1"
        );
        // Not URLs: go-getter's sshkey= holds a private key.
        assert_eq!(
            redact("git@github.com:o/r.git?ref=v1&sshkey=LS0tLS1"),
            "git@github.com:o/r.git?ref=v1&…"
        );
        assert_eq!(redact("github.com/o/r?sshkey=LS0tLS1"), "github.com/o/r?…");
    }
}
