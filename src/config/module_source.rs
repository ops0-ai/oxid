//! Module call sources: which form a `source` string is (as OpenTofu 1.11.5 reads it), and where
//! a module call's directory is on disk. Local paths resolve against the caller; registry, git
//! and https packages are installed by `oxid init` (`module_install`) and only looked up here
//! (design 0002, 4.7).

use std::fmt;
use std::path::{Component, Path, PathBuf};

use anyhow::{bail, Context, Result};

/// The default module registry, as in OpenTofu.
pub const DEFAULT_REGISTRY_HOST: &str = "registry.opentofu.org";

/// A parsed module `source`.
#[derive(Debug, Clone, PartialEq)]
pub enum ModuleSource {
    /// `./x`, `../x`, cleaned as OpenTofu writes it (`./x`, `../x`).
    Local(String),
    Registry(RegistrySource),
    Git(GitSource),
    Http(HttpSource),
}

/// `[host/]namespace/name/system[//subdir]`.
#[derive(Debug, Clone, PartialEq)]
pub struct RegistrySource {
    /// Lowercase, with a port other than 443.
    pub host: String,
    pub namespace: String,
    pub name: String,
    pub system: String,
    /// Cleaned, never leaving the package; empty for the package root.
    pub subdir: String,
}

/// A git repository: `url` is `https://…`, `ssh://…` (scp-like `git@host:path` rewritten to
/// it), without the query.
#[derive(Debug, Clone, PartialEq)]
pub struct GitSource {
    pub url: String,
    /// `?ref=`: a branch, tag or commit; `None` for the default branch.
    pub git_ref: Option<String>,
    pub subdir: String,
    /// The source as OpenTofu normalizes it (`git::https://github.com/o/r.git//sub?ref=v1`).
    normalized: String,
}

/// An https archive (`archive` set) or an https URL answering with `X-Terraform-Get`.
#[derive(Debug, Clone, PartialEq)]
pub struct HttpSource {
    /// The URL with the `archive` and `checksum` parameters removed (others are the server's).
    pub url: String,
    pub archive: Option<Archive>,
    /// `?checksum=sha256:<hex>`, lowercase hex.
    pub sha256: Option<String>,
    pub subdir: String,
    normalized: String,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Archive {
    Zip,
    TarGz,
}

impl fmt::Display for ModuleSource {
    /// The source as OpenTofu records it in `modules.json`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ModuleSource::Local(s) => f.write_str(s),
            ModuleSource::Registry(r) => {
                write!(f, "{}/{}/{}/{}", r.host, r.namespace, r.name, r.system)?;
                match r.subdir.as_str() {
                    "" => Ok(()),
                    s => write!(f, "//{s}"),
                }
            }
            ModuleSource::Git(g) => f.write_str(&g.normalized),
            ModuleSource::Http(h) => f.write_str(&h.normalized),
        }
    }
}

impl ModuleSource {
    /// The package's subdirectory (empty for local sources and package roots).
    pub fn subdir(&self) -> &str {
        match self {
            ModuleSource::Local(_) => "",
            ModuleSource::Registry(r) => &r.subdir,
            ModuleSource::Git(g) => &g.subdir,
            ModuleSource::Http(h) => &h.subdir,
        }
    }

    /// This remote package source with `extra` appended to its subdirectory (a registry
    /// address's own `//subdir` after the location's).
    pub fn with_subdir(mut self, extra: &str) -> Result<Self> {
        if extra.is_empty() {
            return Ok(self);
        }
        let join = |s: &str| match s {
            "" => extra.to_string(),
            s => format!("{s}/{extra}"),
        };
        match &mut self {
            ModuleSource::Git(g) => g.subdir = clean_subdir(&join(&g.subdir))?,
            ModuleSource::Http(h) => h.subdir = clean_subdir(&join(&h.subdir))?,
            _ => bail!("only a git or https package takes a subdirectory here"),
        }
        Ok(self)
    }
}

/// Parse a module `source` as OpenTofu does: a local path, else a registry address, else a
/// remote package. Forms oxid does not install are refused with a working alternative.
pub fn parse_source(raw: &str) -> Result<ModuleSource> {
    parse_source_with(raw, allow_local_fetch())
}

/// Debug builds only: the installer tests' local servers and repositories, over `http://` and
/// git's `file://` (`OXID_TEST_FAULT=allow-local:modules`). Release builds never allow them.
pub(crate) fn allow_local_fetch() -> bool {
    crate::executor::test_fault("allow-local", "modules")
}

fn parse_source_with(raw: &str, allow_local: bool) -> Result<ModuleSource> {
    if raw.contains(|c: char| c.is_control() || c.is_whitespace()) {
        bail!(
            "source {:?}: contains whitespace or control characters",
            redact(raw)
        );
    }
    if ["./", "../", ".\\", "..\\"]
        .iter()
        .any(|p| raw.starts_with(p))
    {
        return Ok(ModuleSource::Local(clean_local(raw)));
    }
    if let Some(r) = parse_registry(raw) {
        return Ok(ModuleSource::Registry(r));
    }
    let (package, subdir) = split_subdir(raw);
    let subdir = clean_subdir(&subdir).with_context(|| format!("source {:?}", redact(raw)))?;
    parse_remote(&package, &subdir, allow_local)
        .with_context(|| format!("source {:?}", redact(raw)))
}

/// Where to get a remote package, after `//subdir` was split off.
fn parse_remote(package: &str, subdir: &str, allow_local: bool) -> Result<ModuleSource> {
    const ALTERNATIVES: &str =
        "use a module registry, a git repository (git::https://, git::ssh://) or an https archive";
    if let Some((forced, rest)) = forced_getter(package) {
        return match forced {
            "git" => parse_git(rest, subdir, allow_local),
            "s3" | "gcs" => bail!(
                "{forced}:: sources are not supported: {ALTERNATIVES} (a pre-signed https URL works)"
            ),
            "hg" => bail!("Mercurial (hg::) sources are not supported: {ALTERNATIVES}"),
            "file" => bail!("file:: sources are not supported: use a local path (./ or ../)"),
            "oci" => bail!("OCI (oci::) sources are not supported: {ALTERNATIVES}"),
            other => bail!("{other}:: sources are not supported: {ALTERNATIVES}"),
        };
    }
    if let Some(scheme) = url_scheme(package) {
        return match scheme.to_ascii_lowercase().as_str() {
            "https" => parse_http(package, subdir, false),
            "http" if allow_local => parse_http(package, subdir, true),
            "http" => bail!("plain http:// is not supported: use https://"),
            "s3" | "gs" | "gcs" => bail!("{scheme}:// sources are not supported: {ALTERNATIVES}"),
            "git" | "ssh" => bail!("use git::https:// or git::ssh:// for a git repository"),
            _ => bail!("{scheme}: sources are not supported: {ALTERNATIVES}"),
        };
    }
    if let Some(path) = package.strip_prefix("github.com/") {
        // GitHub shorthand: github.com/org/repo[/sub/dir][?query]
        let (path, query) = split_query(path);
        let parts: Vec<&str> = path.split('/').collect();
        if parts.len() < 2 || parts[..2].iter().any(|p| p.is_empty()) {
            bail!("GitHub sources are written github.com/<owner>/<repo>");
        }
        let repo = parts[1].strip_suffix(".git").unwrap_or(parts[1]);
        let url = format!("https://github.com/{}/{repo}.git", parts[0]);
        let more = parts[2..].join("/");
        let subdir = join_subdirs(&more, subdir)?;
        return git_source(url, query, &subdir, None);
    }
    if package.starts_with("git@") {
        return parse_scp_like(package, subdir);
    }
    if package.starts_with("bitbucket.org/") {
        bail!("Bitbucket shorthand is not supported: use git::https://bitbucket.org/<owner>/<repo>.git");
    }
    if package.contains(".amazonaws.com/") || package.contains("googleapis.com/") {
        bail!("S3 and GCS bucket sources are not supported: {ALTERNATIVES} (a pre-signed https URL works)");
    }
    if package.starts_with('/') || Path::new(package).is_absolute() {
        bail!("absolute paths are not supported: use a path relative to the calling module (./ or ../)");
    }
    bail!(
        "not a supported module source: a local path starts with ./ or ../, a registry module is \
         [host/]namespace/name/system, and remote packages are git::https://, git::ssh://, \
         github.com/<owner>/<repo> or https:// archives"
    )
}

/// `git::<url>`: https, ssh or scp-like (`git@host:path`).
fn parse_git(rest: &str, subdir: &str, allow_local: bool) -> Result<ModuleSource> {
    if rest.starts_with("git@") {
        return parse_scp_like(rest, subdir);
    }
    let scheme = url_scheme(rest).unwrap_or_default().to_ascii_lowercase();
    match scheme.as_str() {
        "https" | "ssh" => {}
        "file" if allow_local => {}
        "http" => bail!("git over plain http:// is not supported: use git::https://"),
        "git" => bail!("the unauthenticated git:// protocol is not supported: use git::https:// or git::ssh://"),
        "file" => bail!("git::file:// sources are not supported: use a local path (./ or ../)"),
        "" => bail!("git:: needs a URL: git::https://host/repo.git or git::ssh://git@host/repo.git"),
        other => bail!("git::{other}:// is not supported: use git::https:// or git::ssh://"),
    }
    let (url, query) = split_query(rest);
    let parsed = reqwest::Url::parse(url).with_context(|| format!("invalid git URL {url:?}"))?;
    if parsed.password().is_some() || (scheme == "https" && !parsed.username().is_empty()) {
        bail!(
            "credentials in the URL are not supported: use a git credential helper, ~/.netrc or \
             an ssh key"
        );
    }
    // ssh takes a user starting with `-` as an option (`-oProxyCommand=...`); `%` hides one.
    let user = parsed.username();
    if user.starts_with('-') || user.contains('%') {
        bail!("invalid user name in git URL: it may not start with - or hold %");
    }
    if scheme != "file" {
        check_host_and_path(parsed.host_str().unwrap_or(""), parsed.path())?;
    }
    git_source(url.to_string(), query, subdir, Some(format!("git::{rest}")))
}

/// `git@host:path` (also after `git::`), as go-getter's SSH detection: `git::ssh://git@host/path`.
fn parse_scp_like(src: &str, subdir: &str) -> Result<ModuleSource> {
    let (src, query) = split_query(src);
    let rest = &src["git@".len()..];
    let Some((host, path)) = rest.split_once(':') else {
        bail!("an ssh source is written git@host:owner/repo.git");
    };
    let path = path.strip_prefix('/').unwrap_or(path);
    if host.is_empty() || path.is_empty() || host.contains(['/', '@']) {
        bail!("an ssh source is written git@host:owner/repo.git");
    }
    check_host_and_path(host, path)?;
    let url = format!("ssh://git@{host}/{path}");
    // go-getter re-encodes the query of an scp-like address (sorted, escaped).
    let query = query.map(|q| {
        let mut pairs: Vec<(String, String)> = reqwest::Url::parse(&format!("x:?{q}"))
            .map(|u| u.query_pairs().into_owned().collect())
            .unwrap_or_default();
        pairs.sort();
        let mut ser = reqwest::Url::parse("x:").expect("static URL");
        ser.query_pairs_mut().extend_pairs(pairs);
        ser.query().unwrap_or("").to_string()
    });
    git_source(url, query.as_deref(), subdir, None)
}

/// A git source from its URL and raw query; `normalized` defaults to `git::<url>?<query>`.
fn git_source(
    url: String,
    query: Option<&str>,
    subdir: &str,
    normalized: Option<String>,
) -> Result<ModuleSource> {
    let mut git_ref = None;
    for (k, v) in query_pairs(query.unwrap_or(""))? {
        match k.as_str() {
            "ref" => {
                if !valid_ref(&v) {
                    bail!("invalid git ref {v:?}");
                }
                git_ref = Some(v);
            }
            // Oxid always fetches as shallow as the server allows.
            "depth" if v.parse::<u32>().is_ok_and(|d| d > 0) => {}
            "depth" => bail!("depth must be a positive number, got {v:?}"),
            "sshkey" => bail!(
                "sshkey= is not supported: load the key into ssh-agent or ~/.ssh/config instead"
            ),
            other => bail!("unsupported git source parameter {other:?} (ref and depth are)"),
        }
    }
    let package = normalized.unwrap_or_else(|| match query {
        Some(q) if !q.is_empty() => format!("git::{url}?{q}"),
        _ => format!("git::{url}"),
    });
    Ok(ModuleSource::Git(GitSource {
        normalized: with_subdir_string(&package, subdir),
        url,
        git_ref,
        subdir: subdir.to_string(),
    }))
}

/// `https://…`: an archive by extension or `?archive=`, else a URL answering `X-Terraform-Get`.
fn parse_http(package: &str, subdir: &str, insecure_ok: bool) -> Result<ModuleSource> {
    let mut url =
        reqwest::Url::parse(package).with_context(|| format!("invalid URL {package:?}"))?;
    if !url.username().is_empty() || url.password().is_some() {
        bail!("credentials in the URL are not supported: put them in ~/.netrc");
    }
    if url.host_str().is_none() || (url.scheme() != "https" && !insecure_ok) {
        bail!("only https:// URLs are supported");
    }
    let (mut archive_param, mut sha256) = (None, None);
    for (k, v) in url.query_pairs().into_owned() {
        match k.as_str() {
            "archive" => archive_param = Some(v),
            "checksum" => match v.split_once(':') {
                Some(("sha256", hex))
                    if hex.len() == 64 && hex.chars().all(|c| c.is_ascii_hexdigit()) =>
                {
                    sha256 = Some(hex.to_ascii_lowercase())
                }
                _ => bail!("checksum must be sha256:<64 hex digits>"),
            },
            _ => {}
        }
    }
    // The server's own parameters stay as written (a pre-signed URL's signature covers them).
    let kept: Vec<&str> = url
        .query()
        .unwrap_or("")
        .split('&')
        .filter(|p| !p.is_empty())
        .filter(|p| !matches!(p.split('=').next(), Some("archive" | "checksum")))
        .collect();
    let kept = kept.join("&");
    let path = url.path().to_ascii_lowercase();
    let by_name = |name: &str| -> Result<Option<Archive>> {
        Ok(match name {
            n if n.ends_with(".zip") || n == "zip" => Some(Archive::Zip),
            n if n.ends_with(".tar.gz") || n.ends_with(".tgz") || n == "tar.gz" || n == "tgz" => {
                Some(Archive::TarGz)
            }
            n if [".tar.bz2", ".tbz2", ".tar.xz", ".txz", ".bz2", ".xz", ".gz"]
                .iter()
                .any(|e| n.ends_with(e) || n == &e[1..]) =>
            {
                bail!("only .zip and .tar.gz (.tgz) archives are supported")
            }
            _ => None,
        })
    };
    let archive = match archive_param.as_deref() {
        Some("false") => None,
        Some(a) => Some(by_name(a)?.context("archive= must be zip or tar.gz")?),
        None => by_name(&path)?,
    };
    if sha256.is_some() && archive.is_none() {
        bail!("checksum= applies only to an archive URL (.zip, .tar.gz, ?archive=)");
    }
    let normalized = with_subdir_string(package, subdir);
    url.set_query(Some(&kept).filter(|q| !q.is_empty()).map(String::as_str));
    Ok(ModuleSource::Http(HttpSource {
        url: url.to_string(),
        archive,
        sha256,
        subdir: subdir.to_string(),
        normalized,
    }))
}

/// `[host/]namespace/name/system[//subdir]`, as `regaddr.ParseModuleSource`; `None` when it
/// is not one (OpenTofu then tries the remote forms).
fn parse_registry(raw: &str) -> Option<RegistrySource> {
    let (package, subdir) = split_subdir(raw);
    let subdir = clean_subdir(&subdir).ok()?;
    let parts: Vec<&str> = package.split('/').collect();
    let (host, rest) = match parts.len() {
        3 => (DEFAULT_REGISTRY_HOST.to_string(), &parts[..]),
        4 => (registry_host(parts[0])?, &parts[1..]),
        _ => return None,
    };
    let name_ok = |s: &str| {
        let b = s.as_bytes();
        (1..=64).contains(&b.len())
            && b.iter()
                .all(|c| c.is_ascii_alphanumeric() || *c == b'-' || *c == b'_')
            && b[0].is_ascii_alphanumeric()
            && b[b.len() - 1].is_ascii_alphanumeric()
    };
    let system_ok = |s: &str| {
        (1..=64).contains(&s.len())
            && s.bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
    };
    if !name_ok(rest[0]) || !name_ok(rest[1]) || !system_ok(rest[2]) {
        return None;
    }
    Some(RegistrySource {
        host,
        namespace: rest[0].to_string(),
        name: rest[1].to_string(),
        system: rest[2].to_string(),
        subdir,
    })
}

/// A registry hostname, lowercased, `:443` dropped; `None` if invalid, without a dot, or a
/// VCS host OpenTofu reserves.
fn registry_host(h: &str) -> Option<String> {
    let h = h.to_ascii_lowercase();
    let (name, port) = match h.split_once(':') {
        Some((n, p)) if !p.is_empty() && p.bytes().all(|c| c.is_ascii_digit()) => (n, Some(p)),
        Some(_) => return None,
        None => (h.as_str(), None),
    };
    let label_ok = |l: &str| {
        !l.is_empty()
            && !l.starts_with('-')
            && !l.ends_with('-')
            && l.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
    };
    if !name.contains('.')
        || !name.split('.').all(label_ok)
        || matches!(name, "github.com" | "bitbucket.org")
    {
        return None;
    }
    Some(match port {
        Some("443") | None => name.to_string(),
        Some(p) => format!("{name}:{p}"),
    })
}

// ─── Small parsers ──────────────────────────────────────────────────────────

/// go-getter's `SourceDirSubdir`: split `//subdir` off (after any `scheme://`), keeping the
/// query on the package.
fn split_subdir(src: &str) -> (String, String) {
    let stop = src.find('?').unwrap_or(src.len());
    let offset = src[..stop].find("://").map_or(0, |i| i + 3);
    let Some(idx) = src[offset..stop].find("//").map(|i| i + offset) else {
        return (src.to_string(), String::new());
    };
    let (mut package, mut subdir) = (src[..idx].to_string(), src[idx + 2..].to_string());
    if let Some(q) = subdir.find('?') {
        package.push_str(&subdir[q..]);
        subdir.truncate(q);
    }
    (package, subdir)
}

/// `path.Clean` of a subdirectory, refused if it leaves the package, is absolute or is a glob.
fn clean_subdir(subdir: &str) -> Result<String> {
    if subdir.is_empty() {
        return Ok(String::new());
    }
    if subdir.starts_with('/') || subdir.contains('\\') {
        bail!("subdirectory {subdir:?} must be relative");
    }
    if subdir.contains(['*', '?', '[']) {
        bail!("subdirectory globs are not supported: name the directory ({subdir:?})");
    }
    let clean = normalize(Path::new(subdir));
    if clean.components().any(|c| c == Component::ParentDir) {
        bail!("subdirectory {subdir:?} leads outside of the module package");
    }
    Ok(clean.to_string_lossy().replace('\\', "/"))
}

fn join_subdirs(first: &str, second: &str) -> Result<String> {
    clean_subdir(&match (first, second) {
        ("", s) | (s, "") => s.to_string(),
        (a, b) => format!("{a}/{b}"),
    })
}

/// `package` with `//subdir` inserted before its query, as OpenTofu prints remote sources.
fn with_subdir_string(package: &str, subdir: &str) -> String {
    if subdir.is_empty() {
        return package.to_string();
    }
    match package.split_once('?') {
        Some((base, q)) => format!("{base}//{subdir}?{q}"),
        None => format!("{package}//{subdir}"),
    }
}

/// `path.Clean` with a `./` prefix unless it starts with `../`, as OpenTofu records local
/// sources.
fn clean_local(raw: &str) -> String {
    let raw = raw.replace('\\', "/");
    let clean = normalize(Path::new(&raw))
        .to_string_lossy()
        .replace('\\', "/");
    // Go's path.Clean, then OpenTofu's `./` before anything not starting `../` (`..` too).
    match clean.starts_with("../") {
        true => clean,
        false => format!("./{clean}"),
    }
}

/// go-getter's forced getter: `name::rest`.
fn forced_getter(src: &str) -> Option<(&str, &str)> {
    let (forced, rest) = src.split_once("::")?;
    (!forced.is_empty() && forced.bytes().all(|c| c.is_ascii_alphanumeric()) && !rest.is_empty())
        .then_some((forced, rest))
}

/// The scheme of `src` if it parses as a URL with one, as Go's `url.Parse`: letters, digits,
/// `+-.` before the first `:`, and no colon in a first path segment otherwise.
fn url_scheme(src: &str) -> Option<&str> {
    let (scheme, _) = src.split_once(':')?;
    let mut bytes = scheme.bytes();
    let first = bytes.next()?;
    (first.is_ascii_alphabetic()
        && bytes.all(|c| c.is_ascii_alphanumeric() || matches!(c, b'+' | b'-' | b'.')))
    .then_some(scheme)
}

fn split_query(src: &str) -> (&str, Option<&str>) {
    match src.split_once('?') {
        Some((a, q)) => (a, Some(q)),
        None => (src, None),
    }
}

fn query_pairs(query: &str) -> Result<Vec<(String, String)>> {
    Ok(reqwest::Url::parse(&format!("x:?{query}"))
        .context("invalid query string")?
        .query_pairs()
        .into_owned()
        .collect())
}

/// A ref git may fetch: no option-like or path-traversing names.
pub(crate) fn valid_ref(r: &str) -> bool {
    let mut chars = r.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphanumeric())
        && chars.all(|c| c.is_ascii_alphanumeric() || "._/+@-".contains(c))
        && !r.contains("..")
}

/// A host or path starting with `-` could be read by git or ssh as an option.
fn check_host_and_path(host: &str, path: &str) -> Result<()> {
    if host.is_empty() || host.starts_with('-') || path.trim_start_matches('/').starts_with('-') {
        bail!("invalid host or path in git URL");
    }
    Ok(())
}

/// `url` (or a `getter::url` source) without credentials, and without its query unless it
/// holds only git's `ref` and `depth` or `archive`, which are not secret: for messages.
pub(crate) fn redact(url: &str) -> String {
    let (prefix, rest) = match forced_getter(url) {
        Some((p, r)) => (format!("{p}::"), r),
        None => (String::new(), url),
    };
    // Not a URL (`git@host:path?…`, `github.com/o/r?…`): keep only the harmless parameters.
    let Some(mut u) = reqwest::Url::parse(rest)
        .ok()
        .filter(|u| !u.cannot_be_a_base())
    else {
        let (base, query) = split_query(url);
        let Some(query) = query else {
            return url.to_string();
        };
        let kept: Vec<&str> = query
            .split('&')
            .filter(|p| matches!(p.split('=').next(), Some("ref" | "depth" | "archive")))
            .collect();
        return match kept.len() == query.split('&').count() {
            true => url.to_string(),
            false => format!(
                "{base}?{}…",
                kept.iter().map(|p| format!("{p}&")).collect::<String>()
            ),
        };
    };
    let _ = u.set_password(None);
    if matches!(u.scheme(), "https" | "http") {
        let _ = u.set_username("");
    }
    let secret = u
        .query_pairs()
        .any(|(k, _)| !matches!(k.as_ref(), "ref" | "depth" | "archive"));
    if secret {
        u.set_query(None);
        return format!("{prefix}{u}?…");
    }
    format!("{prefix}{u}")
}

// ─── Resolving a call to its directory ───────────────────────────────────────

/// The directory of a module call's `source`, relative to the working directory as
/// `caller_dir` is: `./x` and `../x` resolve against `caller_dir`, the calling module's
/// directory, and are normalized without a leading `./` (the value of `path.module`).
/// `package_root` is the root of the remote package the caller was installed from, which a
/// local path may not leave; `None` for the configuration's own files. Local paths only: see
/// [`resolve_module`] for installed packages.
pub fn resolve_source(
    source: &str,
    version: Option<&str>,
    caller_dir: &Path,
    package_root: Option<&Path>,
) -> Result<PathBuf> {
    if !(source.starts_with("./") || source.starts_with("../")) {
        bail!("source \"{source}\": only local paths (starting with ./ or ../) are supported yet");
    }
    if version.is_some() {
        bail!(
            "source \"{source}\": `version` applies only to registry modules, not to a local path"
        );
    }
    let dir = normalize(&caller_dir.join(source));
    if let Some(root) = package_root {
        if !dir.starts_with(normalize(root)) {
            bail!(
                "source \"{source}\": a local path may not leave the package it is in ({})",
                root.display()
            );
        }
    }
    Ok(dir)
}

/// The directory of the module call `key` (call names joined by `.`, as in `modules.json`)
/// and the root of the package it is in (`None` for the configuration's own files). Local
/// sources resolve as [`resolve_source`]; a remote one must have been installed by `oxid
/// init` for this source and version, and its tree must still match the pin in Oxid's
/// `modules.lock.json`. Never fetches.
pub fn resolve_module(
    source: &str,
    version: Option<&str>,
    caller_dir: &Path,
    package_root: Option<&Path>,
    key: &str,
) -> Result<(PathBuf, Option<PathBuf>)> {
    let parsed = parse_source(source)?;
    if let ModuleSource::Local(_) = parsed {
        let local = source.replace('\\', "/");
        let dir = resolve_source(&local, version, caller_dir, package_root)?;
        return Ok((dir, package_root.map(Path::to_path_buf)));
    }
    let (dir, root) = crate::config::module_install::installed_dir(key, &parsed, version)?;
    Ok((dir, Some(root)))
}

/// `path` with `.` and `name/..` removed lexically, as OpenTofu joins module paths (no
/// symlinks are followed); `..` above the start is kept. An empty result is `.`.
pub(crate) fn normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for c in path.components() {
        match c {
            Component::CurDir => {}
            Component::ParentDir
                if matches!(out.components().next_back(), Some(Component::Normal(_))) =>
            {
                out.pop();
            }
            // `/..` is `/`
            Component::ParentDir if out.has_root() => {}
            other => out.push(other),
        }
    }
    match out.as_os_str().is_empty() {
        true => PathBuf::from("."),
        false => out,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(raw: &str) -> String {
        parse_source_with(raw, false).unwrap().to_string()
    }

    #[test]
    fn test_sources_normalize_as_opentofu() {
        assert_eq!(s("./modules/x/"), "./modules/x");
        assert_eq!(s("../../"), "../..");
        assert_eq!(
            s("terraform-aws-modules/vpc/aws"),
            "registry.opentofu.org/terraform-aws-modules/vpc/aws"
        );
        assert_eq!(
            s("Registry.Terraform.io:443/ns/n/aws//modules/x/"),
            "registry.terraform.io/ns/n/aws//modules/x"
        );
        assert_eq!(
            s("github.com/org/repo//sub?ref=v1"),
            "git::https://github.com/org/repo.git//sub?ref=v1"
        );
        assert_eq!(
            s("github.com/org/repo/a/b"),
            "git::https://github.com/org/repo.git//a/b"
        );
        assert_eq!(
            s("git::https://example.com/r.git//m?ref=v1.2.0"),
            "git::https://example.com/r.git//m?ref=v1.2.0"
        );
        assert_eq!(
            s("git@github.com:org/repo.git?ref=v1"),
            "git::ssh://git@github.com/org/repo.git?ref=v1"
        );
        assert_eq!(
            s("git::git@github.com:org/repo.git"),
            "git::ssh://git@github.com/org/repo.git"
        );
        assert_eq!(
            s("https://example.com/m.zip//sub?archive=zip"),
            "https://example.com/m.zip//sub?archive=zip"
        );
    }

    #[test]
    fn test_split_subdir_matches_go_getter() {
        assert_eq!(
            split_subdir("https://h/a//b?x=1"),
            ("https://h/a?x=1".into(), "b".into())
        );
        assert_eq!(split_subdir("h/a"), ("h/a".into(), String::new()));
    }
}
