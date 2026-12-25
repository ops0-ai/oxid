//! Where providers are installed from, as OpenTofu decides it: `oxid init -plugin-dir`, the
//! `provider_installation` block of the CLI configuration (`filesystem_mirror`,
//! `network_mirror`, `direct`, `dev_overrides`), or else the implicit local directories plus
//! the registry; and the shared plugin cache (`plugin_cache_dir`, `TF_PLUGIN_CACHE_DIR`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;

use anyhow::{bail, Context, Result};

use super::cache::{Target, VerifiedProvider, OXID_FILE_PREFIX};
use super::lockfile::{LockFile, LOCK_FILE_NAME};
use super::registry::{detect_platform, extract_provider_archive, h1_hash, package_h1, sha256_hex};
use crate::svchost::{cli_config_files, parse_cli_config_hcl, quoted_key};

/// Marker line of a package installed from a local directory (see [`VERIFIED_MARKER`]): the
/// lock file's `h1:` hash is its only check, as in OpenTofu.
pub const LOCAL_MARKER: &str = "installed-from:local-directory";

/// The registries a hostless pattern (`hashicorp/*`) names: oxid reads a hostless source as
/// registry.terraform.io, or registry.opentofu.org for a project OpenTofu locked.
const DEFAULT_HOSTS: [&str; 2] = ["registry.terraform.io", "registry.opentofu.org"];

// ─── Configuration ───────────────────────────────────────────────────────────

/// A provider matching pattern of `include` / `exclude`: `[host/]namespace/type`, where each
/// part may be `*` (a wildcard host needs wildcard namespace and type; a wildcard namespace a
/// wildcard type).
#[derive(Debug, Clone, PartialEq)]
struct Pattern {
    /// `None`: written without a host (see [`DEFAULT_HOSTS`]).
    host: Option<String>,
    namespace: String,
    ty: String,
}

impl Pattern {
    fn parse(s: &str) -> Result<Self> {
        let parts: Vec<&str> = s.split('/').collect();
        let (host, namespace, ty) = match parts[..] {
            [n, t] => (None, n, t),
            [h, n, t] => (Some(h.to_ascii_lowercase()), n, t),
            _ => bail!(
                "invalid provider matching pattern {s:?}: must have either two or three slash-separated segments"
            ),
        };
        let part = |p: &str| p == "*" || valid_part(p);
        if !part(namespace) || !part(ty) || host.as_deref().is_some_and(|h| h.is_empty()) {
            bail!("invalid provider matching pattern {s:?}");
        }
        if host.as_deref() == Some("*") && (namespace != "*" || ty != "*") {
            bail!("invalid provider matching pattern {s:?}: hostname can be a wildcard only if both namespace and provider type are also wildcards");
        }
        if namespace == "*" && ty != "*" {
            bail!("invalid provider matching pattern {s:?}: namespace can be a wildcard only if the provider type is also a wildcard");
        }
        Ok(Self {
            host,
            namespace: namespace.to_ascii_lowercase(),
            ty: ty.to_ascii_lowercase(),
        })
    }

    /// Whether it matches `address` (`host/namespace/type`, lowercase).
    fn matches(&self, address: &str) -> bool {
        let [host, namespace, ty] = split_address(address);
        let host_ok = match &self.host {
            Some(h) => h == "*" || h == host,
            None => DEFAULT_HOSTS.contains(&host),
        };
        host_ok
            && (self.namespace == "*" || self.namespace == namespace)
            && (self.ty == "*" || self.ty == ty)
    }
}

fn split_address(address: &str) -> [&str; 3] {
    let mut it = address.splitn(3, '/');
    [(); 3].map(|_| it.next().unwrap_or_default())
}

/// A namespace or type name (also a path component of the mirror and the cache).
fn valid_part(p: &str) -> bool {
    p.starts_with(|c: char| c.is_ascii_alphanumeric())
        && p.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

#[derive(Debug)]
pub enum Location {
    /// The provider's own registry.
    Direct,
    Mirror(Mirror),
    /// A `network_mirror`'s base URL (https, ending in `/`).
    Network(reqwest::Url),
    /// `oci_mirror`: refused when a provider would be installed from it.
    Unsupported(&'static str),
}

#[derive(Debug)]
pub struct Method {
    pub location: Location,
    include: Vec<Pattern>,
    exclude: Vec<Pattern>,
}

impl Method {
    /// OpenTofu's `CanHandleProvider`: not excluded, and included when `include` is given.
    pub fn handles(&self, address: &str) -> bool {
        !self.exclude.iter().any(|p| p.matches(address))
            && (self.include.is_empty() || self.include.iter().any(|p| p.matches(address)))
    }
}

/// A method that handles a provider, with what it has of it.
pub enum Source {
    Direct,
    /// A mirror's path and its packages of the provider.
    Local(PathBuf, Vec<Package>),
    /// A network mirror's URL and its versions of the provider.
    Network(reqwest::Url, Vec<String>),
    Unsupported(&'static str),
}

/// A local directory of provider packages, scanned once when first needed.
#[derive(Debug)]
pub struct Mirror {
    pub path: PathBuf,
    scanned: OnceLock<std::result::Result<Packages, String>>,
}

/// Packages by provider address (`host/namespace/type`, lowercase).
type Packages = BTreeMap<String, Vec<Package>>;

/// A file's `provider_installation` blocks, each its methods in order.
type Blocks = Vec<Vec<(String, RawMethod)>>;

#[derive(Debug, Clone)]
pub struct Package {
    pub version: String,
    /// `os_arch`, e.g. `darwin_arm64`.
    pub platform: String,
    pub location: PackageLocation,
}

#[derive(Debug, Clone, PartialEq)]
pub enum PackageLocation {
    /// Unpacked: `HOST/NAMESPACE/TYPE/VERSION/TARGET/`.
    Dir(PathBuf),
    /// Packed: `HOST/NAMESPACE/TYPE/terraform-provider-TYPE_VERSION_TARGET.zip`.
    Zip(PathBuf),
}

impl Mirror {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            scanned: OnceLock::new(),
        }
    }

    fn all(&self) -> Result<&Packages> {
        let scanned = self
            .scanned
            .get_or_init(|| scan(&self.path).map_err(|e| format!("{e:#}")));
        scanned.as_ref().map_err(|e| anyhow::anyhow!("{e}"))
    }

    /// Its packages of `address`, any version and platform.
    pub fn packages(&self, address: &str) -> Result<&[Package]> {
        Ok(self
            .all()?
            .get(address)
            .map(Vec::as_slice)
            .unwrap_or_default())
    }
}

/// How this process installs providers.
#[derive(Debug, Default)]
pub struct Installation {
    /// Searched in order; `None` until the implicit ones are built (see [`Self::methods`]).
    methods: OnceLock<Vec<Method>>,
    /// No `provider_installation` block and no `-plugin-dir`: OpenTofu's implicit sources.
    implicit: bool,
    /// `dev_overrides`: provider source as written, and its directory.
    pub dev_overrides: Vec<(String, PathBuf)>,
    /// The shared plugin cache: `TF_PLUGIN_CACHE_DIR`, else the CLI configuration's
    /// `plugin_cache_dir` (the last file that sets it).
    pub plugin_cache_dir: Option<PathBuf>,
}

impl Installation {
    /// From `-plugin-dir` (`plugin_dirs`, those directories only), else the CLI
    /// configuration. Its `dev_overrides` hold in both cases, as in OpenTofu.
    pub fn load(plugin_dirs: &[PathBuf]) -> (Self, Vec<String>) {
        // As OpenTofu: a problem is reported and what could be read is used.
        let mut problems = Vec::new();
        let mut blocks = Vec::new();
        let mut cache_dir = None;
        for file in cli_config_files() {
            match std::fs::read_to_string(&file) {
                Ok(text) => match parse_blocks(&file, &text) {
                    Ok((b, dir)) => {
                        blocks.extend(b);
                        cache_dir = dir.or(cache_dir);
                    }
                    Err(e) => problems.push(format!("Error parsing {}: {e:#}", file.display())),
                },
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => problems.push(format!("Error reading {}: {e}", file.display())),
            }
        }
        if blocks.len() > 1 {
            problems.push("No more than one provider_installation block may be specified".into());
        }
        let mut out = Installation {
            plugin_cache_dir: std::env::var("TF_PLUGIN_CACHE_DIR")
                .ok()
                .filter(|d| !d.is_empty())
                .or(cache_dir)
                .map(PathBuf::from),
            ..Default::default()
        };
        let mut methods = Vec::new();
        let first = (!blocks.is_empty()).then(|| blocks.swap_remove(0));
        out.implicit = first.is_none() && plugin_dirs.is_empty();
        for (kind, raw) in first.into_iter().flatten() {
            match method(&kind, raw, methods.is_empty(), &mut out.dev_overrides) {
                Ok(Some(m)) => methods.push(m),
                Ok(None) => {}
                Err(e) => {
                    problems.push(format!("Invalid provider_installation method block: {e:#}"))
                }
            }
        }
        if !plugin_dirs.is_empty() {
            methods = plugin_dirs
                .iter()
                .map(|d| Method {
                    location: Location::Mirror(Mirror::new(d.clone())),
                    include: Vec::new(),
                    exclude: Vec::new(),
                })
                .collect();
        }
        if !out.implicit {
            let _ = out.methods.set(methods);
        }
        (out, problems)
    }

    /// Whether providers come from `dir`: a mirror or a `dev_overrides` entry naming it.
    pub fn uses_dir(&self, dir: &Path) -> bool {
        let Ok(dir) = std::fs::canonicalize(dir) else {
            return false;
        };
        let same = |p: &Path| std::fs::canonicalize(p).ok().as_deref() == Some(dir.as_path());
        self.dev_overrides.iter().any(|(_, d)| same(d))
            || self.methods().iter().any(|m| match &m.location {
                Location::Mirror(mirror) => same(&mirror.path),
                _ => false,
            })
    }

    /// The installation methods, in order. Implicitly (as OpenTofu without a
    /// `provider_installation` block): each existing local plugin directory, then the
    /// registry for every provider none of them has.
    pub fn methods(&self) -> &[Method] {
        self.methods.get_or_init(|| {
            let mut methods: Vec<Method> = implicit_dirs()
                .into_iter()
                .filter(|d| d.is_dir())
                .map(|d| Method {
                    location: Location::Mirror(Mirror::new(d)),
                    include: Vec::new(),
                    exclude: Vec::new(),
                })
                .collect();
            let mut found: Vec<String> = Vec::new();
            for m in &methods {
                if let Location::Mirror(mirror) = &m.location {
                    // A directory that cannot be read provides nothing, as in OpenTofu.
                    if let Ok(all) = mirror.all() {
                        found.extend(all.keys().cloned());
                    }
                }
            }
            found.sort();
            found.dedup();
            let exclude = found
                .iter()
                .map(|a| {
                    let [host, namespace, ty] = split_address(a);
                    Pattern {
                        host: Some(host.to_string()),
                        namespace: namespace.to_string(),
                        ty: ty.to_string(),
                    }
                })
                .collect();
            methods.push(Method {
                location: Location::Direct,
                include: Vec::new(),
                exclude,
            });
            methods
        })
    }
}

/// One installation method block (`None`: `dev_overrides`, added to `overrides`; `first`: no
/// method came before it).
fn method(
    kind: &str,
    raw: RawMethod,
    first: bool,
    overrides: &mut Vec<(String, PathBuf)>,
) -> Result<Option<Method>> {
    let location = match kind {
        "direct" => Location::Direct,
        "filesystem_mirror" => match raw.path {
            Some(p) if !p.is_empty() => Location::Mirror(Mirror::new(p.into())),
            _ => bail!("Invalid filesystem_mirror block: \"path\" argument is required."),
        },
        "network_mirror" => match raw.path {
            Some(u) if !u.is_empty() => Location::Network(mirror_url(&u)?),
            _ => bail!("Invalid network_mirror block: \"url\" argument is required."),
        },
        "oci_mirror" => Location::Unsupported("oci_mirror"),
        "dev_overrides" => {
            if !first {
                bail!("The dev_overrides block must appear before all other installation methods, because development overrides always have the highest priority.");
            }
            let mut invalid = Vec::new();
            for (source, dir) in raw.overrides {
                match super::registry::RegistryClient::parse_source(&source) {
                    Ok(_) => overrides.push((source, clean_path(&dir))),
                    Err(_) => invalid.push(source),
                }
            }
            if !invalid.is_empty() {
                bail!(
                    "Invalid provider installation dev overrides: {} not a valid provider source string",
                    invalid.iter().map(|s| format!("{s:?}")).collect::<Vec<_>>().join(", ")
                );
            }
            return Ok(None);
        }
        other => bail!("Unknown provider installation method {other:?}."),
    };
    let patterns = |list: &[String], what: &str| {
        list.iter()
            .map(|p| Pattern::parse(p))
            .collect::<Result<Vec<_>>>()
            .with_context(|| format!("CLI config specifies invalid provider {what} patterns"))
    };
    Ok(Some(Method {
        location,
        include: patterns(&raw.include, "inclusion")?,
        exclude: patterns(&raw.exclude, "exclusion")?,
    }))
}

/// A `network_mirror` URL: https (http only for the debug-only local test servers), ending in
/// `/` as the protocol's paths are relative to it.
fn mirror_url(u: &str) -> Result<reqwest::Url> {
    let mut url = reqwest::Url::parse(u)
        .with_context(|| format!("Invalid network_mirror block: invalid URL {u:?}"))?;
    let ok = url.scheme() == "https" || (url.scheme() == "http" && super::registry::allow_local());
    if !ok || url.cannot_be_a_base() {
        bail!("Invalid network_mirror block: the URL {u:?} must use the https: scheme");
    }
    if !url.path().ends_with('/') {
        url.set_path(&format!("{}/", url.path()));
    }
    Ok(url)
}

/// Go's `os.ExpandEnv`, as OpenTofu expands `plugin_cache_dir`: `$NAME` and `${NAME}` become
/// the variable's value (empty when unset); a `$` before no name stays, and a bad `${` is
/// dropped, as Go does.
fn expand_env(s: &str) -> String {
    let mut out = String::new();
    let mut rest = s;
    while let Some(at) = rest.find('$') {
        out.push_str(&rest[..at]);
        let after = &rest[at + 1..];
        // The name, and how many characters after the `$` it takes.
        let (name, eat) = match after.strip_prefix('{') {
            Some(b) => match b.find('}') {
                Some(end) => (&b[..end], end + 2),
                None => ("", 1),
            },
            None => {
                let end = after
                    .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                    .unwrap_or(after.len());
                (&after[..end], end)
            }
        };
        match eat {
            0 => out.push('$'),
            _ if !name.is_empty() => out.push_str(&std::env::var(name).unwrap_or_default()),
            _ => {}
        }
        rest = &after[eat..];
    }
    out.push_str(rest);
    out
}

/// The project's own plugin directory, which OpenTofu also searches implicitly. Deliberately
/// not here: a cloned repository could ship an unsigned binary in it. It is used only when
/// named (`-plugin-dir`, a `filesystem_mirror`).
pub const PROJECT_PLUGIN_DIR: &str = "terraform.d/plugins";

/// OpenTofu's implicit plugin directories (`implicitProviderSource`) but the project's own
/// ([`PROJECT_PLUGIN_DIR`]): `plugins` in each CLI data directory (`~/.terraform.d`, `$XDG_DATA_HOME/opentofu`),
/// and the platform's data directories for "Terraform" (XDG on Linux, Application Support on
/// macOS).
fn implicit_dirs() -> Vec<PathBuf> {
    let env = |k: &str| {
        std::env::var_os(k)
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
    };
    let mut dirs = Vec::new();
    let home = env("HOME");
    if cfg!(windows) {
        // `%APPDATA%\terraform.d\plugins`, then go-userdirs' `%APPDATA%\HashiCorp\Terraform`.
        let app_data = crate::svchost::app_data();
        dirs.extend(
            app_data
                .iter()
                .map(|d| d.join("terraform.d").join("plugins")),
        );
        dirs.extend(app_data.map(|d| d.join("HashiCorp").join("Terraform").join("plugins")));
    } else if let Some(h) = &home {
        dirs.push(h.join(".terraform.d").join("plugins"));
    }
    if let Some(x) = env("XDG_DATA_HOME") {
        dirs.push(x.join("opentofu").join("plugins"));
    }
    if cfg!(target_os = "macos") {
        if let Some(h) = &home {
            dirs.push(h.join("Library/Application Support/io.terraform/plugins"));
        }
        dirs.push(PathBuf::from(
            "/Library/Application Support/io.terraform/plugins",
        ));
    } else if cfg!(unix) {
        let data_home = env("XDG_DATA_HOME").or_else(|| home.map(|h| h.join(".local/share")));
        dirs.extend(data_home.map(|d| d.join("terraform/plugins")));
        let data_dirs = std::env::var("XDG_DATA_DIRS")
            .ok()
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "/usr/local/share/:/usr/share/".to_string());
        dirs.extend(
            data_dirs
                .split(':')
                .filter(|d| !d.is_empty())
                .map(|d| Path::new(d).join("terraform/plugins")),
        );
    }
    dirs
}

/// Go's `filepath.Clean` for the paths OpenTofu cleans (`dev_overrides`).
fn clean_path(p: &str) -> PathBuf {
    let path = Path::new(p);
    let mut out = PathBuf::new();
    for c in path.components() {
        match c {
            std::path::Component::CurDir => {}
            std::path::Component::ParentDir
                if matches!(
                    out.components().next_back(),
                    Some(std::path::Component::Normal(_))
                ) =>
            {
                out.pop();
            }
            c => out.push(c),
        }
    }
    if out.as_os_str().is_empty() {
        out.push(".");
    }
    out
}

/// One installation method block as written.
#[derive(Debug, Default)]
struct RawMethod {
    /// `path`, or `url` (network_mirror).
    path: Option<String>,
    include: Vec<String>,
    exclude: Vec<String>,
    /// `dev_overrides`: source address, directory.
    overrides: Vec<(String, String)>,
}

/// The `provider_installation` blocks of one CLI configuration file, each its methods in
/// order, and its `plugin_cache_dir` (expanded as OpenTofu expands it).
fn parse_blocks(file: &Path, text: &str) -> Result<(Blocks, Option<String>)> {
    let expand = |d: Option<&str>| d.filter(|d| !d.is_empty()).map(expand_env);
    if file.to_string_lossy().ends_with(".json") {
        let dir = serde_json::from_str::<serde_json::Value>(text)
            .ok()
            .and_then(|v| v.get("plugin_cache_dir")?.as_str().map(str::to_string));
        return Ok((parse_json_blocks(text)?, expand(dir.as_deref())));
    }
    let body = parse_cli_config_hcl(text)?;
    let dir = body
        .attributes()
        .filter(|a| a.key() == "plugin_cache_dir")
        .find_map(|a| match a.expr() {
            hcl::Expression::String(s) => Some(s.clone()),
            _ => None,
        });
    let mut blocks = Vec::new();
    for block in body
        .blocks()
        .filter(|b| b.identifier() == "provider_installation")
    {
        if !block.labels().is_empty() {
            bail!("The provider_installation block must not have any labels.");
        }
        if block.body().attributes().next().is_some() {
            bail!("The items inside the provider_installation block must all be blocks.");
        }
        let mut methods = Vec::new();
        for m in block.body().blocks() {
            if !m.labels().is_empty() {
                bail!("The blocks inside the provider_installation block may not have any labels.");
            }
            let kind = m.identifier().to_string();
            let mut raw = RawMethod::default();
            for attr in m.body().attributes() {
                let key = attr.key();
                if kind == "dev_overrides" {
                    let hcl::Expression::String(dir) = attr.expr() else {
                        bail!("Invalid dev_overrides block: each value must be a directory path string.");
                    };
                    raw.overrides.push((quoted_key(key), dir.clone()));
                    continue;
                }
                match (key, attr.expr()) {
                    ("path" | "url", hcl::Expression::String(s)) => raw.path = Some(s.clone()),
                    ("include" | "exclude", hcl::Expression::Array(items)) => {
                        let list = items
                            .iter()
                            .map(|i| match i {
                                hcl::Expression::String(s) => Ok(s.clone()),
                                _ => bail!(
                                    "Invalid {kind} block: \"{key}\" must be a list of strings."
                                ),
                            })
                            .collect::<Result<Vec<_>>>()?;
                        match key {
                            "include" => raw.include = list,
                            _ => raw.exclude = list,
                        }
                    }
                    ("path" | "url" | "include" | "exclude", _) => {
                        bail!("Invalid {kind} block: \"{key}\" has the wrong type.")
                    }
                    _ => {}
                }
            }
            methods.push((kind, raw));
        }
        blocks.push(methods);
    }
    Ok((blocks, expand(dir.as_deref())))
}

/// A JSON CLI configuration file's `provider_installation` (an object, or a list of them),
/// keeping the order of its methods.
fn parse_json_blocks(text: &str) -> Result<Vec<Vec<(String, RawMethod)>>> {
    let doc: Ordered = serde_json::from_str(text).context("invalid JSON")?;
    let Ordered::Object(top) = doc else {
        return Ok(Vec::new());
    };
    let objects = |v: Ordered| -> Result<Vec<Vec<(String, Ordered)>>> {
        match v {
            Ordered::Object(o) => Ok(vec![o]),
            Ordered::Array(a) => a
                .into_iter()
                .map(|e| match e {
                    Ordered::Object(o) => Ok(o),
                    _ => bail!("provider_installation must be a block"),
                })
                .collect(),
            _ => bail!("provider_installation must be a block"),
        }
    };
    let mut blocks = Vec::new();
    for (key, value) in top {
        if key != "provider_installation" {
            continue;
        }
        for body in objects(value)? {
            let mut methods = Vec::new();
            for (kind, value) in body {
                for m in objects(value)? {
                    let mut raw = RawMethod::default();
                    for (k, v) in m {
                        let v = v.into_value();
                        if kind == "dev_overrides" {
                            let dir = v.as_str().context("dev_overrides values must be strings")?;
                            raw.overrides.push((k, dir.to_string()));
                            continue;
                        }
                        let strings = || -> Result<Vec<String>> {
                            serde_json::from_value(v.clone()).with_context(|| {
                                format!("Invalid {kind} block: \"{k}\" must be a list of strings.")
                            })
                        };
                        match k.as_str() {
                            "path" | "url" => raw.path = v.as_str().map(str::to_string),
                            "include" => raw.include = strings()?,
                            "exclude" => raw.exclude = strings()?,
                            _ => {}
                        }
                    }
                    methods.push((kind.clone(), raw));
                }
            }
            blocks.push(methods);
        }
    }
    Ok(blocks)
}

/// JSON whose objects keep their keys in order (serde_json's map sorts them).
enum Ordered {
    Object(Vec<(String, Ordered)>),
    Array(Vec<Ordered>),
    Other(serde_json::Value),
}

impl Ordered {
    fn into_value(self) -> serde_json::Value {
        match self {
            Ordered::Object(o) => o.into_iter().map(|(k, v)| (k, v.into_value())).collect(),
            Ordered::Array(a) => a.into_iter().map(Ordered::into_value).collect(),
            Ordered::Other(v) => v,
        }
    }
}

impl<'de> serde::Deserialize<'de> for Ordered {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = Ordered;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("JSON")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Ordered, A::Error> {
                let mut out = Vec::new();
                while let Some((k, v)) = map.next_entry::<String, Ordered>()? {
                    out.push((k, v));
                }
                Ok(Ordered::Object(out))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Ordered, A::Error> {
                let mut out = Vec::new();
                while let Some(v) = seq.next_element::<Ordered>()? {
                    out.push(v);
                }
                Ok(Ordered::Array(out))
            }
            fn visit_str<E>(self, v: &str) -> std::result::Result<Ordered, E> {
                Ok(Ordered::Other(v.into()))
            }
            fn visit_string<E>(self, v: String) -> std::result::Result<Ordered, E> {
                Ok(Ordered::Other(v.into()))
            }
            fn visit_bool<E>(self, v: bool) -> std::result::Result<Ordered, E> {
                Ok(Ordered::Other(v.into()))
            }
            fn visit_i64<E>(self, v: i64) -> std::result::Result<Ordered, E> {
                Ok(Ordered::Other(v.into()))
            }
            fn visit_u64<E>(self, v: u64) -> std::result::Result<Ordered, E> {
                Ok(Ordered::Other(v.into()))
            }
            fn visit_f64<E>(self, v: f64) -> std::result::Result<Ordered, E> {
                Ok(Ordered::Other(v.into()))
            }
            fn visit_unit<E>(self) -> std::result::Result<Ordered, E> {
                Ok(Ordered::Other(serde_json::Value::Null))
            }
        }
        d.deserialize_any(V)
    }
}

// ─── Mirror layout ───────────────────────────────────────────────────────────

/// OpenTofu's `SearchLocalDirectory`: packages under `base` in the unpacked
/// (`HOST/NAMESPACE/TYPE/VERSION/TARGET/`) and packed
/// (`HOST/NAMESPACE/TYPE/terraform-provider-TYPE_VERSION_TARGET.zip`) layouts. Only `base`
/// itself may be a symlink to a directory; anything not in these layouts is ignored.
pub fn scan(base: &Path) -> Result<Packages> {
    let base = std::fs::canonicalize(base).unwrap_or_else(|_| base.to_path_buf());
    let mut out = Packages::new();
    walk(&base, &mut Vec::new(), &mut out)?;
    for list in out.values_mut() {
        list.sort_by(|a, b| {
            (&a.version, &a.platform, location_key(&a.location)).cmp(&(
                &b.version,
                &b.platform,
                location_key(&b.location),
            ))
        });
    }
    Ok(out)
}

fn location_key(l: &PackageLocation) -> &Path {
    match l {
        PackageLocation::Dir(p) | PackageLocation::Zip(p) => p,
    }
}

fn walk(dir: &Path, parts: &mut Vec<String>, out: &mut Packages) -> Result<()> {
    let entries =
        std::fs::read_dir(dir).with_context(|| format!("cannot search {}", dir.display()))?;
    for entry in entries {
        let entry = entry.with_context(|| format!("cannot search {}", dir.display()))?;
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        let path = entry.path();
        // Not following symlinks: a symlinked directory is not walked into.
        let real_dir = entry.file_type().map(|t| t.is_dir()).unwrap_or(false);
        parts.push(name);
        match parts.len() {
            1 | 2 => {
                if real_dir {
                    walk(&path, parts, out)?;
                }
            }
            n if valid_provider(parts) => {
                let address = format!("{}/{}/{}", parts[0], parts[1], parts[2]).to_lowercase();
                // Followed: a package (or its directory) may be a symlink.
                let is_dir = std::fs::metadata(&path)
                    .map(|m| m.is_dir())
                    .unwrap_or(false);
                match n {
                    3 | 4 if real_dir => walk(&path, parts, out)?,
                    4 if !is_dir => {
                        if let Some(pkg) = packed(&parts[2], &parts[3], &path) {
                            out.entry(address).or_default().push(pkg);
                        }
                    }
                    5 if is_dir && is_version(&parts[3]) && is_platform(&parts[4]) => {
                        out.entry(address).or_default().push(Package {
                            version: parts[3].clone(),
                            platform: parts[4].to_lowercase(),
                            location: PackageLocation::Dir(path),
                        });
                    }
                    _ => {}
                }
            }
            _ => {}
        }
        parts.pop();
    }
    Ok(())
}

/// A host, namespace and type in the first three parts (OpenTofu's legacy `-` namespace is
/// not a provider oxid can use).
fn valid_provider(parts: &[String]) -> bool {
    let host = &parts[0];
    !host.is_empty()
        && !host.starts_with('.')
        && host
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | ':'))
        && valid_part(&parts[1])
        && valid_part(&parts[2])
}

fn packed(provider_type: &str, file: &str, path: &Path) -> Option<Package> {
    let name = file.to_lowercase();
    let info = name
        .strip_prefix(&format!(
            "terraform-provider-{}_",
            provider_type.to_lowercase()
        ))?
        .strip_suffix(".zip")?;
    let parts: Vec<&str> = info.split('_').collect();
    let [version, os, arch, ..] = parts[..] else {
        return None;
    };
    let platform = format!("{os}_{arch}");
    (is_version(version) && is_platform(&platform)).then(|| Package {
        version: version.to_string(),
        platform,
        location: PackageLocation::Zip(path.to_path_buf()),
    })
}

fn is_version(v: &str) -> bool {
    super::registry::is_safe_version(v) && v.starts_with(|c: char| c.is_ascii_digit())
}

fn is_platform(p: &str) -> bool {
    matches!(p.split('_').collect::<Vec<_>>()[..], [os, arch] if !os.is_empty() && !arch.is_empty())
}

/// This machine's platform, as mirror layouts name it (`darwin_arm64`).
pub fn current_platform() -> String {
    let (os, arch) = detect_platform();
    format!("{os}_{arch}")
}

// ─── Installing a local package ──────────────────────────────────────────────

/// Whether the package whose oxid files are in `meta` was installed from a local directory or
/// a network mirror (its lock file hash, not HashiCorp's key, vouches for it).
pub fn installed_locally(meta: &Path) -> bool {
    super::cache::marker_has(meta, LOCAL_MARKER)
}

/// How an install may use the lock file.
pub struct LockUse<'a> {
    pub file: &'a Path,
    /// `oxid init -upgrade`.
    pub upgrade: bool,
    /// `oxid init -lockfile=readonly`.
    pub readonly: bool,
}

/// Install `pkg` (version `version` of `address`) into `target`, as OpenTofu installs from a
/// local directory: checked against the lock file's hashes for this version (a zip against
/// its `zh:` or `h1:` hashes, an unpacked directory against its `h1:` ones, when there are
/// any), and locked by its `h1:` hash alone. No signature is checked: a local directory is
/// trusted as the place the user chose.
pub fn install_package(
    pkg: &Package,
    address: &str,
    version: &str,
    target: &Target,
    lock: &LockUse,
) -> Result<VerifiedProvider> {
    let staging = super::cache::staging(target)?;
    let own = match &pkg.location {
        PackageLocation::Zip(zip) => {
            let bytes =
                std::fs::read(zip).with_context(|| format!("Failed to read {}", zip.display()))?;
            let own = vec![format!("zh:{}", sha256_hex(&bytes)), h1_hash(&bytes)?];
            // Checked before a byte of it is unpacked.
            check_lock(
                &LockFile::load(lock.file)?,
                &own,
                address,
                version,
                lock.upgrade,
            )?;
            extract_provider_archive(&bytes, staging.path())
                .with_context(|| format!("Failed to extract {}", zip.display()))?;
            own
        }
        PackageLocation::Dir(dir) => {
            copy_package(dir, staging.path())?;
            // The copy is hashed: what runs is what was checked.
            vec![package_h1(staging.path())?]
        }
    };
    finish(staging, &own, &[], address, version, target, lock)
}

/// Install the archive `bytes` a network mirror served (version `version` of `address`) into
/// `target`. Mirror packages are unsigned, in OpenTofu too: the archive must match one of the
/// hashes the mirror lists for it (when it lists any) and the lock file's, and the lock file
/// records the mirror's hashes beside the package's `h1:`.
pub fn install_mirrored(
    bytes: &[u8],
    listed: &[String],
    address: &str,
    version: &str,
    target: &Target,
    lock: &LockUse,
) -> Result<VerifiedProvider> {
    // Checked before a byte of it is unpacked.
    let own = [format!("zh:{}", sha256_hex(bytes)), h1_hash(bytes)?];
    if !listed.is_empty() && !own.iter().any(|h| listed.contains(h)) {
        bail!(
            "the archive the mirror served for {address} {version} doesn't match any of the checksums the mirror lists for it"
        );
    }
    // And against the lock file: a hostile mirror's archive the lock rejects is never
    // unpacked (a zip bomb would fill the disk first).
    check_lock(
        &LockFile::load(lock.file)?,
        &own,
        address,
        version,
        lock.upgrade,
    )?;
    let staging = super::cache::staging(target)?;
    extract_provider_archive(bytes, staging.path())?;
    finish(staging, &own, listed, address, version, target, lock)
}

/// Whether the package with hashes `own` (an `h1:`, and a `zh:` for a zip) may be version
/// `version` of `address` by the lock file `locked`.
fn check_lock(
    locked: &LockFile,
    own: &[String],
    address: &str,
    version: &str,
    upgrade: bool,
) -> Result<()> {
    let Some(locked) = locked.providers.get(address) else {
        return Ok(());
    };
    if locked.version != version {
        return match upgrade {
            true => Ok(()),
            false => Err(super::lockfile::upgrade_required(
                address,
                &locked.version,
                version,
            )),
        };
    }
    // As OpenTofu: an unpacked package is checked only against hashes of its kind.
    let zip = own.iter().any(|h| h.starts_with("zh:"));
    let comparable = match zip {
        true => !locked.hashes.is_empty(),
        false => locked.hashes.iter().any(|h| !h.starts_with("zh:")),
    };
    if comparable && !own.iter().any(|h| locked.hashes.contains(h)) {
        bail!(
            "the local package for {address} {version} doesn't match any of the checksums previously recorded in {LOCK_FILE_NAME} (this might be because the available checksums are for packages targeting different platforms)"
        );
    }
    Ok(())
}

/// Check the package unpacked in `staging` (its hashes `own`: an `h1:`, and a `zh:` for a zip)
/// against the lock file, move it into `target` and lock it by its `h1:` and `extra` hashes.
fn finish(
    staging: tempfile::TempDir,
    own: &[String],
    extra: &[String],
    address: &str,
    version: &str,
    target: &Target,
    lock: &LockUse,
) -> Result<VerifiedProvider> {
    let h1 = (own.iter())
        .find(|h| h.starts_with("h1:"))
        .context("a package has an h1: hash")?
        .clone();
    let check = |l: &LockFile| check_lock(l, own, address, version, lock.upgrade);
    check(&LockFile::load(lock.file)?)?;

    // The first by name, as OpenTofu picks it.
    let mut names: Vec<std::ffi::OsString> = std::fs::read_dir(staging.path())?
        .filter_map(|e| e.ok())
        .map(|e| e.file_name())
        .filter(|n| n.to_string_lossy().starts_with("terraform-provider-"))
        .collect();
    names.sort();
    let binary_name = names
        .into_iter()
        .next()
        .context("provider binary not found in the package")?;
    super::cache::put_package(staging, target, &h1, &format!("{h1}\n{LOCAL_MARKER}\n"))?;

    super::lockfile::update(lock.file, lock.readonly, |l| {
        check(l)?;
        l.record(address, version, extra.iter().cloned().chain([h1.clone()]));
        Ok(())
    })?;
    Ok(VerifiedProvider {
        binary: target.dir.join(binary_name),
        h1,
        cached: false,
        local: true,
        meta: target.meta.clone(),
        cached_binary: None,
    })
}

// ─── Network mirror ──────────────────────────────────────────────────────────

/// The versions the network mirror at `base` has of `address` (`host/namespace/type`), from
/// its `index.json`; none when it answers 404.
pub async fn mirror_versions(
    registry: &super::registry::RegistryClient,
    base: &reqwest::Url,
    address: &str,
) -> Result<Vec<String>> {
    #[derive(serde::Deserialize)]
    struct Index {
        versions: BTreeMap<String, serde_json::Value>,
    }
    // `./`: a host with a port (`h:8443/…`) would read as a URL scheme.
    let url = base.join(&format!("./{address}/index.json"))?;
    let Some(body) = registry.get_mirror_doc(&url).await? else {
        return Ok(Vec::new());
    };
    let index: Index = serde_json::from_slice(&body).with_context(|| {
        format!("the provider mirror at {base} answered an invalid index for {address}")
    })?;
    // Versions become cache directory names.
    Ok(index
        .versions
        .into_keys()
        .filter(|v| is_version(v))
        .collect())
}

/// The archive URL of `version` of `address` for this platform at the network mirror at
/// `base`, and the hashes the mirror lists for it (`<version>.json`); `None` when it has none
/// for this platform.
pub async fn mirror_archive(
    registry: &super::registry::RegistryClient,
    base: &reqwest::Url,
    address: &str,
    version: &str,
) -> Result<Option<(reqwest::Url, Vec<String>)>> {
    #[derive(serde::Deserialize)]
    struct Archive {
        url: String,
        #[serde(default)]
        hashes: Vec<String>,
    }
    #[derive(serde::Deserialize)]
    struct Version {
        archives: BTreeMap<String, Archive>,
    }
    let url = base.join(&format!("./{address}/{version}.json"))?;
    let invalid = || {
        format!(
            "the provider mirror at {base} answered an invalid document for {address} {version}"
        )
    };
    let Some(body) = registry.get_mirror_doc(&url).await? else {
        return Ok(None);
    };
    let mut doc: Version = serde_json::from_slice(&body).with_context(invalid)?;
    let Some(archive) = doc.archives.remove(&current_platform()) else {
        return Ok(None);
    };
    let archive_url = url.join(&archive.url).with_context(invalid)?;
    let https = archive_url.scheme() == "https"
        || (archive_url.scheme() == "http" && super::registry::allow_local());
    if !https {
        bail!(
            "the provider mirror at {base} offers {address} {version} at a URL that is not https"
        );
    }
    // Only hashes of the schemes oxid and OpenTofu lock with go into the lock file.
    let hashes = (archive.hashes.into_iter())
        .filter(|h| h.starts_with("h1:") || h.starts_with("zh:"))
        .collect();
    Ok(Some((archive_url, hashes)))
}

/// Copy an unpacked package's files (following symlinks) into `to`. A package holds files
/// only, none of them named like oxid's own (`.oxid*`).
fn copy_package(from: &Path, to: &Path) -> Result<()> {
    for entry in
        std::fs::read_dir(from).with_context(|| format!("Failed to read {}", from.display()))?
    {
        let entry = entry?;
        let name = entry.file_name();
        let path = entry.path();
        if name.to_string_lossy().starts_with(OXID_FILE_PREFIX) {
            bail!(
                "{}: file names starting with {OXID_FILE_PREFIX} are reserved",
                path.display()
            );
        }
        if !std::fs::metadata(&path)?.is_file() {
            bail!(
                "{} is not a regular file (a provider package holds files only)",
                path.display()
            );
        }
        std::fs::copy(&path, to.join(&name))
            .with_context(|| format!("Failed to copy {}", path.display()))?;
    }
    Ok(())
}

/// The provider executable in a `dev_overrides` directory: the first file (by name) named
/// `terraform-provider-TYPE`, optionally followed by `_…` or `.…`, as OpenTofu finds it.
pub fn dev_override_binary(dir: &Path, provider_type: &str) -> Result<PathBuf> {
    let want = format!("terraform-provider-{provider_type}");
    let mut names: Vec<_> = std::fs::read_dir(dir)
        .with_context(|| format!("could not read package directory {}", dir.display()))?
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_ok_and(|t| !t.is_dir()))
        .filter_map(|e| e.file_name().into_string().ok())
        .filter(|n| {
            n.strip_prefix(&want)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with(['_', '.']))
        })
        .collect();
    names.sort();
    match names.first() {
        Some(n) => Ok(dir.join(n)),
        None => bail!(
            "could not find executable file starting with {want} in {}",
            dir.display()
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_implicit_dirs_leave_out_the_project_directory() {
        assert!(!implicit_dirs().contains(&PathBuf::from(PROJECT_PLUGIN_DIR)));
    }

    #[test]
    fn test_pattern_matching_follows_opentofu() {
        let p = Pattern::parse("hashicorp/*").unwrap();
        assert!(p.matches("registry.terraform.io/hashicorp/null"));
        assert!(p.matches("registry.opentofu.org/hashicorp/null"));
        assert!(!p.matches("example.com/hashicorp/null"));
        assert!(Pattern::parse("*/*/*").unwrap().matches("example.com/a/b"));
        assert!(Pattern::parse("example.com/a/b")
            .unwrap()
            .matches("example.com/a/b"));
        assert!(Pattern::parse("*/a/b").is_err());
        assert!(Pattern::parse("*/b").is_err());
        assert!(Pattern::parse("a").is_err());
    }

    #[test]
    fn test_scan_finds_packed_and_unpacked_layouts() {
        let dir = tempfile::tempdir().unwrap();
        let unpacked = dir
            .path()
            .join("registry.terraform.io/hashicorp/null/3.2.0/linux_amd64");
        std::fs::create_dir_all(&unpacked).unwrap();
        std::fs::write(unpacked.join("terraform-provider-null_v3.2.0_x5"), "x").unwrap();
        let packed = dir.path().join("example.com/acme/thing");
        std::fs::create_dir_all(&packed).unwrap();
        std::fs::write(
            packed.join("terraform-provider-thing_1.0.0_darwin_arm64.zip"),
            "z",
        )
        .unwrap();
        std::fs::write(packed.join("README"), "ignored").unwrap();
        let found = scan(dir.path()).unwrap();
        let null = &found["registry.terraform.io/hashicorp/null"];
        assert_eq!(
            (null[0].version.as_str(), null[0].platform.as_str()),
            ("3.2.0", "linux_amd64")
        );
        assert!(matches!(null[0].location, PackageLocation::Dir(_)));
        let thing = &found["example.com/acme/thing"];
        assert_eq!(
            (thing[0].version.as_str(), thing[0].platform.as_str()),
            ("1.0.0", "darwin_arm64")
        );
        assert!(matches!(thing[0].location, PackageLocation::Zip(_)));
        assert_eq!(found.len(), 2);
    }

    #[test]
    fn test_json_methods_keep_their_order() {
        let blocks = parse_json_blocks(
            r#"{"provider_installation": {"filesystem_mirror": {"path": "/m", "include": ["a/b"]}, "direct": {"exclude": ["a/b"]}}}"#,
        )
        .unwrap();
        let kinds: Vec<&str> = blocks[0].iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(kinds, ["filesystem_mirror", "direct"]);
        assert_eq!(blocks[0][0].1.path.as_deref(), Some("/m"));
    }

    #[test]
    fn test_hcl_dev_overrides_read_quoted_names() {
        let (blocks, cache_dir) = parse_blocks(
            Path::new("x.tfrc"),
            "plugin_cache_dir = \"$HOME/c\"\nprovider_installation {\n  dev_overrides {\n    \"hashicorp/null\" = \"/tmp/null\"\n  }\n  direct {}\n}\n",
        )
        .unwrap();
        let home = std::env::var("HOME").unwrap_or_default();
        assert_eq!(cache_dir, Some(format!("{home}/c")));
        assert_eq!(expand_env("${HOME}/a$/b${"), format!("{home}/a$/b"));
        assert_eq!(
            blocks[0][0].1.overrides,
            [("hashicorp/null".to_string(), "/tmp/null".to_string())]
        );
        assert_eq!(blocks[0][1].0, "direct");
        assert_eq!(clean_path("/a/./b/../c/"), PathBuf::from("/a/c"));
    }
}
