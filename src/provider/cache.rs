use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use tracing::{debug, warn};

use super::lockfile::{provider_address, upgrade_required, LockFile, LOCK_FILE_NAME};
use super::protocol::ProviderSchema;
use super::registry::{exact_version, is_safe_version, package_h1, select_version};
use super::ProtocolVersion;

/// Written next to the binary after its zip passed checksum + signature + lock verification,
/// holding the package's `zh:` and `h1:` hashes. A record for people only: it sits in the cache
/// directory, so cache hits trust the lock file, never this.
pub const VERIFIED_MARKER: &str = ".oxid-verified";

/// Files in a package directory starting with this are oxid's own (marker, schema cache,
/// temp files): not part of the package hash, and refused as names inside provider zips.
pub const OXID_FILE_PREFIX: &str = ".oxid";

/// A provider package whose contents were just verified.
#[derive(Debug, Clone)]
pub struct VerifiedProvider {
    pub binary: PathBuf,
    /// Terraform `h1:` hash of the package, computed from the files on disk.
    pub h1: String,
    /// Served from the cache rather than downloaded.
    pub cached: bool,
    /// Installed from a local directory (a mirror, `-plugin-dir`) or a network mirror, locked
    /// by its `h1:` hash only.
    pub local: bool,
    /// Where oxid keeps its own files about the package (install record, schema cache): the
    /// package directory itself, or for a shared plugin cache `providers-meta/` in the working
    /// directory (see [`Target`]).
    pub meta: PathBuf,
}

/// Where a package is installed: its directory, and where oxid's own files about it go.
#[derive(Debug, Clone)]
pub struct Target {
    pub dir: PathBuf,
    pub meta: PathBuf,
    /// In a shared plugin cache: oxid writes nothing into `dir` and never replaces it.
    pub shared: bool,
}

impl Target {
    /// A package directory of oxid's own cache, its files inside it.
    pub fn local(dir: &Path) -> Self {
        Self {
            dir: dir.to_path_buf(),
            meta: dir.to_path_buf(),
            shared: false,
        }
    }
}

/// Whether the install record in `meta` (see [`VERIFIED_MARKER`]) has the line `line`.
pub fn marker_has(meta: &Path, line: &str) -> bool {
    std::fs::read_to_string(meta.join(VERIFIED_MARKER)).is_ok_and(|m| m.lines().any(|l| l == line))
}

/// A fresh staging directory beside `target`'s directory, to unpack a package into.
pub fn staging(target: &Target) -> Result<tempfile::TempDir> {
    let parent = target
        .dir
        .parent()
        .context("provider cache directory has no parent")?;
    // A shared cache is OpenTofu's too: its directories are made as OpenTofu makes them.
    let created = match target.shared {
        true => std::fs::create_dir_all(parent),
        false => crate::private_fs::create_dir(parent),
    };
    created.with_context(|| format!("Failed to create {}", parent.display()))?;
    tempfile::Builder::new()
        .prefix(&format!("{}-tmp", OXID_FILE_PREFIX))
        .tempdir_in(parent)
        .with_context(|| {
            format!(
                "Failed to create a staging directory in {}",
                parent.display()
            )
        })
}

/// Move the verified package unpacked in `staging` (whose `h1:` hash is `h1`) into place, with
/// the install record `marker`. In oxid's own cache it replaces what was there. In a shared
/// cache nothing is replaced: a package already there (installed before, or by a concurrent
/// oxid or tofu that won the race) is used when it hashes as `h1`, and refused otherwise.
pub fn put_package(
    staging: tempfile::TempDir,
    target: &Target,
    h1: &str,
    marker: &str,
) -> Result<()> {
    let dir = &target.dir;
    if !target.shared {
        std::fs::write(staging.path().join(VERIFIED_MARKER), marker)
            .context("Failed to write the install record")?;
        if dir.exists() {
            std::fs::remove_dir_all(dir)
                .with_context(|| format!("Failed to clear {}", dir.display()))?;
        }
        return std::fs::rename(staging.path(), dir)
            .with_context(|| format!("Failed to install into {}", dir.display()));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(staging.path(), std::fs::Permissions::from_mode(0o755))?;
    }
    if let Err(e) = std::fs::rename(staging.path(), dir) {
        // Not a lost race: nothing is there.
        if !dir.exists() {
            return Err(e).with_context(|| {
                format!(
                    "Failed to install into the shared cache at {}",
                    dir.display()
                )
            });
        }
        let theirs = package_h1(dir).with_context(|| {
            format!(
                "Failed to install into the shared cache at {}",
                dir.display()
            )
        })?;
        if theirs != h1 {
            bail!(
                "{} in the shared provider cache holds another package ({theirs}, expected {h1}); remove that directory to install this one",
                dir.display()
            );
        }
    }
    crate::private_fs::create_dir(&target.meta)
        .with_context(|| format!("Failed to create {}", target.meta.display()))?;
    std::fs::write(target.meta.join(VERIFIED_MARKER), marker)
        .context("Failed to write the install record")
}

/// Manages a local cache of downloaded provider binaries.
///
/// Cache layout:
///   .oxid/providers/
///     registry.terraform.io/
///       hashicorp/aws/
///         5.70.0/
///           terraform-provider-aws_v5.70.0_x5
///       hashicorp/google/
///         6.10.0/
///           terraform-provider-google_v6.10.0_x5
#[derive(Clone)]
pub struct ProviderCache {
    root: PathBuf,
    lock_file: PathBuf,
    /// Registry host: first path level of the cache and of lock file addresses.
    host: String,
    /// `oxid init -upgrade`: versions other than the locked ones may be selected.
    upgrade: bool,
    /// A shared plugin cache (`plugin_cache_dir`, `TF_PLUGIN_CACHE_DIR`) in `root`.
    shared: Option<Shared>,
}

#[derive(Clone)]
struct Shared {
    /// `<working dir>/providers-meta`: oxid's own files about the shared packages.
    meta: PathBuf,
    /// This machine's `os_arch`, the last level of OpenTofu's layout.
    platform: String,
}

impl ProviderCache {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            lock_file: PathBuf::from(LOCK_FILE_NAME),
            host: "registry.terraform.io".to_string(),
            upgrade: false,
            shared: None,
        }
    }

    /// The same settings with packages in the shared plugin cache `dir`, in OpenTofu's layout
    /// (`HOST/NAMESPACE/TYPE/VERSION/OS_ARCH/`, so oxid and tofu can share it), and oxid's own
    /// files about them in `providers-meta/` beside this cache's directory.
    pub fn shared(&self, dir: PathBuf) -> Self {
        let meta = match self.root.parent() {
            Some(p) => p.join("providers-meta"),
            None => PathBuf::from("providers-meta"),
        };
        Self {
            root: dir,
            shared: Some(Shared {
                meta,
                platform: super::install::current_platform(),
            }),
            ..self.clone()
        }
    }

    /// Whether packages are in a shared plugin cache.
    pub fn is_shared(&self) -> bool {
        self.shared.is_some()
    }

    /// The same cache for providers from another registry host. `host` must already be
    /// validated as a hostname (it becomes a path component).
    pub fn for_host(&self, host: &str) -> Self {
        Self {
            host: host.to_string(),
            ..self.clone()
        }
    }

    /// Whether the lock file records the provider at `address` (`host/namespace/type`).
    pub fn is_locked(&self, address: &str) -> Result<bool> {
        Ok(LockFile::load(&self.lock_file)?
            .providers
            .keys()
            .any(|k| k.eq_ignore_ascii_case(address)))
    }

    pub fn lock_file(&self) -> &Path {
        &self.lock_file
    }

    /// Use a lock file other than `./.terraform.lock.hcl`.
    pub fn with_lock_file(mut self, path: PathBuf) -> Self {
        self.lock_file = path;
        self
    }

    /// Allow versions other than the locked ones (`oxid init -upgrade`).
    pub fn with_upgrade(mut self, upgrade: bool) -> Self {
        self.upgrade = upgrade;
        self
    }

    /// Get the cache directory for a specific provider version. `version` must have passed
    /// [`is_safe_version`] (it is a path component).
    pub fn version_dir(&self, namespace: &str, provider_type: &str, version: &str) -> PathBuf {
        self.target(namespace, provider_type, version).dir
    }

    /// Where a provider version is installed (see [`Self::version_dir`]).
    pub fn target(&self, namespace: &str, provider_type: &str, version: &str) -> Target {
        // Windows allows no `:` in a file name: a registry's port (`example.com:8443`) is
        // written `example.com_8443` there (registry hostnames have no `_`).
        let host = match cfg!(windows) {
            true => self.host.replace(':', "_"),
            false => self.host.clone(),
        };
        let rel = Path::new(&host)
            .join(namespace)
            .join(provider_type)
            .join(version);
        match &self.shared {
            None => Target::local(&self.root.join(rel)),
            Some(s) => Target {
                dir: self.root.join(&rel).join(&s.platform),
                meta: s.meta.join(&rel).join(&s.platform),
                shared: true,
            },
        }
    }

    /// Find a verified cached provider matching the constraint: the locked version (it must
    /// satisfy the constraint unless upgrading). `None` means "ask the registry".
    pub fn find(
        &self,
        namespace: &str,
        provider_type: &str,
        version_constraint: &str,
    ) -> Result<Option<VerifiedProvider>> {
        let constraint = version_constraint.trim();
        if let Some(version) = exact_version(constraint) {
            return self.find_exact(namespace, provider_type, version);
        }

        let address = provider_address(&self.host, namespace, provider_type);
        if self.upgrade {
            // Upgrading asks the registry for the newest match.
            return Ok(None);
        }
        if let Some(locked) = LockFile::load(&self.lock_file)?.providers.get(&address) {
            let v = locked.version.as_str();
            if select_version(&[v.to_string()], constraint, None).is_err() {
                return Err(upgrade_required(
                    &address,
                    v,
                    &format!("a version matching \"{}\"", constraint),
                ));
            }
            return self.find_exact(namespace, provider_type, v);
        }

        // Not locked yet: the registry picks the version, and its package is downloaded and
        // verified (a cached copy cannot be trusted without locked hashes).
        Ok(None)
    }

    /// Find a cached provider for an exact version, re-hashing the whole package (`h1:`).
    ///
    /// The hash must be among the lock file's hashes for this version. A package that fails,
    /// or has no locked hashes, returns `None`, so it is downloaded and verified again; a
    /// different locked version is an error unless upgrading.
    pub fn find_exact(
        &self,
        namespace: &str,
        provider_type: &str,
        version: &str,
    ) -> Result<Option<VerifiedProvider>> {
        if !is_safe_version(version) {
            bail!(
                "Invalid version \"{}\" for provider {}/{}",
                version,
                namespace,
                provider_type
            );
        }
        let address = provider_address(&self.host, namespace, provider_type);
        let lock = LockFile::load(&self.lock_file)?;
        let locked = lock.providers.get(&address);
        if let Some(l) = locked.filter(|l| l.version != version) {
            if !self.upgrade {
                return Err(upgrade_required(&address, &l.version, version));
            }
            // Upgrading: download it, which verifies it and records it in the lock file.
            return Ok(None);
        }

        let target = self.target(namespace, provider_type, version);
        let version_dir = &target.dir;
        let Some(binary) = find_binary_in_dir(version_dir) else {
            return Ok(None);
        };

        // The lock file is the only trust anchor: everything in the cache directory (binary,
        // install record) may have been written by someone else. Without locked hashes the
        // package is downloaded and verified again, which records them.
        let Some(trusted) = locked.map(|l| &l.hashes).filter(|h| !h.is_empty()) else {
            debug!(
                "No locked hashes for {} {}; downloading to verify",
                address, version
            );
            return Ok(None);
        };
        let h1 = match package_h1(version_dir) {
            Ok(h1) if trusted.contains(&h1) => h1,
            Ok(h1) => {
                warn!(
                    "Cached provider in {} ({}) does not match the hashes in {} (installed by an older oxid, or modified); re-downloading",
                    version_dir.display(),
                    h1,
                    LOCK_FILE_NAME
                );
                return Ok(None);
            }
            Err(e) => {
                warn!(
                    "Cached provider in {} cannot be verified ({:#}); re-downloading",
                    version_dir.display(),
                    e
                );
                return Ok(None);
            }
        };

        Ok(Some(VerifiedProvider {
            binary,
            h1,
            cached: true,
            local: false,
            meta: target.meta,
        }))
    }

    /// List all cached providers.
    pub fn list_cached(&self) -> Result<Vec<CachedProvider>> {
        let registry_dir = self.root.join("registry.terraform.io");
        if !registry_dir.exists() {
            return Ok(Vec::new());
        }

        let mut result = Vec::new();

        for ns_entry in std::fs::read_dir(&registry_dir)? {
            let ns_entry = ns_entry?;
            if !ns_entry.file_type()?.is_dir() {
                continue;
            }
            let namespace = ns_entry.file_name().to_string_lossy().to_string();

            for type_entry in std::fs::read_dir(ns_entry.path())? {
                let type_entry = type_entry?;
                if !type_entry.file_type()?.is_dir() {
                    continue;
                }
                let provider_type = type_entry.file_name().to_string_lossy().to_string();

                for ver_entry in std::fs::read_dir(type_entry.path())? {
                    let ver_entry = ver_entry?;
                    if !ver_entry.file_type()?.is_dir() {
                        continue;
                    }
                    let version = ver_entry.file_name().to_string_lossy().to_string();

                    if let Some(binary) = find_binary_in_dir(&ver_entry.path()) {
                        let size = std::fs::metadata(&binary).map(|m| m.len()).unwrap_or(0);

                        result.push(CachedProvider {
                            namespace: namespace.clone(),
                            provider_type: provider_type.clone(),
                            version: version.clone(),
                            binary_path: binary,
                            size_bytes: size,
                        });
                    }
                }
            }
        }

        Ok(result)
    }

    /// Remove a specific cached provider version.
    pub fn remove(&self, namespace: &str, provider_type: &str, version: &str) -> Result<()> {
        if !is_safe_version(version) {
            bail!("Invalid provider version \"{}\"", version);
        }
        let version_dir = self.version_dir(namespace, provider_type, version);
        if version_dir.exists() {
            std::fs::remove_dir_all(&version_dir)?;
            debug!(
                "Removed cached provider {}/{} v{}",
                namespace, provider_type, version
            );
        }
        Ok(())
    }

    /// Clear the entire provider cache.
    pub fn clear(&self) -> Result<()> {
        if self.root.exists() {
            std::fs::remove_dir_all(&self.root)?;
        }
        Ok(())
    }

    /// Total size of the cache in bytes.
    pub fn total_size(&self) -> Result<u64> {
        if !self.root.exists() {
            return Ok(0);
        }
        dir_size(&self.root)
    }
}

/// A cached provider entry.
#[derive(Debug)]
pub struct CachedProvider {
    pub namespace: String,
    pub provider_type: String,
    pub version: String,
    pub binary_path: PathBuf,
    pub size_bytes: u64,
}

impl std::fmt::Display for CachedProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}/{}@{} ({:.1} MB)",
            self.namespace,
            self.provider_type,
            self.version,
            self.size_bytes as f64 / 1_048_576.0
        )
    }
}

/// Find a provider binary in a directory.
fn find_binary_in_dir(dir: &Path) -> Option<PathBuf> {
    let entries = std::fs::read_dir(dir).ok()?;
    for entry in entries {
        let entry = entry.ok()?;
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with("terraform-provider-") {
            return Some(entry.path());
        }
    }
    None
}

/// Calculate total size of a directory recursively.
fn dir_size(path: &Path) -> Result<u64> {
    let mut total = 0;
    if path.is_dir() {
        for entry in std::fs::read_dir(path)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_dir() {
                total += dir_size(&path)?;
            } else {
                total += std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
            }
        }
    }
    Ok(total)
}

// ─── Schema cache ────────────────────────────────────────────────────────────

/// Bump when the on-disk schema cache layout changes.
const SCHEMA_CACHE_FORMAT: u32 = 1;

/// `<meta dir>/.oxid-schema-p<protocol>`: a header line naming the cache format, the protocol
/// and the package's `h1:` hash as just computed from the files on disk, then the
/// GetProviderSchema response as protobuf.
fn schema_cache_path(provider: &VerifiedProvider, protocol: ProtocolVersion) -> PathBuf {
    provider
        .meta
        .join(format!("{}-schema-p{}", OXID_FILE_PREFIX, protocol))
}

fn schema_cache_header(provider: &VerifiedProvider, protocol: ProtocolVersion) -> String {
    // The proto definitions decide which fields survive decode/encode: a cache written by a
    // build with other protos must not be read as complete.
    use sha2::Digest;
    let protos = sha2::Sha256::new()
        .chain_update(include_bytes!("../../proto/tfplugin5.proto"))
        .chain_update(include_bytes!("../../proto/tfplugin6.proto"))
        .finalize();
    format!(
        "oxid-schema-cache {} {} {} p{} {}\n",
        SCHEMA_CACHE_FORMAT,
        env!("CARGO_PKG_VERSION"),
        hex::encode(&protos[..8]),
        protocol,
        provider.h1
    )
}

/// The cached schema of `provider`. Any problem (missing, stale, corrupt) is a miss.
pub fn load_schema(
    provider: &VerifiedProvider,
    protocol: ProtocolVersion,
) -> Option<ProviderSchema> {
    // A `dev_overrides` build: not ours to write into, and it changes between runs.
    if provider.h1.is_empty() {
        return None;
    }
    let header = schema_cache_header(provider, protocol);
    let path = schema_cache_path(provider, protocol);
    let bytes = std::fs::read(&path).ok()?;
    let Some(payload) = bytes.strip_prefix(header.as_bytes()) else {
        debug!("Schema cache {} is stale, ignoring", path.display());
        return None;
    };
    match ProviderSchema::decode(protocol, payload) {
        Ok(schema) => {
            debug!("Loaded provider schema from {}", path.display());
            Some(schema)
        }
        Err(e) => {
            debug!(
                "Schema cache {} is unreadable ({:#}), ignoring",
                path.display(),
                e
            );
            None
        }
    }
}

/// Cache the schema of `provider`. Best effort: a failed write only costs the next run a
/// GetProviderSchema call.
pub fn store_schema(provider: &VerifiedProvider, schema: &ProviderSchema) {
    if provider.h1.is_empty() {
        return;
    }
    let protocol = schema.protocol();
    let header = schema_cache_header(provider, protocol);
    let path = schema_cache_path(provider, protocol);
    let write = || -> Result<()> {
        use std::io::Write;
        // A package of a shared cache that tofu installed has no meta directory yet.
        crate::private_fs::create_dir(&provider.meta)?;
        // Written to a temp file and renamed, so readers never see a partial cache. The
        // prefix keeps it out of the package hash.
        let mut tmp = tempfile::Builder::new()
            .prefix(&format!("{}-tmp", OXID_FILE_PREFIX))
            .tempfile_in(&provider.meta)?;
        tmp.write_all(header.as_bytes())?;
        tmp.write_all(&schema.encode())?;
        tmp.persist(&path)?;
        Ok(())
    };
    if let Err(e) = write() {
        warn!("Failed to write schema cache {}: {:#}", path.display(), e);
    }
}
