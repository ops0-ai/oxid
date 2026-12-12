use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use tracing::{debug, warn};

use super::lockfile::{provider_address, upgrade_required, LockFile, LOCK_FILE_NAME};
use super::registry::{exact_version, is_safe_version, package_h1, select_version};

/// Written next to the binary after its zip passed checksum + signature + lock verification.
/// Holds the package's `zh:` and `h1:` hashes. It only records what was installed: a cache hit
/// re-hashes the package and checks it against the lock file (or, without a lock entry,
/// against this record).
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
}

impl ProviderCache {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            lock_file: PathBuf::from(LOCK_FILE_NAME),
            host: "registry.terraform.io".to_string(),
            upgrade: false,
        }
    }

    /// The same cache for providers from another registry host. `host` must already be
    /// validated as a hostname (it becomes a path component).
    pub fn for_host(&self, host: &str) -> Self {
        Self {
            host: host.to_string(),
            ..self.clone()
        }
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
        self.root
            .join(&self.host)
            .join(namespace)
            .join(provider_type)
            .join(version)
    }

    /// Find a verified cached provider matching the constraint: the locked version if the lock
    /// file has one (it must satisfy the constraint unless upgrading), else the newest cached
    /// match. `None` means "ask the registry".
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

        let provider_dir = self
            .root
            .join(&self.host)
            .join(namespace)
            .join(provider_type);
        if !provider_dir.exists() {
            return Ok(None);
        }
        let mut versions: Vec<String> = Vec::new();
        for entry in std::fs::read_dir(&provider_dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().to_string();
            if entry.file_type()?.is_dir()
                && is_safe_version(&name)
                && entry.path().join(VERIFIED_MARKER).is_file()
            {
                versions.push(name);
            }
        }
        match select_version(&versions, constraint, None) {
            Ok(v) => self.find_exact(namespace, provider_type, &v),
            Err(_) => Ok(None),
        }
    }

    /// Find a cached provider for an exact version, re-hashing the whole package (`h1:`).
    ///
    /// The hash must be in the lock file's hashes for this version or, without a lock entry,
    /// in the install record ([`VERIFIED_MARKER`]). A package that fails returns `None`, so it
    /// is downloaded (and verified) again; a different locked version is an error unless
    /// upgrading.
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

        let version_dir = self.version_dir(namespace, provider_type, version);
        let Some(binary) = find_binary_in_dir(&version_dir) else {
            return Ok(None);
        };

        let marker = version_dir.join(VERIFIED_MARKER);
        let recorded: Vec<String> = match std::fs::read_to_string(&marker) {
            Ok(s) => s.lines().map(|l| l.trim().to_string()).collect(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                debug!(
                    "Cached provider {} has no verification record; re-downloading",
                    binary.display()
                );
                return Ok(None);
            }
            Err(e) => {
                return Err(e).with_context(|| format!("Failed to read {}", marker.display()))
            }
        };
        if recorded.is_empty()
            || !recorded
                .iter()
                .all(|h| h.starts_with("zh:") || h.starts_with("h1:"))
        {
            bail!("Corrupt verification record {}", marker.display());
        }

        let (trusted, source) = match locked {
            Some(l) if l.version == version && !l.hashes.is_empty() => {
                (l.hashes.as_slice(), LOCK_FILE_NAME)
            }
            _ => (recorded.as_slice(), VERIFIED_MARKER),
        };
        let h1 = match package_h1(&version_dir) {
            Ok(h1) if trusted.contains(&h1) => h1,
            Ok(h1) => {
                warn!(
                    "Cached provider in {} ({}) does not match the hashes in {} (installed by an older oxid, or modified); re-downloading",
                    version_dir.display(),
                    h1,
                    source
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
