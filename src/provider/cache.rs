use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use tracing::debug;

use super::lockfile::{provider_address, LockFile, LOCK_FILE_NAME};
use super::registry::{is_safe_version, select_version};

/// Written next to the binary after its zip passed checksum + signature + lock verification.
/// Holds the verified `zh:` hash, so cached runs never re-hash the (large) binary.
pub const VERIFIED_MARKER: &str = ".oxid-verified";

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
pub struct ProviderCache {
    root: PathBuf,
    lock_file: PathBuf,
    /// Registry host: first path level of the cache and of lock file addresses.
    host: String,
}

impl ProviderCache {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            lock_file: PathBuf::from(LOCK_FILE_NAME),
            host: "registry.terraform.io".to_string(),
        }
    }

    /// The same cache for providers from another registry host. `host` must already be
    /// validated as a hostname (it becomes a path component).
    pub fn for_host(&self, host: &str) -> Self {
        Self {
            root: self.root.clone(),
            lock_file: self.lock_file.clone(),
            host: host.to_string(),
        }
    }

    /// Use a lock file other than `./.terraform.lock.hcl`.
    pub fn with_lock_file(mut self, path: PathBuf) -> Self {
        self.lock_file = path;
        self
    }

    /// Get the cache directory for a specific provider version.
    pub fn version_dir(&self, namespace: &str, provider_type: &str, version: &str) -> PathBuf {
        self.root
            .join(&self.host)
            .join(namespace)
            .join(provider_type)
            .join(version)
    }

    /// Find a cached provider binary matching the given constraint.
    /// For now, supports exact version match or "latest cached".
    pub fn find(
        &self,
        namespace: &str,
        provider_type: &str,
        version_constraint: &str,
    ) -> Result<Option<PathBuf>> {
        let provider_dir = self
            .root
            .join(&self.host)
            .join(namespace)
            .join(provider_type);

        if !provider_dir.exists() {
            return Ok(None);
        }

        // Exact version match
        let version_constraint = version_constraint.trim();
        if !version_constraint.starts_with('~')
            && !version_constraint.starts_with('>')
            && !version_constraint.starts_with('<')
            && !version_constraint.starts_with('=')
        {
            return self.find_exact(namespace, provider_type, version_constraint);
        }

        // A version pinned in the lock file wins over "latest cached", as in Terraform.
        let lock = LockFile::load(&self.lock_file)?;
        let address = provider_address(&self.host, namespace, provider_type);
        if let Some(locked) = lock.providers.get(&address) {
            let v = locked.version.as_str();
            // Locked version is a path component (validate) and must still satisfy the constraint;
            // otherwise let the registry resolve a new one.
            if !is_safe_version(v)
                || select_version(&[v.to_string()], version_constraint, Some(v)).is_err()
            {
                return Ok(None);
            }
            return self.find_exact(namespace, provider_type, v);
        }

        // For constraint-based lookups, find any verified cached version.
        // The actual version resolution happens in the registry client;
        // here we just check if we already have any matching version.
        let entries = std::fs::read_dir(&provider_dir)?;
        let mut versions: Vec<String> = Vec::new();

        for entry in entries {
            let entry = entry?;
            if entry.file_type()?.is_dir() && entry.path().join(VERIFIED_MARKER).is_file() {
                versions.push(entry.file_name().to_string_lossy().to_string());
            }
        }

        // Latest version first
        versions.sort_by(|a, b| compare_versions(b, a));
        match versions.first() {
            Some(v) => self.find_exact(namespace, provider_type, v),
            None => Ok(None),
        }
    }

    /// Find a cached provider binary for an exact version.
    ///
    /// Only binaries whose zip was verified at install time count (see [`VERIFIED_MARKER`]);
    /// unverified ones return `None` so they get re-downloaded and verified. If the lock file
    /// pins hashes for this version, the recorded hash must be among them.
    pub fn find_exact(
        &self,
        namespace: &str,
        provider_type: &str,
        version: &str,
    ) -> Result<Option<PathBuf>> {
        let version_dir = self.version_dir(namespace, provider_type, version);
        let Some(binary) = find_binary_in_dir(&version_dir) else {
            return Ok(None);
        };

        let marker = version_dir.join(VERIFIED_MARKER);
        let hashes: Vec<String> = match std::fs::read_to_string(&marker) {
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
        if hashes.is_empty()
            || !hashes
                .iter()
                .all(|h| h.starts_with("zh:") || h.starts_with("h1:"))
        {
            bail!("Corrupt verification record {}", marker.display());
        }

        let address = provider_address(&self.host, namespace, provider_type);
        LockFile::load(&self.lock_file)?
            .verify(&address, version, &hashes)
            .with_context(|| {
                format!(
                    "Cached provider in {} does not match the lock file; delete that directory to re-download",
                    version_dir.display()
                )
            })?;

        Ok(Some(binary))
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

fn compare_versions(a: &str, b: &str) -> std::cmp::Ordering {
    let a_parts: Vec<u64> = a.split('.').filter_map(|p| p.parse().ok()).collect();
    let b_parts: Vec<u64> = b.split('.').filter_map(|p| p.parse().ok()).collect();
    let max_len = a_parts.len().max(b_parts.len());
    for i in 0..max_len {
        let av = a_parts.get(i).copied().unwrap_or(0);
        let bv = b_parts.get(i).copied().unwrap_or(0);
        match av.cmp(&bv) {
            std::cmp::Ordering::Equal => continue,
            other => return other,
        }
    }
    std::cmp::Ordering::Equal
}
