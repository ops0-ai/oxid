use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{bail, Context, Result};

/// Terraform-compatible dependency lock file, read from and written to the working directory.
pub const LOCK_FILE_NAME: &str = ".terraform.lock.hcl";

/// Held for each read-modify-write of the lock file: providers install concurrently, and no
/// entry may be lost. Never held across an `.await`.
pub static UPDATE: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// One `provider "<address>" { ... }` block.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LockedProvider {
    pub version: String,
    pub constraints: Option<String>,
    /// `zh:` (zip sha256) and/or `h1:` (Terraform dirhash) hashes, sorted and deduplicated.
    pub hashes: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LockFile {
    /// Keyed by fully qualified provider address, e.g. `registry.terraform.io/hashicorp/aws`.
    pub providers: BTreeMap<String, LockedProvider>,
}

/// Fully qualified, lowercase provider address as Terraform writes it.
pub fn provider_address(host: &str, namespace: &str, provider_type: &str) -> String {
    let host = super::registry::normalize_host(host);
    format!("{}/{}/{}", host, namespace, provider_type).to_lowercase()
}

impl LockFile {
    /// Load the lock file, or an empty one if it does not exist.
    pub fn load(path: &Path) -> Result<Self> {
        match std::fs::read_to_string(path) {
            Ok(text) => {
                Self::parse(&text).with_context(|| format!("Invalid lock file {}", path.display()))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e).with_context(|| format!("Failed to read {}", path.display())),
        }
    }

    pub fn parse(text: &str) -> Result<Self> {
        let body = hcl::parse(text).context("Failed to parse lock file HCL")?;
        let mut providers = BTreeMap::new();

        for block in body.blocks() {
            if block.identifier() != "provider" {
                continue;
            }
            let address = match block.labels() {
                [label] => label.as_str().to_lowercase(),
                _ => bail!("provider block in lock file must have exactly one label"),
            };

            let mut entry = LockedProvider::default();
            for attr in block.body().attributes() {
                match (attr.key(), attr.expr()) {
                    ("version", hcl::Expression::String(s)) => entry.version = s.clone(),
                    ("constraints", hcl::Expression::String(s)) => {
                        entry.constraints = Some(s.clone())
                    }
                    ("hashes", hcl::Expression::Array(items)) => {
                        for item in items {
                            match item {
                                hcl::Expression::String(s) => entry.hashes.push(s.clone()),
                                _ => bail!("hashes for '{}' must be strings", address),
                            }
                        }
                    }
                    ("version" | "constraints" | "hashes", _) => {
                        bail!(
                            "attribute '{}' for '{}' has wrong type",
                            attr.key(),
                            address
                        )
                    }
                    _ => {}
                }
            }
            if entry.version.is_empty() {
                bail!("provider '{}' in lock file has no version", address);
            }
            entry.hashes.sort();
            entry.hashes.dedup();
            providers.insert(address, entry);
        }

        Ok(Self { providers })
    }

    pub fn to_hcl_string(&self) -> String {
        let mut out = String::from(
            "# This file is maintained automatically by \"oxid init\".\n# Manual edits may be lost in future updates.\n",
        );
        for (address, p) in &self.providers {
            out.push_str(&format!("\nprovider {} {{\n", quote(address)));
            out.push_str(&format!("  version     = {}\n", quote(&p.version)));
            if let Some(c) = &p.constraints {
                out.push_str(&format!("  constraints = {}\n", quote(c)));
            }
            out.push_str("  hashes = [\n");
            for h in &p.hashes {
                out.push_str(&format!("    {},\n", quote(h)));
            }
            out.push_str("  ]\n}\n");
        }
        out
    }

    /// Atomically write the lock file (temp file + rename).
    pub fn save(&self, path: &Path) -> Result<()> {
        use std::io::Write;

        let dir = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let mut tmp = tempfile::NamedTempFile::new_in(dir)
            .with_context(|| format!("Failed to create temp file in {}", dir.display()))?;
        tmp.write_all(self.to_hcl_string().as_bytes())
            .context("Failed to write lock file")?;
        // NamedTempFile is 0600; the lock file is meant to be committed and shared.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            tmp.as_file()
                .set_permissions(std::fs::Permissions::from_mode(0o644))
                .context("Failed to set lock file permissions")?;
        }
        let text = self.to_hcl_string();
        // Windows refuses to rename over a file another process has open (a concurrent `init`
        // reading it): retried briefly, and the same content already there is a success.
        let mut tries = 0;
        loop {
            match tmp.persist(path) {
                Ok(_) => return Ok(()),
                Err(e) if cfg!(windows) && tries < 5 => {
                    tries += 1;
                    tmp = e.file;
                    std::thread::sleep(std::time::Duration::from_millis(20 << tries));
                }
                Err(e) if std::fs::read_to_string(path).is_ok_and(|t| t == text) => {
                    drop(e.file);
                    return Ok(());
                }
                Err(e) => {
                    return Err(anyhow::Error::new(e.error))
                        .with_context(|| format!("Failed to write {}", path.display()))
                }
            }
        }
    }

    /// Refuse if the lock file pins another version of this provider (changing it needs
    /// `oxid init -upgrade`), or pins hashes for this version and none of `hashes` match.
    pub fn verify(&self, address: &str, version: &str, hashes: &[String]) -> Result<()> {
        let Some(locked) = self.providers.get(address) else {
            return Ok(());
        };
        if locked.version != version {
            return Err(upgrade_required(address, &locked.version, version));
        }
        if locked.hashes.is_empty() {
            return Ok(());
        }
        if hashes.iter().any(|h| locked.hashes.contains(h)) {
            return Ok(());
        }
        bail!(
            "Provider {} v{} does not match any checksum in {} (got {}). \
             The package may have been tampered with; if you changed it intentionally, \
             remove its entry from the lock file and run init again.",
            address,
            version,
            LOCK_FILE_NAME,
            hashes.join(", ")
        )
    }

    /// Record hashes for a provider version, keeping existing hashes if the version is unchanged
    /// (e.g. `h1:` entries written by Terraform) and keeping any recorded constraints.
    pub fn record(
        &mut self,
        address: &str,
        version: &str,
        hashes: impl IntoIterator<Item = String>,
    ) {
        let entry = self.providers.entry(address.to_lowercase()).or_default();
        if entry.version != version {
            entry.version = version.to_string();
            entry.hashes.clear();
        }
        entry.hashes.extend(hashes);
        entry.hashes.sort();
        entry.hashes.dedup();
    }
}

/// Read-modify-write the lock file at `path` under [`UPDATE`], `change` editing its entries.
/// `readonly` (`oxid init -lockfile=readonly`): a change that adds or removes a provider or
/// moves its version is refused, as OpenTofu refuses it, and any other change (new hashes) is
/// not saved, with OpenTofu's warning.
pub fn update(
    path: &Path,
    readonly: bool,
    change: impl FnOnce(&mut LockFile) -> Result<()>,
) -> Result<()> {
    let _guard = UPDATE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let before = LockFile::load(path)?;
    let mut lock = before.clone();
    change(&mut lock)?;
    // Unchanged: not written (nor made, when there is none).
    if lock == before {
        return Ok(());
    }
    if !readonly {
        return lock.save(path);
    }
    let versions = |l: &LockFile| -> Vec<(String, String)> {
        (l.providers.iter())
            .map(|(a, p)| (a.clone(), p.version.clone()))
            .collect()
    };
    if versions(&lock) != versions(&before) {
        return Err(readonly_changed());
    }
    if lock != before && !READONLY_WARNED.swap(true, std::sync::atomic::Ordering::Relaxed) {
        use colored::Colorize;
        eprintln!(
            "\n{} Provider lock file not updated\n\nChanges to the provider selections were \
             detected, but not saved in the {LOCK_FILE_NAME} file. To record these selections, \
             run \"oxid init\" without the \"-lockfile=readonly\" flag.\n",
            "Warning:".yellow().bold()
        );
    }
    Ok(())
}

static READONLY_WARNED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// OpenTofu's error for `-lockfile=readonly` when the providers or their versions would change.
pub fn readonly_changed() -> anyhow::Error {
    anyhow::anyhow!(
        "Provider dependency changes detected: Changes to the required provider dependencies \
         were detected, but the lock file is read-only. To use and record these requirements, \
         run \"oxid init\" without the \"-lockfile=readonly\" flag."
    )
}

/// The error for a configuration that needs a version other than the locked one (`wanted` is a
/// version or a description of the constraint), as `terraform init` reports it.
pub fn upgrade_required(address: &str, locked: &str, wanted: &str) -> anyhow::Error {
    anyhow::anyhow!(
        "{} locks {} to version {}, but {} is required. Run `oxid init -upgrade` to allow \
         selecting a new version and update the lock file.",
        LOCK_FILE_NAME,
        address,
        locked,
        wanted
    )
}

fn quote(s: &str) -> String {
    let escaped = s
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace("${", "$${")
        .replace("%{", "%%{");
    format!("\"{}\"", escaped)
}
