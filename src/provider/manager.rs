use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::sync::RwLock;
use tracing::{debug, info, Instrument};

use super::cache::{ProviderCache, VerifiedProvider};
use super::failure::{Classify, Stage};

/// [`Classify::classify`] for a call on `conn` (instance `key`): not retryable once its
/// provider process has exited.
trait ClassifyOn<T> {
    fn classify_on(self, conn: &ProviderConnection, key: &str, stage: Stage) -> Result<T>;
}

impl<T> ClassifyOn<T> for Result<T> {
    fn classify_on(self, conn: &ProviderConnection, key: &str, stage: Stage) -> Result<T> {
        let r = self.classify(instance_provider_source(key), stage);
        r.map_err(|e| match conn.exited() {
            true => super::failure::crashed(e),
            false => e,
        })
    }
}
use super::install::{Installation, Location, Source};
use super::lockfile::provider_address;
use super::protocol::{FunctionResult, FunctionSignature, ProviderConnection, ProviderSchema};
use super::registry::RegistryClient;

/// The provider instance a resource uses: `source` for the default configuration,
/// `source.alias` for an aliased one (`hashicorp/aws.west`).
pub fn instance_source(source: &str, alias: Option<&str>) -> String {
    match alias {
        Some(alias) => format!("{}.{}", source, alias),
        None => source.to_string(),
    }
}

/// Split an instance source into the registry source and the alias (provider types
/// cannot contain dots, so a dot in the last segment starts the alias; a provider `for_each`
/// instance's alias holds its key, `by["k"]`, which may contain `/`). A child module's own
/// configuration, `module.a.provider["registry.terraform.io/hashicorp/aws"].west`, gives its
/// source and alias too (see [`instance_module`]).
pub fn split_instance(instance: &str) -> (&str, Option<&str>) {
    if let Some(at) = module_provider_at(instance) {
        let rest = &instance[at + ".provider[\"".len()..];
        if let Some((source, after)) = rest.split_once("\"]") {
            return (source, after.strip_prefix('.').filter(|a| !a.is_empty()));
        }
    }
    let key_at = instance.find('[').unwrap_or(instance.len());
    let type_start = instance[..key_at].rfind('/').map_or(0, |i| i + 1);
    match instance[type_start..].find('.') {
        Some(dot) => (
            &instance[..type_start + dot],
            Some(&instance[type_start + dot + 1..]),
        ),
        None => (instance, None),
    }
}

/// The provider source of an instance key: a child module's own instance keeps its alias
/// inside the brackets (`module.a.provider["host/ns/aws.west"]`).
pub fn instance_provider_source(key: &str) -> &str {
    split_instance(split_instance(key).0).0
}

/// Where `.provider["` starts in a child module's own configuration (`module.a.provider["…"]`).
fn module_provider_at(instance: &str) -> Option<usize> {
    instance
        .starts_with("module.")
        .then(|| instance.find(".provider[\""))
        .flatten()
}

/// The module path of a child module's own configuration (`module.a` of
/// `module.a.provider["…"]`), `None` for a configuration of the root.
pub fn instance_module(instance: &str) -> Option<&str> {
    module_provider_at(instance).map(|at| &instance[..at])
}

/// Manages provider lifecycles: discovery, download, startup, and connection pooling.
pub struct ProviderManager {
    cache: ProviderCache,
    registry: RegistryClient,
    /// Running, configured provider instances keyed by `host/namespace/type[.alias]`.
    /// Each RPC clones its connection out: no lock is held while a provider answers.
    connections: Arc<RwLock<HashMap<String, Arc<ProviderConnection>>>>,
    /// Schemas by provider binary, shared by all instances (aliases) of that binary.
    schemas: std::sync::Mutex<HashMap<PathBuf, Arc<ProviderSchema>>>,
    /// Packages verified by this process, keyed by `source@constraint`: hashed once per run.
    verified: std::sync::Mutex<HashMap<String, VerifiedProvider>>,
    /// One install or verification at a time per provider directory; different providers
    /// proceed concurrently.
    installs: std::sync::Mutex<HashMap<PathBuf, Arc<tokio::sync::Mutex<()>>>>,
    /// One start at a time per instance key: concurrent first calls of a provider's
    /// functions start one process, not one each.
    starts: std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// `namespace/type` of providers the lock file pins only under registry.opentofu.org,
    /// read once (see [`Self::qualify`]).
    opentofu_locked: std::sync::OnceLock<std::collections::HashSet<String>>,
    /// Never contact a registry: only verified, locked packages already in the cache.
    cache_only: bool,
    /// `oxid init -upgrade`.
    upgrade: bool,
    /// `oxid init -lockfile=readonly`.
    readonly: bool,
    /// `oxid init -plugin-dir`: install from these directories only.
    plugin_dirs: Vec<PathBuf>,
    /// Where providers are installed from (CLI configuration), read once when first needed.
    installation: std::sync::OnceLock<Arc<Installation>>,
}

const OPENTOFU_REGISTRY: &str = "registry.opentofu.org";

impl ProviderManager {
    pub fn new(cache_dir: PathBuf) -> Self {
        Self {
            cache: ProviderCache::new(cache_dir),
            registry: RegistryClient::new(),
            connections: Arc::new(RwLock::new(HashMap::new())),
            schemas: Default::default(),
            verified: Default::default(),
            installs: Default::default(),
            starts: Default::default(),
            opentofu_locked: Default::default(),
            cache_only: false,
            upgrade: false,
            readonly: false,
            plugin_dirs: Vec::new(),
            installation: Default::default(),
        }
    }

    pub fn with_registry(cache_dir: PathBuf, registry_url: &str) -> Self {
        let registry = RegistryClient::with_base_url(registry_url);
        Self {
            cache: ProviderCache::new(cache_dir).for_host(registry.host()),
            registry,
            connections: Arc::new(RwLock::new(HashMap::new())),
            schemas: Default::default(),
            verified: Default::default(),
            installs: Default::default(),
            starts: Default::default(),
            opentofu_locked: Default::default(),
            cache_only: false,
            upgrade: false,
            readonly: false,
            plugin_dirs: Vec::new(),
            installation: Default::default(),
        }
    }

    /// Use only verified, locked packages already in the cache: never a registry (no
    /// download, no lock file change).
    pub fn cache_only(mut self) -> Self {
        self.cache_only = true;
        self
    }

    /// `oxid init -upgrade`: allow versions other than the locked ones.
    pub fn with_upgrade(mut self, upgrade: bool) -> Self {
        self.upgrade = upgrade;
        self.cache = self.cache.with_upgrade(upgrade);
        self.registry = self.registry.with_upgrade(upgrade);
        self
    }

    /// `oxid init -lockfile=readonly`: refuse to add a provider to `.terraform.lock.hcl` or
    /// change a locked version, and save nothing else into it.
    pub fn with_readonly_lock(mut self, readonly: bool) -> Self {
        self.readonly = readonly;
        self.registry = self.registry.with_readonly_lock(readonly);
        self
    }

    /// The provider cache: `plugin_cache_dir` or `TF_PLUGIN_CACHE_DIR` when one names an
    /// existing directory (shared with other working directories and with tofu), else the
    /// working directory's own.
    fn store(&self) -> Result<ProviderCache> {
        Ok(match &self.installation()?.plugin_cache_dir {
            Some(dir) if dir.is_dir() => self.cache.shared(dir.clone()),
            Some(dir) => {
                debug!(
                    "Plugin cache directory {} does not exist; not using it",
                    dir.display()
                );
                self.cache.clone()
            }
            None => self.cache.clone(),
        })
    }

    /// `oxid init -plugin-dir`: install providers from these directories only (no registry).
    pub fn with_plugin_dirs(mut self, dirs: Vec<PathBuf>) -> Self {
        self.plugin_dirs = dirs;
        self
    }

    /// How providers are installed: `-plugin-dir`, else the CLI configuration.
    /// Problems in the CLI configuration are reported, as OpenTofu reports them, and what could
    /// be read is used.
    pub fn installation(&self) -> Result<&Arc<Installation>> {
        Ok(self.installation.get_or_init(|| {
            let (installation, problems) = Installation::load(&self.plugin_dirs);
            if !problems.is_empty() {
                eprintln!(
                    "There are some problems with the CLI configuration:\n\n{}\n\nAs a result of the above problems, oxid may not behave as intended.\n",
                    problems.join("\n")
                );
            }
            Arc::new(installation)
        }))
    }

    /// The CLI configuration's `dev_overrides`: (provider as OpenTofu shows it, directory).
    pub fn dev_overrides(&self) -> Result<Vec<(String, PathBuf)>> {
        let default_host = format!("{}/", self.registry.host());
        self.installation()?
            .dev_overrides
            .iter()
            .map(|(source, dir)| {
                let key = self.instance_key(source).with_context(|| {
                    format!(
                        "The dev_overrides entry {source:?} is not a valid provider source string"
                    )
                })?;
                let shown = key.strip_prefix(&default_host).unwrap_or(&key).to_string();
                Ok((shown, dir.clone()))
            })
            .collect()
    }

    /// The `dev_overrides` directory of the provider `source`, if it has one.
    pub fn dev_override(&self, source: &str) -> Result<Option<PathBuf>> {
        let installation = self.installation()?;
        if installation.dev_overrides.is_empty() {
            return Ok(None);
        }
        let key = self.instance_key(split_instance(source).0)?;
        Ok(installation
            .dev_overrides
            .iter()
            .find(|(s, _)| self.instance_key(s).ok().as_deref() == Some(key.as_str()))
            .map(|(_, dir)| dir.clone()))
    }

    /// Use a lock file other than `./.terraform.lock.hcl` for the default registry.
    pub fn with_lock_file(mut self, path: PathBuf) -> Self {
        self.cache = self.cache.with_lock_file(path.clone());
        self.registry = self.registry.with_lock_file(path);
        self
    }

    /// Connection key: `host/namespace/type[.alias]`, so the same namespace/type from two
    /// registries never shares a running binary and each alias gets its own instance.
    pub fn instance_key(&self, instance: &str) -> Result<String> {
        let (source, alias) = split_instance(instance);
        let source = &*self.qualify(source);
        let (namespace, provider_type) = RegistryClient::parse_source(source)?;
        let host = match source.split('/').collect::<Vec<_>>()[..] {
            [host, _, _] => host,
            _ => self.registry.host(),
        };
        // Aliases are case-sensitive in Terraform; the registry address is not.
        let host = crate::provider::registry::normalize_host(host);
        let base = format!("{}/{}/{}", host, namespace, provider_type).to_ascii_lowercase();
        let key = instance_source(&base, alias);
        // A child module's own configuration is its own instance.
        Ok(match instance_module(instance) {
            Some(module) => format!("{module}.provider[\"{key}\"]"),
            None => key,
        })
    }

    /// A source without a host (`hashicorp/null`) is from the default registry, unless the
    /// lock file pins it only under registry.opentofu.org (a project OpenTofu initialized, as
    /// OpenTofu reads hostless sources): then from there, so the lock file stays usable by
    /// OpenTofu instead of gaining a second entry it has no package for.
    fn qualify<'a>(&self, source: &'a str) -> std::borrow::Cow<'a, str> {
        if source.split('/').count() != 2 {
            return source.into();
        }
        let opentofu_only = self.opentofu_locked.get_or_init(|| {
            let lock = super::lockfile::LockFile::load(self.cache.lock_file()).unwrap_or_default();
            let default_prefix = format!("{}/", self.registry.host().to_ascii_lowercase());
            lock.providers
                .keys()
                .filter_map(|a| a.strip_prefix(&format!("{OPENTOFU_REGISTRY}/")))
                .filter(|s| !lock.providers.contains_key(&format!("{default_prefix}{s}")))
                .map(str::to_string)
                .collect()
        });
        match opentofu_only.contains(&source.to_ascii_lowercase()) {
            true => format!("{OPENTOFU_REGISTRY}/{source}").into(),
            false => source.into(),
        }
    }

    /// Whether `.terraform.lock.hcl` records the provider of `instance` (installed and
    /// pinned by `oxid init`).
    pub fn is_locked(&self, instance: &str) -> Result<bool> {
        // Used without installing or locking, as in OpenTofu.
        if self.dev_override(instance)?.is_some() {
            return Ok(true);
        }
        let key = self.instance_key(split_instance(instance).0)?;
        self.cache.is_locked(&key)
    }

    /// The source to install or load for the provider a state records as `source` (no
    /// alias): `source` when the lock file records it, else its twin on the other default
    /// registry when the lock file records that (OpenTofu's state names
    /// `registry.opentofu.org/hashicorp/random`, oxid's lock file `registry.terraform.io/...`:
    /// one provider, as OpenTofu takes them); `None` when neither is locked.
    pub fn locked_source(&self, source: &str) -> Result<Option<String>> {
        use crate::state::models::{DEFAULT_PROVIDER_HOST, OPENTOFU_PROVIDER_HOST};
        if self.is_locked(source)? {
            return Ok(Some(source.to_string()));
        }
        let key = self.instance_key(source)?;
        let twin = match key.split_once('/') {
            Some((DEFAULT_PROVIDER_HOST, rest)) => format!("{OPENTOFU_PROVIDER_HOST}/{rest}"),
            Some((OPENTOFU_PROVIDER_HOST, rest)) => format!("{DEFAULT_PROVIDER_HOST}/{rest}"),
            _ => return Ok(None),
        };
        Ok(self.is_locked(&twin)?.then_some(twin))
    }

    /// Ensure a provider is installed and verified (downloaded, or re-hashed from the cache).
    /// The lock file address `source` is locked under (`host/namespace/type`).
    pub fn lock_address(&self, source: &str) -> Result<String> {
        let source = &*self.qualify(source);
        let (namespace, provider_type) = RegistryClient::parse_source(source)?;
        let host = match source.split('/').collect::<Vec<_>>()[..] {
            [host, _, _] => host,
            _ => self.registry.host(),
        };
        Ok(provider_address(host, &namespace, &provider_type))
    }

    /// Drop the lock file entries of providers not in `keep` (lock addresses), as `tofu init`
    /// does: one the configuration and state no longer use (an imported row moved to the
    /// configured registry host) leaves.
    pub fn prune_lock(&self, keep: &std::collections::BTreeSet<String>) -> Result<()> {
        // Written only when an entry leaves: no lock file is made, and none is rewritten.
        let path = self.cache.lock_file();
        let lock = super::lockfile::LockFile::load(path)?;
        if lock.providers.keys().all(|address| keep.contains(address)) {
            return Ok(());
        }
        super::lockfile::update(path, self.readonly, |l| {
            l.providers.retain(|address, _| keep.contains(address));
            Ok(())
        })
    }

    pub async fn ensure_provider(
        &self,
        source: &str,
        version_constraint: &str,
    ) -> Result<VerifiedProvider> {
        let memo_key = format!("{}@{}", source, version_constraint);
        if let Some(v) = lock(&self.verified).get(&memo_key) {
            return Ok(v.clone());
        }
        if let Some(dir) = self.dev_override(source)? {
            crate::agent::mode::refuse_in_agent_mode(&format!(
                "A provider dev_overrides entry in the CLI configuration ({source})"
            ))?;
            let (_, provider_type) = RegistryClient::parse_source(source)?;
            let dev = VerifiedProvider {
                binary: super::install::dev_override_binary(&dir, &provider_type)?,
                // Never hashed, locked or schema-cached.
                h1: String::new(),
                cached: true,
                local: true,
                meta: dir.clone(),
                cached_binary: None,
            };
            lock(&self.verified).insert(memo_key, dev.clone());
            return Ok(dev);
        }
        let source = &*self.qualify(source);
        let (namespace, provider_type) = RegistryClient::parse_source(source)?;
        let key = format!("{}/{}", namespace, provider_type);
        let store = self.store()?;
        // `host/ns/type` sources are fetched from, cached under and locked by that host
        // (e.g. registry.opentofu.org).
        let (host_registry, host_cache);
        let (registry, cache) = match source.split('/').collect::<Vec<_>>()[..] {
            [host, _, _]
                if crate::provider::registry::normalize_host(host)
                    != crate::provider::registry::normalize_host(self.registry.host()) =>
            {
                let host = crate::provider::registry::normalize_host(host);
                // It becomes a URL host and a cache path component.
                let valid = !host.is_empty()
                    && !host.starts_with('.')
                    && !host.contains("..")
                    && host
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | ':'));
                anyhow::ensure!(
                    valid,
                    "invalid registry host in provider source '{}'",
                    source
                );
                host_registry = self.registry.for_host(&host);
                host_cache = store.for_host(&host);
                (&host_registry, &host_cache)
            }
            _ => (&self.registry, &store),
        };
        // With a shared cache, packages installed before it was set (or by an init without
        // it) are still found in the working directory's own cache.
        let own = cache
            .is_shared()
            .then(|| self.cache.for_host(registry.host()));

        let install = Arc::clone(
            lock(&self.installs)
                .entry(cache.version_dir(&namespace, &provider_type, ""))
                .or_default(),
        );
        let _installing = install.lock().await;
        if let Some(v) = lock(&self.verified).get(&memo_key) {
            return Ok(v.clone());
        }

        // An official provider cached before oxid pinned HashiCorp's key was verified against
        // the registry's own key: it is downloaded and verified again, once. (In a shared cache
        // too, once per working directory: oxid's record of the check is kept there.)
        // With signature checks explicitly skipped nothing is pinned, so the cache is used as is.
        let needs_pin = registry.pins_hashicorp_key(&namespace)
            && !crate::provider::registry::skip_signature()?;
        // Hashing a cached package reads the whole binary: keep it off the async workers.
        let lookup = |version: Option<String>| {
            let caches: Vec<ProviderCache> =
                std::iter::once(cache.clone()).chain(own.clone()).collect();
            let (namespace, provider_type) = (namespace.clone(), provider_type.clone());
            let constraint = version_constraint.to_string();
            async move {
                let found = tokio::task::spawn_blocking(move || {
                    for cache in caches {
                        let found = match &version {
                            Some(v) => cache.find_exact(&namespace, &provider_type, v)?,
                            None => cache.find(&namespace, &provider_type, &constraint)?,
                        };
                        if found.is_some() {
                            return Ok(found);
                        }
                    }
                    anyhow::Ok(None)
                })
                .await
                .context("provider cache lookup panicked")??;
                // The record must be of this very package: in a shared cache it outlives
                // whatever the directory it names holds.
                anyhow::Ok(found.filter(|p| {
                    !needs_pin
                        || (super::cache::marker_has(&p.meta, &p.h1)
                            && (super::cache::marker_has(
                                &p.meta,
                                crate::provider::registry::PINNED_KEY_MARKER,
                            ) || super::install::installed_locally(&p.meta)))
                }))
            }
        };

        let verified = if let Some(cached) = lookup(None).await? {
            debug!(
                "Provider {} found in cache: {}",
                key,
                cached.binary.display()
            );
            cached
        } else {
            anyhow::ensure!(
                !self.cache_only,
                "{key}: the locked version is not installed and verified in the provider cache (run `oxid init`)"
            );
            let address = provider_address(registry.host(), &namespace, &provider_type);
            let lock_file = self.cache.lock_file();
            if self.readonly
                && !super::lockfile::LockFile::load(lock_file)?
                    .providers
                    .contains_key(&address)
            {
                return Err(super::lockfile::readonly_changed());
            }
            // Each method that handles it, with the packages a mirror has (scanning a
            // directory: off the async workers).
            let installation = Arc::clone(self.installation()?);
            let of = address.clone();
            let mut sources: Vec<Source> = tokio::task::spawn_blocking(move || {
                (installation.methods().iter())
                    .filter(|m| m.handles(&of))
                    .map(|m| {
                        Ok(match &m.location {
                            Location::Direct => Source::Direct,
                            Location::Mirror(mirror) => {
                                Source::Local(mirror.path.clone(), mirror.packages(&of)?.to_vec())
                            }
                            Location::Network(url) => Source::Network(url.clone(), Vec::new()),
                            Location::Unsupported(kind) => Source::Unsupported(kind),
                        })
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .await
            .context("provider source lookup panicked")??;
            if let Some(kind) = sources.iter().find_map(|s| match s {
                Source::Unsupported(kind) => Some(*kind),
                _ => None,
            }) {
                anyhow::bail!(
                    "{address}: the CLI configuration installs it from a {kind}, which oxid does not support yet; use a filesystem_mirror, a network_mirror or direct"
                );
            }
            for s in &mut sources {
                if let Source::Network(url, versions) = s {
                    *versions = super::install::mirror_versions(registry, url, &address).await?;
                }
            }
            let direct = sources.iter().any(|s| matches!(s, Source::Direct));
            let local = (sources.iter()).any(|s| match s {
                Source::Local(_, p) => !p.is_empty(),
                Source::Network(_, v) => !v.is_empty(),
                _ => false,
            });
            info!(
                event = "provider.resolve",
                provider = %key,
                version_constraint = %version_constraint,
                "Resolving provider version"
            );
            // The registry's versions, when they had to be listed next to a mirror's.
            let mut registry_versions: Option<Vec<String>> = None;
            let version = if !local && direct {
                registry
                    .resolve_version(&namespace, &provider_type, version_constraint)
                    .await?
            } else {
                // Every version any source has, as OpenTofu's MultiSource.
                let mut versions: Vec<String> = Vec::new();
                for s in &sources {
                    match s {
                        Source::Local(_, packages) => {
                            versions.extend(packages.iter().map(|p| p.version.clone()))
                        }
                        Source::Network(_, listed) => versions.extend(listed.iter().cloned()),
                        _ => {}
                    }
                }
                if direct {
                    let listed: Vec<String> = registry
                        .list_versions_if_known(&namespace, &provider_type)
                        .await?
                        .into_iter()
                        .map(|(v, _)| v)
                        .collect();
                    versions.extend(listed.iter().cloned());
                    registry_versions = Some(listed);
                }
                if versions.is_empty() {
                    let searched: Vec<String> = (sources.iter())
                        .map(|s| match s {
                            Source::Local(path, _) => format!("  - {}", path.display()),
                            Source::Network(url, _) => format!("  - {url}"),
                            _ => format!("  - {}", registry.host()),
                        })
                        .collect();
                    anyhow::bail!(
                        "provider {address} was not found in any of the search locations\n\n{}",
                        searched.join("\n")
                    );
                }
                versions.sort();
                versions.dedup();
                let locked = super::lockfile::LockFile::load(lock_file)?
                    .providers
                    .get(&address)
                    .map(|p| p.version.clone())
                    .filter(|_| !self.upgrade);
                crate::provider::registry::select_version(
                    &versions,
                    version_constraint,
                    locked.as_deref(),
                )
                .with_context(|| format!("Provider {address}"))?
            };

            // Readonly: a version other than the locked one is refused before it is installed.
            if self.readonly {
                let lock = super::lockfile::LockFile::load(lock_file)?;
                if lock
                    .providers
                    .get(&address)
                    .is_some_and(|l| l.version != version)
                {
                    return Err(super::lockfile::readonly_changed());
                }
            }
            if let Some(cached) = lookup(Some(version.clone())).await? {
                debug!("Provider {}@{} found in cache", key, version);
                cached
            } else {
                // The first source with a package for this platform, in order.
                enum Pick {
                    Registry,
                    Local(super::install::Package),
                    /// The archive's URL and the hashes the mirror lists for it.
                    Network(reqwest::Url, Vec<String>),
                }
                let platform = super::install::current_platform();
                let mut chosen = None;
                for s in &sources {
                    match s {
                        // Not if the registry lacks this version (only a mirror has it).
                        Source::Direct
                            if registry_versions
                                .as_ref()
                                .is_none_or(|v| v.contains(&version)) =>
                        {
                            chosen = Some(Pick::Registry);
                            break;
                        }
                        Source::Local(_, packages) => {
                            let found = (packages.iter())
                                .find(|p| p.version == version && p.platform == platform);
                            if let Some(p) = found {
                                chosen = Some(Pick::Local(p.clone()));
                                break;
                            }
                        }
                        // As a local mirror: only with an archive for this platform.
                        Source::Network(url, versions) if versions.contains(&version) => {
                            let archive =
                                super::install::mirror_archive(registry, url, &address, &version)
                                    .await?;
                            if let Some((archive, listed)) = archive {
                                chosen = Some(Pick::Network(archive, listed));
                                break;
                            }
                        }
                        _ => {}
                    }
                }
                let target = cache.target(&namespace, &provider_type, &version);
                let not_available = || {
                    anyhow::anyhow!("provider {address} {version} is not available for {platform}")
                };
                match chosen {
                    None => return Err(not_available()),
                    Some(Pick::Local(package)) => {
                        // Locked by nothing but its own files: a human decides to trust it.
                        if !cache.is_locked(&address)? {
                            crate::agent::mode::refuse_in_agent_mode(&format!(
                                "Installing {address}, which the lock file does not name, from \
                                 a local directory"
                            ))?;
                        }
                        info!(
                            event = "provider.install.local",
                            provider = %key,
                            version = %version,
                            "Installing provider from a local directory"
                        );
                        let (lock_file, upgrade, readonly) =
                            (lock_file.to_path_buf(), self.upgrade, self.readonly);
                        let (address, v) = (address.clone(), version.clone());
                        tokio::task::spawn_blocking(move || {
                            let lock = super::install::LockUse {
                                file: &lock_file,
                                upgrade,
                                readonly,
                            };
                            super::install::install_package(&package, &address, &v, &target, &lock)
                        })
                        .await
                        .context("provider install panicked")?
                        .with_context(|| format!("Error while installing {key} v{}", version))?
                    }
                    Some(Pick::Network(archive, listed)) => {
                        info!(
                            event = "provider.install.mirror",
                            provider = %key,
                            version = %version,
                            "Installing provider from a network mirror"
                        );
                        let bytes = registry
                            .fetch(
                                archive.as_str(),
                                "provider archive",
                                super::registry::MAX_LARGE,
                            )
                            .await?;
                        let (lock_file, upgrade, readonly) =
                            (lock_file.to_path_buf(), self.upgrade, self.readonly);
                        let (address, v) = (address.clone(), version.clone());
                        tokio::task::spawn_blocking(move || {
                            let lock = super::install::LockUse {
                                file: &lock_file,
                                upgrade,
                                readonly,
                            };
                            super::install::install_mirrored(
                                &bytes, &listed, &address, &v, &target, &lock,
                            )
                        })
                        .await
                        .context("provider install panicked")?
                        .with_context(|| format!("Error while installing {key} v{}", version))?
                    }
                    Some(Pick::Registry) => {
                        info!(
                            event = "provider.download",
                            provider = %key,
                            version = %version,
                            "Downloading provider"
                        );
                        let download_info = registry
                            .get_download_info(&namespace, &provider_type, &version)
                            .await?;
                        let downloaded = registry
                            .download_provider_to(&download_info, &target)
                            .await?;
                        info!(
                            event = "provider.download.complete",
                            provider = %key,
                            version = %version,
                            path = %downloaded.binary.display(),
                            "Provider downloaded"
                        );
                        downloaded
                    }
                }
            }
        };
        let verified = tokio::task::spawn_blocking(move || super::cache::private_exec(verified))
            .await
            .context("provider cache check panicked")??;
        lock(&self.verified).insert(memo_key, verified.clone());
        Ok(verified)
    }

    /// Start the provider instance `instance` (`source` or `source.alias`), load its schema
    /// and configure it with `make_config(schema summary)`. No-op if it is already running.
    /// The binary must already be installed (`ensure_provider`).
    pub async fn start_provider(
        &self,
        instance: &str,
        version_constraint: &str,
        make_config: impl FnOnce(&serde_json::Value) -> Result<serde_json::Value>,
    ) -> Result<()> {
        self.start_instance(instance, version_constraint, Some(make_config))
            .await
    }

    /// Start the provider instance `instance` and load its schema without configuring it, as
    /// OpenTofu starts a provider used only for its functions. No-op if it is already running.
    pub async fn start_unconfigured(&self, instance: &str, version_constraint: &str) -> Result<()> {
        let none: Option<fn(&serde_json::Value) -> Result<serde_json::Value>> = None;
        self.start_instance(instance, version_constraint, none)
            .await
    }

    async fn start_instance(
        &self,
        instance: &str,
        version_constraint: &str,
        make_config: Option<impl FnOnce(&serde_json::Value) -> Result<serde_json::Value>>,
    ) -> Result<()> {
        let key = self.instance_key(instance)?;
        let start = Arc::clone(lock(&self.starts).entry(key.clone()).or_default());
        let _starting = start.lock().await;
        if self.connections.read().await.contains_key(&key) {
            return Ok(());
        }
        // In process: nothing to start or configure.
        if crate::executor::builtin_provider::is_builtin(&key) {
            return Ok(());
        }
        let named = instance_provider_source(&key);
        let provider = (self.ensure_provider(split_instance(instance).0, version_constraint))
            .await
            .classify(named, Stage::Install)?;
        let mut conn = ProviderConnection::start(&provider.binary)
            .await
            .with_context(|| format!("Failed to start provider {}", key))
            .classify(named, Stage::Start)?;
        let schema = (self.schema_for(&conn, &provider).await).classify(named, Stage::Schema)?;
        let config = make_config.map(|f| f(schema.summary())).transpose()?;
        conn.set_schema(schema);
        if let Some(config) = config {
            let source = instance_provider_source(&key);
            crate::provenance::record_cloud(&key, source, &config);
            let clean = |s: &str| crate::provenance::sanitize(s, 256).unwrap_or_default();
            let span = tracing::info_span!(
                target: "run_span",
                "Configure provider",
                oxid.provider.source = %clean(source),
                oxid.provider_config.address = %clean(&key),
            );
            conn.configure("oxid", &config)
                .instrument(span)
                .await
                .with_context(|| format!("Failed to configure provider {}", key))
                .classify(named, Stage::Configure)?;
        }
        // A concurrent start of the same instance may have won; dropping ours kills it.
        (self.connections.write().await)
            .entry(key)
            .or_insert(Arc::new(conn));
        Ok(())
    }

    /// The schema of provider `source` (installed, or downloaded as `ensure_provider` does),
    /// from a binary started without configuring it and stopped again.
    pub async fn load_schema(
        &self,
        source: &str,
        version_constraint: &str,
    ) -> Result<Arc<ProviderSchema>> {
        let provider = (self.ensure_provider(source, version_constraint).await)
            .classify(source, Stage::Install)?;
        let conn = ProviderConnection::start(&provider.binary)
            .await
            .with_context(|| format!("Failed to start provider {}", source))
            .classify(source, Stage::Start)?;
        let schema = (self.schema_for(&conn, &provider).await).classify(source, Stage::Schema);
        let _ = conn.stop().await;
        schema
    }

    /// The schema for `conn` (running `binary`): from memory, then the on-disk cache, then
    /// GetProviderSchema. Providers that require GetProviderSchema always get the RPC.
    async fn schema_for(
        &self,
        conn: &ProviderConnection,
        provider: &VerifiedProvider,
    ) -> Result<Arc<ProviderSchema>> {
        let binary = provider.binary.as_path();
        let protocol = conn.protocol_version;
        let in_memory = self
            .schemas
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(binary)
            .cloned()
            .filter(|s| s.protocol() == protocol);
        let known = match in_memory {
            Some(s) => Some(s),
            None => {
                // Reading and decoding megabytes of protobuf: keep it off the async workers
                let provider = provider.clone();
                tokio::task::spawn_blocking(move || super::cache::load_schema(&provider, protocol))
                    .await
                    .ok()
                    .flatten()
                    .map(Arc::new)
            }
        };
        let schema = match known {
            Some(s) if s.schema_optional() => s,
            _ => {
                let fetched = Arc::new(conn.fetch_schema().await?);
                if fetched.schema_optional() {
                    super::cache::store_schema(provider, &fetched);
                }
                fetched
            }
        };
        self.schemas
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(binary.to_path_buf(), Arc::clone(&schema));
        Ok(schema)
    }

    /// Validate a resource configuration (ValidateResourceConfig); provider errors fail it.
    pub async fn validate_resource_config(
        &self,
        source: &str,
        type_name: &str,
        config: &serde_json::Value,
    ) -> Result<()> {
        let key = self.instance_key(source)?;
        if crate::executor::builtin_provider::is_builtin(&key) {
            return Ok(());
        }
        let conn = self.connected(&key).await?;
        (conn.validate_resource_config(type_name, config).await).classify_on(
            &conn,
            &key,
            Stage::Validate,
        )
    }

    /// Execute a plan for a single resource.
    /// Uses read lock — multiple plans can run concurrently.
    pub async fn plan_resource(
        &self,
        source: &str,
        type_name: &str,
        prior_state: Option<&serde_json::Value>,
        proposed_new_state: Option<&serde_json::Value>,
        config: &serde_json::Value,
        prior_private: &[u8],
    ) -> Result<super::protocol::PlanResult> {
        let key = self.instance_key(source)?;
        if crate::executor::builtin_provider::is_builtin(&key) {
            let _ = (config, prior_private);
            return crate::executor::builtin_provider::plan(
                type_name,
                prior_state,
                proposed_new_state,
            );
        }

        let conn = self.connected(&key).await?;

        conn.plan_resource_change(
            type_name,
            prior_state,
            proposed_new_state,
            config,
            prior_private,
        )
        .await
        .classify_on(&conn, &key, Stage::Plan)
    }

    /// Execute an apply for a single resource.
    /// Uses read lock — multiple applies can run concurrently.
    pub async fn apply_resource(
        &self,
        source: &str,
        type_name: &str,
        prior_state: Option<&serde_json::Value>,
        planned_state: Option<&serde_json::Value>,
        config: &serde_json::Value,
        planned_private: &[u8],
    ) -> Result<super::protocol::ApplyResult> {
        let key = self.instance_key(source)?;
        if crate::executor::builtin_provider::is_builtin(&key) {
            let _ = (prior_state, config, planned_private);
            return crate::executor::builtin_provider::apply(type_name, planned_state);
        }

        let conn = self.connected(&key).await?;

        conn.apply_resource_change(
            type_name,
            prior_state,
            planned_state,
            config,
            planned_private,
        )
        .await
        .classify_on(&conn, &key, Stage::Apply)
    }

    /// Read a resource's current state from the provider.
    pub async fn read_resource(
        &self,
        source: &str,
        type_name: &str,
        current_state: &serde_json::Value,
        private: &[u8],
    ) -> Result<super::protocol::ReadResult> {
        let key = self.instance_key(source)?;
        // The object is its state.
        if crate::executor::builtin_provider::is_builtin(&key) {
            return Ok(super::protocol::ReadResult {
                new_state: Some(current_state.clone()),
                private: private.to_vec(),
            });
        }

        let conn = self.connected(&key).await?;

        (conn.read_resource(type_name, current_state, private).await).classify_on(
            &conn,
            &key,
            Stage::Read,
        )
    }

    /// Upgrade a stored state written with schema `version` (UpgradeResourceState).
    pub async fn upgrade_resource_state(
        &self,
        source: &str,
        type_name: &str,
        version: i64,
        raw_json: &[u8],
    ) -> Result<serde_json::Value> {
        let key = self.instance_key(source)?;
        if crate::executor::builtin_provider::is_builtin(&key) {
            return crate::executor::builtin_provider::upgrade(type_name, version, raw_json);
        }

        let conn = self.connected(&key).await?;

        conn.upgrade_resource_state(type_name, version, raw_json)
            .await
            .classify_on(&conn, &key, Stage::Upgrade)
    }

    /// Import an existing object by ID (ImportResourceState).
    pub async fn import_resource(
        &self,
        source: &str,
        type_name: &str,
        id: &str,
    ) -> Result<Vec<super::protocol::ImportedResource>> {
        let key = self.instance_key(source)?;
        if crate::executor::builtin_provider::is_builtin(&key) {
            return crate::executor::builtin_provider::import(type_name, id);
        }

        let conn = self.connected(&key).await?;

        (conn.import_resource(type_name, id).await).classify_on(&conn, &key, Stage::Import)
    }

    /// Move a stored object of `source_type` (provider `source_provider`, a full address)
    /// into `target_type` of the provider instance `source` (MoveResourceState).
    #[allow(clippy::too_many_arguments)] // the RPC's fields
    pub async fn move_resource_state(
        &self,
        source: &str,
        source_provider: &str,
        source_type: &str,
        source_version: i64,
        source_state: &serde_json::Value,
        source_private: &[u8],
        target_type: &str,
    ) -> Result<(serde_json::Value, Vec<u8>)> {
        let key = self.instance_key(source)?;
        if crate::executor::builtin_provider::is_builtin(&key) {
            let state = crate::executor::builtin_provider::move_state(
                source_provider,
                source_type,
                source_state,
                target_type,
            )?;
            return Ok((state, Vec::new()));
        }
        let conn = self.connected(&key).await?;
        let json = serde_json::to_vec(source_state)?;
        conn.move_resource_state(
            source_provider,
            source_type,
            source_version,
            &json,
            source_private,
            target_type,
        )
        .await
        // A stored object rewritten for another type, as an upgrade rewrites it for a schema.
        .classify_on(&conn, &key, Stage::Upgrade)
    }

    /// Read a data source: its state, and the mark paths of the parts it reads as sensitive
    /// (only the built-in `terraform_remote_state` gives any).
    pub async fn read_data_source(
        &self,
        source: &str,
        type_name: &str,
        config: &serde_json::Value,
    ) -> Result<(serde_json::Value, Vec<String>)> {
        self.read_data_source_at(source, type_name, config, None)
            .await
    }

    /// [`Self::read_data_source`] of the instance at `address`.
    pub async fn read_data_source_at(
        &self,
        source: &str,
        type_name: &str,
        config: &serde_json::Value,
        address: Option<&str>,
    ) -> Result<(serde_json::Value, Vec<String>)> {
        let key = self.instance_key(source)?;
        if crate::executor::builtin_provider::is_builtin(&key) {
            return crate::executor::builtin_provider::read(type_name, config, address).await;
        }

        let conn = self.connected(&key).await?;

        let read = (conn.read_data_source(type_name, config).await).classify_on(
            &conn,
            &key,
            Stage::Read,
        )?;
        Ok((read, Vec::new()))
    }

    /// The schema of the ephemeral resource type `type_name` of the provider instance `source`
    /// (the built-in provider has none).
    pub async fn get_ephemeral_schema(
        &self,
        source: &str,
        type_name: &str,
    ) -> Result<Option<Arc<serde_json::Value>>> {
        let key = self.instance_key(source)?;
        if crate::executor::builtin_provider::is_builtin(&key) {
            return Ok(None);
        }
        let conn = self.connected(&key).await?;
        Ok(conn.get_ephemeral_schema(type_name))
    }

    /// Validate and open an ephemeral resource (ValidateEphemeralResourceConfig, then
    /// OpenEphemeralResource) with the provider instance `source`.
    pub async fn open_ephemeral(
        &self,
        source: &str,
        type_name: &str,
        config: &serde_json::Value,
    ) -> Result<crate::provider::protocol::OpenedEphemeral> {
        let key = self.instance_key(source)?;
        let conn = self.connected(&key).await?;
        (conn.validate_ephemeral(type_name, config).await).classify_on(
            &conn,
            &key,
            Stage::Validate,
        )?;
        // Opening and renewing read the object, as `ReadDataSource` does: no stage of their own.
        (conn.open_ephemeral(type_name, config).await).classify_on(&conn, &key, Stage::Read)
    }

    /// RenewEphemeralResource (see [`crate::provider::protocol::ProviderConnection::renew_ephemeral`]).
    pub async fn renew_ephemeral(
        &self,
        source: &str,
        type_name: &str,
        private: Option<Vec<u8>>,
    ) -> Result<(Option<std::time::SystemTime>, Option<Vec<u8>>)> {
        let key = self.instance_key(source)?;
        let conn = self.connected(&key).await?;
        (conn.renew_ephemeral(type_name, private).await).classify_on(&conn, &key, Stage::Read)
    }

    /// CloseEphemeralResource.
    pub async fn close_ephemeral(
        &self,
        source: &str,
        type_name: &str,
        private: Option<Vec<u8>>,
    ) -> Result<()> {
        let key = self.instance_key(source)?;
        let conn = self.connected(&key).await?;
        (conn.close_ephemeral(type_name, private).await).classify_on(&conn, &key, Stage::Close)
    }

    /// Get the schema for a specific resource type.
    pub async fn get_resource_schema(
        &self,
        source: &str,
        type_name: &str,
    ) -> Result<Option<Arc<serde_json::Value>>> {
        let key = self.instance_key(source)?;
        if crate::executor::builtin_provider::is_builtin(&key) {
            return Ok(crate::executor::builtin_provider::schema().resource(type_name));
        }

        let conns = self.connections.read().await;
        let conn =
            schema_connection(&conns, &key).context(format!("Provider {} not connected", key))?;

        Ok(conn.get_resource_schema(type_name))
    }

    /// The implied type of a resource's objects (cached per type).
    pub async fn resource_type(&self, source: &str, type_name: &str) -> Result<crate::cty::Type> {
        let key = self.instance_key(source)?;
        if crate::executor::builtin_provider::is_builtin(&key) {
            return crate::executor::builtin_provider::schema().resource_type(type_name);
        }
        let conns = self.connections.read().await;
        let conn =
            schema_connection(&conns, &key).context(format!("Provider {} not connected", key))?;
        conn.resource_type(type_name)
    }

    /// The implied type of a data source's objects (cached per type).
    pub async fn data_source_type(
        &self,
        source: &str,
        type_name: &str,
    ) -> Result<crate::cty::Type> {
        let key = self.instance_key(source)?;
        if crate::executor::builtin_provider::is_builtin(&key) {
            return crate::executor::builtin_provider::schema().data_source_type(type_name);
        }
        let conns = self.connections.read().await;
        let conn =
            schema_connection(&conns, &key).context(format!("Provider {} not connected", key))?;
        conn.data_source_type(type_name)
    }

    /// How a resource's (`data`: data source's) configuration is decoded (cached per type).
    pub async fn config_spec(
        &self,
        source: &str,
        type_name: &str,
        data: bool,
    ) -> Result<Option<Arc<crate::executor::engine::ConfigSpec>>> {
        let key = self.instance_key(source)?;
        if crate::executor::builtin_provider::is_builtin(&key) {
            return crate::executor::builtin_provider::schema().config_spec(type_name, data);
        }
        let conns = self.connections.read().await;
        let conn =
            schema_connection(&conns, &key).context(format!("Provider {} not connected", key))?;
        conn.config_spec(type_name, data)
    }

    /// Get the schema for a specific data source type.
    pub async fn get_data_source_schema(
        &self,
        source: &str,
        type_name: &str,
    ) -> Result<Option<Arc<serde_json::Value>>> {
        let key = self.instance_key(source)?;
        if crate::executor::builtin_provider::is_builtin(&key) {
            return Ok(crate::executor::builtin_provider::schema().data_source(type_name));
        }

        let conns = self.connections.read().await;
        let conn =
            schema_connection(&conns, &key).context(format!("Provider {} not connected", key))?;

        Ok(conn.get_data_source_schema(type_name))
    }

    /// Stop all running providers.
    pub async fn stop_all(&self) -> Result<()> {
        let mut conns = self.connections.write().await;
        // Together: each may take up to its Stop timeout.
        futures::future::join_all(conns.drain().map(|(key, conn)| async move {
            info!("Stopping provider {}", key);
            if let Err(e) = conn.stop().await {
                tracing::error!("Failed to stop provider {}: {}", key, e);
            }
        }))
        .await;
        Ok(())
    }

    /// Stop a specific provider.
    pub async fn stop_provider(&self, source: &str) -> Result<()> {
        let key = self.instance_key(source)?;

        let mut conns = self.connections.write().await;
        if let Some(conn) = conns.remove(&key) {
            (conn.stop().await).classify_on(&conn, &key, Stage::Close)?;
        }
        Ok(())
    }

    /// Whether the provider instance `instance` is running.
    pub async fn is_running(&self, instance: &str) -> Result<bool> {
        let key = self.instance_key(instance)?;
        Ok(self.connections.read().await.contains_key(&key))
    }

    /// The signature of the function `name` of the running instance `instance` (see
    /// [`ProviderConnection::function`]).
    pub async fn function(&self, instance: &str, name: &str) -> Result<Option<FunctionSignature>> {
        let key = self.instance_key(instance)?;
        let conn = self.connected(&key).await?;
        conn.function(name).await
    }

    /// Call the function `name` of the running instance `instance`.
    pub async fn call_function(
        &self,
        instance: &str,
        name: &str,
        args: Vec<Vec<u8>>,
    ) -> Result<FunctionResult> {
        let key = self.instance_key(instance)?;
        let conn = self.connected(&key).await?;
        conn.call_function(name, args).await
    }

    /// The running instance `key`, cloned out of the pool: the lock is released before any
    /// RPC, so one provider that never answers blocks no other start or call.
    async fn connected(&self, key: &str) -> Result<Arc<ProviderConnection>> {
        (self.connections.read().await.get(key).cloned())
            .with_context(|| format!("Provider {key} not connected"))
    }

    /// List currently running providers.
    pub async fn list_running(&self) -> Vec<String> {
        let conns = self.connections.read().await;
        conns.keys().cloned().collect()
    }
}

/// The connection `key` names, or for a provider `for_each` configuration named without its
/// instance key (`host/ns/type.by`, as configuration-level lookups give it) any of its
/// instances: schemas are per binary.
fn schema_connection<'a>(
    conns: &'a HashMap<String, Arc<ProviderConnection>>,
    key: &str,
) -> Option<&'a ProviderConnection> {
    let base = key.strip_suffix("\"]").unwrap_or(key);
    let found = conns.get(key).or_else(|| {
        let instance = format!("{base}[");
        (conns.iter().find(|(k, _)| k.starts_with(&instance))).map(|(_, c)| c)
    });
    found.map(Arc::as_ref)
}

fn lock<T>(m: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}
