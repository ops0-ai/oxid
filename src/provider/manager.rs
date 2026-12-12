use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::sync::RwLock;
use tracing::{debug, info, warn};

use super::cache::{ProviderCache, VERIFIED_MARKER};
use super::protocol::{ProviderConnection, ProviderSchema};
use super::registry::RegistryClient;
use super::ProtocolVersion;

/// Bump when the on-disk schema cache layout changes.
const SCHEMA_CACHE_FORMAT: u32 = 1;

/// The provider instance a resource uses: `source` for the default configuration,
/// `source.alias` for an aliased one (`hashicorp/aws.west`).
pub fn instance_source(source: &str, alias: Option<&str>) -> String {
    match alias {
        Some(alias) => format!("{}.{}", source, alias),
        None => source.to_string(),
    }
}

/// Split an instance source into the registry source and the alias (provider types
/// cannot contain dots, so a dot in the last segment starts the alias).
pub fn split_instance(instance: &str) -> (&str, Option<&str>) {
    let type_start = instance.rfind('/').map_or(0, |i| i + 1);
    match instance[type_start..].find('.') {
        Some(dot) => (
            &instance[..type_start + dot],
            Some(&instance[type_start + dot + 1..]),
        ),
        None => (instance, None),
    }
}

/// Manages provider lifecycles: discovery, download, startup, and connection pooling.
pub struct ProviderManager {
    cache: ProviderCache,
    registry: RegistryClient,
    /// Running, configured provider instances keyed by `host/namespace/type[.alias]`.
    connections: Arc<RwLock<HashMap<String, ProviderConnection>>>,
    /// Schemas by provider binary, shared by all instances (aliases) of that binary.
    schemas: std::sync::Mutex<HashMap<PathBuf, Arc<ProviderSchema>>>,
}

impl ProviderManager {
    pub fn new(cache_dir: PathBuf) -> Self {
        Self {
            cache: ProviderCache::new(cache_dir),
            registry: RegistryClient::new(),
            connections: Arc::new(RwLock::new(HashMap::new())),
            schemas: Default::default(),
        }
    }

    pub fn with_registry(cache_dir: PathBuf, registry_url: &str) -> Self {
        let registry = RegistryClient::with_base_url(registry_url);
        Self {
            cache: ProviderCache::new(cache_dir).for_host(registry.host()),
            registry,
            connections: Arc::new(RwLock::new(HashMap::new())),
            schemas: Default::default(),
        }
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
        let (namespace, provider_type) = RegistryClient::parse_source(source)?;
        let host = match source.split('/').collect::<Vec<_>>()[..] {
            [host, _, _] => host,
            _ => self.registry.host(),
        };
        // Aliases are case-sensitive in Terraform; the registry address is not.
        let base = format!("{}/{}/{}", host, namespace, provider_type).to_ascii_lowercase();
        Ok(instance_source(&base, alias))
    }

    /// Ensure a provider is available (downloaded + cached).
    /// Returns the path to the provider binary.
    pub async fn ensure_provider(&self, source: &str, version_constraint: &str) -> Result<PathBuf> {
        let (namespace, provider_type) = RegistryClient::parse_source(source)?;
        let key = format!("{}/{}", namespace, provider_type);
        // `host/ns/type` sources are fetched from, cached under and locked by that host
        // (e.g. registry.opentofu.org).
        let (host_registry, host_cache);
        let (registry, cache) = match source.split('/').collect::<Vec<_>>()[..] {
            [host, _, _] if !host.eq_ignore_ascii_case(self.registry.host()) => {
                let host = host.to_ascii_lowercase();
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
                host_registry = RegistryClient::with_base_url(&format!("https://{}", host));
                host_cache = self.cache.for_host(&host);
                (&host_registry, &host_cache)
            }
            _ => (&self.registry, &self.cache),
        };

        // Check cache first
        if let Some(cached) = cache.find(&namespace, &provider_type, version_constraint)? {
            debug!("Provider {} found in cache: {}", key, cached.display());
            return Ok(cached);
        }

        // Resolve version from registry
        info!(
            event = "provider.resolve",
            provider = %format!("{}/{}", namespace, provider_type),
            version_constraint = %version_constraint,
            "Resolving provider version"
        );
        let version = registry
            .resolve_version(&namespace, &provider_type, version_constraint)
            .await?;

        // Check cache with resolved version
        if let Some(cached) = cache.find_exact(&namespace, &provider_type, &version)? {
            debug!("Provider {}@{} found in cache", key, version);
            return Ok(cached);
        }

        // Download from registry
        info!(
            event = "provider.download",
            provider = %format!("{}/{}", namespace, provider_type),
            version = %version,
            "Downloading provider"
        );
        let download_info = registry
            .get_download_info(&namespace, &provider_type, &version)
            .await?;

        let dest_dir = cache.version_dir(&namespace, &provider_type, &version);

        let binary_path = registry
            .download_provider(&download_info, &dest_dir)
            .await?;

        info!(
            event = "provider.download.complete",
            provider = %format!("{}/{}", namespace, provider_type),
            version = %version,
            path = %binary_path.display(),
            "Provider downloaded"
        );

        Ok(binary_path)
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
        let key = self.instance_key(instance)?;
        if self.connections.read().await.contains_key(&key) {
            return Ok(());
        }
        let binary = self
            .ensure_provider(split_instance(instance).0, version_constraint)
            .await?;
        let mut conn = ProviderConnection::start(&binary)
            .await
            .with_context(|| format!("Failed to start provider {}", key))?;
        let schema = self.schema_for(&conn, &binary).await?;
        let config = make_config(schema.summary())?;
        conn.set_schema(schema);
        conn.configure("oxid", &config)
            .await
            .with_context(|| format!("Failed to configure provider {}", key))?;
        // A concurrent start of the same instance may have won; dropping ours kills it.
        self.connections.write().await.entry(key).or_insert(conn);
        Ok(())
    }

    /// The schema for `conn` (running `binary`): from memory, then the on-disk cache, then
    /// GetProviderSchema. Providers that require GetProviderSchema always get the RPC.
    async fn schema_for(
        &self,
        conn: &ProviderConnection,
        binary: &Path,
    ) -> Result<Arc<ProviderSchema>> {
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
                let path = binary.to_path_buf();
                tokio::task::spawn_blocking(move || load_schema_cache(&path, protocol))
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
                    store_schema_cache(binary, &fetched);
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

        let conns = self.connections.read().await;
        let conn = conns.get(&key).context(format!(
            "Provider {} not connected. Call get_connection first.",
            key
        ))?;

        conn.plan_resource_change(
            type_name,
            prior_state,
            proposed_new_state,
            config,
            prior_private,
        )
        .await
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

        let conns = self.connections.read().await;
        let conn = conns
            .get(&key)
            .context(format!("Provider {} not connected", key))?;

        conn.apply_resource_change(
            type_name,
            prior_state,
            planned_state,
            config,
            planned_private,
        )
        .await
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

        let conns = self.connections.read().await;
        let conn = conns
            .get(&key)
            .context(format!("Provider {} not connected", key))?;

        conn.read_resource(type_name, current_state, private).await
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

        let conns = self.connections.read().await;
        let conn = conns
            .get(&key)
            .context(format!("Provider {} not connected", key))?;

        conn.upgrade_resource_state(type_name, version, raw_json)
            .await
    }

    /// Import an existing object by ID (ImportResourceState).
    pub async fn import_resource(
        &self,
        source: &str,
        type_name: &str,
        id: &str,
    ) -> Result<Vec<super::protocol::ImportedResource>> {
        let key = self.instance_key(source)?;

        let conns = self.connections.read().await;
        let conn = conns
            .get(&key)
            .context(format!("Provider {} not connected", key))?;

        conn.import_resource(type_name, id).await
    }

    /// Read a data source.
    pub async fn read_data_source(
        &self,
        source: &str,
        type_name: &str,
        config: &serde_json::Value,
    ) -> Result<serde_json::Value> {
        let key = self.instance_key(source)?;

        let conns = self.connections.read().await;
        let conn = conns
            .get(&key)
            .context(format!("Provider {} not connected", key))?;

        conn.read_data_source(type_name, config).await
    }

    /// Get the schema for a specific resource type.
    pub async fn get_resource_schema(
        &self,
        source: &str,
        type_name: &str,
    ) -> Result<Option<Arc<serde_json::Value>>> {
        let key = self.instance_key(source)?;

        let conns = self.connections.read().await;
        let conn = conns
            .get(&key)
            .context(format!("Provider {} not connected", key))?;

        Ok(conn.get_resource_schema(type_name))
    }

    /// Get the schema for a specific data source type.
    pub async fn get_data_source_schema(
        &self,
        source: &str,
        type_name: &str,
    ) -> Result<Option<Arc<serde_json::Value>>> {
        let key = self.instance_key(source)?;

        let conns = self.connections.read().await;
        let conn = conns
            .get(&key)
            .context(format!("Provider {} not connected", key))?;

        Ok(conn.get_data_source_schema(type_name))
    }

    /// Stop all running providers.
    pub async fn stop_all(&self) -> Result<()> {
        let mut conns = self.connections.write().await;
        for (key, mut conn) in conns.drain() {
            info!("Stopping provider {}", key);
            if let Err(e) = conn.stop().await {
                tracing::error!("Failed to stop provider {}: {}", key, e);
            }
        }
        Ok(())
    }

    /// Stop a specific provider.
    pub async fn stop_provider(&self, source: &str) -> Result<()> {
        let key = self.instance_key(source)?;

        let mut conns = self.connections.write().await;
        if let Some(mut conn) = conns.remove(&key) {
            conn.stop().await?;
        }
        Ok(())
    }

    /// List currently running providers.
    pub async fn list_running(&self) -> Vec<String> {
        let conns = self.connections.read().await;
        conns.keys().cloned().collect()
    }
}

// ─── On-disk schema cache ────────────────────────────────────────────────────

/// `<version dir>/.oxid-schema-p<protocol>`: a header line naming the cache format, the
/// protocol and the binary's verified hashes (from [`VERIFIED_MARKER`]; the binary is not
/// re-hashed), then the GetProviderSchema response as protobuf.
fn schema_cache_path(binary: &Path, protocol: ProtocolVersion) -> Option<PathBuf> {
    Some(binary.parent()?.join(format!(".oxid-schema-p{}", protocol)))
}

fn schema_cache_header(binary: &Path, protocol: ProtocolVersion) -> Option<String> {
    let marker = std::fs::read_to_string(binary.parent()?.join(VERIFIED_MARKER)).ok()?;
    let hashes: Vec<&str> = marker.split_whitespace().collect();
    if hashes.is_empty() {
        return None;
    }
    // The proto definitions decide which fields survive decode/encode: a cache written by a
    // build with other protos must not be read as complete.
    use sha2::Digest;
    let protos = sha2::Sha256::new()
        .chain_update(include_bytes!("../../proto/tfplugin5.proto"))
        .chain_update(include_bytes!("../../proto/tfplugin6.proto"))
        .finalize();
    Some(format!(
        "oxid-schema-cache {} {} {} p{} {}\n",
        SCHEMA_CACHE_FORMAT,
        env!("CARGO_PKG_VERSION"),
        hex::encode(&protos[..8]),
        protocol,
        hashes.join(",")
    ))
}

/// Any problem (missing, stale, corrupt) is a miss.
fn load_schema_cache(binary: &Path, protocol: ProtocolVersion) -> Option<ProviderSchema> {
    let header = schema_cache_header(binary, protocol)?;
    let path = schema_cache_path(binary, protocol)?;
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

/// Best effort: a failed write only costs the next run a GetProviderSchema call.
fn store_schema_cache(binary: &Path, schema: &ProviderSchema) {
    let protocol = schema.protocol();
    let (Some(header), Some(path)) = (
        schema_cache_header(binary, protocol),
        schema_cache_path(binary, protocol),
    ) else {
        return;
    };
    let write = || -> Result<()> {
        use std::io::Write;
        let dir = path.parent().context("no parent dir")?;
        // Written to a temp file and renamed, so readers never see a partial cache.
        let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
        tmp.write_all(header.as_bytes())?;
        tmp.write_all(&schema.encode())?;
        tmp.persist(&path)?;
        Ok(())
    };
    if let Err(e) = write() {
        warn!("Failed to write schema cache {}: {:#}", path.display(), e);
    }
}
