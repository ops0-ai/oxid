use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use colored::Colorize;
use serde::Deserialize;
use sha2::{Digest, Sha256};

use super::cache::{Target, VerifiedProvider, OXID_FILE_PREFIX};
use super::lockfile::{provider_address, LockFile, LOCK_FILE_NAME};

/// Only this exact env var (set to "1") skips GPG verification of provider checksums.
pub const SKIP_SIGNATURE_ENV: &str = "OXID_INSECURE_SKIP_PROVIDER_SIGNATURE";

/// HashiCorp's release signing key ("HashiCorp Security <security@hashicorp.com>", primary key
/// fingerprint C874 011F 0AB4 0511 0D02 1055 3436 5D94 72D7 468F), which signs every official
/// `hashicorp/*` provider. Fetched 2026-12-15 from https://www.hashicorp.com/.well-known/pgp-key.txt
/// (linked from https://www.hashicorp.com/security); byte-identical to the key
/// registry.terraform.io serves for hashicorp/null, and the same primary key Terraform embeds
/// (`internal/getproviders/public_keys.go`, `HashicorpPublicKey`).
pub const HASHICORP_SIGNING_KEY: &str = include_str!("hashicorp_signing_key.asc");

/// The registry whose `hashicorp/*` providers must be signed with [`HASHICORP_SIGNING_KEY`].
const HASHICORP_REGISTRY: &str = "registry.terraform.io";

/// The one subkey of [`HASHICORP_SIGNING_KEY`] accepted for signatures: its current signing
/// subkey (created 2021-04-21; it expires 2030-03-01, which is enforced). The key also holds an
/// encryption-only
/// subkey (E091 216D ... 2379 BA9A) and a signing subkey that expired 2022-04-20
/// (B36C BA91 ... 7685 B676); neither may sign. Update this with the key when HashiCorp
/// rotates its signing subkey.
pub const HASHICORP_SIGNING_SUBKEY: &str = "374ec75b485913604a831cc7c820c6d5cd27ab87";

/// Line of the cache marker of a package whose SHA256SUMS verified against the pinned
/// HashiCorp key. Official packages cached without it (by earlier versions, which trusted the
/// registry's key) are downloaded and verified again.
pub const PINNED_KEY_MARKER: &str = "signed-by:hashicorp-pinned";

/// Information about a provider resolved from the registry.
#[derive(Debug, Clone)]
pub struct ProviderSource {
    pub namespace: String,
    pub provider_type: String,
    pub version: String,
    pub os: String,
    pub arch: String,
    pub download_url: String,
    pub shasum: String,
    pub filename: String,
    pub protocols: Vec<String>,
    pub shasums_url: String,
    pub shasums_signature_url: String,
    /// ASCII-armored OpenPGP public keys trusted to sign the SHA256SUMS file.
    pub signing_keys: Vec<String>,
}

/// Response from the registry versions API.
#[derive(Debug, Deserialize)]
struct VersionsResponse {
    versions: Vec<VersionEntry>,
}

#[derive(Debug, Deserialize)]
struct VersionEntry {
    version: String,
    protocols: Vec<String>,
    #[allow(dead_code)]
    platforms: Vec<PlatformEntry>,
}

#[derive(Debug, Deserialize)]
#[allow(dead_code)]
struct PlatformEntry {
    os: String,
    arch: String,
}

/// Response from the registry download API.
#[derive(Debug, Deserialize)]
struct DownloadResponse {
    os: String,
    arch: String,
    filename: String,
    download_url: String,
    shasum: String,
    protocols: Vec<String>,
    shasums_url: String,
    shasums_signature_url: String,
    // Missing keys make signature verification fail (unless explicitly skipped).
    #[serde(default)]
    signing_keys: SigningKeys,
}

#[derive(Debug, Default, Deserialize)]
struct SigningKeys {
    #[serde(default)]
    gpg_public_keys: Vec<GpgPublicKey>,
}

#[derive(Debug, Deserialize)]
struct GpgPublicKey {
    ascii_armor: String,
}

/// A registry answered that it does not know the provider (HTTP 404).
#[derive(Debug)]
pub struct ProviderNotKnown(String);

impl std::fmt::Display for ProviderNotKnown {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ProviderNotKnown {}

/// Registry and download requests fail when a connection takes this long to open...
pub const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// ...or when its response headers (counted from the request's start, redirects included),
/// or then the next chunk of its body, take this long (a stalled download). Not a total timeout: providers run to hundreds of MB on slow links.
pub const HTTP_READ_TIMEOUT: Duration = Duration::from_secs(60);
/// ...or, as git's `http.lowSpeedLimit`, when its body averages under 100 bytes/s over a window
/// of at least this long: a server trickling a byte at a time keeps every read under the read
/// timeout. Checked as data arrives, so a window lasts 60–120 s and a transfer fails within
/// 180 s of slowing down (120 s when it trickles from the start).
const HTTP_LOW_SPEED_TIME: Duration = Duration::from_secs(60);
const HTTP_LOW_SPEED_BYTES_PER_SEC: f64 = 100.0;

/// `timeout`; debug builds divide it by `OXID_TEST_HTTP_TIMEOUT_SCALE` (the tests' way to see
/// a stalled transfer fail within seconds). Release builds always return `timeout`.
pub fn scaled_timeout(timeout: Duration) -> Duration {
    #[cfg(debug_assertions)]
    if let Some(n) = std::env::var("OXID_TEST_HTTP_TIMEOUT_SCALE")
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
        .filter(|&n| n > 0)
    {
        return timeout / n;
    }
    timeout
}

/// Caps of [`read_body_capped`]: a JSON document (registry, mirror, cloud API answers)...
pub(crate) const MAX_JSON: usize = 16 << 20;
/// ...a credential or key answer (OAuth tokens, KMS and OpenBao responses)...
pub(crate) const MAX_TOKEN: usize = 1 << 20;
/// ...and a provider archive or a state file, the largest oxid reads whole.
pub(crate) const MAX_LARGE: usize = 2 << 30;

/// The body of `resp`, refused once it passes `cap` bytes (at once when its Content-Length
/// says so): a hostile or broken server cannot exhaust memory. Fails when the transfer stalls
/// (see [`HTTP_LOW_SPEED_TIME`]).
pub(crate) async fn read_body_capped(mut resp: reqwest::Response, cap: usize) -> Result<Vec<u8>> {
    let too_large = || anyhow!("the response is larger than {} MiB", cap >> 20);
    let length = resp.content_length();
    if length.is_some_and(|l| l > cap as u64) {
        return Err(too_large());
    }
    let mut body = Vec::new();
    let (mut since, mut got) = (std::time::Instant::now(), 0);
    let window = scaled_timeout(HTTP_LOW_SPEED_TIME).as_secs_f64();
    while let Some(chunk) = resp.chunk().await.map_err(|e| e.without_url())? {
        if body.len().saturating_add(chunk.len()) > cap {
            return Err(too_large());
        }
        got += chunk.len();
        body.extend_from_slice(&chunk);
        let secs = since.elapsed().as_secs_f64();
        // A body that just completed is not refused for its last window.
        // shortcut: only with a Content-Length; a chunked answer ending slowly is refused.
        if secs >= window && length != Some(body.len() as u64) {
            if (got as f64) < secs * HTTP_LOW_SPEED_BYTES_PER_SEC {
                bail!("the transfer is too slow: {got} bytes in {secs:.0}s, under 100 bytes/s");
            }
            (since, got) = (std::time::Instant::now(), 0);
        }
    }
    Ok(body)
}

/// [`read_body_capped`] as text (invalid UTF-8 replaced, as reqwest's `text()`).
pub(crate) async fn read_text_capped(resp: reqwest::Response, cap: usize) -> Result<String> {
    let body = read_body_capped(resp, cap).await?;
    Ok(String::from_utf8(body).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into()))
}

/// [`read_body_capped`] as JSON; a parse error names only where it is (it may hold a secret).
pub(crate) async fn read_json_capped(
    resp: reqwest::Response,
    cap: usize,
) -> Result<serde_json::Value> {
    let body = read_body_capped(resp, cap).await?;
    serde_json::from_slice(&body)
        .map_err(|e| crate::state::models::json_error("the response is not JSON", &e))
}

/// A registry host as oxid compares and records it: lowercase, without a trailing dot or the
/// default port (`registry.terraform.io.:443` is `registry.terraform.io`), so no spelling of
/// the public registry escapes the pinned HashiCorp key.
pub fn normalize_host(host: &str) -> String {
    let host = host.to_ascii_lowercase();
    let host = host.strip_suffix(":443").unwrap_or(&host);
    host.trim_end_matches('.').to_string()
}

/// Whether [`SKIP_SIGNATURE_ENV`] asks to skip signature checks; refused in CI and in agent
/// mode, where no one is there to have chosen it.
pub(crate) fn skip_signature() -> Result<bool> {
    if std::env::var(SKIP_SIGNATURE_ENV).as_deref() != Ok("1") {
        return Ok(false);
    }
    // Agent mode's policy table refusal (`approval_required`), as the others.
    crate::agent::mode::refuse_in_agent_mode(&format!("{SKIP_SIGNATURE_ENV}=1"))?;
    let ci = crate::provenance::current().provenance.ci_system.is_some()
        || std::env::var("CI").is_ok_and(|v| !v.is_empty() && v != "false");
    if ci {
        bail!(
            "{SKIP_SIGNATURE_ENV}=1 is refused in CI: provider signatures are always checked \
             there. Unset it, or install the provider from a local directory \
             (`oxid init -plugin-dir`)."
        );
    }
    Ok(true)
}

/// Debug builds only: the provider installer tests' local servers, over `http://`
/// (`OXID_TEST_FAULT=allow-local:providers`). Release builds never allow them.
pub(crate) fn allow_local() -> bool {
    crate::executor::test_fault("allow-local", "providers")
}

/// The OpenTofu/Terraform provider registry client.
/// Discovers and downloads provider binaries from registry.opentofu.org
/// or registry.terraform.io.
pub struct RegistryClient {
    http: reqwest::Client,
    /// The registry host (`host[:port]`): lock file addresses, and whose token is sent.
    host: String,
    /// An API base given explicitly (`<base>/v1/providers/`); `None`: the host's
    /// `providers.v1` service, from service discovery.
    base_url: Option<String>,
    lock_file: PathBuf,
    /// `oxid init -upgrade`: ignore the lock file's version pins (hashes still checked).
    upgrade: bool,
    /// `oxid init -lockfile=readonly`.
    readonly: bool,
}

impl Default for RegistryClient {
    fn default() -> Self {
        Self::with_base_url("https://registry.terraform.io")
    }
}

impl RegistryClient {
    pub fn new() -> Self {
        Self::default()
    }

    /// A client for the registry API at `<base_url>/v1/providers/`, without service discovery.
    pub fn with_base_url(base_url: &str) -> Self {
        let base_url = base_url.trim_end_matches('/').to_string();
        Self {
            http: reqwest::Client::builder()
                .connect_timeout(scaled_timeout(HTTP_CONNECT_TIMEOUT))
                .read_timeout(scaled_timeout(HTTP_READ_TIMEOUT))
                // An https request is never redirected to plain http: the registry's answers
                // carry the signing keys of non-HashiCorp providers.
                .redirect(reqwest::redirect::Policy::custom(|a| {
                    let downgrade = a.url().scheme() != "https"
                        && a.previous().iter().any(|u| u.scheme() == "https");
                    if a.previous().len() >= 10 {
                        a.error("too many redirects")
                    } else if downgrade {
                        a.error("redirect from https to a URL that is not https")
                    } else {
                        a.follow()
                    }
                }))
                .build()
                .expect("an HTTP client with timeouts only builds"),
            host: base_url
                .split_once("://")
                .map_or(base_url.as_str(), |(_, rest)| rest)
                .to_string(),
            base_url: Some(base_url),
            lock_file: PathBuf::from(LOCK_FILE_NAME),
            upgrade: false,
            readonly: false,
        }
    }

    /// A client for the registry at `host` (found through its service discovery) that shares
    /// this one's lock file and modes.
    pub fn for_host(&self, host: &str) -> Self {
        Self {
            http: self.http.clone(),
            host: normalize_host(host),
            base_url: None,
            lock_file: self.lock_file.clone(),
            upgrade: self.upgrade,
            readonly: self.readonly,
        }
    }

    /// `oxid init -lockfile=readonly`: no provider is added to the lock file or moved to
    /// another version, and nothing else is saved into it.
    pub fn with_readonly_lock(mut self, readonly: bool) -> Self {
        self.readonly = readonly;
        self
    }

    /// The `providers.v1` API base, ending in `/`.
    async fn api(&self) -> Result<String> {
        match &self.base_url {
            Some(base) => Ok(format!("{base}/v1/providers/")),
            None => Ok(crate::svchost::discover(
                &self.http,
                &self.host,
                "providers.v1",
                allow_local(),
            )
            .await
            .with_context(|| format!("discovering the provider registry at {}", self.host))?
            .to_string()),
        }
    }

    /// A GET of the registry API at `url`, with the registry host's token only when `url` is
    /// on that very host and port (security requirement 4: an absolute `providers.v1` on
    /// another host gets none), and never over plain http.
    fn api_get(&self, url: &str) -> reqwest::RequestBuilder {
        let req = self.http.get(url);
        let Ok(parsed) = reqwest::Url::parse(url) else {
            return req;
        };
        let secure = parsed.scheme() == "https" || allow_local();
        let api_host = crate::svchost::host_port(&parsed);
        if !api_host.eq_ignore_ascii_case(&self.host) {
            tracing::debug!(
                "Not sending the token of {} to the provider API on {api_host}",
                self.host
            );
            return req;
        }
        match secure {
            true => crate::svchost::with_token(req, &self.host),
            false => req,
        }
    }

    /// GET `url` (a network mirror's index or version document) with the token of its host;
    /// `None` when it answers 404. Stalls fail as downloads do.
    pub(crate) async fn get_mirror_doc(&self, url: &reqwest::Url) -> Result<Option<Vec<u8>>> {
        let shown = crate::state::error::redact_url(url.as_str());
        let req =
            crate::svchost::with_token(self.http.get(url.clone()), &crate::svchost::host_port(url));
        let resp = crate::svchost::send_retrying(req)
            .await
            .map_err(|e| e.without_url())
            .with_context(|| format!("Failed to query the provider mirror at {shown}"))?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let resp = resp
            .error_for_status()
            .map_err(|e| e.without_url())
            .with_context(|| format!("The provider mirror at {shown} failed"))?;
        // An index or version document is small.
        read_body_capped(resp, MAX_JSON)
            .await
            .map(Some)
            .with_context(|| format!("Failed to read {shown}"))
    }

    /// Allow versions other than the locked ones (`oxid init -upgrade`).
    pub fn with_upgrade(mut self, upgrade: bool) -> Self {
        self.upgrade = upgrade;
        self
    }

    /// Use a lock file other than `./.terraform.lock.hcl`.
    pub fn with_lock_file(mut self, path: PathBuf) -> Self {
        self.lock_file = path;
        self
    }

    /// Whether `namespace` providers from this registry must be signed with the pinned
    /// [`HASHICORP_SIGNING_KEY`]: `hashicorp/*` from registry.terraform.io.
    pub fn pins_hashicorp_key(&self, namespace: &str) -> bool {
        normalize_host(&self.host) == HASHICORP_REGISTRY
            && namespace.eq_ignore_ascii_case("hashicorp")
    }

    /// Registry hostname used in lock file addresses (e.g. `registry.terraform.io`).
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Parse a provider source string like "hashicorp/aws" or "registry.terraform.io/hashicorp/aws".
    pub fn parse_source(source: &str) -> Result<(String, String)> {
        let parts: Vec<&str> = source.split('/').collect();
        let (namespace, provider_type) = match parts.len() {
            2 => (parts[0], parts[1]),
            3 => (parts[1], parts[2]),
            _ => bail!("Invalid provider source '{}'. Expected format: namespace/type or hostname/namespace/type", source),
        };
        // Both become URL and cache path components: Terraform's name rules, no `..`.
        let valid = |n: &str| {
            n.starts_with(|c: char| c.is_ascii_alphanumeric())
                && n.chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        };
        if !valid(namespace) || !valid(provider_type) {
            bail!(
                "Invalid provider source '{}': bad namespace or type",
                source
            );
        }
        Ok((namespace.to_string(), provider_type.to_string()))
    }

    /// [`Self::list_versions`], but nothing for a provider the registry does not know (as
    /// OpenTofu's MultiSource treats it when other sources have it).
    pub async fn list_versions_if_known(
        &self,
        namespace: &str,
        provider_type: &str,
    ) -> Result<Vec<(String, Vec<String>)>> {
        match self.list_versions(namespace, provider_type).await {
            Err(e) if e.downcast_ref::<ProviderNotKnown>().is_some() => Ok(Vec::new()),
            r => r,
        }
    }

    /// List available versions for a provider.
    pub async fn list_versions(
        &self,
        namespace: &str,
        provider_type: &str,
    ) -> Result<Vec<(String, Vec<String>)>> {
        let url = format!(
            "{}{}/{}/versions",
            self.api().await?,
            namespace,
            provider_type
        );

        let response = crate::svchost::send_retrying(self.api_get(&url))
            .await
            .map_err(|e| e.without_url())
            .with_context(|| format!("Failed to query provider registry at {url}"))?;

        let status = response.status();
        if !status.is_success() {
            if status == reqwest::StatusCode::NOT_FOUND {
                return Err(ProviderNotKnown(format!(
                    "Provider '{}/{}' not found in registry. Did you mean a non-hashicorp provider?\n  - Check the source in required_providers (e.g. source = \"gavinbunney/kubectl\" or source = \"cloudflare/cloudflare\")\n  - Verify the namespace at https://registry.terraform.io",
                    namespace, provider_type
                ))
                .into());
            }
            bail!(
                "Registry returned HTTP {} for provider '{}/{}'",
                status,
                namespace,
                provider_type
            );
        }

        let resp: VersionsResponse = read_body_capped(response, MAX_JSON)
            .await
            .and_then(|b| Ok(serde_json::from_slice(&b)?))
            .with_context(|| format!("Failed to read the registry response from {url}"))?;

        // Versions become cache directory names: drop anything that could escape the cache dir.
        Ok(resp
            .versions
            .into_iter()
            .filter(|v| is_safe_version(&v.version))
            .map(|v| (v.version, v.protocols))
            .collect())
    }

    /// Resolve the best version matching a constraint.
    /// Supports: exact ("1.2.3"), prefix ("~> 1.2"), >= (">= 1.0").
    pub async fn resolve_version(
        &self,
        namespace: &str,
        provider_type: &str,
        constraint: &str,
    ) -> Result<String> {
        let versions: Vec<String> = self
            .list_versions(namespace, provider_type)
            .await?
            .into_iter()
            .map(|(v, _)| v)
            .collect();

        if versions.is_empty() {
            bail!(
                "No versions found for provider {}/{}",
                namespace,
                provider_type
            );
        }

        let lock = LockFile::load(&self.lock_file)?;
        let address = provider_address(self.host(), namespace, provider_type);
        let locked = lock
            .providers
            .get(&address)
            .map(|p| p.version.as_str())
            .filter(|_| !self.upgrade);
        select_version(&versions, constraint, locked)
            .with_context(|| format!("Provider {}/{}", namespace, provider_type))
    }
}

/// The version an exact constraint (`1.2.3` or `= 1.2.3`) names; `None` for other operators.
pub fn exact_version(constraint: &str) -> Option<&str> {
    let c = constraint.trim();
    if c.starts_with(['~', '>', '<', '!']) || c.contains(',') {
        return None;
    }
    let v = c.strip_prefix('=').map_or(c, str::trim);
    // go-version reads `v1.2.3` as 1.2.3.
    Some(v.strip_prefix('v').unwrap_or(v))
}

/// Pick the version to install from the registry's `versions` for `constraint`.
/// If `locked` (the lock file's version) is given it must satisfy the constraint, as in
/// Terraform: changing the selected version needs `oxid init -upgrade` (which passes `None`).
/// Otherwise the newest match is chosen. Pre-release versions are chosen only when the
/// constraint is exactly that version.
pub fn select_version(
    versions: &[String],
    constraint: &str,
    locked: Option<&str>,
) -> Result<String> {
    let constraint = constraint.trim();
    let parse = |v: &str| -> Vec<u64> { v.split('.').filter_map(|p| p.parse().ok()).collect() };
    // A release with a part that is no number (`x2.0`) names no version: never let the parts
    // left over match another (a floating tag `0`).
    let release = |v: &str| !v.contains(['-', '+']);
    let invalid = |v: &str| release(v) && parse(v).len() != v.split('.').count();

    let matching: Vec<&str> = if let Some(exact) = exact_version(constraint) {
        // `6.9` names 6.9.0, as go-version compares them; pre-releases only by their text.
        if invalid(exact) {
            bail!("Invalid version constraint '{}'", constraint);
        }
        versions
            .iter()
            .map(String::as_str)
            .filter(|v| {
                *v == exact
                    || (release(v)
                        && release(exact)
                        && compare_version_tuples(&parse(v), &parse(exact))
                            == std::cmp::Ordering::Equal)
            })
            .collect()
    } else {
        // Comma-separated parts must all hold: ">= 5.0, < 6.0".
        let mut parts = Vec::new();
        for part in constraint.split(',').map(str::trim) {
            let op = ["~>", ">=", "<=", "!=", ">", "<", "="]
                .into_iter()
                .find(|op| part.starts_with(op))
                .unwrap_or("=");
            let text = part.trim_start_matches(op).trim();
            let text = text.strip_prefix('v').unwrap_or(text);
            let want = parse(text);
            if want.is_empty() || invalid(text) {
                bail!("Invalid version constraint '{}'", constraint);
            }
            parts.push((op, want));
        }
        versions
            .iter()
            .map(String::as_str)
            // Pre-releases (`4.0.0-beta1`) only match a constraint naming them exactly, as in
            // Terraform.
            .filter(|v| !v.split('+').next().unwrap_or(v).contains('-'))
            .filter(|v| {
                let have = parse(v);
                parts.iter().all(|(op, want)| {
                    let cmp = compare_version_tuples(&have, want);
                    match *op {
                        // ~> 1.2 means >= 1.2, < 2.0: all but the last part fixed
                        "~>" => {
                            cmp != std::cmp::Ordering::Less
                                && have.len() >= want.len()
                                && have[..want.len() - 1] == want[..want.len() - 1]
                        }
                        ">=" => cmp != std::cmp::Ordering::Less,
                        "<=" => cmp != std::cmp::Ordering::Greater,
                        ">" => cmp == std::cmp::Ordering::Greater,
                        "<" => cmp == std::cmp::Ordering::Less,
                        "!=" => cmp != std::cmp::Ordering::Equal,
                        _ => cmp == std::cmp::Ordering::Equal,
                    }
                })
            })
            .collect()
    };

    if let Some(l) = locked {
        if matching.contains(&l) {
            return Ok(l.to_string());
        }
        bail!(
            "the locked version {} is not available or does not match the version constraint \"{}\"; \
             run `oxid init -upgrade` to select a new version",
            l,
            constraint
        );
    }
    // Among equal versions the longest spelling wins: a registry that lists a moving major tag
    // `2` beside `2.0.0` must give `2.0.0`, as OpenTofu (which downloads the padded version).
    let newest = matching.into_iter().max_by(|a, b| {
        compare_versions(a, b).then_with(|| a.split('.').count().cmp(&b.split('.').count()))
    });
    if let Some(exact) = exact_version(constraint) {
        return match newest {
            Some(v) => Ok(v.to_string()),
            None => bail!("Version {} not found", exact),
        };
    }
    newest
        .map(String::from)
        .ok_or_else(|| anyhow::anyhow!("No version matches constraint '{}'", constraint))
}

impl RegistryClient {
    /// Get the download URL and metadata for a specific provider version.
    pub async fn get_download_info(
        &self,
        namespace: &str,
        provider_type: &str,
        version: &str,
    ) -> Result<ProviderSource> {
        let (os, arch) = detect_platform();

        let url = format!(
            "{}{}/{}/{}/download/{}/{}",
            self.api().await?,
            namespace,
            provider_type,
            version,
            os,
            arch
        );

        let response = crate::svchost::send_retrying(self.api_get(&url))
            .await
            .map_err(|e| e.without_url())
            .with_context(|| format!("Failed to query download URL at {url}"))?;

        let status = response.status();
        if !status.is_success() {
            if status == reqwest::StatusCode::NOT_FOUND {
                bail!(
                    "No download available for '{}/{}@{}' on {}/{}",
                    namespace,
                    provider_type,
                    version,
                    os,
                    arch
                );
            }
            bail!(
                "Registry returned HTTP {} for download of '{}/{}@{}'",
                status,
                namespace,
                provider_type,
                version
            );
        }

        let resp: DownloadResponse = read_body_capped(response, MAX_JSON)
            .await
            .and_then(|b| Ok(serde_json::from_slice(&b)?))
            .with_context(|| format!("Failed to read the download response from {url}"))?;
        // As OpenTofu: the URLs may be relative to the request's.
        let base = reqwest::Url::parse(&url)?;
        let resolve = |u: &str| -> Result<String> {
            Ok(base
                .join(u)
                .with_context(|| format!("the registry gave an invalid URL {u:?}"))?
                .to_string())
        };

        Ok(ProviderSource {
            namespace: namespace.to_string(),
            provider_type: provider_type.to_string(),
            version: version.to_string(),
            os: resp.os,
            arch: resp.arch,
            download_url: resolve(&resp.download_url)?,
            shasum: resp.shasum,
            filename: resp.filename,
            protocols: resp.protocols,
            shasums_url: resolve(&resp.shasums_url)?,
            shasums_signature_url: resolve(&resp.shasums_signature_url)?,
            signing_keys: resp
                .signing_keys
                .gpg_public_keys
                .into_iter()
                .map(|k| k.ascii_armor)
                .collect(),
        })
    }

    /// GET `url` (a download: no credentials), failing on a stall, a non-2xx answer or a
    /// body over `cap` bytes.
    pub(crate) async fn fetch(&self, url: &str, what: &str, cap: usize) -> Result<Vec<u8>> {
        // Without the query: a mirror's download URL may be pre-signed.
        let shown = crate::state::error::redact_url(url);
        // A plain http download could be swapped on the way (checksums of mirror packages are
        // the mirror's own).
        // Debug builds: the installer tests' loopback servers too.
        let loopback = cfg!(debug_assertions)
            && reqwest::Url::parse(url)
                .is_ok_and(|u| matches!(u.host_str(), Some("127.0.0.1" | "localhost" | "[::1]")));
        if !url.starts_with("https://") && !allow_local() && !loopback {
            bail!("Refusing to download {what} from {shown}: only https URLs are allowed");
        }
        let resp = crate::svchost::send_retrying(self.http.get(url))
            .await
            .and_then(|r| r.error_for_status())
            .map_err(|e| e.without_url())
            .with_context(|| format!("Failed to download {what} from {shown}"))?;
        read_body_capped(resp, cap)
            .await
            .with_context(|| format!("Failed to read {what} from {shown}"))
    }

    /// Download a provider binary to the specified directory.
    /// Returns the path to the extracted provider binary.
    pub async fn download_provider(
        &self,
        source: &ProviderSource,
        dest_dir: &Path,
    ) -> Result<VerifiedProvider> {
        self.download_provider_to(source, &Target::local(dest_dir))
            .await
    }

    /// Download, verify and install a provider package into `target`.
    pub async fn download_provider_to(
        &self,
        source: &ProviderSource,
        target: &Target,
    ) -> Result<VerifiedProvider> {
        let label = format!(
            "{}/{} v{}",
            source.namespace, source.provider_type, source.version
        );
        if !is_safe_version(&source.version) {
            bail!("Refusing provider {}: invalid version string", label);
        }
        // The archive must be the one asked for: a registry could otherwise serve another
        // (genuinely signed) version or platform under this one's name.
        let (os, arch) = detect_platform();
        let expected = format!(
            "terraform-provider-{}_{}_{os}_{arch}.zip",
            source.provider_type, source.version
        );
        // Case-insensitive: Terraform lowercases provider names (`hashicorp/AWS` is `aws`).
        if !source.filename.eq_ignore_ascii_case(&expected)
            || source.os != os
            || source.arch != arch
        {
            bail!(
                "Refusing provider {}: the registry offered {} ({}/{}), expected {}",
                label,
                source.filename,
                source.os,
                source.arch,
                expected
            );
        }

        // Everything is verified in memory before a single byte touches the cache.
        let zip_bytes = self
            .fetch(&source.download_url, "provider archive", MAX_LARGE)
            .await?;
        let sums_bytes = self
            .fetch(&source.shasums_url, "SHA256SUMS", MAX_JSON)
            .await?;

        let skip_signature = skip_signature()?;
        let official = self.pins_hashicorp_key(&source.namespace);
        if skip_signature {
            eprintln!(
                "{}",
                format!(
                    "WARNING: {}=1 is set. The GPG signature of {} is NOT being verified; \
                     a compromised registry or mirror could serve you a malicious provider.",
                    SKIP_SIGNATURE_ENV, label
                )
                .red()
                .bold()
            );
        } else {
            let sig_bytes = self
                .fetch(
                    &source.shasums_signature_url,
                    "SHA256SUMS signature",
                    MAX_TOKEN,
                )
                .await?;
            // Official providers: HashiCorp's key built into oxid, never one the registry
            // sends (a compromised registry would send its own). Others: the registry's keys.
            let verified = match official {
                true => verify_hashicorp_signature(&sums_bytes, &sig_bytes).with_context(|| {
                    format!(
                        "Refusing provider {}: SHA256SUMS is not signed by HashiCorp's release key",
                        label
                    )
                }),
                false => {
                    eprintln!(
                        "{}",
                        format!(
                            "Note: {} is signed by a key its registry ({}) supplies; only \
                             hashicorp/* providers from {} are checked against a key built \
                             into oxid.",
                            label,
                            self.host(),
                            HASHICORP_REGISTRY
                        )
                        .yellow()
                    );
                    verify_detached_signature(&sums_bytes, &sig_bytes, &source.signing_keys)
                        .with_context(|| {
                            format!("Refusing provider {}: bad SHA256SUMS signature", label)
                        })
                }
            };
            verified?;
        }

        let sums_text = std::str::from_utf8(&sums_bytes).context("SHA256SUMS is not UTF-8")?;
        let sums = parse_sha256sums(sums_text)?;
        let digest = verify_archive_checksum(&zip_bytes, &source.shasum, &sums, &source.filename)
            .with_context(|| format!("Refusing provider {}", label))?;
        // h1: lets lock files written by `terraform providers lock` (mirror installs) match too.
        let own_hashes = vec![format!("zh:{}", digest), h1_hash(&zip_bytes)?];

        let address = provider_address(self.host(), &source.namespace, &source.provider_type);
        self.check_lock(
            &LockFile::load(&self.lock_file)?,
            &address,
            &source.version,
            &own_hashes,
        )?;

        // Extract into a fresh sibling directory, then swap it in: another oxid process never
        // sees a half-written package, and no stale marker or binary survives (the package is
        // re-verified by hashing everything in its directory).
        let staging = super::cache::staging(target)?;
        let staged_binary = extract_provider_archive(&zip_bytes, staging.path())?;
        let pinned = (official && !skip_signature).then_some(PINNED_KEY_MARKER);
        let marker_lines: Vec<&str> = own_hashes
            .iter()
            .map(String::as_str)
            .chain(pinned)
            .collect();
        super::cache::put_package(
            staging,
            target,
            &own_hashes[1],
            &format!("{}\n", marker_lines.join("\n")),
        )?;
        let binary_path =
            (target.dir).join(staged_binary.file_name().context("binary has no name")?);

        // Lock every hash in the signed SHA256SUMS (all platforms), exactly as `terraform init`.
        // Unsigned SHA256SUMS must not vouch for other platforms: then lock only our own hashes.
        let all_platforms = sums
            .values()
            .filter(|_| !skip_signature)
            .map(|hash| format!("zh:{}", hash));

        // Providers download concurrently: the read-modify-write is serialized.
        super::lockfile::update(&self.lock_file, self.readonly, |lock| {
            self.check_lock(lock, &address, &source.version, &own_hashes)?;
            lock.record(
                &address,
                &source.version,
                all_platforms.chain(own_hashes.iter().cloned()),
            );
            Ok(())
        })?;

        Ok(VerifiedProvider {
            binary: binary_path,
            h1: own_hashes[1].clone(),
            cached: false,
            local: false,
            meta: target.meta.clone(),
            cached_binary: None,
        })
    }

    /// The lock file must agree with this package, except that `-upgrade` may move the version.
    fn check_lock(
        &self,
        lock: &LockFile,
        address: &str,
        version: &str,
        hashes: &[String],
    ) -> Result<()> {
        let upgrading = self.upgrade
            && lock
                .providers
                .get(address)
                .is_some_and(|l| l.version != version);
        if upgrading {
            return Ok(());
        }
        lock.verify(address, version, hashes)
    }
}

/// Version strings (config, lock file, registry) are used as directory names: allow only
/// semver characters.
pub fn is_safe_version(v: &str) -> bool {
    !v.is_empty()
        && !v.starts_with('.')
        && v.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '+'))
}

/// Lowercase hex SHA-256 of `bytes`.
pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Terraform's `h1:` hash of a provider zip (Go `dirhash.HashZip`): SHA-256 over the sorted
/// lines `"<hex sha256 of entry>  <entry name>\n"`, base64-encoded.
pub fn h1_hash(archive: &[u8]) -> Result<String> {
    let mut zip = zip::ZipArchive::new(std::io::Cursor::new(archive))
        .context("Provider archive is not a valid zip")?;
    let mut files = Vec::with_capacity(zip.len());
    for i in 0..zip.len() {
        let mut entry = zip.by_index(i)?;
        let name = entry.name()?.to_string();
        let mut hasher = Sha256::new();
        std::io::copy(&mut entry, &mut hasher)
            .with_context(|| format!("Failed to read {}", name))?;
        files.push((name, hex::encode(hasher.finalize())));
    }
    h1_of_files(files)
}

/// Terraform's `h1:` hash of an extracted package directory (Go `dirhash.HashDir`), ignoring
/// oxid's own `.oxid*` files. Equals [`h1_hash`] of the zip it was extracted from, so a cached
/// package can be checked against the lock file. Anything but regular files fails.
pub fn package_h1(dir: &Path) -> Result<String> {
    package_h1_via(dir, None)
}

/// [`package_h1`], reading the file named `via.0` from `via.1` instead (a private link of it).
pub fn package_h1_via(dir: &Path, via: Option<(&str, &Path)>) -> Result<String> {
    let mut files = Vec::new();
    for entry in
        std::fs::read_dir(dir).with_context(|| format!("Failed to read {}", dir.display()))?
    {
        let entry = entry?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|n| anyhow::anyhow!("non-UTF-8 file name {:?} in {}", n, dir.display()))?;
        if name.starts_with(OXID_FILE_PREFIX) {
            continue;
        }
        // file_type() does not follow symlinks: a link could point anywhere.
        if !entry.file_type()?.is_file() {
            bail!("{} is not a regular file", entry.path().display());
        }
        let read = match via {
            Some((n, path)) if n == name => path.to_path_buf(),
            _ => entry.path(),
        };
        files.push((name, sha256_file(&read)?));
    }
    h1_of_files(files)
}

/// Oxid's `h1:` hash of a whole directory tree (an installed module package): as
/// [`package_h1`] (Go's `dirhash.HashDir` for a tree of regular files) over every file below
/// `dir` by its `/`-separated relative path. A symlink is hashed as its target path, under its
/// name plus a NUL (which no file name holds), since `dirhash` has no symlinks. Anything else
/// fails.
pub fn tree_h1(dir: &Path) -> Result<String> {
    fn walk(dir: &Path, prefix: &str, files: &mut Vec<(String, String)>) -> Result<()> {
        for entry in
            std::fs::read_dir(dir).with_context(|| format!("Failed to read {}", dir.display()))?
        {
            let entry = entry?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|n| anyhow::anyhow!("non-UTF-8 file name {:?} in {}", n, dir.display()))?;
            let rel = format!("{prefix}{name}");
            // file_type() does not follow symlinks.
            let kind = entry.file_type()?;
            if kind.is_symlink() {
                let target = std::fs::read_link(entry.path())?;
                let target = target
                    .to_str()
                    .with_context(|| format!("non-UTF-8 symlink target in {rel}"))?;
                files.push((format!("{rel}\0"), sha256_hex(target.as_bytes())));
            } else if kind.is_dir() {
                walk(&entry.path(), &format!("{rel}/"), files)?;
            } else if kind.is_file() {
                files.push((rel, sha256_file(&entry.path())?));
            } else {
                bail!("{} is not a regular file", entry.path().display());
            }
        }
        Ok(())
    }
    let mut files = Vec::new();
    walk(dir, "", &mut files)?;
    h1_of_files(files)
}

fn h1_of_files(mut files: Vec<(String, String)>) -> Result<String> {
    use base64::Engine;

    files.sort();
    let mut summary = Sha256::new();
    for (name, hash) in &files {
        if name.contains('\n') {
            bail!("package file name contains a newline");
        }
        summary.update(format!("{}  {}\n", hash, name));
    }
    Ok(format!(
        "h1:{}",
        base64::engine::general_purpose::STANDARD.encode(summary.finalize())
    ))
}

/// Streaming SHA-256 of a file (provider binaries are hundreds of MB).
fn sha256_file(path: &Path) -> Result<String> {
    use std::io::Read;

    let mut file =
        std::fs::File::open(path).with_context(|| format!("Failed to open {}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = file
            .read(&mut buf)
            .with_context(|| format!("Failed to read {}", path.display()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex::encode(hasher.finalize()))
}

/// Parse a `SHA256SUMS` file (`<hex>  <filename>` per line) into filename -> lowercase hex.
pub fn parse_sha256sums(text: &str) -> Result<HashMap<String, String>> {
    let mut sums = HashMap::new();
    for (i, line) in text.lines().enumerate() {
        let line = line.trim_end();
        if line.is_empty() {
            continue;
        }
        let (hash, name) = line
            .split_once(char::is_whitespace)
            .with_context(|| format!("SHA256SUMS line {} is malformed", i + 1))?;
        // `sha256sum` marks binary mode with a leading '*'.
        let name = name.trim_start().trim_start_matches('*');
        if hash.len() != 64 || !hash.chars().all(|c| c.is_ascii_hexdigit()) || name.is_empty() {
            bail!("SHA256SUMS line {} is malformed", i + 1);
        }
        sums.insert(name.to_string(), hash.to_ascii_lowercase());
    }
    Ok(sums)
}

/// Check the archive against both the registry's `shasum` and its `SHA256SUMS` entry.
/// Returns the verified lowercase hex digest.
pub fn verify_archive_checksum(
    archive: &[u8],
    registry_shasum: &str,
    sums: &HashMap<String, String>,
    filename: &str,
) -> Result<String> {
    let actual = sha256_hex(archive);
    if !actual.eq_ignore_ascii_case(registry_shasum.trim()) {
        bail!(
            "checksum mismatch: registry says {}, downloaded archive is {}",
            registry_shasum,
            actual
        );
    }
    let listed = sums
        .get(filename)
        .with_context(|| format!("{} is not listed in SHA256SUMS", filename))?;
    if *listed != actual {
        bail!(
            "checksum mismatch: SHA256SUMS says {}, downloaded archive is {}",
            listed,
            actual
        );
    }
    Ok(actual)
}

/// Verify a detached signature over `data` made by HashiCorp's current signing subkey
/// ([`HASHICORP_SIGNING_SUBKEY`] of [`HASHICORP_SIGNING_KEY`]), bound to its primary key.
pub fn verify_hashicorp_signature(data: &[u8], signature: &[u8]) -> Result<()> {
    use pgp::composed::{Deserializable, SignedPublicKey};
    use pgp::types::KeyDetails;
    let (key, _) = SignedPublicKey::from_string(HASHICORP_SIGNING_KEY)
        .context("the built-in HashiCorp key does not parse")?;
    let sig = parse_detached_signature(signature)?;
    let sub = key
        .public_subkeys
        .iter()
        .find(|s| hex::encode(s.key.fingerprint().as_bytes()) == HASHICORP_SIGNING_SUBKEY)
        .context("the built-in HashiCorp key lacks its signing subkey")?;
    sub.verify_bindings(&key.primary_key)
        .context("HashiCorp's signing subkey is not bound to its key")?;
    may_sign(sub).context("HashiCorp's signing subkey")?;
    sig.verify(&sub.key, data)
        .context("signature is not made by HashiCorp's signing subkey")?;
    Ok(())
}

/// Whether the subkey `sub` (its binding verified) may sign today: its newest binding flags it
/// for signing, has not expired, and no revocation was made for it.
fn may_sign(sub: &pgp::composed::SignedPublicSubKey) -> Result<()> {
    use pgp::packet::SignatureType;
    use pgp::types::KeyDetails;
    let of = |t| sub.signatures.iter().filter(move |s| s.typ() == Some(t));
    if of(SignatureType::SubkeyRevocation).next().is_some() {
        bail!("the key is revoked");
    }
    let binding = of(SignatureType::SubkeyBinding)
        .max_by_key(|s| s.created().map(|t| t.as_secs()))
        .context("the key has no binding signature")?;
    if !binding.key_flags().sign() {
        bail!("the key is not for signing");
    }
    // Zero is no expiry.
    if let Some(valid) = binding.key_expiration_time().filter(|d| d.as_secs() > 0) {
        let expires = u64::from(sub.key.created_at().as_secs()) + u64::from(valid.as_secs());
        let now = pgp::types::Timestamp::now().as_secs();
        if expires <= u64::from(now) {
            bail!("the key expired");
        }
    }
    Ok(())
}

fn parse_detached_signature(signature: &[u8]) -> Result<pgp::composed::DetachedSignature> {
    use pgp::composed::{Deserializable, DetachedSignature};
    if signature.starts_with(b"-----BEGIN") {
        DetachedSignature::from_armor_single(signature)
            .map(|(s, _)| s)
            .context("Failed to parse armored signature")
    } else {
        DetachedSignature::from_bytes(signature).context("Failed to parse signature")
    }
}

/// Whether a package marker (`.oxid-verified` next to `binary`) records verification against
/// the pinned HashiCorp key.
pub fn verified_with_pinned_key(binary: &Path) -> bool {
    binary
        .parent()
        .is_some_and(|d| super::cache::marker_has(d, PINNED_KEY_MARKER))
}

/// Verify a detached OpenPGP signature (binary or armored) over `data` against any of the
/// ASCII-armored public keys (primary key or a properly bound subkey).
pub fn verify_detached_signature(
    data: &[u8],
    signature: &[u8],
    armored_keys: &[String],
) -> Result<()> {
    use pgp::composed::{Deserializable, SignedPublicKey};

    if armored_keys.is_empty() {
        bail!("registry returned no signing keys");
    }
    let sig = parse_detached_signature(signature)?;

    for armor in armored_keys {
        // An unparsable key is skipped; verification still fails closed if none match.
        let Ok((key, _)) = SignedPublicKey::from_string(armor) else {
            continue;
        };
        // shortcut: a revoked primary key is refused, its expiry is not read (the self
        // signatures of its user ids would have to be weighed); subkeys are checked fully.
        if !key.details.revocation_signatures.is_empty() {
            continue;
        }
        if sig.verify(&key.primary_key, data).is_ok() {
            return Ok(());
        }
        for sub in &key.public_subkeys {
            if sub.verify_bindings(&key.primary_key).is_ok()
                && may_sign(sub).is_ok()
                && sig.verify(&sub.key, data).is_ok()
            {
                return Ok(());
            }
        }
    }
    bail!("signature does not verify against any registry signing key")
}

/// Extract a provider package (an in-memory zip) into `dest_dir` and return the binary's path.
/// Every entry is extracted so the directory hashes to the zip's `h1:` ([`package_h1`]). Only
/// plain, unique file names are accepted, so entries like `../x` or `a/b` cannot escape
/// (zip-slip) and none can pose as oxid's own `.oxid*` files.
/// The most a provider archive may unpack to (the largest providers are under 1 GiB), and
/// the most entries it may hold: a zip bomb fails, not the disk.
const MAX_UNPACKED: u64 = 4 << 30;
const MAX_ARCHIVE_ENTRIES: usize = 1000;

pub fn extract_provider_archive(archive: &[u8], dest_dir: &Path) -> Result<PathBuf> {
    let mut archive = zip::ZipArchive::new(std::io::Cursor::new(archive))
        .context("Provider archive is not a valid zip")?;

    let mut binary_path = None;
    let mut seen = std::collections::HashSet::new();
    if archive.len() > MAX_ARCHIVE_ENTRIES {
        bail!("Refusing provider archive: more than {MAX_ARCHIVE_ENTRIES} entries");
    }
    let mut left = MAX_UNPACKED;

    for i in 0..archive.len() {
        let mut entry = archive.by_index(i)?;
        let name = entry.name()?.to_string();
        // One plain file name: no path, drive (`C:x`), stream (`x:y`) or device name (`NUL`,
        // which Windows opens whatever the directory); duplicates compared as Windows and
        // macOS do, ignoring case.
        let stem = name.split('.').next().unwrap_or("").to_ascii_uppercase();
        let device = matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL")
            || (stem.len() == 4
                && (stem.starts_with("COM") || stem.starts_with("LPT"))
                && stem.as_bytes()[3].is_ascii_digit());
        let unsafe_name = !entry.is_file()
            || name.is_empty()
            || name == "."
            || name == ".."
            || !(name.bytes()).all(|b| b.is_ascii_alphanumeric() || b"._+_-".contains(&b))
            || device
            || name.starts_with(OXID_FILE_PREFIX)
            || !seen.insert(name.to_ascii_lowercase());
        if unsafe_name {
            bail!("Refusing provider archive: unsafe entry name '{}'", name);
        }
        let out_path = dest_dir.join(&name);
        let mut outfile = std::fs::File::create(&out_path)
            .with_context(|| format!("Failed to create {}", out_path.display()))?;
        let written = std::io::copy(&mut std::io::Read::take(&mut entry, left + 1), &mut outfile)
            .with_context(|| format!("Failed to extract {}", name))?;
        if written > left {
            bail!(
                "Refusing provider archive: it unpacks to more than {} MiB",
                MAX_UNPACKED >> 20
            );
        }
        left -= written;

        // Provider binaries are named terraform-provider-<type>_v<version>
        if name.starts_with("terraform-provider-") {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&out_path, std::fs::Permissions::from_mode(0o755))?;
            }
            binary_path = Some(out_path);
        }
    }

    binary_path.ok_or_else(|| anyhow::anyhow!("No provider binary found in archive"))
}

/// Detect the current OS and architecture for registry downloads.
pub fn detect_platform() -> (String, String) {
    let os = if cfg!(target_os = "macos") {
        "darwin"
    } else if cfg!(target_os = "linux") {
        "linux"
    } else if cfg!(target_os = "windows") {
        "windows"
    } else {
        "linux"
    };

    let arch = if cfg!(target_arch = "x86_64") {
        "amd64"
    } else if cfg!(target_arch = "aarch64") {
        "arm64"
    } else {
        "amd64"
    };

    (os.to_string(), arch.to_string())
}

fn compare_versions(a: &str, b: &str) -> std::cmp::Ordering {
    let a_parts: Vec<u64> = a.split('.').filter_map(|p| p.parse().ok()).collect();
    let b_parts: Vec<u64> = b.split('.').filter_map(|p| p.parse().ok()).collect();
    compare_version_tuples(&a_parts, &b_parts)
}

fn compare_version_tuples(a: &[u64], b: &[u64]) -> std::cmp::Ordering {
    let max_len = a.len().max(b.len());
    for i in 0..max_len {
        let av = a.get(i).copied().unwrap_or(0);
        let bv = b.get(i).copied().unwrap_or(0);
        match av.cmp(&bv) {
            std::cmp::Ordering::Equal => continue,
            other => return other,
        }
    }
    std::cmp::Ordering::Equal
}
