//! Readers of Terraform backends for state import (design 0008, section 5): one file per
//! backend type, each reading the state a workspace holds from the backend block's evaluated
//! settings.

use anyhow::{bail, Result};

use super::source::SourceVersion;

pub mod azurerm;
pub mod gcs;
pub mod http;
pub mod local;
pub mod pg;
pub mod remote;
pub mod s3;

/// A backend block's evaluated arguments, nested blocks as objects.
pub type Settings = serde_json::Map<String, serde_json::Value>;

/// What a reader found.
#[derive(Debug, Default)]
pub struct Read {
    /// The state JSON; `None` when the workspace holds no state yet.
    pub state: Option<String>,
    /// Where it was read from, for messages (`s3://bucket/key`).
    pub source: String,
    /// What the caller must print (an HCP workspace's execution mode, say).
    pub notes: Vec<String>,
    /// The version of the object read, where the backend says it (design 0010, 5.6).
    pub version: Option<SourceVersion>,
}

/// What a credential probe found (`oxid migration assess -check-credentials`, design 0010,
/// 6.1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Probe {
    Ready,
    Denied(String),
    /// Not checked, or the answer did not tell (why).
    Unchecked(String),
}

/// What a backend's metadata call found about a state object (no body read).
pub(crate) enum Stat {
    Found(SourceVersion),
    /// No state there.
    Missing,
    /// The credentials may not read it, or what holds it does not exist (why).
    Denied(String),
}

/// The version of the state object `workspace` holds in the `backend_type` backend, for the
/// source watch (design 0010, 5.6): from its metadata alone where the backend has such a call
/// (s3 `HeadObject`, the gcs object's metadata, the azurerm blob's `HEAD`, HCP's current state
/// version), else from the body read and hashed (http, pg, local). `None`: no state there.
/// Within [`watch_timeout`]. A `local` state is read relative to the working directory: use
/// [`version_in`] with the configuration's directory.
pub async fn version(
    backend_type: &str,
    settings: &Settings,
    workspace: &str,
) -> Result<Option<SourceVersion>> {
    version_in(backend_type, settings, workspace, std::path::Path::new(".")).await
}

/// [`version`], a `local` state's files relative to `base` (the configuration's directory, as
/// `local::read_in` reads them).
pub async fn version_in(
    backend_type: &str,
    settings: &Settings,
    workspace: &str,
    base: &std::path::Path,
) -> Result<Option<SourceVersion>> {
    let settings = &effective(backend_type, settings.clone());
    let found = within(watch_timeout(), backend_type, settings, async {
        let stat = match backend_type {
            "s3" => Box::pin(s3::stat(settings, workspace)).await?,
            "gcs" => gcs::stat(settings, workspace).await?,
            "azurerm" => azurerm::stat(settings, workspace).await?,
            "remote" | "cloud" => remote::stat(backend_type, settings, workspace).await?,
            "http" => return Ok(http::read(settings, workspace).await?.version),
            "pg" => return Ok(pg::read(settings, workspace).await?.version),
            "local" => return Ok(local::read_in(settings, workspace, base).await?.version),
            other => return Err(not_supported(other)),
        };
        match stat {
            Stat::Found(v) => Ok(Some(v)),
            Stat::Missing => Ok(None),
            Stat::Denied(why) => Err(anyhow::anyhow!(why)),
        }
    })
    .await;
    found.map_err(|e| name_workspace(e, workspace))
}

/// One read-only metadata call that tells whether these credentials may read the state of
/// `workspace` (design 0010, 6.1), never its body: s3 `HeadObject`, the gcs object's metadata,
/// the azurerm blob's `HEAD`, the http address's `HEAD`, `SELECT 1` on pg, HCP's workspace.
/// No state there is ready; a call that fails or gives no answer within [`watch_timeout`] is
/// unchecked. Errs only for a backend type oxid does not read.
pub async fn probe(backend_type: &str, settings: &Settings, workspace: &str) -> Result<Probe> {
    let settings = &effective(backend_type, settings.clone());
    let probed = within(watch_timeout(), backend_type, settings, async {
        let stat = match backend_type {
            "s3" => Box::pin(s3::stat(settings, workspace)).await?,
            "gcs" => gcs::stat(settings, workspace).await?,
            "azurerm" => azurerm::stat(settings, workspace).await?,
            "remote" | "cloud" => remote::stat(backend_type, settings, workspace).await?,
            "http" => return http::probe(settings).await,
            "pg" => return pg::probe(settings).await,
            // Files need no credentials.
            "local" => return Ok(Probe::Ready),
            other => return Err(not_supported(other)),
        };
        Ok(match stat {
            Stat::Found(_) | Stat::Missing => Probe::Ready,
            Stat::Denied(why) => Probe::Denied(why),
        })
    })
    .await;
    match probed {
        Err(e) if refusal_code(&e) == Some("unsupported") => Err(e),
        Err(e) => Ok(Probe::Unchecked(format!(
            "{:#}",
            name_workspace(e, workspace)
        ))),
        ok => ok,
    }
}

/// The code of a [`crate::state::error::Refused`] error, if it is one.
fn refusal_code(e: &anyhow::Error) -> Option<&'static str> {
    e.downcast_ref::<crate::state::error::Refused>()
        .map(|r| r.code)
}

/// How long the source watch's metadata call ([`version`]) and a credential probe may take:
/// 10 s, or `OXID_SOURCE_WATCH_TIMEOUT` (`30s`). Shorter than [`reader_timeout`]: the watch
/// runs before every write.
pub fn watch_timeout() -> std::time::Duration {
    if let Ok(v) = std::env::var("OXID_SOURCE_WATCH_TIMEOUT") {
        match crate::state::lock::parse_duration(v.trim()) {
            Ok(d) if !d.is_zero() => return d,
            _ => {
                static WARNED: std::sync::Once = std::sync::Once::new();
                WARNED.call_once(|| {
                    tracing::warn!(
                        "OXID_SOURCE_WATCH_TIMEOUT={v:?} is not a duration (for example 30s): using 10s"
                    )
                });
            }
        }
    }
    std::time::Duration::from_secs(10)
}

/// The version of a state body read (`None`: no state), with what the backend's response
/// said about it (`meta`: ETag, generation, ...).
pub(crate) fn version_of(state: Option<&str>, meta: SourceVersion) -> Option<SourceVersion> {
    let body = SourceVersion::of_body(state?);
    Some(SourceVersion {
        content_sha256: body.content_sha256,
        lineage: body.lineage,
        serial: body.serial,
        ..meta
    })
}

/// Read the state of `workspace` from the `backend_type` backend that `settings` configure
/// (with its environment variables, [`effective`]), within [`reader_timeout`].
pub async fn read(backend_type: &str, settings: &Settings, workspace: &str) -> Result<Read> {
    let settings = &effective(backend_type, settings.clone());
    let read = deadline(backend_type, settings, async {
        match backend_type {
            // Boxed (as each s3 call here): the SDK futures overflow a 2 MiB thread in debug.
            "s3" => Box::pin(s3::read(settings, workspace)).await,
            "gcs" => gcs::read(settings, workspace).await,
            "azurerm" => azurerm::read(settings, workspace).await,
            "http" => http::read(settings, workspace).await,
            "remote" | "cloud" => remote::read(backend_type, settings, workspace).await,
            "pg" => pg::read(settings, workspace).await,
            "local" => local::read(settings, workspace).await,
            other => Err(not_supported(other)),
        }
    })
    .await;
    read.map_err(|e| name_workspace(e, workspace))
}

/// The Terraform workspaces other than `default` that hold state in the `backend_type`
/// backend (s3, gcs, azurerm and pg; none for the others), within [`reader_timeout`].
pub async fn workspaces(backend_type: &str, settings: &Settings) -> Result<Vec<String>> {
    let settings = &effective(backend_type, settings.clone());
    deadline(backend_type, settings, async {
        match backend_type {
            "s3" => Box::pin(s3::workspaces(settings)).await,
            "gcs" => gcs::workspaces(settings).await,
            "azurerm" => azurerm::workspaces(settings).await,
            "pg" => pg::workspaces(settings).await,
            _ => Ok(Vec::new()),
        }
    })
    .await
}

/// How long one reader call may take, its retries (the S3 SDK's, a pg connect) included: 60 s,
/// or `OXID_BACKEND_READ_TIMEOUT` (`90s`, `10m`) for a large
/// state on a slow link; in debug builds `OXID_TEST_READER_TIMEOUT_SECS`.
pub fn reader_timeout() -> std::time::Duration {
    if let Ok(v) = std::env::var("OXID_BACKEND_READ_TIMEOUT") {
        match crate::state::lock::parse_duration(v.trim()) {
            Ok(d) if !d.is_zero() => return d,
            // Read for each reader call and client: said once.
            _ => {
                static WARNED: std::sync::Once = std::sync::Once::new();
                WARNED.call_once(|| {
                    tracing::warn!(
                        "OXID_BACKEND_READ_TIMEOUT={v:?} is not a duration (for example 90s, 10m): using 60s"
                    )
                });
            }
        }
    }
    #[cfg(debug_assertions)]
    if let Some(secs) = std::env::var("OXID_TEST_READER_TIMEOUT_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
    {
        return std::time::Duration::from_secs(secs);
    }
    std::time::Duration::from_secs(60)
}

/// `call` within [`reader_timeout`], else an error naming the backend and its endpoint.
async fn deadline<T>(
    backend_type: &str,
    settings: &Settings,
    call: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    within(reader_timeout(), backend_type, settings, call).await
}

/// `call` within `limit`, else an error naming the backend and its endpoint.
async fn within<T>(
    limit: std::time::Duration,
    backend_type: &str,
    settings: &Settings,
    call: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    match tokio::time::timeout(limit, call).await {
        Ok(done) => done,
        Err(_) => bail!(
            "backend \"{backend_type}\": no answer from {} within {limit:?}",
            endpoint(backend_type, settings),
        ),
    }
}

/// Where a reader of `backend_type` connects, for messages: never a user name, password or
/// URL query (they may hold credentials).
fn endpoint(backend_type: &str, settings: &Settings) -> String {
    let url = |s: &str| match reqwest::Url::parse(s) {
        Ok(mut u) => {
            let _ = u.set_password(None);
            let _ = u.set_username("");
            u.set_query(None);
            u.set_fragment(None);
            u.to_string()
        }
        Err(_) => "an endpoint that is not a URL".to_string(),
    };
    let custom = |names: &[&str]| names.iter().find_map(|n| text(settings, n)).map(url);
    match backend_type {
        "s3" => (settings.get("endpoints").and_then(|e| e.get("s3")))
            .and_then(|v| v.as_str())
            .map(url)
            .or_else(|| custom(&["endpoint"]))
            .unwrap_or_else(|| format!("s3://{}", text(settings, "bucket").unwrap_or(""))),
        "gcs" => custom(&["storage_custom_endpoint"])
            .unwrap_or_else(|| "https://storage.googleapis.com/".to_string()),
        "azurerm" => format!(
            "storage account {}",
            text(settings, "storage_account_name").unwrap_or("")
        ),
        "http" => custom(&["address"]).unwrap_or_default(),
        "remote" | "cloud" => text(settings, "hostname")
            .unwrap_or("app.terraform.io")
            .to_string(),
        "pg" => pg::server(settings),
        _ => "the backend".to_string(),
    }
}

/// A reader's refusal with its `TF_WORKSPACE=<workspace>` fix naming `workspace` (the readers
/// write the placeholder; here the workspace is known). Its code is kept.
fn name_workspace(e: anyhow::Error, workspace: &str) -> anyhow::Error {
    const PLACEHOLDER: &str = "TF_WORKSPACE=<workspace>";
    let text = format!("{e:#}");
    if !text.contains(PLACEHOLDER) {
        return e;
    }
    let text = text.replace(PLACEHOLDER, &format!("TF_WORKSPACE={workspace}"));
    match e.downcast_ref::<crate::state::error::Refused>() {
        Some(r) => crate::state::error::Refused::error(r.code, text),
        None => anyhow::anyhow!(text),
    }
}

/// `settings` with the backend's environment variables, as OpenTofu reads them: a setting in
/// the block (or `-backend-config`) wins. Credentials the readers find themselves (AWS's
/// chain, Google's ADC, `TF_TOKEN_*`) are not listed here.
pub fn effective(backend_type: &str, mut settings: Settings) -> Settings {
    let vars: &[(&str, &str)] = match backend_type {
        "http" => &[
            ("address", "TF_HTTP_ADDRESS"),
            ("username", "TF_HTTP_USERNAME"),
            ("password", "TF_HTTP_PASSWORD"),
        ],
        "pg" => &[
            ("conn_str", "PG_CONN_STR"),
            ("schema_name", "PG_SCHEMA_NAME"),
        ],
        "remote" | "cloud" => &[
            ("organization", "TF_CLOUD_ORGANIZATION"),
            ("hostname", "TF_CLOUD_HOSTNAME"),
        ],
        "gcs" => &[
            ("credentials", "GOOGLE_BACKEND_CREDENTIALS"),
            ("credentials", "GOOGLE_CREDENTIALS"),
            ("access_token", "GOOGLE_OAUTH_ACCESS_TOKEN"),
            (
                "impersonate_service_account",
                "GOOGLE_BACKEND_IMPERSONATE_SERVICE_ACCOUNT",
            ),
            (
                "impersonate_service_account",
                "GOOGLE_IMPERSONATE_SERVICE_ACCOUNT",
            ),
        ],
        "azurerm" => &[
            ("access_key", "ARM_ACCESS_KEY"),
            ("sas_token", "ARM_SAS_TOKEN"),
            ("environment", "ARM_ENVIRONMENT"),
            ("metadata_host", "ARM_METADATA_HOST"),
            ("subscription_id", "ARM_SUBSCRIPTION_ID"),
            ("tenant_id", "ARM_TENANT_ID"),
            ("client_id", "ARM_CLIENT_ID"),
            ("client_id_file_path", "ARM_CLIENT_ID_FILE_PATH"),
            ("client_secret", "ARM_CLIENT_SECRET"),
            ("client_secret_file_path", "ARM_CLIENT_SECRET_FILE_PATH"),
            ("client_certificate", "ARM_CLIENT_CERTIFICATE"),
            ("client_certificate_path", "ARM_CLIENT_CERTIFICATE_PATH"),
            ("use_msi", "ARM_USE_MSI"),
            ("msi_endpoint", "ARM_MSI_ENDPOINT"),
            ("use_oidc", "ARM_USE_OIDC"),
            ("oidc_token", "ARM_OIDC_TOKEN"),
            ("oidc_token_file_path", "ARM_OIDC_TOKEN_FILE_PATH"),
            ("oidc_request_url", "ARM_OIDC_REQUEST_URL"),
            ("oidc_request_url", "ACTIONS_ID_TOKEN_REQUEST_URL"),
            ("oidc_request_token", "ARM_OIDC_REQUEST_TOKEN"),
            ("oidc_request_token", "ACTIONS_ID_TOKEN_REQUEST_TOKEN"),
            ("use_aks_workload_identity", "ARM_USE_AKS_WORKLOAD_IDENTITY"),
            ("use_azuread_auth", "ARM_USE_AZUREAD"),
            ("use_cli", "ARM_USE_CLI"),
            ("snapshot", "ARM_SNAPSHOT"),
            ("timeout_seconds", "ARM_TIMEOUT_SECONDS"),
        ],
        _ => &[],
    };
    for (name, var) in vars {
        if settings.get(*name).is_none_or(|v| v.is_null()) {
            if let Some(value) = std::env::var(var).ok().filter(|v| !v.is_empty()) {
                settings.insert(name.to_string(), value.into());
            }
        }
    }
    settings
}

/// The refusal of a backend type oxid does not read.
pub(crate) fn not_supported(backend_type: &str) -> anyhow::Error {
    crate::state::error::Refused::error(
        "unsupported",
        format!(
            "Backend type '{backend_type}' is not yet supported for remote state import \
             (oxid reads local, s3, gcs, azurerm, http, pg, remote and cloud).\n\
             Import it through tofu instead: `TF_WORKSPACE=<workspace> tofu state pull | oxid \
             import tfstate -`"
        ),
    )
}

/// The refusal of a setting that changes what a reader reads, or how it authenticates, and
/// that it does not implement (design 0008, 5.1: never ignored).
pub(crate) fn refuse_settings(
    backend_type: &str,
    settings: &Settings,
    names: &[&str],
) -> Result<()> {
    if let Some(name) = names
        .iter()
        .find(|n| settings.get(**n).is_some_and(|v| !v.is_null()))
    {
        bail!(
            "backend \"{backend_type}\": oxid does not read state with `{name}` set. Import it \
             through tofu instead: `TF_WORKSPACE=<workspace> tofu state pull | oxid import \
             tfstate -`"
        );
    }
    Ok(())
}

/// A string setting, if set and not empty.
pub(crate) fn text<'a>(settings: &'a Settings, name: &str) -> Option<&'a str> {
    settings
        .get(name)
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
}

/// A boolean setting (`true`, or a string as Go's `strconv.ParseBool` reads it, as OpenTofu
/// reads one from an environment variable); false when unset or not a boolean.
pub(crate) fn flag(settings: &Settings, name: &str) -> bool {
    switch(settings, name).ok().flatten().unwrap_or(false)
}

/// A boolean setting: `None` when unset, an error when it is not a boolean.
pub(crate) fn switch(settings: &Settings, name: &str) -> Result<Option<bool>> {
    match settings.get(name) {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Bool(b)) => Ok(Some(*b)),
        Some(serde_json::Value::String(s)) => match s.as_str() {
            "1" | "t" | "T" | "TRUE" | "true" | "True" => Ok(Some(true)),
            "0" | "f" | "F" | "FALSE" | "false" | "False" => Ok(Some(false)),
            _ => bail!("`{name}` must be true or false, not {s:?}"),
        },
        Some(other) => bail!("`{name}` must be true or false, not {other}"),
    }
}

/// An HTTP client (each reader requires https where its backend does; a debug build's
/// `OXID_TEST_CA_FILE` trusts a test CA), never following redirects (so a credential never
/// leaves the configured host), a 60 s timeout, oxid's user agent: for cloud credentials and
/// key services. Readers use [`reader_client`].
pub(crate) fn client(insecure: bool) -> Result<reqwest::Client> {
    client_within(insecure, std::time::Duration::from_secs(60))
}

/// [`client`] for a backend reader: its timeout is after the reader's deadline, so a stall
/// ends with the deadline's message (naming the backend, its endpoint and the time), not the
/// client's "operation timed out".
pub(crate) fn reader_client(insecure: bool) -> Result<reqwest::Client> {
    client_within(
        insecure,
        reader_timeout() + std::time::Duration::from_secs(5),
    )
}

fn client_within(insecure: bool, timeout: std::time::Duration) -> Result<reqwest::Client> {
    let b = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout)
        .user_agent(concat!("oxid/", env!("CARGO_PKG_VERSION")))
        .danger_accept_invalid_certs(insecure);
    #[cfg(debug_assertions)]
    let b = match std::env::var("OXID_TEST_CA_FILE") {
        Ok(path) => b.add_root_certificate(reqwest::Certificate::from_pem(&std::fs::read(path)?)?),
        Err(_) => b,
    };
    Ok(b.build()?)
}

/// `%XX` escapes decoded (a URL's user name and password).
pub(crate) fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| (b as char).to_digit(16);
        match (
            bytes[i],
            bytes.get(i + 1).copied().and_then(hex),
            bytes.get(i + 2).copied().and_then(hex),
        ) {
            (b'%', Some(h), Some(l)) => {
                out.push((h * 16 + l) as u8);
                i += 3;
            }
            (b, _, _) => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Whether a debug build may use plain `http://` for a backend whose URL oxid builds from a
/// host name (remote and cloud mocks in tests); always false in release builds.
pub(crate) fn test_plain_http() -> bool {
    cfg!(debug_assertions) && std::env::var("OXID_TEST_PLAIN_HTTP").is_ok_and(|v| v == "1")
}
