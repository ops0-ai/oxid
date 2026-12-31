//! The `azurerm` backend reader (design 0008, 5.2.3): the blob `key` (`<key>env:<workspace>` for
//! other workspaces, as OpenTofu names them) of `container_name` in `storage_account_name`, read
//! with Blob service GETs: Shared Key (`access_key`), a SAS token, or an Azure AD token
//! (`use_azuread_auth`), else the account key listed through Resource Manager, as OpenTofu.
//! Reads take no lease and do not break one; `snapshot` only applies to writes.

use anyhow::{bail, Context, Result};

use super::{flag, text, Read, Settings, Stat};
use crate::cloud_auth::azure;
use crate::state::source::SourceVersion;

/// The Blob service version oxid speaks (bearer tokens need 2017-11-09 or later).
const VERSION: &str = "2021-12-02";

/// The settings of OpenTofu 1.11's azurerm backend (`terraform_remote_state` refuses others).
pub const SETTINGS: &[&str] = &[
    "storage_account_name",
    "container_name",
    "key",
    "metadata_host",
    "environment",
    "access_key",
    "sas_token",
    "snapshot",
    "resource_group_name",
    "client_id",
    "client_id_file_path",
    "endpoint",
    "timeout_seconds",
    "subscription_id",
    "tenant_id",
    "client_certificate",
    "client_certificate_password",
    "client_certificate_path",
    "client_secret",
    "client_secret_file_path",
    "use_msi",
    "msi_endpoint",
    "use_oidc",
    "oidc_token",
    "oidc_token_file_path",
    "oidc_request_url",
    "oidc_request_token",
    "use_aks_workload_identity",
    "use_azuread_auth",
    "use_cli",
];

/// The blob name of `workspace`'s state, as OpenTofu writes it.
pub fn blob_name(settings: &Settings, workspace: &str) -> String {
    let key = text(settings, "key").unwrap_or("");
    match workspace {
        "default" => key.to_string(),
        ws => format!("{key}env:{ws}"),
    }
}

/// How requests are authorized.
enum Auth {
    Key(String),
    Sas(String),
    Bearer(String),
}

/// The container, and how to authorize requests to it.
struct Container {
    account: String,
    url: reqwest::Url,
    auth: Auth,
    client: reqwest::Client,
    timeout: std::time::Duration,
}

impl Container {
    async fn new(settings: &Settings) -> Result<Container> {
        let (Some(account), Some(container)) = (
            text(settings, "storage_account_name"),
            text(settings, "container_name"),
        ) else {
            bail!("backend \"azurerm\": `storage_account_name` and `container_name` must be set");
        };
        check_names(account, container)?;
        check_settings(settings)?;
        let timeout = azure::timeout(settings)?;
        let cloud = azure::cloud(settings).await?;
        let scheme = match super::test_plain_http() {
            true => "http",
            false => "https",
        };
        let url = match test_blob_url() {
            // Path style, as the Azurite emulator serves it: `<base>/<account>/<container>`.
            Some(base) => format!("{}/{account}/{container}", base.trim_end_matches('/')),
            None => format!(
                "{scheme}://{account}.blob.{}/{container}",
                cloud.storage_suffix
            ),
        };
        let url = reqwest::Url::parse(&url)
            .with_context(|| format!("backend \"azurerm\": bad blob endpoint {url}"))?;
        let auth = if let Some(key) = text(settings, "access_key") {
            Auth::Key(key.to_string())
        } else if let Some(sas) = text(settings, "sas_token") {
            Auth::Sas(sas.trim_start_matches('?').to_string())
        } else if flag(settings, "use_azuread_auth") {
            Auth::Bearer(azure::token(settings, &cloud, azure::STORAGE_RESOURCE).await?)
        } else {
            Auth::Key(azure::list_keys(settings, &cloud, account).await?)
        };
        Ok(Container {
            account: account.to_string(),
            url,
            auth,
            client: super::reader_client(false)?,
            timeout,
        })
    }

    /// A GET of `blob` (`None`: the container) with `query`, authorized.
    fn get(&self, blob: Option<&str>, query: &[(&str, &str)]) -> Result<reqwest::RequestBuilder> {
        self.request(reqwest::Method::GET, blob, query)
    }

    /// A `method` request for `blob` (`None`: the container) with `query`, authorized.
    fn request(
        &self,
        method: reqwest::Method,
        blob: Option<&str>,
        query: &[(&str, &str)],
    ) -> Result<reqwest::RequestBuilder> {
        let mut url = self.url.clone();
        if let Some(blob) = blob {
            url.path_segments_mut()
                .map_err(|_| anyhow::anyhow!("backend \"azurerm\": bad blob endpoint"))?
                .extend(blob.split('/'));
        }
        if let Auth::Sas(sas) = &self.auth {
            url.set_query(Some(sas));
        }
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query);
        }
        let date = chrono::Utc::now()
            .format("%a, %d %b %Y %H:%M:%S GMT")
            .to_string();
        let headers = [("x-ms-date", date.as_str()), ("x-ms-version", VERSION)];
        let authorization = match &self.auth {
            Auth::Key(key) => Some(azure::shared_key(
                &self.account,
                key,
                method.as_str(),
                &url,
                &headers,
                0,
            )?),
            Auth::Bearer(token) => Some(format!("Bearer {token}")),
            Auth::Sas(_) => None,
        };
        let mut req = self.client.request(method, url).timeout(self.timeout);
        for (k, v) in headers {
            req = req.header(k, v);
        }
        if let Some(a) = authorization {
            req = req.header("Authorization", a);
        }
        Ok(req)
    }

    /// The URL of `blob` for messages (never with a SAS token).
    fn shown(&self, blob: &str) -> String {
        format!("{}/{blob}", self.url)
    }
}

/// A debug build's blob service base URL for tests (`OXID_TEST_AZURE_BLOB_URL`, with
/// `OXID_TEST_PLAIN_HTTP`); always `None` in release builds.
fn test_blob_url() -> Option<String> {
    (super::test_plain_http())
        .then(|| std::env::var("OXID_TEST_AZURE_BLOB_URL").ok())
        .flatten()
        .filter(|u| !u.is_empty())
}

/// As OpenTofu: the names become a host name and a path, so they are checked first.
fn check_names(account: &str, container: &str) -> Result<()> {
    let lower = |s: &str, hyphen: bool| {
        (s.chars()).all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || (hyphen && c == '-'))
    };
    if !(3..=24).contains(&account.len()) || !lower(account, false) {
        bail!(
            "backend \"azurerm\": invalid storage account name: Azure requires 3-24 lowercase \
             characters and numbers only"
        );
    }
    if !(3..=63).contains(&container.len())
        || !lower(container, true)
        || container.starts_with('-')
        || container.ends_with('-')
        || container.contains("--")
    {
        bail!(
            "backend \"azurerm\": invalid storage container name: Azure requires 3-63 lowercase \
             characters, numbers, and single hyphens, not at the start or end"
        );
    }
    Ok(())
}

/// The error of a failed Blob service response.
fn failed(what: &str, resp: &reqwest::Response) -> anyhow::Error {
    let code = (resp.headers().get("x-ms-error-code"))
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let status = resp.status();
    match status.as_u16() {
        401 | 403 => anyhow::anyhow!(
            "backend \"azurerm\": {what} was refused ({status} {code}): the credentials cannot \
             read this container"
        ),
        _ => anyhow::anyhow!("backend \"azurerm\": {what} returned {status} {code}"),
    }
}

pub async fn read(settings: &Settings, workspace: &str) -> Result<Read> {
    if text(settings, "key").is_none() {
        bail!("backend \"azurerm\": `key` is not set (in the block or -backend-config)");
    }
    let container = Container::new(settings).await?;
    let blob = blob_name(settings, workspace);
    let source = container.shown(&blob);
    let resp = azure::send(container.get(Some(&blob), &[])?)
        .await
        .map_err(|e| e.without_url())
        .with_context(|| format!("backend \"azurerm\": reading {source} failed"))?;
    let missing_blob = resp
        .headers()
        .get("x-ms-error-code")
        .is_some_and(|c| c == "BlobNotFound");
    let meta = SourceVersion {
        etag: etag(&resp),
        ..SourceVersion::default()
    };
    let state = match resp.status().as_u16() {
        200 => Some(
            crate::provider::registry::read_text_capped(resp, crate::provider::registry::MAX_LARGE)
                .await
                .context("backend \"azurerm\": reading the state")?,
        ),
        // Only a missing blob is no state: a missing container (or any other 404) is an error.
        404 if missing_blob => None,
        _ => return Err(failed(&format!("reading {source}"), &resp)),
    };
    let state = state.filter(|s| !s.trim().is_empty());
    Ok(Read {
        version: super::version_of(state.as_deref(), meta),
        state,
        source,
        notes: Vec::new(),
    })
}

/// A response's `ETag` header.
fn etag(resp: &reqwest::Response) -> Option<String> {
    (resp.headers().get(reqwest::header::ETAG))
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
}

/// The blob's `HEAD` (design 0010, 5.6 and 6.1): its ETag, never its body. OpenTofu's lock
/// writes the blob's metadata (`terraformlockid`), which changes the ETag and not the state:
/// an ETag that differs is a change only when the body read then differs too.
pub(super) async fn stat(settings: &Settings, workspace: &str) -> Result<Stat> {
    if text(settings, "key").is_none() {
        bail!("backend \"azurerm\": `key` is not set (in the block or -backend-config)");
    }
    // shortcut: without `access_key`, `sas_token` or `use_azuread_auth`, each call lists the
    // account key through Resource Manager (one more request per watch); cache it per process
    // if the watch's cost shows.
    let container = Container::new(settings).await?;
    let blob = blob_name(settings, workspace);
    let source = container.shown(&blob);
    let resp = azure::send(container.request(reqwest::Method::HEAD, Some(&blob), &[])?)
        .await
        .map_err(|e| e.without_url())
        .with_context(|| format!("backend \"azurerm\": reading {source} failed"))?;
    let code = (resp.headers().get("x-ms-error-code")).and_then(|v| v.to_str().ok());
    let empty = (resp.headers().get(reqwest::header::CONTENT_LENGTH)).is_some_and(|v| v == "0");
    match resp.status().as_u16() {
        // An empty blob (OpenTofu's lock makes one) holds no state, as `read` says.
        200 if empty => Ok(Stat::Missing),
        200 => Ok(Stat::Found(SourceVersion {
            etag: etag(&resp),
            ..SourceVersion::default()
        })),
        // A HEAD answer has no body: the error code is in its header.
        404 if code == Some("BlobNotFound") => Ok(Stat::Missing),
        // HEAD of a blob in a missing container may say only 404.
        401 | 403 | 404 => Ok(Stat::Denied(
            failed(&format!("reading {source}"), &resp).to_string(),
        )),
        _ => Err(failed(&format!("reading {source}"), &resp)),
    }
}

/// The Terraform workspaces other than `default` with state in this container: the
/// `<key>env:<workspace>` blobs.
pub async fn workspaces(settings: &Settings) -> Result<Vec<String>> {
    let Some(key) = text(settings, "key") else {
        return Ok(Vec::new());
    };
    let prefix = format!("{key}env:");
    let container = Container::new(settings).await?;
    let (mut out, mut marker) = (Vec::new(), String::new());
    loop {
        let mut query = vec![
            ("restype", "container"),
            ("comp", "list"),
            ("prefix", prefix.as_str()),
        ];
        if !marker.is_empty() {
            query.push(("marker", &marker));
        }
        let resp = azure::send(container.get(None, &query)?)
            .await
            .map_err(|e| e.without_url())?;
        if !resp.status().is_success() {
            return Err(failed("listing the blobs", &resp));
        }
        let xml =
            crate::provider::registry::read_text_capped(resp, crate::provider::registry::MAX_JSON)
                .await?;
        // `<Name Encoded="true">` holds a percent-encoded name (one XML cannot carry).
        for (tag, rest) in xml.split("<Name").skip(1).filter_map(|s| s.split_once('>')) {
            let Some((name, _)) = rest.split_once("</Name>") else {
                continue;
            };
            let name = match tag.contains("Encoded=\"true\"") {
                true => super::percent_decode(&unescape(name)),
                false => unescape(name),
            };
            if let Some(ws) = name.strip_prefix(&prefix) {
                if !ws.is_empty() && !ws.contains('/') {
                    out.push(ws.to_string());
                }
            }
        }
        let next = (xml.split_once("<NextMarker>"))
            .and_then(|(_, rest)| rest.split_once("</NextMarker>"))
            .map(|(m, _)| unescape(m))
            .unwrap_or_default();
        if next.is_empty() {
            return Ok(out);
        }
        if next == marker {
            bail!("backend \"azurerm\": listing the blobs returned the same page marker twice");
        }
        marker = next;
    }
}

/// XML's predefined entities decoded.
fn unescape(s: &str) -> String {
    s.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

/// Refuse the settings this reader does not take, with no I/O (design 0009, section 8): a
/// boolean setting that is not a boolean (never read as false). [`read`] checks it first.
pub fn check_settings(settings: &Settings) -> Result<()> {
    azure::check_switches(settings)
}
