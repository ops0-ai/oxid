//! The `azurerm` backend reader (design 0008, 5.2.3): the blob `key` (`<key>env:<workspace>` for
//! other workspaces, as OpenTofu names them) of `container_name` in `storage_account_name`, read
//! with Blob service GETs: Shared Key (`access_key`), a SAS token, or an Azure AD token
//! (`use_azuread_auth`), else the account key listed through Resource Manager, as OpenTofu.
//! Reads take no lease and do not break one; `snapshot` only applies to writes.

use anyhow::{bail, Context, Result};

use super::{flag, text, Read, Settings};
use crate::cloud_auth::azure;

/// The Blob service version oxid speaks (bearer tokens need 2017-11-09 or later).
const VERSION: &str = "2021-12-02";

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
        let cloud = azure::cloud(settings).await?;
        let scheme = match super::test_plain_http() {
            true => "http",
            false => "https",
        };
        let url = format!(
            "{scheme}://{account}.blob.{}/{container}",
            cloud.storage_suffix
        );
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
            client: super::client(false)?,
        })
    }

    /// A GET of `blob` (`None`: the container) with `query`, authorized.
    fn get(&self, blob: Option<&str>, query: &[(&str, &str)]) -> Result<reqwest::RequestBuilder> {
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
                "GET",
                &url,
                &headers,
                0,
            )?),
            Auth::Bearer(token) => Some(format!("Bearer {token}")),
            Auth::Sas(_) => None,
        };
        let mut req = self.client.get(url);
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
    let resp = (container.get(Some(&blob), &[])?)
        .send()
        .await
        .map_err(|e| e.without_url())
        .with_context(|| format!("backend \"azurerm\": reading {source} failed"))?;
    let missing_blob = resp
        .headers()
        .get("x-ms-error-code")
        .is_none_or(|c| c == "BlobNotFound");
    let state = match resp.status().as_u16() {
        200 => Some(
            resp.text()
                .await
                .context("backend \"azurerm\": reading the state")?,
        ),
        // A missing container is an error, as for OpenTofu (it cannot write there either).
        404 if missing_blob => None,
        _ => return Err(failed(&format!("reading {source}"), &resp)),
    };
    Ok(Read {
        state: state.filter(|s| !s.trim().is_empty()),
        source,
        notes: Vec::new(),
    })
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
        let resp = (container.get(None, &query)?)
            .send()
            .await
            .map_err(|e| e.without_url())?;
        if !resp.status().is_success() {
            return Err(failed("listing the blobs", &resp));
        }
        let xml = resp.text().await?;
        for name in xml
            .split("<Name>")
            .skip(1)
            .filter_map(|s| s.split_once("</Name>"))
        {
            let name = unescape(name.0);
            if let Some(ws) = name.strip_prefix(&prefix) {
                if !ws.is_empty() && !ws.contains('/') {
                    out.push(ws.to_string());
                }
            }
        }
        marker = (xml.split_once("<NextMarker>"))
            .and_then(|(_, rest)| rest.split_once("</NextMarker>"))
            .map(|(m, _)| unescape(m))
            .unwrap_or_default();
        if marker.is_empty() {
            return Ok(out);
        }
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
