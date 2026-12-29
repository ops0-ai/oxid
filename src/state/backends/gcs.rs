//! The `gcs` backend reader (design 0008, 5.2.2): the object `<prefix>/<workspace>.tfstate` of
//! `bucket` (`default.tfstate` for the default workspace), read with Google credentials
//! (`cloud_auth::gcp`), and the customer-supplied `encryption_key` when set.

use anyhow::{bail, Context, Result};
use base64::Engine as _;

use super::{text, Read, Settings};

const READ_SCOPE: &str = "https://www.googleapis.com/auth/devstorage.read_only";

/// The object name of `workspace`'s state, as OpenTofu writes it.
pub fn object_name(settings: &Settings, workspace: &str) -> String {
    let prefix = text(settings, "prefix").unwrap_or("").trim_matches('/');
    match prefix.is_empty() {
        true => format!("{workspace}.tfstate"),
        false => format!("{prefix}/{workspace}.tfstate"),
    }
}

pub async fn read(settings: &Settings, workspace: &str) -> Result<Read> {
    // `kms_encryption_key` only says how tofu writes: reads decrypt on the server side.
    let Some(bucket) = text(settings, "bucket") else {
        bail!("backend \"gcs\": `bucket` is not set");
    };
    let object = object_name(settings, workspace);
    let source = format!("gs://{bucket}/{object}");
    let base = text(settings, "storage_custom_endpoint")
        .unwrap_or("https://storage.googleapis.com/storage/v1/")
        .trim_end_matches('/')
        .to_string();
    let mut url = reqwest::Url::parse(&format!("{base}/b/"))
        .context("backend \"gcs\": `storage_custom_endpoint` is not a URL")?;
    // The Google token never goes out unencrypted.
    if url.scheme() != "https" && !super::test_plain_http() {
        bail!("backend \"gcs\": `storage_custom_endpoint` must be an https URL");
    }
    url.path_segments_mut()
        .map_err(|_| anyhow::anyhow!("backend \"gcs\": bad endpoint"))?
        .pop_if_empty()
        .extend([bucket, "o", &object]);
    url.set_query(Some("alt=media"));
    let token = crate::cloud_auth::gcp::access_token(settings, &[READ_SCOPE])
        .await
        .context("backend \"gcs\": no Google credentials")?;
    let mut req = super::reader_client(false)?.get(url).bearer_auth(token);
    if let Some(key) = text(settings, "encryption_key") {
        let b64 = base64::engine::general_purpose::STANDARD;
        let raw = b64
            .decode(key)
            .context("backend \"gcs\": `encryption_key` is not base64")?;
        let sha = <sha2::Sha256 as sha2::Digest>::digest(&raw);
        req = req
            .header("x-goog-encryption-algorithm", "AES256")
            .header("x-goog-encryption-key", key)
            .header("x-goog-encryption-key-sha256", b64.encode(sha));
    }
    let resp = req
        .send()
        .await
        .with_context(|| format!("backend \"gcs\": reading {source} failed"))?;
    let status = resp.status();
    let state = match status.as_u16() {
        200 => Some(
            crate::provider::registry::read_text_capped(resp, crate::provider::registry::MAX_LARGE)
                .await
                .context("backend \"gcs\": reading the state")?,
        ),
        // Only a missing object is no state ("No such object: ...", or the XML API's
        // NoSuchKey); a missing bucket, as in OpenTofu ("bucket doesn't exist"), and any other
        // 404 are errors, failing closed. Told apart by the answer's text: a bucket lookup
        // would need storage.buckets.get, which object roles lack.
        404 => {
            let body = crate::provider::registry::read_text_capped(resp, 64 * 1024)
                .await
                .unwrap_or_default();
            if body.contains("No such object") || body.contains("NoSuchKey") {
                None
            } else if body.to_ascii_lowercase().contains("bucket does not exist") {
                bail!(
                    "backend \"gcs\": bucket \"{bucket}\" does not exist, so {source} cannot be \
                     read. Nothing was imported."
                );
            } else {
                bail!(
                    "backend \"gcs\": reading {source} returned {status} without saying the \
                     object is missing. Nothing was imported."
                );
            }
        }
        401 | 403 => bail!(
            "backend \"gcs\": reading {source} was refused ({status}): the credentials cannot \
             read this bucket"
        ),
        _ => bail!("backend \"gcs\": reading {source} returned {status}"),
    };
    Ok(Read {
        state: state.filter(|s| !s.trim().is_empty()),
        source,
        notes: Vec::new(),
        version: None,
    })
}

/// The Terraform workspaces other than `default` with state in this bucket: the
/// `<prefix>/<workspace>.tfstate` objects.
pub async fn workspaces(settings: &Settings) -> Result<Vec<String>> {
    let Some(bucket) = text(settings, "bucket") else {
        return Ok(Vec::new());
    };
    let prefix = text(settings, "prefix").unwrap_or("").trim_matches('/');
    let prefix = match prefix.is_empty() {
        true => String::new(),
        false => format!("{prefix}/"),
    };
    let base = text(settings, "storage_custom_endpoint")
        .unwrap_or("https://storage.googleapis.com/storage/v1/")
        .trim_end_matches('/')
        .to_string();
    let mut url = reqwest::Url::parse(&format!("{base}/b/"))
        .context("backend \"gcs\": `storage_custom_endpoint` is not a URL")?;
    if url.scheme() != "https" && !super::test_plain_http() {
        bail!("backend \"gcs\": `storage_custom_endpoint` must be an https URL");
    }
    url.path_segments_mut()
        .map_err(|_| anyhow::anyhow!("backend \"gcs\": bad endpoint"))?
        .pop_if_empty()
        .extend([bucket, "o"]);
    url.query_pairs_mut()
        .append_pair("prefix", &prefix)
        .append_pair("fields", "items(name),nextPageToken");
    let token = crate::cloud_auth::gcp::access_token(settings, &[READ_SCOPE]).await?;
    let client = super::reader_client(false)?;
    let (mut out, mut page) = (Vec::new(), None::<String>);
    loop {
        let mut u = url.clone();
        if let Some(t) = &page {
            u.query_pairs_mut().append_pair("pageToken", t);
        }
        let resp = client
            .get(u)
            .bearer_auth(&token)
            .send()
            .await?
            .error_for_status()?;
        let resp =
            crate::provider::registry::read_json_capped(resp, crate::provider::registry::MAX_JSON)
                .await?;
        for item in resp["items"].as_array().into_iter().flatten() {
            let name = item["name"].as_str().and_then(|n| n.strip_prefix(&prefix));
            if let Some(ws) = name.and_then(|n| n.strip_suffix(".tfstate")) {
                if ws != "default" && !ws.contains('/') {
                    out.push(ws.to_string());
                }
            }
        }
        match resp["nextPageToken"].as_str() {
            Some(t) => page = Some(t.to_string()),
            None => return Ok(out),
        }
    }
}

/// Refuse the settings this reader does not take, with no I/O (design 0009, section 8): none,
/// since it reads with every setting of OpenTofu's gcs backend (`kms_encryption_key` only says
/// how tofu writes); a key that is not a gcs setting is the caller's to refuse.
pub fn check_settings(settings: &Settings) -> Result<()> {
    let _ = settings;
    Ok(())
}
