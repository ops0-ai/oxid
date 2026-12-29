//! The `s3` backend reader (design 0008, 5.2.1): GetObject with the default AWS credential chain
//! (`profile`), then `role_arn` / `assume_role` through STS, or `assume_role_with_web_identity`.
//! Workspaces as OpenTofu lays them out: `key` for `default`, else
//! `<workspace_key_prefix>/<workspace>/<key>` (prefix `env:` by default).

#[cfg(feature = "aws")]
use anyhow::Context;
use anyhow::{bail, Result};

use super::{refuse_settings, text, Read, Settings, Stat};
use crate::state::source::SourceVersion;

/// The object key of `workspace`'s state.
pub fn object_key(settings: &Settings, workspace: &str) -> String {
    let key = text(settings, "key").unwrap_or("");
    match workspace {
        "default" => key.to_string(),
        ws => format!(
            "{}/{ws}/{key}",
            text(settings, "workspace_key_prefix").unwrap_or("env:")
        ),
    }
}

/// The bucket and object key of `workspace`'s state, the settings checked.
fn target<'a>(settings: &'a Settings, workspace: &str) -> Result<(&'a str, String)> {
    check_settings(settings)?;
    let Some(bucket) = text(settings, "bucket") else {
        bail!("backend \"s3\": `bucket` is not set (in the block or -backend-config)");
    };
    if text(settings, "key").is_none() {
        bail!("backend \"s3\": `key` is not set (in the block or -backend-config)");
    }
    Ok((bucket, object_key(settings, workspace)))
}

pub async fn read(settings: &Settings, workspace: &str) -> Result<Read> {
    let (bucket, key) = target(settings, workspace)?;
    let source = format!("s3://{bucket}/{key}");
    let (state, meta) = match fetch(settings, bucket, &key).await? {
        Some((body, meta)) => (Some(body).filter(|s| !s.trim().is_empty()), meta),
        None => (None, SourceVersion::default()),
    };
    Ok(Read {
        version: super::version_of(state.as_deref(), meta),
        state,
        source,
        notes: Vec::new(),
    })
}

/// A Go duration (`1h`, `15m`, `1h30m`, `900s`) in seconds.
fn go_duration(text: &str) -> Option<u64> {
    let (mut total, mut number) = (0u64, String::new());
    for c in text.chars() {
        match c {
            '0'..='9' => number.push(c),
            'h' | 'm' | 's' => {
                let n: u64 = number.parse().ok()?;
                total += n * match c {
                    'h' => 3600,
                    'm' => 60,
                    _ => 1,
                };
                number.clear();
            }
            _ => return None,
        }
    }
    (number.is_empty() && total > 0).then_some(total)
}

#[cfg(feature = "aws")]
async fn fetch(
    settings: &Settings,
    bucket: &str,
    key: &str,
) -> Result<Option<(String, SourceVersion)>> {
    let client = client(settings).await?;
    let resp = match client.get_object().bucket(bucket).key(key).send().await {
        Ok(r) => r,
        Err(e) if e.as_service_error().is_some_and(|e| e.is_no_such_key()) => return Ok(None),
        Err(e) => {
            return Err(sdk_error(e))
                .with_context(|| format!("Failed to fetch state from s3://{bucket}/{key}"));
        }
    };
    let cap = crate::provider::registry::MAX_LARGE;
    let too_large = || anyhow::anyhow!("the S3 state file is larger than {} MiB", cap >> 20);
    if resp.content_length().is_some_and(|l| l > cap as i64) {
        return Err(too_large());
    }
    let meta = SourceVersion {
        etag: resp.e_tag().map(str::to_string),
        version_id: resp.version_id().map(str::to_string),
        ..SourceVersion::default()
    };
    let (mut stream, mut body) = (resp.body, Vec::new());
    while let Some(chunk) = stream
        .try_next()
        .await
        .context("Failed to read S3 response body")?
    {
        if body.len().saturating_add(chunk.len()) > cap {
            return Err(too_large());
        }
        body.extend_from_slice(&chunk);
    }
    let state_json = String::from_utf8(body).context("S3 state file contains invalid UTF-8")?;
    Ok(Some((state_json, meta)))
}

/// `HeadObject` on `workspace`'s state (design 0010, 5.6 and 6.1): its ETag and version id,
/// never its body.
#[cfg(feature = "aws")]
pub(super) async fn stat(settings: &Settings, workspace: &str) -> Result<Stat> {
    let (bucket, key) = target(settings, workspace)?;
    let client = client(settings).await?;
    match client.head_object().bucket(bucket).key(&key).send().await {
        // An empty object holds no state, as `read` says.
        Ok(h) if h.content_length() == Some(0) => Ok(Stat::Missing),
        Ok(h) => Ok(Stat::Found(SourceVersion {
            etag: h.e_tag().map(str::to_string),
            version_id: h.version_id().map(str::to_string),
            ..SourceVersion::default()
        })),
        // A HEAD answer has no body, so the SDK says NotFound for any 404: a missing bucket is
        // no state too (the watch's `source_gone`; a probe says ready, as for a missing key).
        Err(e) if e.as_service_error().is_some_and(|e| e.is_not_found()) => Ok(Stat::Missing),
        Err(aws_sdk_s3::error::SdkError::ServiceError(s))
            if matches!(s.raw().status().as_u16(), 401 | 403) =>
        {
            Ok(Stat::Denied(format!(
                "reading s3://{bucket}/{key} was refused (HTTP {}): the credentials cannot \
                 read this object (S3 also answers 403 for a missing object to a caller without \
                 s3:ListBucket)",
                s.raw().status().as_u16()
            )))
        }
        Err(e) => Err(sdk_error(e))
            .with_context(|| format!("Failed to read the metadata of s3://{bucket}/{key}")),
    }
}

/// An S3 SDK error as its kind, and for an answer its HTTP status, code and message: never the
/// request ids, headers or body the SDK's own rendering holds.
#[cfg(feature = "aws")]
fn sdk_error<E>(
    e: aws_sdk_s3::error::SdkError<E, aws_sdk_s3::config::http::HttpResponse>,
) -> anyhow::Error
where
    E: aws_sdk_s3::error::ProvideErrorMetadata + std::error::Error + 'static,
{
    if let aws_sdk_s3::error::SdkError::ServiceError(s) = &e {
        let status = s.raw().status().as_u16();
        let code = s.err().code().unwrap_or("no error code");
        return match s.err().message() {
            Some(message) => anyhow::anyhow!("service error (HTTP {status}) {code}: {message}"),
            None => anyhow::anyhow!("service error (HTTP {status}) {code}"),
        };
    }
    // The other kinds (construction, timeout, dispatch, response) say why in their sources.
    let mut text = e.to_string();
    let mut source = std::error::Error::source(&e);
    while let Some(s) = source {
        text = format!("{text}: {s}");
        source = s.source();
    }
    anyhow::anyhow!(text)
}

/// An S3 client as the backend settings configure it (region, profile, roles, endpoints).
#[cfg(feature = "aws")]
async fn client(settings: &Settings) -> Result<aws_sdk_s3::Client> {
    use aws_config::{BehaviorVersion, Region};
    let endpoints = settings.get("endpoints").and_then(|e| e.as_object());
    let endpoint = |name: &str, legacy: &str| {
        endpoints
            .and_then(|e| e.get(name))
            .and_then(|v| v.as_str())
            .or(text(settings, legacy))
            .map(str::to_string)
    };
    let region = text(settings, "region").map(|r| Region::new(r.to_string()));
    let mut loader = aws_config::defaults(BehaviorVersion::latest());
    if let Some(r) = &region {
        loader = loader.region(r.clone());
    }
    if let Some(p) = text(settings, "profile") {
        loader = loader.profile_name(p);
    }
    let base = loader.load().await;
    // STS, at `endpoints.sts` when given, for the role to assume.
    let sts_config = match endpoint("sts", "sts_endpoint") {
        Some(url) => base.to_builder().endpoint_url(url).build(),
        None => base.clone(),
    };
    let assume = settings.get("assume_role").and_then(|a| a.as_object());
    let web = (settings.get("assume_role_with_web_identity")).and_then(|a| a.as_object());
    let role = assume
        .and_then(|a| a.get("role_arn"))
        .and_then(|v| v.as_str())
        .or(text(settings, "role_arn"));
    let mut s3 = aws_sdk_s3::config::Builder::from(&base);
    if let Some(role) = role {
        let as_text = |v: &serde_json::Value| match v {
            serde_json::Value::String(s) => Some(s.clone()),
            serde_json::Value::Number(n) => Some(n.to_string()),
            _ => None,
        };
        let field = |name: &str| {
            (assume.and_then(|a| a.get(name)))
                .or(settings.get(name))
                .and_then(as_text)
                .filter(|s| !s.is_empty())
        };
        let mut b = aws_config::sts::AssumeRoleProvider::builder(role)
            .session_name(field("session_name").unwrap_or("oxid".into()))
            .configure(&sts_config);
        if let Some(id) = field("external_id") {
            b = b.external_id(id);
        }
        if let Some(policy) = field("policy") {
            b = b.policy(policy);
        }
        if let Some(d) = field("duration").or(field("assume_role_duration_seconds")) {
            let secs = go_duration(&d)
                .or(d.parse().ok())
                .with_context(|| format!("backend \"s3\": `duration` {d:?} is not a duration"))?;
            b = b.session_length(std::time::Duration::from_secs(secs));
        }
        let tags: Vec<(String, String)> = (assume.and_then(|a| a.get("tags")))
            .and_then(|t| t.as_object())
            .map(|t| {
                (t.iter())
                    .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_string())))
                    .collect()
            })
            .unwrap_or_default();
        if !tags.is_empty() {
            b = b.tags(tags);
        }
        if let Some(r) = &region {
            b = b.region(r.clone());
        }
        s3 = s3.credentials_provider(b.build().await);
    } else if let Some(web) = web {
        let field = |name: &str| {
            web.get(name)
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
        };
        let file = field("web_identity_token_file")
            .map(str::to_string)
            .or(std::env::var("AWS_WEB_IDENTITY_TOKEN_FILE").ok())
            .context(
                "backend \"s3\": assume_role_with_web_identity needs web_identity_token_file",
            )?;
        let role = field("role_arn")
            .context("backend \"s3\": assume_role_with_web_identity needs role_arn")?;
        let provider_config = aws_config::provider_config::ProviderConfig::default()
            .with_region(region.clone().or(base.region().cloned()));
        let mut b = aws_config::web_identity_token::WebIdentityTokenCredentialsProvider::builder()
            .static_configuration(aws_config::web_identity_token::StaticConfiguration {
                web_identity_token_file: file.into(),
                role_arn: role.to_string(),
                session_name: field("session_name").unwrap_or("oxid").to_string(),
            })
            .configure(&provider_config);
        if let Some(policy) = field("policy") {
            b = b.policy(policy);
        }
        s3 = s3.credentials_provider(b.build());
    }
    if let Some(url) = endpoint("s3", "endpoint") {
        s3 = s3.endpoint_url(url);
    }
    if super::flag(settings, "use_path_style") || super::flag(settings, "force_path_style") {
        s3 = s3.force_path_style(true);
    }
    Ok(aws_sdk_s3::Client::from_conf(s3.build()))
}

/// The Terraform workspaces other than `default` with state in this bucket: the
/// `<workspace_key_prefix>/<workspace>/<key>` objects.
#[cfg(feature = "aws")]
pub async fn workspaces(settings: &Settings) -> Result<Vec<String>> {
    let (Some(bucket), Some(key)) = (text(settings, "bucket"), text(settings, "key")) else {
        return Ok(Vec::new());
    };
    let prefix = format!(
        "{}/",
        text(settings, "workspace_key_prefix").unwrap_or("env:")
    );
    let client = client(settings).await?;
    let mut pages = client
        .list_objects_v2()
        .bucket(bucket)
        .prefix(&prefix)
        .into_paginator()
        .send();
    let mut out = Vec::new();
    while let Some(page) = pages.next().await {
        let page = page.map_err(sdk_error)?;
        for o in page.contents() {
            let name = o.key().and_then(|k| k.strip_prefix(&prefix));
            if let Some(ws) = name.and_then(|n| n.strip_suffix(&format!("/{key}"))) {
                if !ws.contains('/') {
                    out.push(ws.to_string());
                }
            }
        }
    }
    Ok(out)
}

#[cfg(not(feature = "aws"))]
pub async fn workspaces(_settings: &Settings) -> Result<Vec<String>> {
    Ok(Vec::new())
}

#[cfg(not(feature = "aws"))]
pub(super) async fn stat(_settings: &Settings, _workspace: &str) -> Result<Stat> {
    Err(not_compiled())
}

#[cfg(not(feature = "aws"))]
async fn fetch(
    _settings: &Settings,
    _bucket: &str,
    _key: &str,
) -> Result<Option<(String, SourceVersion)>> {
    Err(not_compiled())
}

/// The error of a build without the `aws` feature.
#[cfg(not(feature = "aws"))]
fn not_compiled() -> anyhow::Error {
    anyhow::anyhow!(
        "S3 backend support is not compiled in.\n\
         Rebuild with: cargo build --features aws\n\
         Or import through tofu: `TF_WORKSPACE=<workspace> tofu state pull | oxid import tfstate -`"
    )
}

/// Refuse the settings this reader does not take, with no I/O (design 0009, section 8): static
/// credentials and customer keys, and of the roles `source_identity`, an inline web identity
/// token, and an STS endpoint with web identity. [`read`] calls it first.
pub fn check_settings(settings: &Settings) -> Result<()> {
    refuse_settings(
        "s3",
        settings,
        &[
            "sse_customer_key",
            "access_key",
            "secret_key",
            "token",
            "shared_credentials_files",
            "shared_config_files",
        ],
    )?;
    let object = |name: &str| settings.get(name).and_then(|a| a.as_object());
    let (assume, web) = (
        object("assume_role"),
        object("assume_role_with_web_identity"),
    );
    let given = |v: Option<&serde_json::Value>| match v {
        Some(serde_json::Value::String(s)) => !s.is_empty(),
        Some(serde_json::Value::Number(_)) => true,
        _ => false,
    };
    // As `client` chooses: a role (`assume_role.role_arn` or `role_arn`) wins over web identity.
    let role = (assume.and_then(|a| a.get("role_arn")))
        .and_then(|v| v.as_str())
        .or(text(settings, "role_arn"))
        .is_some();
    if role {
        if given(
            assume
                .and_then(|a| a.get("source_identity"))
                .or(settings.get("source_identity")),
        ) {
            bail!(
                "backend \"s3\": oxid does not assume a role with `source_identity` yet. Import \
                 through tofu instead: `TF_WORKSPACE=<workspace> tofu state pull | oxid import \
                 tfstate -`"
            );
        }
    } else if let Some(web) = web {
        if web
            .get("web_identity_token")
            .and_then(|v| v.as_str())
            .is_some_and(|t| !t.is_empty())
        {
            bail!(
                "backend \"s3\": oxid reads the web identity token from a file only: set \
                 `web_identity_token_file` (or AWS_WEB_IDENTITY_TOKEN_FILE) instead of \
                 `web_identity_token`"
            );
        }
        // shortcut: the web identity provider takes no STS endpoint of its own; add one if a
        // private STS endpoint with web identity is asked for.
        let sts = (object("endpoints").and_then(|e| e.get("sts")))
            .and_then(|v| v.as_str())
            .or(text(settings, "sts_endpoint"));
        if sts.is_some() {
            bail!(
                "backend \"s3\": oxid does not use `endpoints.sts` with \
                 assume_role_with_web_identity yet. Import through tofu instead: \
                 `TF_WORKSPACE=<workspace> tofu state pull | oxid import tfstate -`"
            );
        }
    }
    Ok(())
}
