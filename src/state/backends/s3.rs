//! The `s3` backend reader (design 0008, 5.2.1; track K1 adds roles and workspaces).

#[cfg(feature = "aws")]
use anyhow::Context;
use anyhow::{bail, Result};

use super::{Read, Settings};

/// The object at `bucket`/`key`, read with the default AWS credential chain.
// shortcut: reads `key` whatever `workspace` is, as import reads the default workspace only;
// K1 adds `workspace_key_prefix`.
pub async fn read(settings: &Settings, _workspace: &str) -> Result<Read> {
    let text = |name: &str| settings.get(name).and_then(|v| v.as_str());
    if let Some(role) = text("role_arn") {
        bail!(
            "The s3 backend assumes the role {role} (role_arn or assume_role), which oxid does \
             not do yet: read with your own credentials, the bucket could be another account's, \
             so it is not read.\n\
             Import the state yourself: tofu state pull > state.tfstate, then \
             oxid import tfstate state.tfstate"
        );
    }
    let (bucket, key) = (text("bucket").unwrap_or(""), text("key").unwrap_or(""));
    let state = fetch_s3_state(
        bucket,
        key,
        text("region"),
        text("endpoint"),
        text("profile"),
    )
    .await?;
    Ok(Read {
        state,
        source: format!("s3://{bucket}/{key}"),
        notes: Vec::new(),
    })
}

#[cfg(feature = "aws")]
async fn fetch_s3_state(
    bucket: &str,
    key: &str,
    region: Option<&str>,
    endpoint: Option<&str>,
    profile: Option<&str>,
) -> Result<Option<String>> {
    let mut config_loader = aws_config::defaults(aws_config::BehaviorVersion::latest());

    if let Some(r) = region {
        config_loader = config_loader.region(aws_config::Region::new(r.to_string()));
    }
    if let Some(p) = profile {
        config_loader = config_loader.profile_name(p);
    }

    let aws_config = config_loader.load().await;

    let mut s3_config_builder = aws_sdk_s3::config::Builder::from(&aws_config);
    if let Some(ep) = endpoint {
        s3_config_builder = s3_config_builder.endpoint_url(ep);
    }

    let client = aws_sdk_s3::Client::from_conf(s3_config_builder.build());

    let resp = match client.get_object().bucket(bucket).key(key).send().await {
        Ok(r) => r,
        Err(e) if e.as_service_error().is_some_and(|e| e.is_no_such_key()) => return Ok(None),
        Err(e) => {
            return Err(e)
                .with_context(|| format!("Failed to fetch state from s3://{bucket}/{key}"))
        }
    };

    let body = resp
        .body
        .collect()
        .await
        .context("Failed to read S3 response body")?;

    let state_json = String::from_utf8(body.into_bytes().to_vec())
        .context("S3 state file contains invalid UTF-8")?;

    Ok(Some(state_json))
}

#[cfg(not(feature = "aws"))]
async fn fetch_s3_state(
    _bucket: &str,
    _key: &str,
    _region: Option<&str>,
    _endpoint: Option<&str>,
    _profile: Option<&str>,
) -> Result<Option<String>> {
    bail!(
        "S3 backend support is not compiled in.\n\
         Rebuild with: cargo build --features s3-backend\n\
         Or download the state file manually and use: oxid import tfstate <path>"
    );
}
