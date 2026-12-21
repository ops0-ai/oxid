use anyhow::{bail, Context, Result};

use crate::config::types::BackendConfig;

/// Fetch Terraform state JSON from a remote backend: `None` when it holds no state yet (a new
/// configuration), an error when it cannot be read.
pub async fn fetch_remote_state(backend: &BackendConfig) -> Result<Option<String>> {
    match backend {
        BackendConfig::S3 {
            role_arn: Some(role),
            ..
        } => bail!(
            "The s3 backend assumes the role {role} (role_arn or assume_role), which oxid does \
             not do yet: read with your own credentials, the bucket could be another account's, \
             so it is not read.\n\
             Import the state yourself: tofu state pull > state.tfstate, then \
             oxid import tfstate state.tfstate"
        ),
        BackendConfig::S3 {
            bucket,
            key,
            region,
            endpoint,
            profile,
            ..
        } => {
            fetch_s3_state(
                bucket,
                key,
                region.as_deref(),
                endpoint.as_deref(),
                profile.as_deref(),
            )
            .await
        }
        BackendConfig::Local { path, .. } => bail!(
            "The local backend has no remote state; import its file: oxid import tfstate {}",
            path.as_deref().unwrap_or("terraform.tfstate")
        ),
        BackendConfig::Unsupported { backend_type } => {
            bail!(
                "Backend type '{}' is not yet supported for remote state import.\n\
                 Supported backends: s3, local\n\
                 Workaround: export the state (terraform state pull > terraform.tfstate) and \
                 run 'oxid import tfstate terraform.tfstate'",
                backend_type
            );
        }
    }
}

/// Terraform state JSON made ready to import or read: today only checked
/// ([`check_importable_tfstate`]). `config_path`: the configuration whose `encryption` block
/// applies (`init`, `sync`, `import tfstate`); `None` for `terraform_remote_state`.
pub fn prepare_tfstate(
    state_json: String,
    config_path: Option<&std::path::Path>,
) -> Result<String> {
    let _ = config_path;
    check_importable_tfstate(&state_json)?;
    Ok(state_json)
}

/// Refuse state that oxid cannot read: OpenTofu's encrypted state parses as JSON but holds
/// no `resources`, so importing it would import nothing and plan everything as new.
pub fn check_importable_tfstate(state_json: &str) -> Result<()> {
    #[derive(serde::Deserialize)]
    struct Probe {
        encrypted_data: Option<serde::de::IgnoredAny>,
    }
    if let Ok(Probe {
        encrypted_data: Some(_),
    }) = serde_json::from_str(state_json)
    {
        bail!(
            "The state is encrypted (OpenTofu state encryption), which oxid cannot read.\n\
             Export it decrypted (tofu state pull > plain.tfstate, with the encryption \
             configured) and import that: oxid import tfstate plain.tfstate"
        );
    }
    Ok(())
}

#[cfg(feature = "s3-backend")]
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

#[cfg(not(feature = "s3-backend"))]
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
