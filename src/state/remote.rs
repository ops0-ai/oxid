use anyhow::{bail, Context, Result};

use crate::config::loader::ConfigMode;
use crate::config::types::BackendConfig;
use crate::state::tofu_encryption::{self, Target};

/// Fetch Terraform state JSON from a remote backend: `None` when it holds no state yet (a new
/// configuration), an error when it cannot be read.
pub async fn fetch_remote_state(backend: &BackendConfig) -> Result<Option<String>> {
    refuse_non_literal(backend)?;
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
        BackendConfig::Unsupported { backend_type } => Err(crate::state::error::Refused::error(
            "unsupported",
            format!(
                "Backend type '{backend_type}' is not yet supported for remote state import.\n\
                     Supported backends: s3, local\n\
                     Workaround: export the state (terraform state pull > terraform.tfstate) and \
                     run 'oxid import tfstate terraform.tfstate'"
            ),
        )),
    }
}

/// Refuse a backend whose settings this read uses are expressions (L-11): the parser keeps an
/// expression as its source text, so reading would look in the wrong place.
fn refuse_non_literal(backend: &BackendConfig) -> Result<()> {
    // The settings a read uses, as parsed (an expression's source text); `dynamodb_table` and
    // the rest are not used to read.
    let (kind, non_literal, used) = match backend {
        BackendConfig::S3 {
            bucket,
            key,
            region,
            endpoint,
            profile,
            role_arn,
            non_literal,
            ..
        } => (
            "s3",
            non_literal,
            vec![
                ("bucket", Some(bucket)),
                ("key", Some(key)),
                ("region", region.as_ref()),
                ("endpoint", endpoint.as_ref()),
                ("profile", profile.as_ref()),
                ("role_arn", role_arn.as_ref()),
                ("assume_role", role_arn.as_ref()),
            ],
        ),
        BackendConfig::Local { path, non_literal } => {
            ("local", non_literal, vec![("path", path.as_ref())])
        }
        BackendConfig::Unsupported { .. } => return Ok(()),
    };
    let value = |arg: &str| used.iter().find(|(a, _)| *a == arg).and_then(|(_, v)| *v);
    match non_literal.iter().find_map(|a| Some((a, value(a)?))) {
        Some((arg, expr)) => bail!(
            "backend \"{kind}\": `{arg}` reads `{expr}`; oxid does not evaluate backend settings. \
             Import the state yourself: `tofu state pull | oxid import tfstate -`"
        ),
        None => Ok(()),
    }
}

/// Terraform state JSON made ready to import or read: OpenTofu-encrypted state decrypted with
/// the configuration's `encryption` block merged with `TF_ENCRYPTION` (design 0007 section
/// 5.9), then checked ([`check_importable_tfstate`]). State in plain text is returned as it is,
/// whatever the encryption configuration says. `config_path`: the configuration being imported
/// into (`init`, `sync`, `import tfstate`), whose `state` target decrypts; `None` for
/// `terraform_remote_state` without its address, read with `TF_ENCRYPTION`'s
/// `remote_state_data_sources { default }` only (see [`prepare_remote_tfstate`]).
pub fn prepare_tfstate(
    state_json: String,
    config_path: Option<&std::path::Path>,
) -> Result<String> {
    match config_path {
        Some(path) => prepare(state_json, Some(path), Target::State),
        None => prepare(state_json, None, Target::RemoteState(None)),
    }
}

/// The state a `terraform_remote_state` data source read, made ready as [`prepare_tfstate`]
/// does: decrypted with the `remote_state_data_sources` target of the root configuration at
/// `root` (merged with `TF_ENCRYPTION`) for the instance at `address`
/// (`data.terraform_remote_state.foo[4]`, `module.m[1].data.terraform_remote_state.bar`).
pub fn prepare_remote_tfstate(
    state_json: String,
    root: &std::path::Path,
    address: &str,
) -> Result<String> {
    // OpenTofu's key: `foo[4]`, `m[1].bar`.
    let key = address.replacen("data.terraform_remote_state.", "", 1);
    let key = key.strip_prefix("module.").unwrap_or(&key);
    prepare(state_json, Some(root), Target::RemoteState(Some(key)))
}

fn prepare(
    state_json: String,
    config_path: Option<&std::path::Path>,
    target: Target,
) -> Result<String> {
    if !tofu_encryption::is_encrypted(&state_json) {
        check_importable_tfstate(&state_json)?;
        return Ok(state_json);
    }
    // Read only now: plain state never needs the configuration's encryption or variables.
    let workspace = match config_path {
        Some(path) if crate::config::loader::detect_mode(path) == ConfigMode::Hcl => Some(
            crate::hcl::parse_directory(path)
                .context("reading the configuration's encryption block")?,
        ),
        _ => None,
    };
    let configured = (workspace.as_ref())
        .and_then(|w| w.terraform_settings.as_ref())
        .and_then(|t| t.encryption.clone());
    let Some(cfg) = tofu_encryption::merge(configured, tofu_encryption::from_env()?) else {
        bail!(
            "The state is encrypted (OpenTofu state encryption), and no encryption is \
             configured to read it: no `encryption` block and no TF_ENCRYPTION.\n\
             Configure it as for tofu, or export the state decrypted (tofu state pull > \
             plain.tfstate) and import that: oxid import tfstate plain.tfstate"
        );
    };
    let vars = std::cell::OnceCell::new();
    let lookup = |name: &str| -> Result<Option<String>> {
        let Some(w) = &workspace else {
            return Ok(None);
        };
        if vars.get().is_none() {
            let _ = vars.set(crate::executor::eval::build_variable_defaults(w)?);
        }
        Ok(
            match vars.get().and_then(|v| v.get(name)).map(|v| v.unmarked()) {
                Some(crate::cty::Value::String(s)) => Some(s.to_string()),
                Some(crate::cty::Value::Null(_)) | None => None,
                Some(_) => bail!("`passphrase`: var.{name} is not a string"),
            },
        )
    };
    let plain = tofu_encryption::decrypt(&state_json, &cfg, target, &lookup)?;
    check_importable_tfstate(&plain)?;
    Ok(plain)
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
            "The state holds OpenTofu's `encrypted_data` without its `encryption_version`, \
             which oxid cannot read.\n\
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
