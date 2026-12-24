use anyhow::{bail, Context, Result};

use crate::config::loader::ConfigMode;
use crate::config::types::{BackendConfig, Expression};
use crate::state::backends::{self, Settings};
use crate::state::tofu_encryption::{self, Target};

/// Fetch Terraform state JSON from a remote backend: `None` when it holds no state yet (a new
/// configuration), an error when it cannot be read.
pub async fn fetch_remote_state(backend: &BackendConfig) -> Result<Option<String>> {
    refuse_non_literal(backend)?;
    if let BackendConfig::Local { path, .. } = backend {
        bail!(
            "The local backend has no remote state; import its file: oxid import tfstate {}",
            path.as_deref().unwrap_or("terraform.tfstate")
        );
    }
    let (backend_type, settings) = reader_settings(backend, None)?;
    Ok(backends::read(&backend_type, &settings, "default")
        .await?
        .state)
}

/// A backend's type and its settings as its reader takes them: `json` (every literal argument,
/// `TerraformSettings::backend_settings`) when the parser kept it, else the typed fields.
/// Refuses a setting a read uses that is an expression (L-11).
pub fn reader_settings(
    backend: &BackendConfig,
    json: Option<&Settings>,
) -> Result<(String, Settings)> {
    refuse_non_literal(backend)?;
    let backend_type = match backend {
        BackendConfig::Local { .. } => "local",
        BackendConfig::S3 { .. } => "s3",
        BackendConfig::Other { backend_type, .. } => backend_type.as_str(),
    };
    // An s3 setting that decides what is read or how (nested ones included) must be a literal.
    const S3_READS: &[&str] = &[
        "bucket",
        "key",
        "region",
        "endpoint",
        "endpoints",
        "profile",
        "role_arn",
        "assume_role",
        "assume_role_with_web_identity",
        "workspace_key_prefix",
        "use_path_style",
        "force_path_style",
        "sts_endpoint",
        "access_key",
        "secret_key",
        "token",
        "sse_customer_key",
        "shared_credentials_files",
        "shared_config_files",
    ];
    if let BackendConfig::S3 { non_literal, .. } = backend {
        let top = |a: &String| a.split('.').next().unwrap_or("").to_string();
        if let Some(arg) = non_literal
            .iter()
            .find(|a| S3_READS.contains(&top(a).as_str()))
        {
            bail!(
                "backend \"s3\": `{arg}` is an expression; oxid does not evaluate backend \
                 settings. Import the state yourself: `TF_WORKSPACE=<workspace> tofu state pull \
                 | oxid import tfstate -`"
            );
        }
    }
    if let BackendConfig::Other {
        non_literal,
        backend_type,
        ..
    } = backend
    {
        if let Some(arg) = non_literal.first() {
            bail!(
                "backend \"{backend_type}\": `{arg}` is an expression; oxid does not evaluate \
                 backend settings. Import the state yourself: `TF_WORKSPACE=<workspace> tofu \
                 state pull | oxid import tfstate -`"
            );
        }
    }
    let settings = match (json, backend) {
        (Some(json), _) => json.clone(),
        (None, BackendConfig::S3 { .. }) => s3_settings(backend)?,
        (None, BackendConfig::Local { path, .. }) => {
            let mut s = Settings::new();
            if let Some(p) = path {
                s.insert("path".into(), p.clone().into());
            }
            s
        }
        (
            None,
            BackendConfig::Other {
                backend_type,
                settings,
                non_literal,
            },
        ) => literal_settings(backend_type, settings, non_literal)?,
    };
    Ok((backend_type.to_string(), settings))
}

/// An `s3` backend's settings as its reader takes them.
fn s3_settings(backend: &BackendConfig) -> Result<Settings> {
    let BackendConfig::S3 {
        bucket,
        key,
        region,
        dynamodb_table,
        role_arn,
        endpoint,
        profile,
        assume_role,
        assume_role_with_web_identity,
        workspace_key_prefix,
        use_path_style,
        sts_endpoint,
        non_literal: _,
    } = backend
    else {
        bail!("not an s3 backend");
    };
    let mut settings = Settings::new();
    let texts = [
        ("bucket", Some(bucket)),
        ("key", Some(key)),
        ("region", region.as_ref()),
        ("dynamodb_table", dynamodb_table.as_ref()),
        ("role_arn", role_arn.as_ref()),
        ("endpoint", endpoint.as_ref()),
        ("profile", profile.as_ref()),
        ("workspace_key_prefix", workspace_key_prefix.as_ref()),
        ("sts_endpoint", sts_endpoint.as_ref()),
    ];
    for (name, value) in texts {
        if let Some(v) = value {
            settings.insert(name.to_string(), v.clone().into());
        }
    }
    if *use_path_style {
        settings.insert("use_path_style".to_string(), true.into());
    }
    if let Some(a) = assume_role {
        settings.insert("assume_role".to_string(), serde_json::to_value(a)?);
    }
    if let Some(a) = assume_role_with_web_identity {
        let value = serde_json::to_value(a)?;
        settings.insert("assume_role_with_web_identity".to_string(), value);
    }
    Ok(settings)
}

/// Settings as JSON, refusing any that is an expression (L-11).
fn literal_settings(
    backend_type: &str,
    settings: &std::collections::BTreeMap<String, Expression>,
    non_literal: &[String],
) -> Result<Settings> {
    settings
        .iter()
        .map(|(name, e)| match e {
            Expression::Literal(v) if !non_literal.contains(name) => {
                Ok((name.clone(), v.to_json()))
            }
            _ => bail!(
                "backend \"{backend_type}\": `{name}` is an expression; oxid does not evaluate \
                 backend settings. Import the state yourself: `tofu state pull | oxid import \
                 tfstate -`"
            ),
        })
        .collect()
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
            workspace_key_prefix,
            sts_endpoint,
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
                ("workspace_key_prefix", workspace_key_prefix.as_ref()),
                ("sts_endpoint", sts_endpoint.as_ref()),
            ],
        ),
        BackendConfig::Local { path, non_literal } => {
            ("local", non_literal, vec![("path", path.as_ref())])
        }
        BackendConfig::Other { .. } => return Ok(()),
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
/// 5.9), then checked ([`check_importable_tfstate`]). State in plain text is returned as it is
/// unless an encryption target applies without an `unencrypted` method, as in tofu
/// ([`tofu_encryption::check_plain`]). `config_path`: the configuration being imported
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
    let cfg = tofu_encryption::merge(configured, tofu_encryption::from_env()?);
    if !tofu_encryption::is_encrypted(&state_json) {
        if let Some(cfg) = &cfg {
            tofu_encryption::check_plain(cfg, target)?;
        }
        check_importable_tfstate(&state_json)?;
        return Ok(state_json);
    }
    let Some(cfg) = cfg else {
        bail!(
            "The state is encrypted (OpenTofu state encryption), and no encryption is \
             configured to read it: no `encryption` block and no TF_ENCRYPTION.\n\
             Configure it as for tofu, or pipe it in decrypted, never writing it to disk: \
             `tofu state pull | oxid import tfstate -`"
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
             Pipe it in decrypted, with the encryption configured for tofu, never writing it \
             to disk: `tofu state pull | oxid import tfstate -`"
        );
    }
    Ok(())
}
