//! Key providers and the life of a workspace's data key (design 0008, 8.3 and 8.5;
//! ): which key the configuration names, wrapping and
//! unwrapping data keys with it, failing closed when the database's key table does not match,
//! and the `oxid state encryption` commands.
//!
//! The configuration, first match wins: `OXID_STATE_ENCRYPTION` (an `encryption` block, HCL or
//! JSON), the root configuration's `encryption` block merged with `TF_ENCRYPTION` (its `state`
//! target: `pbkdf2`, `aws_kms`, `gcp_kms`, `openbao` or `external` through `aes_gcm`), then
//! `OXID_STATE_PASSPHRASE`.
//! The mode is `OXID_STATE_ENCRYPTION_MODE` (`sensitive`, the default, or `full`). Every runner
//! names them itself: the key table is never trusted for which key or mode to use.

use std::sync::atomic::Ordering::SeqCst;
use std::sync::{Arc, OnceLock};

use anyhow::{anyhow, bail, Context, Result};
use base64::Engine;

use super::backend::StateBackend;
use super::crypto::{self, Dek, KeyRow, KeyState, Mode, Reseal, ResealReport, WorkspaceKeys};
use super::error::Refused;
use crate::config::types::{EncryptionConfig, Expression, Value};

/// OpenTofu's `pbkdf2` minimum, also oxid's.
pub const MIN_PASSPHRASE_LEN: usize = 16;

/// PBKDF2-HMAC-SHA512 rounds, fixed in the client (never read from the database).
const PBKDF2_ROUNDS: u32 = 600_000;

pub const PASSPHRASE_ENV: &str = "OXID_STATE_PASSPHRASE";
pub const OLD_PASSPHRASE_ENV: &str = "OXID_STATE_OLD_PASSPHRASE";
pub const ENCRYPTION_ENV: &str = "OXID_STATE_ENCRYPTION";
pub const OLD_ENCRYPTION_ENV: &str = "OXID_STATE_OLD_ENCRYPTION";
pub const MODE_ENV: &str = "OXID_STATE_ENCRYPTION_MODE";

/// The KMS encryption context of a workspace's data key : the workspace,
/// and the key row, so a wrapped key moved to another row does not unwrap.
pub const CONTEXT_KEY: &str = "oxid_workspace";
const KID_CONTEXT_KEY: &str = "oxid_kid";

/// A key provider, as the configuration names it.
#[derive(Clone)]
pub enum Provider {
    /// Wiped when dropped, as each clone is.
    Passphrase(zeroize::Zeroizing<String>),
    AwsKms {
        key_id: String,
        region: Option<String>,
        profile: Option<String>,
    },
    GcpKms {
        key: String,
        settings: serde_json::Map<String, serde_json::Value>,
    },
    /// `openbao` or `external`: its key encrypts the data key with AES-GCM, as a passphrase's.
    Tofu(super::tofu_encryption::Kp),
}

impl std::fmt::Debug for Provider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.describe())
    }
}

impl Provider {
    /// The `key_provider` column's value.
    pub fn name(&self) -> &'static str {
        match self {
            Provider::Passphrase(_) => "passphrase",
            Provider::AwsKms { .. } => "aws_kms",
            Provider::GcpKms { .. } => "gcp_kms",
            Provider::Tofu(kp) => kp.kind(),
        }
    }

    /// The provider and key, for messages (never the passphrase).
    pub fn describe(&self) -> String {
        match self {
            Provider::Passphrase(_) => "passphrase".to_string(),
            Provider::AwsKms { key_id, .. } => format!("aws_kms {key_id}"),
            Provider::GcpKms { key, .. } => format!("gcp_kms {key}"),
            Provider::Tofu(kp) => format!("{} {}", kp.kind(), kp.key_ref()),
        }
    }

    /// The KMS key it names, as `provider_meta` records it.
    fn key_ref(&self) -> Option<&str> {
        match self {
            Provider::Passphrase(_) | Provider::Tofu(_) => None,
            Provider::AwsKms { key_id, .. } => Some(key_id),
            Provider::GcpKms { key, .. } => Some(key),
        }
    }

    /// Whether `other` is the same key (a rekey must change it). An AWS key alias and the
    /// key's ARN are the same key; an error when KMS cannot tell.
    async fn same_key(&self, other: &Provider) -> Result<bool> {
        Ok(match (self, other) {
            (Provider::Passphrase(a), Provider::Passphrase(b)) => a == b,
            (Provider::Tofu(a), Provider::Tofu(b)) => a == b,
            _ if self.name() != other.name() => false,
            _ => match (self.key_ref(), other.key_ref()) {
                (Some(a), Some(b)) => same_kms_key(self, a, b).await?,
                _ => false,
            },
        })
    }
}

/// Whether KMS keys `a` and `b` of `p`'s provider are one key: the same name, or, for
/// aws_kms, an alias and an ARN (or two aliases) that KMS resolves to the same key ARN.
/// An error (with KMS's reason) when `DescribeKey` fails for either: the caller fails closed.
async fn same_kms_key(p: &Provider, a: &str, b: &str) -> Result<bool> {
    if a == b {
        return Ok(true);
    }
    if !matches!(p, Provider::AwsKms { .. }) {
        return Ok(false);
    }
    let arn = |key: &str| {
        let Provider::AwsKms {
            region, profile, ..
        } = p
        else {
            unreachable!("aws_kms only")
        };
        aws_key_arn(Provider::AwsKms {
            key_id: key.to_string(),
            region: region.clone(),
            profile: profile.clone(),
        })
    };
    let (x, y) = (arn(a).await, arn(b).await);
    match (x, y) {
        (Ok(x), Ok(y)) => Ok(x == y),
        (Err(e), _) | (_, Err(e)) => Err(e.context(format!(
            "cannot tell whether {a} and {b} are the same key (KMS DescribeKey)"
        ))),
    }
}

/// What this runner's configuration names.
#[derive(Clone, Debug)]
pub struct KeyConfig {
    pub provider: Provider,
    pub mode: Mode,
    /// `enforced = true` on the `state` target: never write state unencrypted.
    pub enforced: bool,
}

static CONFIG_DIR: OnceLock<std::path::PathBuf> = OnceLock::new();

/// The root configuration whose `encryption` block names the key (set once, by the CLI).
pub fn set_config_dir(dir: &std::path::Path) {
    let _ = CONFIG_DIR.set(dir.to_path_buf());
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

/// The key this process is configured with, read once.
pub fn configured() -> Result<Option<KeyConfig>> {
    static ONCE: OnceLock<std::result::Result<Option<KeyConfig>, String>> = OnceLock::new();
    ONCE.get_or_init(|| resolve(false).map_err(|e| format!("{e:#}")))
        .clone()
        .map_err(|e| anyhow!("{e}"))
}

/// The old key of `rotate-key` and `rekey`: `OXID_STATE_OLD_ENCRYPTION` or
/// `OXID_STATE_OLD_PASSPHRASE`.
pub fn configured_old() -> Result<Option<KeyConfig>> {
    resolve(true)
}

fn mode() -> Result<Mode> {
    env(MODE_ENV).map_or(Ok(Mode::Sensitive), |m| {
        Mode::parse(&m.to_ascii_lowercase()).context(MODE_ENV)
    })
}

/// Whether this runner names its key or mode in oxid's own variables: then a key that cannot be
/// read is always an error, never "not encrypted".
fn explicit_env() -> bool {
    [PASSPHRASE_ENV, ENCRYPTION_ENV, MODE_ENV]
        .iter()
        .any(|v| env(v).is_some())
}

/// Fail when the key setup is wrong (an unknown key provider or argument, a missing required
/// one, a bad mode): checked before a command downloads providers or changes state. A key whose
/// value only is missing (`passphrase = var.x` without a value) is left to the first state
/// access, which tolerates it where the workspace is not encrypted.
pub fn check_setup() -> Result<()> {
    match configured() {
        Ok(_) => Ok(()),
        Err(e) => match resolve_with(false, true) {
            Ok(_) => Ok(()),
            Err(_) => Err(e),
        },
    }
}

fn resolve(old: bool) -> Result<Option<KeyConfig>> {
    resolve_with(old, false)
}

/// [`resolve`]; `placeholders`: every variable a key provider reads has a value (a setup check).
fn resolve_with(old: bool, placeholders: bool) -> Result<Option<KeyConfig>> {
    let placeholder = |_: &str| -> Result<Option<String>> { Ok(Some("x".repeat(32))) };
    let mode = mode()?;
    let (block_env, pass_env) = match old {
        true => (OLD_ENCRYPTION_ENV, OLD_PASSPHRASE_ENV),
        false => (ENCRYPTION_ENV, PASSPHRASE_ENV),
    };
    let passphrase = |p: String| -> Result<KeyConfig> {
        if env("OXID_STATE_ENCRYPTION_KEY").is_some_and(|k| k == p) {
            bail!(
                "{pass_env} equals OXID_STATE_ENCRYPTION_KEY, the key 0.10 sends to the database \
                 server: choose another passphrase"
            );
        }
        Ok(KeyConfig {
            provider: Provider::Passphrase(p.into()),
            mode,
            enforced: false,
        })
    };
    // `enforced` of the configuration's block counts whichever source names the key.
    let enforced = !old && block_enforced();
    if let Some(text) = env(block_env) {
        let cfg = super::tofu_encryption::parse(&text).context(block_env)?;
        let none = |_: &str| -> Result<Option<String>> { Ok(None) };
        let vars: &dyn Fn(&str) -> Result<Option<String>> = match placeholders {
            true => &placeholder,
            false => &none,
        };
        let found = from_block(&cfg, mode, vars).context(block_env)?;
        if found.is_none() && cfg.state.as_ref().is_some_and(|s| s.enforced) {
            bail!(
                "{block_env} sets `enforced = true`, and its state method encrypts nothing oxid \
                 can use: configure a pbkdf2, aws_kms, gcp_kms, openbao or external key provider"
            );
        }
        return Ok(found.map(|c| KeyConfig {
            enforced: c.enforced || enforced,
            ..c
        }));
    }
    if !old {
        let (cfg, vars) = root_block()?;
        if let Some(cfg) = cfg {
            let vars: &dyn Fn(&str) -> Result<Option<String>> = match placeholders {
                true => &placeholder,
                false => &vars,
            };
            if let Some(found) = from_block(&cfg, mode, vars)? {
                return Ok(Some(found));
            }
            // The block names no key oxid uses (`unencrypted`): its `enforced` still counts.
            if cfg.state.as_ref().is_some_and(|s| s.enforced) && env(pass_env).is_none() {
                bail!(
                    "terraform.encryption.state sets `enforced = true`, and its method encrypts \
                     nothing oxid can use: configure a pbkdf2, aws_kms, gcp_kms, openbao or \
                     external key provider, or set {PASSPHRASE_ENV}"
                );
            }
        }
    }
    Ok(env(pass_env)
        .map(passphrase)
        .transpose()?
        .map(|c| KeyConfig { enforced, ..c }))
}

type Vars = Box<dyn Fn(&str) -> Result<Option<String>>>;

/// The `TF_VAR_<name>` of every variable a key provider of the encryption configuration reads
/// (`passphrase = var.pass`), and `BAO_TOKEN` with an `openbao` key provider: secrets that no
/// child process receives (`provenance::child_env`). A key provider reads no `local`.
pub fn key_variable_envs() -> Vec<String> {
    static ONCE: OnceLock<Vec<String>> = OnceLock::new();
    ONCE.get_or_init(|| {
        let mut blocks: Vec<EncryptionConfig> =
            root_block().ok().and_then(|(c, _)| c).into_iter().collect();
        for var in [ENCRYPTION_ENV, OLD_ENCRYPTION_ENV] {
            if let Some(c) = env(var).and_then(|t| super::tofu_encryption::parse(&t).ok()) {
                blocks.push(c);
            }
        }
        let providers = || blocks.iter().flat_map(|c| c.key_providers.iter());
        let mut out: Vec<String> = providers()
            .flat_map(|kp| kp.config.values())
            .filter_map(|e| match e {
                Expression::Reference(p) if p.len() == 2 && p[0] == "var" => {
                    Some(format!("TF_VAR_{}", p[1]))
                }
                _ => None,
            })
            .collect();
        // An `openbao` key provider without `token` reads BAO_TOKEN.
        if providers().any(|kp| kp.kind == "openbao") {
            out.push("BAO_TOKEN".to_string());
        }
        out.sort();
        out.dedup();
        out
    })
    .clone()
}

/// Whether the configuration's `state` target (merged with `TF_ENCRYPTION`) sets `enforced`.
fn block_enforced_strict() -> bool {
    match root_block() {
        Ok((cfg, _)) => cfg.and_then(|c| c.state).is_some_and(|t| t.enforced),
        Err(_) => true,
    }
}

fn block_enforced() -> bool {
    root_block()
        .ok()
        .and_then(|(cfg, _)| cfg)
        .and_then(|c| c.state)
        .is_some_and(|t| t.enforced)
}

/// The root configuration's `encryption` block merged with `TF_ENCRYPTION`, and its variables.
fn root_block() -> Result<(Option<EncryptionConfig>, Vars)> {
    use crate::config::loader::{detect_mode, has_config, ConfigMode};
    let dir = CONFIG_DIR.get();
    let workspace = match dir {
        Some(d) if detect_mode(d) == ConfigMode::Hcl && has_config(d) => {
            crate::hcl::parse_directory(d).ok()
        }
        _ => None,
    };
    let configured = (workspace.as_ref())
        .and_then(|w| w.terraform_settings.as_ref())
        .and_then(|t| t.encryption.clone());
    let cfg = super::tofu_encryption::merge(configured, super::tofu_encryption::from_env()?);
    // Only a key provider that reads a variable fails on the variables (an invalid or unset
    // one): `init` of any other configuration behaves as without a key.
    let vars = workspace
        .map(|w| crate::executor::eval::build_variable_defaults(&w).map_err(|e| format!("{e:#}")))
        .unwrap_or_else(|| Ok(Default::default()));
    let lookup = move |name: &str| -> Result<Option<String>> {
        let vars = vars.as_ref().map_err(|e| anyhow!("{e}"))?;
        Ok(match vars.get(name).map(|v| v.unmarked()) {
            Some(crate::cty::Value::String(s)) => Some(s.to_string()),
            Some(crate::cty::Value::Null(_)) | None => None,
            Some(_) => bail!("`passphrase`: var.{name} is not a string"),
        })
    };
    Ok((cfg, Box::new(lookup)))
}

/// The key provider of `cfg`'s `state` target, `None` when it names none oxid uses.
fn from_block(
    cfg: &EncryptionConfig,
    mode: Mode,
    vars: &dyn Fn(&str) -> Result<Option<String>>,
) -> Result<Option<KeyConfig>> {
    let Some(target) = &cfg.state else {
        return Ok(None);
    };
    let Some((kind, name)) = reference(target.method.as_ref(), "method") else {
        bail!("encryption.state: `method` must be method.<type>.<name>");
    };
    if kind == "unencrypted" {
        return Ok(None);
    }
    let method = cfg
        .methods
        .iter()
        .find(|m| m.kind == kind && m.name == name)
        .with_context(|| format!("encryption: no method \"{kind}\" \"{name}\""))?;
    if kind != "aes_gcm" {
        bail!("encryption: oxid encrypts its state with the aes_gcm method only, not {kind}");
    }
    let Some((kp_kind, kp_name)) = reference(method.config.get("keys"), "key_provider") else {
        bail!("method.aes_gcm.{name}: `keys` must be key_provider.<type>.<name>");
    };
    let kp = cfg
        .key_providers
        .iter()
        .find(|k| k.kind == kp_kind && k.name == kp_name)
        .with_context(|| format!("encryption: no key_provider \"{kp_kind}\" \"{kp_name}\""))?;
    // An argument oxid would ignore (another role, endpoint or credential) is refused: the key
    // would be reached some other way than the configuration says.
    let known: &[&str] = match kp_kind.as_str() {
        "aws_kms" | "gcp_kms" => super::tofu_encryption::known_args(&kp_kind).unwrap_or_default(),
        _ => &[],
    };
    if let Some(other) = kp.config.keys().find(|k| {
        !known.is_empty() && *k != "encrypted_metadata_alias" && !known.contains(&k.as_str())
    }) {
        bail!(
            "key_provider.{kp_kind}.{kp_name}: oxid does not support `{other}` for its own state \
             key yet; remove it, or use a passphrase"
        );
    }
    if kp_kind == "aws_kms"
        && kp
            .config
            .get("key_spec")
            .is_some_and(|v| !matches!(v, Expression::Literal(Value::String(s)) if s == "AES_256"))
    {
        bail!("key_provider.aws_kms.{kp_name}: oxid's data keys are AES_256 (`key_spec`)");
    }
    let literal = |key: &str| -> Result<Option<String>> {
        match kp.config.get(key) {
            None => Ok(None),
            Some(Expression::Literal(Value::String(s))) => Ok(Some(s.clone())),
            Some(Expression::Reference(p)) if p.len() == 2 && p[0] == "var" => vars(&p[1]),
            Some(_) => bail!(
                "key_provider.{kp_kind}.{kp_name}: `{key}` must be a literal string or var.NAME"
            ),
        }
    };
    let provider = match kp_kind.as_str() {
        "pbkdf2" => {
            Provider::Passphrase(super::tofu_encryption::key_provider_passphrase(kp, vars)?.into())
        }
        "aws_kms" => Provider::AwsKms {
            key_id: literal("kms_key_id")?.with_context(|| {
                format!("key_provider.aws_kms.{kp_name}: `kms_key_id` is required")
            })?,
            region: literal("region")?,
            profile: literal("profile")?,
        },
        "gcp_kms" => {
            let key = literal("kms_encryption_key")?.with_context(|| {
                format!("key_provider.gcp_kms.{kp_name}: `kms_encryption_key` is required")
            })?;
            let mut settings = serde_json::Map::new();
            for k in ["access_token", "credentials", "impersonate_service_account"] {
                if let Some(v) = literal(k)? {
                    settings.insert(k.to_string(), v.into());
                }
            }
            let delegates = kp.config.get("impersonate_service_account_delegates");
            if let Some(d) = super::tofu_encryption::list(delegates).with_context(|| {
                format!("key_provider.gcp_kms.{kp_name}: `impersonate_service_account_delegates`")
            })? {
                settings.insert("impersonate_service_account_delegates".into(), d.into());
            }
            Provider::GcpKms { key, settings }
        }
        "openbao" | "external" => Provider::Tofu(
            super::tofu_encryption::Kp::resolve(kp, vars)
                .with_context(|| format!("key_provider.{kp_kind}.{kp_name}"))?,
        ),
        other => bail!(
            "key_provider.{other}.{kp_name}: oxid's state is encrypted with pbkdf2, aws_kms, \
             gcp_kms, openbao or external keys, not {other}"
        ),
    };
    Ok(Some(KeyConfig {
        provider,
        mode,
        enforced: target.enforced,
    }))
}

fn reference(expr: Option<&Expression>, root: &str) -> Option<(String, String)> {
    let parts: Vec<String> = match expr {
        Some(Expression::Reference(p)) => p.clone(),
        Some(Expression::Literal(Value::String(s))) => s.split('.').map(str::to_string).collect(),
        _ => return None,
    };
    match parts.as_slice() {
        [r, ty, name] if r == root => Some((ty.clone(), name.clone())),
        _ => None,
    }
}

// ─── Wrapping ────────────────────────────────────────────────────────────────

fn pbkdf2_rounds() -> u32 {
    // Debug builds only (the suite runs hundreds of commands): fewer rounds.
    if cfg!(debug_assertions) {
        if let Some(n) = env("OXID_TEST_PBKDF2_ROUNDS").and_then(|n| n.parse().ok()) {
            return n;
        }
    }
    PBKDF2_ROUNDS
}

/// The passphrase KEK's associated data: the row it wraps.
fn dek_aad(ws: &str, kid: &str) -> Vec<u8> {
    format!("oxid-dek-1\n{ws}\n{kid}").into_bytes()
}

fn kek(pass: &str, salt: &[u8]) -> [u8; 32] {
    let mut k = [0u8; 32];
    pbkdf2::pbkdf2_hmac::<sha2::Sha512>(pass.as_bytes(), salt, pbkdf2_rounds(), &mut k);
    k
}

fn b64(b: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(b)
}

fn unb64(s: &str) -> Result<Vec<u8>> {
    base64::engine::general_purpose::STANDARD
        .decode(s)
        .map_err(|_| anyhow!("invalid base64"))
}

/// `dek` wrapped by `p` for workspace `ws`, row `kid`: the wrapped bytes and `provider_meta`.
pub async fn wrap(p: &Provider, ws: &str, kid: &str, dek: &Dek) -> Result<(Vec<u8>, String)> {
    match p {
        Provider::Passphrase(pass) => {
            use aes_gcm::aead::rand_core::RngCore;
            use aes_gcm::aead::{Aead, KeyInit, Payload};
            if pass.chars().count() < MIN_PASSPHRASE_LEN {
                bail!(
                    "the passphrase must be at least {MIN_PASSPHRASE_LEN} characters (OpenTofu's \
                     pbkdf2 minimum); `openssl rand -base64 32` makes one"
                );
            }
            let mut salt = [0u8; 16];
            aes_gcm::aead::OsRng.fill_bytes(&mut salt);
            let (pass, salt_v) = (pass.clone(), salt.to_vec());
            let mut k = tokio::task::spawn_blocking(move || kek(&pass, &salt_v)).await?;
            let nonce = <aes_gcm::Aes256Gcm as aes_gcm::aead::AeadCore>::generate_nonce(
                &mut aes_gcm::aead::OsRng,
            );
            let sealed = aes_gcm::Aes256Gcm::new_from_slice(&k)?
                .encrypt(
                    &nonce,
                    Payload {
                        msg: &dek.0,
                        aad: &dek_aad(ws, kid),
                    },
                )
                .map_err(|_| anyhow!("wrapping the data key failed"));
            zeroize::Zeroize::zeroize(&mut k);
            let meta = serde_json::json!({ "salt": b64(&salt), "kdf": "pbkdf2-hmac-sha512" });
            Ok(([&nonce[..], &sealed?].concat(), meta.to_string()))
        }
        Provider::AwsKms { key_id, .. } => {
            let wrapped = aws_encrypt(p, ws, kid, &dek.0).await?;
            let meta = serde_json::json!({ "kms_key_id": key_id });
            Ok((wrapped, meta.to_string()))
        }
        Provider::GcpKms { key, settings } => {
            let body = serde_json::json!({
                "plaintext": b64(&dek.0),
                "additionalAuthenticatedData": b64(format!("{ws}\n{kid}").as_bytes()),
            });
            let out = gcp_call(key, settings, "encrypt", body).await?;
            let ct = out["ciphertext"]
                .as_str()
                .context("gcp_kms: no ciphertext in the encrypt response")?;
            let meta = serde_json::json!({ "kms_encryption_key": key });
            Ok((unb64(ct)?, meta.to_string()))
        }
        Provider::Tofu(kp) => {
            let (mut k, key_meta) = kp.encryption_key().await?;
            let nonce = <aes_gcm::Aes256Gcm as aes_gcm::aead::AeadCore>::generate_nonce(
                &mut aes_gcm::aead::OsRng,
            );
            let sealed = super::tofu_encryption::gcm(&k, true, &nonce, &dek_aad(ws, kid), &dek.0);
            zeroize::Zeroize::zeroize(&mut k);
            let sealed = sealed?.context("wrapping the data key failed")?;
            let meta = serde_json::json!({ "key_provider_meta": key_meta });
            Ok(([&nonce[..], &sealed].concat(), meta.to_string()))
        }
    }
}

/// The DEK of `row`, unwrapped by `p`. A wrong passphrase is `encryption_key_invalid`; a KMS
/// that refuses is `encryption_key_missing` with the cloud's reason.
pub async fn unwrap(p: &Provider, row: &KeyRow) -> Result<Dek> {
    let dek = zeroize::Zeroizing::new(match p {
        Provider::Passphrase(pass) => {
            use aes_gcm::aead::{Aead, KeyInit, Payload};
            let meta: serde_json::Value =
                serde_json::from_str(row.provider_meta.as_deref().unwrap_or("{}"))
                    .context("invalid key metadata")?;
            let salt = unb64(meta["salt"].as_str().context("the key row has no salt")?)?;
            let pass = pass.clone();
            let mut k = tokio::task::spawn_blocking(move || kek(&pass, &salt)).await?;
            if row.wrapped_dek.len() < 12 {
                bail!("the key row's wrapped key is corrupt");
            }
            let (nonce, msg) = row.wrapped_dek.split_at(12);
            let plain = aes_gcm::Aes256Gcm::new_from_slice(&k)?.decrypt(
                aes_gcm::Nonce::from_slice(nonce),
                Payload {
                    msg,
                    aad: &dek_aad(&row.workspace_id, &row.kid),
                },
            );
            zeroize::Zeroize::zeroize(&mut k);
            plain.map_err(|_| {
                Refused::with_details(
                    "encryption_key_invalid",
                    format!(
                        "the configured passphrase does not open key {} of this workspace: it is \
                         the wrong passphrase, or the key row was changed. Nothing was written.",
                        row.kid
                    ),
                    serde_json::json!({ "kid": row.kid, "key_provider": "passphrase" }),
                )
            })?
        }
        Provider::AwsKms { .. } => {
            aws_decrypt(p, &row.workspace_id, &row.kid, &row.wrapped_dek).await?
        }
        Provider::GcpKms { key, settings } => {
            let body = serde_json::json!({
                "ciphertext": b64(&row.wrapped_dek),
                "additionalAuthenticatedData":
                    b64(format!("{}\n{}", row.workspace_id, row.kid).as_bytes()),
            });
            let out = gcp_call(key, settings, "decrypt", body).await?;
            unb64(out["plaintext"].as_str().context("gcp_kms: no plaintext")?)?
        }
        Provider::Tofu(kp) => {
            let meta: serde_json::Value =
                serde_json::from_str(row.provider_meta.as_deref().unwrap_or("{}"))
                    .context("invalid key metadata")?;
            let mut k = kp
                .decryption_key(Some(meta["key_provider_meta"].clone()))
                .await?;
            if row.wrapped_dek.len() < 12 {
                bail!("the key row's wrapped key is corrupt");
            }
            let (nonce, msg) = row.wrapped_dek.split_at(12);
            let plain = super::tofu_encryption::gcm(
                &k,
                false,
                nonce,
                &dek_aad(&row.workspace_id, &row.kid),
                msg,
            );
            zeroize::Zeroize::zeroize(&mut k);
            plain?.ok_or_else(|| {
                Refused::with_details(
                    "encryption_key_invalid",
                    format!(
                        "the configured {} key does not open key {} of this workspace: it is \
                         another key, or the key row was changed. Nothing was written.",
                        kp.kind(),
                        row.kid
                    ),
                    serde_json::json!({ "kid": row.kid, "key_provider": kp.kind() }),
                )
            })?
        }
    });
    let dek: [u8; 32] = dek
        .as_slice()
        .try_into()
        .map_err(|_| anyhow!("the unwrapped data key is not 32 bytes"))?;
    Ok(Dek(dek))
}

fn kms_refused(provider: &Provider, reason: String) -> anyhow::Error {
    // The service's own text often ends a sentence ("... project."): one period, not two.
    let reason = reason.trim_end().trim_end_matches('.').to_string();
    let hint = match provider {
        Provider::AwsKms { .. } => {
            "policy (a key scheduled for deletion is undone with `aws kms cancel-key-deletion`)"
        }
        Provider::GcpKms { .. } => {
            "permissions (a destroyed or disabled key version is restored with `gcloud kms keys \
             versions restore` and `gcloud kms keys versions enable`)"
        }
        _ => "policy",
    };
    Refused::with_details(
        "encryption_key_missing",
        format!(
            "{} refused the data key: {reason}. Check the credentials and the key {hint}. \
             Nothing was written.",
            provider.describe()
        ),
        serde_json::json!({ "key_provider": provider.name(), "reason": reason }),
    )
}

#[cfg(feature = "aws")]
async fn aws_client(p: &Provider) -> Result<aws_sdk_kms::Client> {
    let Provider::AwsKms {
        region, profile, ..
    } = p
    else {
        bail!("not an aws_kms key provider");
    };
    let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
    if let Some(r) = region {
        loader = loader.region(aws_config::Region::new(r.clone()));
    }
    if let Some(profile) = profile {
        loader = loader.profile_name(profile);
    }
    // As GCP KMS: a stalled endpoint fails the call instead of hanging the run.
    let bound = match crate::executor::test_fault("short-timeout", "kms") {
        true => std::time::Duration::from_secs(2),
        false => std::time::Duration::from_secs(30),
    };
    let timeouts = aws_config::timeout::TimeoutConfig::builder()
        .connect_timeout(std::time::Duration::from_secs(10).min(bound))
        .operation_attempt_timeout(bound)
        .operation_timeout(bound * 2)
        .build();
    Ok(aws_sdk_kms::Client::new(
        &loader.timeout_config(timeouts).load().await,
    ))
}

#[cfg(feature = "aws")]
async fn aws_encrypt(p: &Provider, ws: &str, kid: &str, dek: &[u8]) -> Result<Vec<u8>> {
    let Provider::AwsKms { key_id, .. } = p else {
        bail!("not an aws_kms key provider");
    };
    let out = aws_client(p)
        .await?
        .encrypt()
        .key_id(key_id)
        .plaintext(aws_sdk_kms::primitives::Blob::new(dek.to_vec()))
        .encryption_context(CONTEXT_KEY, ws)
        .encryption_context(KID_CONTEXT_KEY, kid)
        .send()
        .await
        .map_err(|e| aws_failure(p, &e))?;
    Ok(out
        .ciphertext_blob()
        .context("aws_kms: no ciphertext")?
        .as_ref()
        .to_vec())
}

#[cfg(feature = "aws")]
async fn aws_decrypt(p: &Provider, ws: &str, kid: &str, wrapped: &[u8]) -> Result<Vec<u8>> {
    let Provider::AwsKms { key_id, .. } = p else {
        bail!("not an aws_kms key provider");
    };
    // The configured key, never one the database names: a swapped wrapped key fails here.
    let out = aws_client(p)
        .await?
        .decrypt()
        .key_id(key_id)
        .ciphertext_blob(aws_sdk_kms::primitives::Blob::new(wrapped.to_vec()))
        .encryption_context(CONTEXT_KEY, ws)
        .encryption_context(KID_CONTEXT_KEY, kid)
        .send()
        .await
        .map_err(|e| aws_failure(p, &e))?;
    Ok(out
        .plaintext()
        .context("aws_kms: no plaintext")?
        .as_ref()
        .to_vec())
}

/// KMS `GenerateDataKey` of `p`'s key (OpenTofu's aws_kms key provider, no encryption
/// context): the data key and its ciphertext blob.
#[cfg(feature = "aws")]
pub(crate) async fn aws_generate_data_key(p: &Provider, spec: &str) -> Result<(Vec<u8>, Vec<u8>)> {
    let Provider::AwsKms { key_id, .. } = p else {
        bail!("not an aws_kms key provider");
    };
    let out = aws_client(p)
        .await?
        .generate_data_key()
        .key_id(key_id)
        .key_spec(aws_sdk_kms::types::DataKeySpec::from(spec))
        .send()
        .await
        .map_err(|e| aws_failure(p, &e))?;
    let plain = out.plaintext().context("aws_kms: no plaintext")?;
    let blob = out.ciphertext_blob().context("aws_kms: no ciphertext")?;
    Ok((plain.as_ref().to_vec(), blob.as_ref().to_vec()))
}

/// KMS `Decrypt` of a blob `GenerateDataKey` made with `p`'s key (no encryption context).
#[cfg(feature = "aws")]
pub(crate) async fn aws_decrypt_blob(p: &Provider, blob: &[u8]) -> Result<Vec<u8>> {
    let Provider::AwsKms { key_id, .. } = p else {
        bail!("not an aws_kms key provider");
    };
    let out = aws_client(p)
        .await?
        .decrypt()
        .key_id(key_id)
        .ciphertext_blob(aws_sdk_kms::primitives::Blob::new(blob.to_vec()))
        .send()
        .await
        .map_err(|e| aws_failure(p, &e))?;
    Ok(out
        .plaintext()
        .context("aws_kms: no plaintext")?
        .as_ref()
        .to_vec())
}

/// The ARN of `p`'s key (an alias, alias ARN, key id or key ARN), from KMS `DescribeKey`.
#[cfg(feature = "aws")]
async fn aws_key_arn(p: Provider) -> Result<String> {
    let Provider::AwsKms { key_id, .. } = &p else {
        bail!("not an aws_kms key provider");
    };
    let out = aws_client(&p)
        .await?
        .describe_key()
        .key_id(key_id)
        .send()
        .await
        .map_err(|e| anyhow!("{key_id}: {}", aws_reason(&e)))?;
    (out.key_metadata().and_then(|m| m.arn()))
        .map(str::to_string)
        .with_context(|| format!("{key_id}: KMS returned no key ARN"))
}

#[cfg(not(feature = "aws"))]
pub(crate) async fn aws_generate_data_key(_: &Provider, _: &str) -> Result<(Vec<u8>, Vec<u8>)> {
    bail!("aws_kms needs oxid built with the `aws` feature")
}

#[cfg(not(feature = "aws"))]
pub(crate) async fn aws_decrypt_blob(_: &Provider, _: &[u8]) -> Result<Vec<u8>> {
    bail!("aws_kms needs oxid built with the `aws` feature")
}

#[cfg(not(feature = "aws"))]
async fn aws_key_arn(_: Provider) -> Result<String> {
    bail!("aws_kms needs oxid built with the `aws` feature")
}

/// A failed AWS KMS call: unanswered (a timeout, no connection) is said as that, not as a
/// refusal of the key.
#[cfg(feature = "aws")]
fn aws_failure<E, R>(p: &Provider, e: &aws_sdk_kms::error::SdkError<E, R>) -> anyhow::Error
where
    E: std::error::Error + aws_sdk_kms::error::ProvideErrorMetadata + 'static,
    R: std::fmt::Debug,
{
    use aws_sdk_kms::error::SdkError;
    let endpoint = match p {
        Provider::AwsKms {
            region: Some(r), ..
        } => format!("AWS KMS in {r}"),
        _ => "AWS KMS".to_string(),
    };
    match e {
        SdkError::TimeoutError(_) => kms_unreachable(p, &endpoint, "the call timed out".into()),
        SdkError::DispatchFailure(d) if d.is_timeout() => {
            kms_unreachable(p, &endpoint, "the call timed out".into())
        }
        SdkError::DispatchFailure(d) if d.is_io() => {
            kms_unreachable(p, &endpoint, format!("it could not be reached ({e:?})"))
        }
        SdkError::ServiceError(s) => kms_refused(p, aws_reason(s.err())),
        _ => kms_refused(p, format!("{e}")),
    }
}

/// A key provider that did not answer: `endpoint` and why.
fn kms_unreachable(provider: &Provider, endpoint: &str, why: String) -> anyhow::Error {
    Refused::with_details(
        "encryption_key_missing",
        format!(
            "{} did not answer for the data key: {endpoint}: {why}. Check the network path to \
             it (proxy, firewall, VPC endpoint) and run the command again. Nothing was written.",
            provider.describe()
        ),
        serde_json::json!({ "key_provider": provider.name(), "endpoint": endpoint, "reason": why }),
    )
}

#[cfg(feature = "aws")]
fn aws_reason<E: std::error::Error + aws_sdk_kms::error::ProvideErrorMetadata>(e: &E) -> String {
    match (e.code(), e.message()) {
        (Some(c), Some(m)) => format!("{c}: {m}"),
        (Some(c), None) => c.to_string(),
        _ => format!("{e}"),
    }
}

#[cfg(not(feature = "aws"))]
async fn aws_encrypt(_: &Provider, _: &str, _: &str, _: &[u8]) -> Result<Vec<u8>> {
    bail!("aws_kms needs oxid built with the `aws` feature")
}

#[cfg(not(feature = "aws"))]
async fn aws_decrypt(_: &Provider, _: &str, _: &str, _: &[u8]) -> Result<Vec<u8>> {
    bail!("aws_kms needs oxid built with the `aws` feature")
}

/// `cryptoKeys.<op>` of Cloud KMS key `key` (`projects/../cryptoKeys/..`).
/// The most one Cloud KMS call may take, token fetch (and impersonation) included: each of its
/// requests has its own timeout, and together they could hold a command for minutes (#201).
const GCP_KMS_DEADLINE: std::time::Duration = std::time::Duration::from_secs(45);

/// [`GCP_KMS_DEADLINE`]; debug builds take `OXID_TEST_KMS_DEADLINE_MS` (the suite's stub that
/// never answers).
fn gcp_kms_deadline() -> std::time::Duration {
    let test = cfg!(debug_assertions)
        .then(|| env("OXID_TEST_KMS_DEADLINE_MS")?.parse().ok())
        .flatten();
    test.map_or(GCP_KMS_DEADLINE, std::time::Duration::from_millis)
}

pub(crate) async fn gcp_call(
    key: &str,
    settings: &serde_json::Map<String, serde_json::Value>,
    op: &str,
    body: serde_json::Value,
) -> Result<serde_json::Value> {
    let deadline = gcp_kms_deadline();
    match tokio::time::timeout(deadline, gcp_call_within(key, settings, op, body)).await {
        Ok(out) => out,
        Err(_) => Err(kms_unreachable(
            &Provider::GcpKms {
                key: key.to_string(),
                settings: settings.clone(),
            },
            "Google's token service or Cloud KMS",
            format!("no answer within {} s", deadline.as_secs_f32()),
        )),
    }
}

async fn gcp_call_within(
    key: &str,
    settings: &serde_json::Map<String, serde_json::Value>,
    op: &str,
    body: serde_json::Value,
) -> Result<serde_json::Value> {
    let provider = Provider::GcpKms {
        key: key.to_string(),
        settings: settings.clone(),
    };
    if !key.starts_with("projects/") || key.contains(['?', '#', ' ']) || key.contains("..") {
        bail!("gcp_kms: `kms_encryption_key` must be projects/<p>/locations/<l>/keyRings/<r>/cryptoKeys/<k>");
    }
    // GOOGLE_OAUTH_ACCESS_TOKEN stands for `access_token`; with `impersonate_service_account`
    // it is the source token, as in OpenTofu.
    let mut settings = settings.clone();
    if let (None, Some(t)) = (
        settings.get("access_token"),
        env("GOOGLE_OAUTH_ACCESS_TOKEN"),
    ) {
        settings.insert("access_token".into(), t.into());
    }
    let token = crate::cloud_auth::gcp::access_token(
        &settings,
        &["https://www.googleapis.com/auth/cloudkms"],
    )
    .await
    .map_err(|e| kms_refused(&provider, format!("{e:#}")))?;
    // Debug builds only: the suite's offline stub of Cloud KMS.
    let base = match cfg!(debug_assertions) {
        true => env("OXID_TEST_GCP_KMS_ENDPOINT"),
        false => None,
    };
    let base = base.as_deref().unwrap_or("https://cloudkms.googleapis.com");
    let url = format!("{base}/v1/{key}:{op}");
    let client = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(10))
        .build()
        .context("building the Cloud KMS client")?;
    let resp = client
        .post(&url)
        .bearer_auth(token)
        .json(&body)
        .timeout(std::time::Duration::from_secs(30))
        .send()
        .await
        .map_err(|e| match e.is_timeout() || e.is_connect() {
            true => kms_unreachable(
                &provider,
                &format!("Cloud KMS at {base}"),
                match e.is_timeout() {
                    true => "the call timed out".to_string(),
                    false => format!("it could not be reached ({e})"),
                },
            ),
            false => kms_refused(&provider, format!("{e}")),
        })?;
    let status = resp.status();
    let json =
        crate::provider::registry::read_json_capped(resp, crate::provider::registry::MAX_TOKEN)
            .await
            .unwrap_or_default();
    if !status.is_success() {
        let msg = json["error"]["message"].as_str().unwrap_or("").to_string();
        return Err(kms_refused(&provider, format!("HTTP {status}: {msg}")));
    }
    Ok(json)
}

/// Run `f` to completion from synchronous code (reading a sealed file).
pub(crate) fn block_on<F: std::future::Future>(f: F) -> Result<F::Output> {
    match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            Ok(tokio::task::block_in_place(|| h.block_on(f)))
        }
        Ok(_) => bail!("a sealed file is read from a single-threaded runtime"),
        Err(_) => Ok(tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(f)),
    }
}

// ─── Unlocking a workspace ───────────────────────────────────────────────────

fn mismatch(message: String, details: serde_json::Value) -> anyhow::Error {
    Refused::with_details("encryption_key_mismatch", message, details)
}

/// Fail unless `row` was made by the configured provider and key, in the configured mode
/// (the key table never chooses the key or the mode).
async fn check_row(cfg: &KeyConfig, row: &KeyRow) -> Result<()> {
    let details = serde_json::json!({
        "kid": row.kid,
        "stored_key_provider": row.key_provider,
        "configured_key_provider": cfg.provider.name(),
        "stored_mode": row.mode,
        "configured_mode": cfg.mode.as_str(),
    });
    if row.key_provider != cfg.provider.name() {
        return Err(mismatch(
            format!(
                "this workspace's key {} is a {} key, and this runner is configured with {}: \
                 configure the same key on every runner, or move the workspace to the \
                 configured key with `oxid state encryption rotate-key` (the current key in \
                 OXID_STATE_OLD_PASSPHRASE or OXID_STATE_OLD_ENCRYPTION). Nothing was written.",
                row.kid,
                row.key_provider,
                cfg.provider.describe()
            ),
            details,
        ));
    }
    if let Some(want) = cfg.provider.key_ref() {
        let meta: serde_json::Value =
            serde_json::from_str(row.provider_meta.as_deref().unwrap_or("{}")).unwrap_or_default();
        let stored = meta["kms_key_id"]
            .as_str()
            .or(meta["kms_encryption_key"].as_str());
        let (same, why) = match stored {
            Some(s) => match same_kms_key(&cfg.provider, s, want).await {
                Ok(same) => (same, String::new()),
                Err(e) => (false, format!(" ({e:#})")),
            },
            None => (false, String::new()),
        };
        if !same {
            return Err(mismatch(
                format!(
                    "this workspace's key {} was wrapped by {}, not the configured {}{why}: \
                     configure the same key on every runner, or move the workspace to the \
                 configured key with `oxid state encryption rotate-key` (the current key in \
                 OXID_STATE_OLD_PASSPHRASE or OXID_STATE_OLD_ENCRYPTION). Nothing was written.",
                    row.kid,
                    stored.unwrap_or("another key"),
                    cfg.provider.describe()
                ),
                details,
            ));
        }
    }
    if row.mode != cfg.mode.as_str() {
        return Err(mismatch(
            format!(
                "this workspace is encrypted in mode {}, and this runner is configured for {} \
                 ({MODE_ENV}): set the same mode on every runner. Nothing was written.",
                row.mode,
                cfg.mode.as_str()
            ),
            details,
        ));
    }
    Ok(())
}

/// Unwrap `row` with `p`, through the backend's cache.
async fn unwrap_cached(b: &dyn StateBackend, p: &Provider, row: &KeyRow) -> Result<Arc<Dek>> {
    let key = (row.kid.clone(), row.wrapped_dek.clone());
    if let Some(d) = b
        .key_cache()
        .deks
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&key)
    {
        return Ok(d.clone());
    }
    let dek = Arc::new(unwrap(p, row).await?);
    b.key_cache()
        .deks
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(key, dek.clone());
    Ok(dek)
}

/// The keys of a workspace whose key rows are `rows`, with the configured key. With retired
/// rows (a rekey stopped before it finished) a key that does not open them says so, and how to
/// finish: that one passphrase alone opens only part of it is no hand-made change.
async fn unlock(
    b: &dyn StateBackend,
    ws: &str,
    rows: &[KeyRow],
    cfg: Option<&KeyConfig>,
) -> Result<Arc<WorkspaceKeys>> {
    let unlocked = unlock_rows(b, ws, rows, cfg).await;
    let retired = rows.iter().filter(|r| r.retired_at.is_some()).count();
    match unlocked {
        Err(e) if retired > 0 && cfg.is_some() => match e.downcast_ref::<Refused>() {
            Some(r) if r.code != UNVERIFIED => Err(Refused::with_details(
                r.code,
                format!(
                    "the configured key does not open this workspace: a rekey of it did not \
                     finish ({retired} retired data key(s) are still stored), and it opens with \
                     the rekey's new key only. Configure the new key (as {PASSPHRASE_ENV} or the \
                     `encryption` block) to use it; to finish the rekey, also set the old key as \
                     {OLD_PASSPHRASE_ENV} (or {OLD_ENCRYPTION_ENV}) and run `oxid state \
                     encryption rekey` again. Nothing was written."
                ),
                r.details.clone().unwrap_or_default(),
            )),
            _ => Err(e),
        },
        out => out,
    }
}

async fn unlock_rows(
    b: &dyn StateBackend,
    ws: &str,
    rows: &[KeyRow],
    cfg: Option<&KeyConfig>,
) -> Result<Arc<WorkspaceKeys>> {
    let current: Vec<&KeyRow> = rows.iter().filter(|r| r.retired_at.is_none()).collect();
    let [current] = current[..] else {
        return Err(mismatch(
            format!(
                "workspace {ws} has {} current keys in encryption_keys (one is expected): the \
                 key table was changed. Nothing was written.",
                current.len()
            ),
            serde_json::json!({ "workspace_id": ws }),
        ));
    };
    let Some(cfg) = cfg else {
        return Err(Refused::with_details(
            "encryption_key_missing",
            format!(
                "this workspace is encrypted (key provider {}, kid {}), and no key is \
                 configured: set {PASSPHRASE_ENV}, or the `encryption` block's key provider, as \
                 when it was encrypted. Nothing was written.",
                current.key_provider, current.kid
            ),
            serde_json::json!({ "key_provider": current.key_provider, "kid": current.kid }),
        ));
    };
    check_row(cfg, current).await?;
    let mut deks = Vec::new();
    // A row the recovery rekey retired as untrusted never opens a value; nor does one a
    // `disable -lost-key` retired (its key is lost: there is nothing to unwrap it with).
    let lost = |r: &KeyRow| r.retired_at.is_some() && meta_flag(r, LOST_KEY);
    for row in
        (rows.iter()).filter(|r| (r.retired_at.is_none() || !meta_flag(r, UNTRUSTED)) && !lost(r))
    {
        let dek = unwrap_cached(b, &cfg.provider, row).await.map_err(|e| {
            match row.retired_at.is_some() && e.downcast_ref::<Refused>().is_some() {
                true => mismatch(
                    format!(
                        "retired key {} of this workspace does not open with the configured key \
                         (a key row restored or changed by hand?). Nothing was written.",
                        row.kid
                    ),
                    serde_json::json!({ "kid": row.kid }),
                ),
                false => e,
            }
        })?;
        deks.push((row.kid.clone(), dek));
    }
    if !rows.iter().any(|r| r.retired_at.is_some()) && kms_wrapped(current) {
        check_key_by_runs(b, ws, current).await?;
    }
    if rows.iter().any(|r| r.retired_at.is_some()) && kms_wrapped(current) {
        let dek = |kid: &str| deks.iter().find_map(|(k, d)| (k == kid).then_some(d));
        let new = dek(&current.kid).context("the current data key is not unwrapped")?;
        let retired: Vec<&KeyRow> = (rows.iter())
            .filter(|r| r.retired_at.is_some() && !meta_flag(r, UNTRUSTED))
            .collect();
        let vouched = (retired.iter())
            .any(|r| dek(&r.kid).is_some_and(|old| vouches(ws, r, old, current, new)));
        // Design 0010, 12.2: a `lost_key` row never vouches and is never asked to. A current
        // key whose retired rows are all `lost_key` passes while no value is sealed with any of
        // theirs (the lost-key run drops every such value); a flag set by hand on a row that
        // still seals values is refused like any unverified succession.
        let all_lost = !retired.is_empty() && retired.iter().all(|r| meta_flag(r, LOST_KEY));
        let mut lost_clear = all_lost;
        if all_lost {
            for r in &retired {
                if b.holds_values_sealed_with(ws, &r.kid).await? {
                    lost_clear = false;
                    break;
                }
            }
        }
        let vouched = vouched || lost_clear;
        if !vouched {
            return Err(Refused::with_details(
                UNVERIFIED,
                format!(
                    "workspace {ws}'s retired key does not vouch for its current key {}: someone \
                     changed encryption_keys, or a rekey started by oxid 0.11.3 is unfinished. \
                     Run `oxid state encryption rekey` with the key that opens the retired one \
                     configured, to make a fresh key from it (values sealed with key {} are \
                     refused: restore them from a backup). \
                     Nothing was written.",
                    current.kid, current.kid
                ),
                serde_json::json!({ "workspace_id": ws, "kid": current.kid }),
            ));
        }
    }
    Ok(Arc::new(WorkspaceKeys::new(
        cfg.mode,
        current.clone(),
        deks,
    )))
}

// ─── Data-key succession (design 0010, 12.2) ────────────────────────────────

/// A current KMS key with no retired row to vouch for it: it must be the key the newest run
/// recorded, or one an `enable`, `rotate-key` or `rekey` event names, unless that run is a
/// rekey or disable (they replace the key rows). Else a writer swapped in a key row of its own.
async fn check_key_by_runs(b: &dyn StateBackend, ws: &str, current: &KeyRow) -> Result<()> {
    use crate::state::models::run_status::{FAILED, RUNNING};
    let replaces_keys =
        |op: &str| op.starts_with("encryption rekey") || op.starts_with("encryption disable");
    let newest = (b.provenance_runs(ws, "kid", 50).await?)
        .into_iter()
        // A running run (this process's own) records the key it found: no evidence.
        .filter(|(run, _)| match replaces_keys(&run.operation) {
            true => run.status != FAILED,
            false => run.status != RUNNING,
        })
        .find_map(|(run, kid)| Some((run, kid.as_str()?.to_string())));
    let Some((run, kid)) = newest else {
        return Ok(());
    };
    if kid == current.kid || replaces_keys(&run.operation) {
        return Ok(());
    }
    let named = (b.latest_encryption_event(ws).await?).is_some_and(|e| {
        matches!(e.kind.as_str(), "enable" | "rotate-key" | "rekey")
            && e.kid.as_deref() == Some(current.kid.as_str())
    });
    if named {
        return Ok(());
    }
    Err(Refused::with_details(
        UNVERIFIED,
        format!(
            "workspace {ws}'s current key {} is not the key {kid} its run {} recorded, and no \
             retired key vouches for it: someone changed encryption_keys. Restore the key rows \
             from a backup. Nothing was written.",
            current.kid, run.id
        ),
        serde_json::json!({ "workspace_id": ws, "kid": current.kid, "run_id": run.id }),
    ))
}

/// The refusal of a current key no retired key vouches for.
const UNVERIFIED: &str = "key_succession_unverified";

/// The flag `disable -lost-key` sets on the rows it retires (their key is lost).
const LOST_KEY: &str = "lost_key";

/// Whether `row`'s data key comes from a key service (a cloud KMS, openbao's transit, an
/// external command), where a login may make a wrapped key without being able to unwrap one
/// (KMS `Encrypt`, transit `datakey`): only then can a row be planted that opens without its
/// maker holding the key. A passphrase row is AES-GCM under a key derived from the configured
/// passphrase, with the workspace and kid as associated data, so a row that unwraps proves its
/// maker held the passphrase, and needs no succession check (design 0010, 12.2).
fn kms_wrapped(row: &KeyRow) -> bool {
    row.key_provider != "passphrase"
}

/// A retired row's metadata entry naming the key that replaced it, authenticated with its own
/// data key: `{"kid": .., "mac": ..}`.
const SUCCESSOR: &str = "successor";

/// The flag of a row whose succession did not verify, retired by the recovery rekey: it never
/// opens a value and never vouches, and is deleted when the rekey finishes.
const UNTRUSTED: &str = "untrusted";

/// The MAC input of `new_kid`'s succession: the workspace, the kid, an identifier of the new
/// data key (an HKDF output: it reveals nothing, and does not change when re-wrapped) and the
/// mode.
fn succession_parts(ws: &str, new_kid: &str, new: &Dek, mode: &str) -> Vec<u8> {
    let id = super::commit_key::hkdf_sha256(&new.0, b"", b"oxid key succession id v1");
    [
        ws.as_bytes(),
        &[0],
        new_kid.as_bytes(),
        &[0],
        &id,
        &[0],
        mode.as_bytes(),
    ]
    .concat()
}

fn succession_key(old: &Dek) -> [u8; 32] {
    super::commit_key::hkdf_sha256(&old.0, b"", b"oxid key succession v1")
}

/// The [`SUCCESSOR`] entry of a row retired with data key `old` for the new key `new_kid`.
fn successor(ws: &str, old: &Dek, new_kid: &str, new: &Dek, mode: &str) -> serde_json::Value {
    let mut key = succession_key(old);
    let mac = super::commit_key::commit(&key, &[&succession_parts(ws, new_kid, new, mode)]);
    zeroize::Zeroize::zeroize(&mut key);
    serde_json::json!({ "kid": new_kid, "mac": mac })
}

/// Whether retired `row` (data key `old`) names `current` (data key `new`) as its successor,
/// with a MAC that verifies (in constant time).
fn vouches(ws: &str, row: &KeyRow, old: &Dek, current: &KeyRow, new: &Dek) -> bool {
    let meta: serde_json::Value = (row.provider_meta.as_deref())
        .and_then(|m| serde_json::from_str(m).ok())
        .unwrap_or_default();
    let entry = &meta[SUCCESSOR];
    if entry["kid"].as_str() != Some(current.kid.as_str()) {
        return false;
    }
    let mut key = succession_key(old);
    let parts = succession_parts(ws, &current.kid, new, &current.mode);
    let ok = (entry["mac"].as_str()).is_some_and(|m| super::commit_key::verify(&key, &[&parts], m));
    zeroize::Zeroize::zeroize(&mut key);
    ok
}

/// `meta` (a key row's metadata) with `old`'s entries that outlive a re-wrap carried over.
fn carry_meta(old: &KeyRow, meta: &mut serde_json::Value) {
    let old: serde_json::Value = (old.provider_meta.as_deref())
        .and_then(|m| serde_json::from_str(m).ok())
        .unwrap_or_default();
    for key in [SUCCESSOR, UNTRUSTED, COMPACT] {
        if !old[key].is_null() {
            meta[key] = old[key].clone();
        }
    }
}

/// A new current key for `ws` with `cfg`'s provider; `retire` (rows already marked retired)
/// are written as they are, in the same transaction.
async fn new_key_retiring(
    b: &dyn StateBackend,
    ws: &str,
    cfg: &KeyConfig,
    retire: &[KeyRow],
) -> Result<KeyRow> {
    use aes_gcm::aead::rand_core::RngCore;
    let mut id = [0u8; 8];
    aes_gcm::aead::OsRng.fill_bytes(&mut id);
    let kid = hex::encode(id);
    let dek = Dek::generate();
    let (wrapped, meta) = wrap(&cfg.provider, ws, &kid, &dek).await?;
    let row = KeyRow {
        workspace_id: ws.to_string(),
        kid: kid.clone(),
        wrapped_dek: wrapped,
        key_provider: cfg.provider.name().to_string(),
        provider_meta: Some(meta),
        mode: cfg.mode.as_str().to_string(),
        created_at: chrono::Utc::now().to_rfc3339(),
        retired_at: None,
    };
    b.put_encryption_keys(&row, retire).await?;
    b.key_cache()
        .deks
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert((kid, row.wrapped_dek.clone()), Arc::new(dek));
    Ok(row)
}

/// A new current key for `ws` with `cfg`'s provider (`retire`: the existing rows become
/// retired, re-wrapped by the new provider too, each vouching for the new key with its own
/// data key; `untrusted`: rows retired as they are, vouching for nothing).
async fn new_key(
    b: &dyn StateBackend,
    ws: &str,
    cfg: &KeyConfig,
    retire: &[(KeyRow, Arc<Dek>)],
    untrusted: &[KeyRow],
) -> Result<KeyRow> {
    use aes_gcm::aead::rand_core::RngCore;
    let mut id = [0u8; 8];
    aes_gcm::aead::OsRng.fill_bytes(&mut id);
    let kid = hex::encode(id);
    let dek = Dek::generate();
    let (wrapped, meta) = wrap(&cfg.provider, ws, &kid, &dek).await?;
    let now = chrono::Utc::now().to_rfc3339();
    let row = KeyRow {
        workspace_id: ws.to_string(),
        kid: kid.clone(),
        wrapped_dek: wrapped,
        key_provider: cfg.provider.name().to_string(),
        provider_meta: Some(meta),
        mode: cfg.mode.as_str().to_string(),
        created_at: now.clone(),
        retired_at: None,
    };
    let mut retired = Vec::new();
    for (old, old_dek) in retire {
        let (wrapped, meta) = wrap(&cfg.provider, ws, &old.kid, old_dek).await?;
        let mut meta: serde_json::Value = serde_json::from_str(&meta)?;
        meta[SUCCESSOR] = successor(ws, old_dek, &kid, &dek, cfg.mode.as_str());
        retired.push(KeyRow {
            wrapped_dek: wrapped,
            key_provider: cfg.provider.name().to_string(),
            provider_meta: Some(meta.to_string()),
            retired_at: Some(old.retired_at.clone().unwrap_or_else(|| now.clone())),
            ..old.clone()
        });
    }
    retired.extend_from_slice(untrusted);
    b.put_encryption_keys(&row, &retired).await?;
    b.key_cache()
        .deks
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert((kid, row.wrapped_dek.clone()), Arc::new(dek));
    Ok(row)
}

static WARNED: OnceLock<()> = OnceLock::new();

/// The keys of workspace `ws` as this process uses them (see [`KeyState`]), through the
/// backend's cache. A workspace with no key row and no state yet, with a key configured, is
/// encrypted now ; one with rows stays plain (warned once) until `enable`.
pub async fn key_state(b: &dyn StateBackend, ws: &str) -> Result<KeyState> {
    key_state_for(b, ws, true).await
}

/// [`key_state`]; a read (`write` false) never makes the key of a new workspace (a read-only
/// login could not), and is then not cached, so the first write makes it.
async fn key_state_for(b: &dyn StateBackend, ws: &str, write: bool) -> Result<KeyState> {
    if let Some(s) = b.key_cache().get(ws) {
        return Ok(s);
    }
    let mut rows = b.encryption_keys(ws).await?;
    let cfg = match configured() {
        Ok(cfg) => cfg,
        // A key the configuration names but this command cannot read (`passphrase = var.x`
        // without a value): fatal where the workspace is encrypted or `enforced` is set, else
        // the workspace stays as it is, with a warning.
        Err(_) if rows.is_empty() && !write => return Ok(KeyState::Plain { enforced: false }),
        Err(e)
            if rows.is_empty()
                && !block_enforced_strict()
                && !explicit_env()
                && b.workspace_has_state(ws).await? =>
        {
            if WARNED.set(()).is_ok() {
                eprintln!(
                    "warning: the `encryption` block's key cannot be read ({e:#}), so this \
                     workspace's state is not encrypted"
                );
            }
            let state = KeyState::Plain { enforced: false };
            b.key_cache().put(ws, state.clone());
            return Ok(state);
        }
        Err(e) => return Err(e),
    };
    if rows.is_empty() {
        if let Some(cfg) = &cfg {
            if !b.workspace_has_state(ws).await? {
                if !write {
                    return Ok(KeyState::Plain { enforced: false });
                }
                if let Err(e) = new_key(b, ws, cfg, &[], &[]).await {
                    // Another process may have made it first (one current key per workspace).
                    rows = b.encryption_keys(ws).await?;
                    if rows.is_empty() {
                        return Err(e);
                    }
                } else {
                    rows = b.encryption_keys(ws).await?;
                }
            }
        }
    }
    // Sealed values without a key row: the key table was changed.
    if rows.is_empty() && b.holds_sealed_values(ws).await? {
        return Err(Refused::with_details(
            "encryption_key_missing",
            "this workspace holds encrypted values and no key row (encryption_keys was changed \
             by hand?): restore the key row from a backup. Nothing was written.",
            serde_json::json!({ "workspace_id": ws }),
        ));
    }
    let state = match (rows.is_empty(), &cfg) {
        (true, Some(cfg)) => {
            // A workspace that was encrypted and lost its key rows is not written plain.
            if let Some((run, kid)) = match write {
                true => downgrade_evidence(b, ws).await?,
                false => None,
            } {
                return Err(Refused::with_details(
                    "encryption_downgrade",
                    format!(
                        "workspace {ws} was encrypted (run {run}, key {}) and now has no key: \
                         its key rows were removed. Restore them from a backup, or run `oxid \
                         state encryption enable`. Nothing was written.",
                        kid.as_deref().unwrap_or("unknown")
                    ),
                    serde_json::json!({ "workspace_id": ws, "run_id": run, "kid": kid }),
                ));
            }
            if WARNED.set(()).is_ok() {
                eprintln!(
                    "warning: encryption is configured but not enabled for this workspace: run \
                     `oxid state encryption enable` to encrypt the state it holds"
                );
            }
            KeyState::Plain {
                enforced: cfg.enforced,
            }
        }
        (true, None) => KeyState::Plain { enforced: false },
        (false, _) => {
            let pending = (rows.iter()).any(|r| r.retired_at.is_none() && meta_flag(r, COMPACT));
            if pending && !ENABLING.load(SeqCst) && UNFINISHED_WARNED.set(()).is_ok() {
                eprintln!("warning: {ENABLE_UNFINISHED}");
            }
            KeyState::Keys(unlock(b, ws, &rows, cfg.as_ref()).await?)
        }
    };
    b.key_cache().put(ws, state.clone());
    if let KeyState::Keys(k) = &state {
        LOADED
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(ws.to_string(), k.clone());
    }
    Ok(state)
}

/// The keys this process last loaded for each workspace, for files written where no backend
/// is at hand (the errored-objects file of a run whose state writes failed).
static LOADED: std::sync::Mutex<std::collections::BTreeMap<String, Arc<WorkspaceKeys>>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

/// The keys this process loaded for workspace `ws`, if it is encrypted.
pub fn loaded(ws: &str) -> Option<Arc<WorkspaceKeys>> {
    LOADED
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(ws)
        .cloned()
}

/// The keys values of `ws` are read with (`None`: not encrypted).
pub async fn read_keys(b: &dyn StateBackend, ws: &str) -> Result<Option<Arc<WorkspaceKeys>>> {
    Ok(match key_state_for(b, ws, false).await? {
        KeyState::Keys(k) => Some(k),
        KeyState::Plain { .. } => None,
    })
}

/// The keys values of `ws` are written with; refused when `enforced = true` and the workspace
/// is not encrypted.
pub async fn write_keys(b: &dyn StateBackend, ws: &str) -> Result<Option<Arc<WorkspaceKeys>>> {
    match key_state(b, ws).await? {
        KeyState::Keys(k) => Ok(Some(k)),
        KeyState::Plain { enforced: false } => Ok(None),
        KeyState::Plain { enforced: true } => Err(Refused::error(
            "encryption_enforced",
            "the `encryption` block sets `enforced = true`, and this workspace's state is not \
             encrypted yet: run `oxid state encryption enable` first. Nothing was written.",
        )),
    }
}

/// The keys to open values with, fetched only when one of them is sealed.
async fn keys_for(
    b: &dyn StateBackend,
    ws: &str,
    sealed: bool,
) -> Result<Option<Arc<WorkspaceKeys>>> {
    // Every read consults the workspace's key state (cached): a new workspace is encrypted, a
    // plain one with rows warned about, and one whose key rows were removed refused.
    let _ = sealed;
    read_keys(b, ws).await
}

/// Stored resource rows opened (a backend's read).
pub async fn open_resources(
    b: &dyn StateBackend,
    ws: &str,
    rows: &mut [crate::state::models::ResourceState],
) -> Result<()> {
    let sealed = rows.iter().any(|r| {
        crypto::sealed_in(&r.attributes_json) || r.private.starts_with(crypto::PREFIX.as_bytes())
    });
    let k = keys_for(b, ws, sealed).await?;
    for r in rows {
        crypto::open_resource(k.as_deref(), r)?;
    }
    Ok(())
}

/// Stored journal rows opened.
pub async fn open_ops(
    b: &dyn StateBackend,
    ws: &str,
    rows: &mut [crate::state::models::PendingOp],
) -> Result<()> {
    let sealed = rows
        .iter()
        .any(|o| o.planned_json.as_deref().is_some_and(crypto::sealed_in));
    let k = keys_for(b, ws, sealed).await?;
    for o in rows {
        crypto::open_op(k.as_deref(), o)?;
    }
    Ok(())
}

/// Stored outputs opened.
pub async fn open_outputs(
    b: &dyn StateBackend,
    ws: &str,
    rows: &mut [crate::state::models::OutputValue],
) -> Result<()> {
    let sealed = rows.iter().any(|o| crypto::is_sealed(&o.output_value));
    let k = keys_for(b, ws, sealed).await?;
    for o in rows {
        crypto::open_output(k.as_deref(), o)?;
    }
    Ok(())
}

/// Stored history rows opened.
pub async fn open_history_rows(
    b: &dyn StateBackend,
    ws: &str,
    rows: &mut [crate::state::models::ResourceHistory],
) -> Result<()> {
    let sealed = rows
        .iter()
        .any(|h| h.attributes_json.as_deref().is_some_and(crypto::sealed_in));
    let k = keys_for(b, ws, sealed).await?;
    for h in rows {
        h.attributes_json =
            crypto::open_history(k.as_deref(), ws, &h.address, h.attributes_json.as_deref())?;
    }
    Ok(())
}

/// The writes of a batch (or one change) sealed with their workspaces' keys.
pub async fn seal_batch(
    b: &dyn StateBackend,
    writes: &[crate::state::models::BatchWrite<'_>],
) -> Result<Vec<crypto::SealedWrite>> {
    let mut keys = std::collections::HashMap::new();
    for w in writes {
        let ws = w.target().0;
        if !keys.contains_key(ws) {
            keys.insert(ws.to_string(), write_keys(b, ws).await?);
        }
    }
    crypto::seal_writes(&keys, writes)
}

/// The keys a sealed file's envelope `row` names, unwrapped with the configured key.
pub fn unlock_file_key(row: &KeyRow) -> Result<WorkspaceKeys> {
    let cfg = configured()?.ok_or_else(|| {
        Refused::error(
            "encryption_key_missing",
            format!(
                "the file is encrypted (key provider {}, kid {}), and no key is configured: set \
                 {PASSPHRASE_ENV}, or the `encryption` block's key provider",
                row.key_provider, row.kid
            ),
        )
    })?;
    block_on(check_row(&cfg, row))??;
    let dek = block_on(unwrap(&cfg.provider, row))??;
    Ok(WorkspaceKeys::new(
        cfg.mode,
        row.clone(),
        [(row.kid.clone(), Arc::new(dek))],
    ))
}

// ─── Commands ────────────────────────────────────────────────────────────────

/// The workspace's stored sensitive values (marked attributes, sensitive outputs): what a
/// command that evaluates no configuration looks for in other values.
pub async fn stored_secrets(b: &dyn StateBackend, ws: &str) -> Result<Vec<String>> {
    let mut out = Vec::new();
    fn leaves(v: &serde_json::Value, out: &mut Vec<String>) {
        match v {
            serde_json::Value::String(s) => out.push(s.clone()),
            serde_json::Value::Array(a) => a.iter().for_each(|i| leaves(i, out)),
            serde_json::Value::Object(m) => m.values().for_each(|i| leaves(i, out)),
            _ => {}
        }
    }
    for r in b.list_resources(ws, &Default::default()).await? {
        let attrs: serde_json::Value = serde_json::from_str(&r.attributes_json).unwrap_or_default();
        for m in &r.sensitive_attrs {
            let top = crate::cty::path::path_steps(m).0;
            if top != "id" {
                if let Some(v) = attrs.get(top) {
                    leaves(v, &mut out);
                }
            }
        }
    }
    for o in b.list_outputs(ws, None).await? {
        if o.sensitive {
            let v: serde_json::Value =
                serde_json::from_str(&o.output_value).unwrap_or(o.output_value.clone().into());
            leaves(&v, &mut out);
        }
    }
    Ok(super::crypto::secrets_for(out))
}

/// The current key row's flag while an `enable` has not yet removed the plain copies the
/// database file or tables may hold (cleared once it has compacted them).
const COMPACT: &str = crate::state::crypto::COMPACT_PENDING;

/// Said by `status` and warned by every command while [`COMPACT`] is set.
const ENABLE_UNFINISHED: &str = "an `oxid state encryption enable` stopped before it removed \
     the plain copies of the values it encrypted from the database (free pages, old row \
     versions): run `oxid state encryption enable` again to remove them";

/// Set while this process runs `enable` (its own flag is no warning).
static ENABLING: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static UNFINISHED_WARNED: OnceLock<()> = OnceLock::new();

/// Compact the database and, once that fully succeeded, clear [`COMPACT`]: under the key
/// change's workspace lock, so no other key change rewrites the key row meanwhile.
async fn compact_and_clear(b: &dyn StateBackend, ws: &str) -> Result<()> {
    if b.compact().await? {
        set_compact_pending(b, ws, false).await?;
    }
    Ok(())
}

/// Set or clear [`COMPACT`] on the workspace's current key row (under the key change's lock).
async fn set_compact_pending(b: &dyn StateBackend, ws: &str, on: bool) -> Result<()> {
    set_meta(b, ws, COMPACT, on.then_some(true.into())).await
}

/// Set (`Some`) or remove `key` in the current key row's metadata (under the key change's
/// lock); unchanged rows are not written.
async fn set_meta(
    b: &dyn StateBackend,
    ws: &str,
    key: &str,
    value: Option<serde_json::Value>,
) -> Result<()> {
    let rows = b.encryption_keys(ws).await?;
    let Some(row) = rows.iter().find(|r| r.retired_at.is_none()) else {
        return Ok(());
    };
    let mut m: serde_json::Value = (row.provider_meta.as_deref())
        .and_then(|m| serde_json::from_str(m).ok())
        .unwrap_or_else(|| serde_json::json!({}));
    let before = m.clone();
    match value {
        Some(v) => m[key] = v,
        None => {
            if let Some(o) = m.as_object_mut() {
                o.remove(key);
            }
        }
    }
    if m == before {
        return Ok(());
    }
    let mut row = row.clone();
    row.provider_meta = Some(m.to_string());
    b.update_encryption_keys(&[row]).await?;
    b.key_cache().forget(ws);
    Ok(())
}

/// Whether `row`'s metadata sets `flag`.
fn meta_flag(row: &KeyRow, flag: &str) -> bool {
    row.provider_meta
        .as_deref()
        .and_then(|m| serde_json::from_str::<serde_json::Value>(m).ok())
        .is_some_and(|m| m[flag] == true)
}

/// `row`'s metadata with `flag` set.
fn with_flag(row: &KeyRow, flag: &str) -> String {
    let mut m: serde_json::Value = row
        .provider_meta
        .as_deref()
        .and_then(|m| serde_json::from_str(m).ok())
        .unwrap_or_else(|| serde_json::json!({}));
    m[flag] = true.into();
    m.to_string()
}

/// Status of a workspace's encryption, for `oxid state encryption status`.
#[derive(serde::Serialize, Debug)]
pub struct Status {
    pub workspace: String,
    pub workspace_id: String,
    pub enabled: bool,
    pub mode: Option<String>,
    pub key_provider: Option<String>,
    pub kid: Option<String>,
    pub created_at: Option<String>,
    pub last_rotated_at: Option<String>,
    /// Rows holding values not yet sealed as the current key and mode say (`null`: the key is
    /// not configured here, so they cannot be counted).
    pub unmigrated_rows: Option<usize>,
    /// Whether `OXID_STATE_ENCRYPTION_KEY` (0.10's pgcrypto key) is still needed.
    pub pgcrypto_key_needed: bool,
    pub configured_key_provider: Option<String>,
    /// An interrupted `rekey`: retired data keys are still there (`rekey` again finishes it).
    pub rekey_unfinished: bool,
    /// An interrupted `enable`: the database may still hold plain copies of what it
    /// encrypted (`enable` again removes them).
    pub enable_unfinished: bool,
    /// A stored value no key opens (changed or copied by hand), as the error names it; the
    /// rows are then not counted.
    pub unreadable: Option<String>,
}

/// Whether `e` is the refusal of a plain value where only sealed ones belong.
fn is_plain_refusal(e: &anyhow::Error) -> bool {
    e.downcast_ref::<Refused>()
        .is_some_and(|r| r.code == "encryption_value_invalid")
}

/// Whether `e` is the refusal of a value no key opens (it names the value's row).
fn is_unreadable(e: &anyhow::Error) -> bool {
    e.downcast_ref::<Refused>()
        .is_some_and(|r| r.details.as_ref().is_some_and(|d| d["unreadable"] == true))
}

pub async fn status(b: &dyn StateBackend, ws: &crate::state::models::Workspace) -> Result<Status> {
    let rows = b.encryption_keys(&ws.id).await?;
    let current = rows.iter().find(|r| r.retired_at.is_none()).cloned();
    let cfg = configured()?;
    let keys = match (&current, &cfg) {
        (Some(_), Some(_)) => Some(unlock(b, &ws.id, &rows, cfg.as_ref()).await?),
        _ => None,
    };
    // A value no key opens is reported, not an error: status is how one finds it.
    let mut unreadable = None;
    let unmigrated = match &keys {
        Some(k) => {
            let counted = async {
                let secrets = stored_secrets(b, &ws.id).await?;
                let plan = Reseal {
                    from: Some(k.clone()),
                    to: Some(k.clone()),
                    // A value written outside oxid is reported, not counted as one to encrypt.
                    refuse_plain: !k.enable_unfinished(),
                    drop_unreadable: false,
                    dry_run: true,
                    secrets,
                };
                b.reseal_workspace(&ws.id, &plan).await
            };
            match counted.await {
                Ok(r) => Some(r.rows),
                Err(e) if is_unreadable(&e) || is_plain_refusal(&e) => {
                    unreadable = Some(format!("{e:#}"));
                    None
                }
                Err(e) => return Err(e),
            }
        }
        None => None,
    };
    let meta: serde_json::Value = current
        .as_ref()
        .and_then(|r| r.provider_meta.as_deref())
        .and_then(|m| serde_json::from_str(m).ok())
        .unwrap_or_default();
    Ok(Status {
        workspace: ws.name.clone(),
        workspace_id: ws.id.clone(),
        enabled: current.is_some(),
        mode: current.as_ref().map(|r| r.mode.clone()),
        key_provider: current.as_ref().map(|r| r.key_provider.clone()),
        kid: current.as_ref().map(|r| r.kid.clone()),
        created_at: current.as_ref().map(|r| r.created_at.clone()),
        last_rotated_at: meta["rotated_at"].as_str().map(str::to_string),
        unmigrated_rows: unmigrated,
        pgcrypto_key_needed: b.pgcrypto_outputs(&ws.id).await? > 0,
        configured_key_provider: cfg.map(|c| c.provider.describe()),
        rekey_unfinished: current.is_some()
            && (rows.iter()).any(|r| r.retired_at.is_some() && !meta_flag(r, "lost_key")),
        enable_unfinished: current.as_ref().is_some_and(|r| meta_flag(r, COMPACT)),
        unreadable,
    })
}

/// Take the whole workspace's lock for a key change: refused while any run holds a lock in it
/// (design 8.7: a process that read the keys before must not write after).
async fn workspace_lock(b: &dyn StateBackend, ws: &str) -> Result<Vec<crate::state::models::Lock>> {
    let whole = [crate::state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
    let take = || {
        b.acquire_locks(
            ws,
            &whole,
            crate::state::lock::process_holder(),
            // A lease, renewed while the key change runs (`with_lock`): a killed one's lock
            // ends with its lease where its holder cannot be told dead (another host, and
            // Windows), and at once below where it can.
            crate::state::lock::run_lock_ttl_secs(),
        )
    };
    match take().await {
        Ok(locks) => Ok(locks),
        Err(e) => {
            // An interrupted key change (or run) of a process gone on this host: its locks go.
            let held = match e.downcast_ref::<crate::state::error::StateError>() {
                Some(crate::state::error::StateError::LockHeld { holder, .. }) => {
                    Some(holder.clone())
                }
                _ => None,
            };
            match held {
                Some(holder) if crate::state::lock::holder_reapable(b, ws, &holder).await? => {
                    b.release_holder(ws, &holder).await?;
                    take().await
                }
                _ => Err(e),
            }
        }
    }
    .context("a run holds locks in this workspace: key changes wait until it has finished")
}

async fn with_lock<T>(
    b: &dyn StateBackend,
    ws: &str,
    f: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    let locks = workspace_lock(b, ws).await?;
    // Plain and sealed values side by side until this command finishes.
    crypto::relax_strict_reads();
    let ids: Vec<String> = locks.into_iter().map(|l| l.lock_id).collect();
    let ttl = crate::state::lock::run_lock_ttl_secs();
    let out = crate::state::lock::hold_key_change(b, &ids, ttl, f).await;
    let released = b.release_locks(&ids).await;
    b.key_cache().forget(ws);
    let out = out?;
    released?;
    Ok(out)
}

fn need_config() -> Result<KeyConfig> {
    configured()?.ok_or_else(|| {
        anyhow!(
            "no key is configured: set {PASSPHRASE_ENV} (at least {MIN_PASSPHRASE_LEN} \
             characters), or an `encryption` block with a pbkdf2, aws_kms, gcp_kms, openbao \
             or external key provider"
        )
    })
}

/// `oxid state encryption enable`: the workspace's data key (made now, or the one an earlier
/// interrupted `enable` made) and every stored value sealed by it, in batches; then the plain
/// copies the database file or tables still hold are removed. Returns the rows rewritten.
/// `accept_plain`: seal plain values found in an encrypted workspace (written outside oxid) as
/// they are, recorded in the key row; a person's decision (the command refuses it in agent
/// mode). Without it they stop `enable` unless an earlier `enable` has not finished.
pub async fn enable(
    b: &dyn StateBackend,
    ws: &str,
    mode_flag: Option<Mode>,
    accept_plain: bool,
) -> Result<ResealReport> {
    let cfg = need_config()?;
    if let Some(m) = mode_flag.filter(|m| *m != cfg.mode) {
        bail!(
            "-mode {} differs from this runner's configured mode {} ({MODE_ENV}): set {MODE_ENV}={} \
             on every runner, then run enable",
            m.as_str(),
            cfg.mode.as_str(),
            m.as_str()
        );
    }
    ENABLING.store(true, SeqCst);
    let report = with_lock(b, ws, async {
        let mut rows = b.encryption_keys(ws).await?;
        // Plain values are this enable's to seal while the workspace was plain, or an earlier
        // enable has not finished (one stopped before sealing anything holds none sealed).
        let accepting = accept_plain
            || rows
                .iter()
                .any(|r| r.retired_at.is_none() && meta_flag(r, COMPACT))
            || !b.holds_sealed_values(ws).await?;
        if rows.is_empty() {
            new_key(b, ws, &cfg, &[], &[]).await?;
            crate::executor::kill_at("encryption enable", "key-written");
        }
        // A plain value written outside oxid stops it before anything changes (the unfinished
        // flag below would make it look like this enable's to seal).
        if !accepting {
            let keys = unlock(b, ws, &rows, Some(&cfg)).await?;
            let secrets = stored_secrets_with(b, ws, Some(&keys)).await?;
            let check = Reseal {
                from: Some(keys.clone()),
                to: Some(keys),
                refuse_plain: true,
                drop_unreadable: false,
                dry_run: true,
                secrets,
            };
            b.reseal_workspace(ws, &check).await?;
        }
        // Recorded before any value is rewritten, cleared once the plain copies are gone.
        set_compact_pending(b, ws, true).await?;
        if accept_plain {
            let at = chrono::Utc::now().to_rfc3339();
            set_meta(b, ws, "plain_accepted_at", Some(at.into())).await?;
        }
        rows = b.encryption_keys(ws).await?;
        let keys = unlock(b, ws, &rows, Some(&cfg)).await?;
        let secrets = stored_secrets_with(b, ws, Some(&keys)).await?;
        let report = b
            .reseal_workspace(
                ws,
                &Reseal {
                    from: Some(keys.clone()),
                    to: Some(keys),
                    refuse_plain: !accepting,
                    drop_unreadable: false,
                    dry_run: false,
                    secrets,
                },
            )
            .await
            .inspect(|_| crate::executor::kill_at("encryption enable", "resealed"))?;
        compact_and_clear(b, ws).await?;
        Ok(report)
    })
    .await?;
    crate::executor::kill_at("encryption enable", "unlocked");
    Ok(report)
}

/// [`stored_secrets`] read with `keys` already unwrapped (the cache may say plain).
async fn stored_secrets_with(
    b: &dyn StateBackend,
    ws: &str,
    keys: Option<&Arc<WorkspaceKeys>>,
) -> Result<Vec<String>> {
    match keys {
        Some(k) => b.key_cache().put(ws, KeyState::Keys(k.clone())),
        None => b.key_cache().put(ws, KeyState::Plain { enforced: false }),
    }
    stored_secrets(b, ws).await
}

/// The old key of a rotation: required, and different from the configured (new) one.
async fn old_and_new() -> Result<(KeyConfig, KeyConfig)> {
    let new = need_config()?;
    let old = configured_old()?.ok_or_else(|| {
        anyhow!(
            "set the current key as {OLD_PASSPHRASE_ENV} (or {OLD_ENCRYPTION_ENV}) and the new one \
             as {PASSPHRASE_ENV} (or the `encryption` block)"
        )
    })?;
    if old.provider.same_key(&new.provider).await? {
        bail!("the new key is the current key: configure a different one");
    }
    Ok((old, new))
}

/// `oxid state encryption rotate-key`: the workspace's data keys re-wrapped by the new key
/// encryption key. No value changes.
pub async fn rotate_key(b: &dyn StateBackend, ws: &str) -> Result<String> {
    let (old, new) = old_and_new().await?;
    with_lock(b, ws, async {
        let rows = b.encryption_keys(ws).await?;
        if rows.is_empty() {
            bail!("this workspace is not encrypted: run `oxid state encryption enable`");
        }
        let old_cfg = old;
        let keys = unlock(b, ws, &rows, Some(&old_cfg)).await?;
        let now = chrono::Utc::now().to_rfc3339();
        let mut rewrapped = Vec::new();
        for row in &rows {
            let dek = unwrap_cached(b, &old_cfg.provider, row).await?;
            let (wrapped, meta) = wrap(&new.provider, ws, &row.kid, &dek).await?;
            let mut meta: serde_json::Value = serde_json::from_str(&meta)?;
            meta["rotated_at"] = now.clone().into();
            // An unfinished enable stays unfinished, and a retired key still vouches for its
            // successor (the data keys, which the MAC covers, do not change).
            carry_meta(row, &mut meta);
            rewrapped.push(KeyRow {
                wrapped_dek: wrapped,
                key_provider: new.provider.name().to_string(),
                provider_meta: Some(meta.to_string()),
                ..row.clone()
            });
        }
        // One transaction: rows wrapped by two different keys would open with neither.
        b.update_encryption_keys(&rewrapped).await?;
        crate::executor::kill_at("encryption rotate-key", "rewrapped");
        Ok(keys.kid().to_string())
    })
    .await
}

/// `oxid state encryption rekey`: a new data key under a new key encryption key, every value
/// sealed again with it in batches, the old data keys deleted after the last row. Resumes an
/// interrupted rekey (the new key opens the retired ones, re-wrapped with it at the start).
/// `drop_unreadable`: a value no key opens is dropped (null) and its row reported, as
/// `disable -lost-key` drops them; otherwise it stops the rekey, naming its row.
pub async fn rekey(
    b: &dyn StateBackend,
    ws: &str,
    drop_unreadable: bool,
) -> Result<(String, ResealReport)> {
    let new = need_config()?;
    let out = with_lock(b, ws, async {
        let rows = b.encryption_keys(ws).await?;
        if rows.is_empty() {
            bail!("this workspace is not encrypted: run `oxid state encryption enable`");
        }
        // Read before the old rows are re-wrapped (their metadata replaced).
        let pending = rows.iter().any(|r| meta_flag(r, COMPACT));
        let opened = match rows.iter().any(|r| r.retired_at.is_some()) {
            true => Some(unlock(b, ws, &rows, Some(&new)).await),
            false => None,
        };
        let unverified = matches!(&opened, Some(Err(e)) if refusal_code(e) == Some(UNVERIFIED));
        let resuming = matches!(opened, Some(Ok(_)));
        // What no key opens stops the rekey, naming its row.
        let unreadable = |resumed: bool| {
            move |e: anyhow::Error| match is_unreadable(&e) {
                true => {
                    e.context(match resumed {
                        false => "the rekey stopped at it before it changed anything: the \
                             workspace still opens with the current key. Restore that value, or \
                             run `oxid state encryption rekey -drop-unreadable` to drop each value \
                             no key opens (its row is listed) and finish",
                        true => "the rekey stopped at it. Its new key is already written, so \
                             the workspace opens only with the new key now: restore that value, or run `oxid \
                             state encryption rekey -drop-unreadable` with the new key to drop \
                             each value no key opens (its row is listed) and finish",
                    })
                }
                _ => e,
            }
        };
        if unverified {
            replace_unverified(b, ws, &new, &rows, !drop_unreadable, pending).await?;
            crate::executor::kill_at("encryption rekey", "key-written");
        } else if !resuming {
            let (old_cfg, new) = old_and_new().await?;
            let old_keys = unlock(b, ws, &rows, Some(&old_cfg)).await?;
            // Every value must open before the new key is written: a value that does not would
            // stop the rekey after it, leaving a workspace only the new key opens.
            if !drop_unreadable {
                let secrets = stored_secrets_with(b, ws, Some(&old_keys))
                    .await
                    .map_err(unreadable(false))?;
                b.reseal_workspace(
                    ws,
                    &Reseal {
                        from: Some(old_keys.clone()),
                        to: Some(old_keys),
                        refuse_plain: !pending,
                        drop_unreadable: false,
                        dry_run: true,
                        secrets,
                    },
                )
                .await
                .map_err(unreadable(false))?;
            }
            let mut retire = Vec::new();
            for row in &rows {
                retire.push((row.clone(), unwrap_cached(b, &old_cfg.provider, row).await?));
            }
            new_key(b, ws, &new, &retire, &[]).await?;
            crate::executor::kill_at("encryption rekey", "key-written");
        }
        // An unfinished enable's flag moves to the new current key, cleared once compacted.
        if pending {
            set_compact_pending(b, ws, true).await?;
        }
        let rows = b.encryption_keys(ws).await?;
        let keys = unlock(b, ws, &rows, Some(&new)).await?;
        let reseal = |secrets, drop_unreadable| Reseal {
            from: Some(keys.clone()),
            to: Some(keys.clone()),
            // A plain value was written outside oxid unless an enable has not finished.
            refuse_plain: !pending,
            drop_unreadable,
            dry_run: false,
            secrets,
        };
        // First what no key opens is dropped (the stored secrets cannot be read past it); a
        // value sealed before stays sealed, so no secret is written plain meanwhile.
        let first = match drop_unreadable {
            true => b.reseal_workspace(ws, &reseal(Vec::new(), true)).await?,
            false => ResealReport::default(),
        };
        let secrets = stored_secrets_with(b, ws, Some(&keys))
            .await
            .map_err(unreadable(true))?;
        let mut report = b
            .reseal_workspace(ws, &reseal(secrets, false))
            .await
            .map_err(unreadable(true))?;
        // shortcut: a row both passes rewrote counts twice.
        report.rows += first.rows;
        report.dropped.splice(0..0, first.dropped);
        crate::executor::kill_at("encryption rekey", "resealed");
        let retired: Vec<String> = rows
            .iter()
            .filter(|r| r.retired_at.is_some())
            .map(|r| r.kid.clone())
            .collect();
        b.delete_encryption_keys(ws, &retired).await?;
        crate::executor::kill_at("encryption rekey", "keys-deleted");
        compact_and_clear(b, ws).await?;
        Ok((keys.kid().to_string(), report))
    })
    .await?;
    Ok(out)
}

/// The code of `e` when it is a refusal.
fn refusal_code(e: &anyhow::Error) -> Option<&'static str> {
    e.downcast_ref::<Refused>().map(|r| r.code)
}

/// Recovery from a current key no retired key vouches for (design 0010, 12.2): a fresh data
/// key, vouched for by the retired keys that open with `cfg`; the unverified row is retired as
/// [`UNTRUSTED`] (never opened, deleted when the rekey finishes), so a value sealed with it is
/// refused, never trusted. With `check`, every value must open with the trusted keys first.
async fn replace_unverified(
    b: &dyn StateBackend,
    ws: &str,
    cfg: &KeyConfig,
    rows: &[KeyRow],
    check: bool,
    pending: bool,
) -> Result<()> {
    let mut trusted = Vec::new();
    for row in rows
        .iter()
        .filter(|r| r.retired_at.is_some() && !meta_flag(r, UNTRUSTED))
    {
        trusted.push((row.clone(), unwrap_cached(b, &cfg.provider, row).await?));
    }
    let Some((first, _)) = trusted.first() else {
        bail!("no retired key of workspace {ws} opens with the configured key: restore encryption_keys from a backup");
    };
    if check {
        let deks = trusted.iter().map(|(r, d)| (r.kid.clone(), d.clone()));
        let keys = Arc::new(WorkspaceKeys::new(cfg.mode, first.clone(), deks));
        let unreadable = |e: &anyhow::Error| {
            is_unreadable(e) || refusal_code(e) == Some("encryption_key_missing")
        };
        let stop = |e: anyhow::Error| match unreadable(&e) {
            true => e.context(
                "the rekey stopped before it changed anything: that value is sealed with the \
                 unverified key (or none), which is never trusted. Restore it from a backup, or \
                 run `oxid state encryption rekey -drop-unreadable` to drop each such value \
                 (its row is listed) and finish",
            ),
            false => e,
        };
        let secrets = stored_secrets_with(b, ws, Some(&keys))
            .await
            .map_err(stop)?;
        let check = Reseal {
            from: Some(keys.clone()),
            to: Some(keys),
            refuse_plain: !pending,
            drop_unreadable: false,
            dry_run: true,
            secrets,
        };
        b.reseal_workspace(ws, &check).await.map_err(stop)?;
    }
    let now = chrono::Utc::now().to_rfc3339();
    let untrusted: Vec<KeyRow> = (rows.iter())
        .filter(|r| r.retired_at.is_none())
        .map(|r| KeyRow {
            retired_at: Some(now.clone()),
            provider_meta: Some(with_flag(r, UNTRUSTED)),
            ..r.clone()
        })
        .collect();
    new_key(b, ws, cfg, &trusted, &untrusted).await?;
    b.key_cache().forget(ws);
    Ok(())
}

/// Positive evidence that workspace `ws` was encrypted (design 0010, 12.1): its newest
/// succeeded encryption event is an `enable`, `rotate-key` or `rekey`, or a run newer than its
/// newest disable names a key of it. The run and kid, to name them.
async fn downgrade_evidence(
    b: &dyn StateBackend,
    ws: &str,
) -> Result<Option<(String, Option<String>)>> {
    let event = b.latest_encryption_event(ws).await?;
    if let Some(e) = event
        .as_ref()
        .filter(|e| matches!(e.kind.as_str(), "enable" | "rotate-key" | "rekey"))
    {
        return Ok(Some((e.run_id.clone(), e.kid.clone())));
    }
    // The newest run whose provenance details name a kid (`provenance.details.kid`, which
    // `begin_run` in main.rs records on every state-writing run of an encrypted workspace and
    // on 0.11.4's disable runs, before they remove the key; insertion order on SQLite, the
    // server's clock on PostgreSQL). A disable after the last run naming a kid is that run.
    // A disable that failed (it returned an error; the key rows go last, so they stayed) is
    // passed over, not taken as the end of the evidence. One killed midway (running or
    // crashed) may have deleted them after writing every value plain: it still ends it.
    let Some((run, kid)) = (b.provenance_runs(ws, "kid", 50).await?)
        .into_iter()
        .filter(|(run, _)| {
            !run.operation.starts_with("encryption disable")
                || run.status != crate::state::models::run_status::FAILED
        })
        .find_map(|(run, kid)| Some((run, kid.as_str()?.to_string())))
    else {
        return Ok(None);
    };
    if run.operation.starts_with("encryption disable") {
        return Ok(None);
    }
    // shortcut: a disable that names no kid (0.11.3's) is ordered by the runs' clocks; that
    // goes once every runner is 0.11.4.
    let time = |s: &str| chrono::DateTime::parse_from_rfc3339(s).ok();
    let after = event.as_ref().is_none_or(|e| {
        e.run_id != run.id
            && match (time(&run.started_at), time(&e.at)) {
                (Some(r), Some(d)) => r > d,
                _ => run.started_at > e.at,
            }
    });
    Ok(after.then_some((run.id, Some(kid))))
}

/// `oxid state encryption disable`: every value written plain again, then the key rows deleted
/// (refused under `enforced = true`). With `lost_key`: the values no key opens are dropped
/// (null), and the key rows deleted, or replaced by a new key when one is configured.
pub async fn disable(b: &dyn StateBackend, ws: &str, lost_key: bool) -> Result<ResealReport> {
    let cfg = configured()?;
    if cfg.as_ref().is_some_and(|c| c.enforced) && !lost_key {
        return Err(Refused::error(
            "encryption_enforced",
            "the `encryption` block sets `enforced = true`: state is never written unencrypted",
        ));
    }
    let report = with_lock(b, ws, async {
        let rows = b.encryption_keys(ws).await?;
        let Some(current) = rows.iter().find(|r| r.retired_at.is_none()).cloned() else {
            bail!("this workspace is not encrypted");
        };
        if !lost_key {
            let keys = unlock(b, ws, &rows, cfg.as_ref()).await?;
            b.check_plain_sensitive_outputs(ws).await?;
            let report = b
                .reseal_workspace(
                    ws,
                    &Reseal {
                        from: Some(keys),
                        to: None,
                        refuse_plain: false,
                        drop_unreadable: false,
                        dry_run: false,
                        secrets: Vec::new(),
                    },
                )
                .await?;
            crate::executor::kill_at("encryption disable", "resealed");
            if b.holds_sealed_values(ws).await? {
                bail!(
                    "values were encrypted again while disable ran: run `oxid state encryption \
                     disable` again (the key is kept until nothing is encrypted)"
                );
            }
            let kids: Vec<String> = rows.iter().map(|r| r.kid.clone()).collect();
            b.delete_encryption_keys(ws, &kids).await?;
            crate::executor::kill_at("encryption disable", "keys-deleted");
            return Ok(report);
        }
        // -lost-key: only for a key that is gone (a wrong or missing key), never a working
        // one (that is `disable` or `rekey`) or a mismatch or transport error.
        if current.mode == Mode::Full.as_str() {
            bail!(
                "`disable -lost-key` is refused in full mode: every id is encrypted, and dropping \
                 them would orphan every object. Import the resources into a new workspace instead."
            );
        }
        // A key -lost-key made earlier (resumed): the current row, the rest retired by it.
        let resumed = rows
            .iter()
            .filter(|r| r.retired_at.is_some())
            .all(|r| meta_flag(r, LOST_KEY))
            && rows.len() > 1;
        // A key that still opens the workspace (after an interrupted rekey too) is not lost;
        // one an interrupted -lost-key made opens it (its retired rows open nothing) and is
        // resumed below.
        let lost = match unlock(b, ws, &rows, cfg.as_ref()).await {
            Ok(_) if !resumed => bail!(
                "the configured key opens this workspace: nothing is lost. Use `oxid state \
                 encryption disable` to decrypt it, or `rekey` to change its key"
            ),
            Ok(_) => anyhow::anyhow!("an interrupted `disable -lost-key` is resumed"),
            Err(e) => e,
        };
        let row_ok = match &cfg {
            Some(c) if resumed => check_row(c, &current).await.is_ok(),
            _ => false,
        };
        let to = match &cfg {
            Some(c) if resumed && row_ok => {
                let dek = unwrap_cached(b, &c.provider, &current).await?;
                Some(Arc::new(WorkspaceKeys::new(
                    c.mode,
                    current.clone(),
                    [(current.kid.clone(), dek)],
                )))
            }
            _ => {
                // Only a passphrase is lost: a KMS key that refuses is a permission, a
                // network or a scheduled deletion to fix (`aws kms cancel-key-deletion`), never
                // a reason to drop the workspace's secrets.
                if current.key_provider != "passphrase" {
                    return Err(lost.context(
                        "`disable -lost-key` is for a lost passphrase; this workspace's key is a \
                         KMS key: restore access to it instead",
                    ));
                }
                let other_kind = cfg
                    .as_ref()
                    .is_some_and(|c| c.provider.name() != "passphrase");
                let gone = lost.downcast_ref::<Refused>().is_some_and(|r| {
                    matches!(r.code, "encryption_key_missing" | "encryption_key_invalid")
                        || (r.code == "encryption_key_mismatch" && other_kind)
                });
                if !gone {
                    return Err(lost);
                }
                match &cfg {
                    // A new key: the workspace stays encrypted; the old rows are retired (and
                    // deleted below), so a killed run resumes with the new key.
                    Some(c) => {
                        let now = chrono::Utc::now().to_rfc3339();
                        let retire: Vec<KeyRow> = rows
                            .iter()
                            .map(|r| KeyRow {
                                retired_at: Some(now.clone()),
                                provider_meta: Some(with_flag(r, "lost_key")),
                                ..r.clone()
                            })
                            .collect();
                        let row = new_key_retiring(b, ws, c, &retire).await?;
                        crate::executor::kill_at("encryption disable -lost-key", "key-written");
                        let dek = unwrap_cached(b, &c.provider, &row).await?;
                        Some(Arc::new(WorkspaceKeys::new(
                            c.mode,
                            row.clone(),
                            [(row.kid, dek)],
                        )))
                    }
                    None => None,
                }
            }
        };
        let report = b
            .reseal_workspace(
                ws,
                &Reseal {
                    from: to.clone(),
                    to: to.clone(),
                    refuse_plain: false,
                    drop_unreadable: true,
                    dry_run: false,
                    secrets: Vec::new(),
                },
            )
            .await?;
        crate::executor::kill_at("encryption disable -lost-key", "resealed");
        let keep = to.as_ref().map(|k| k.kid().to_string());
        let kids: Vec<String> = b
            .encryption_keys(ws)
            .await?
            .into_iter()
            .map(|r| r.kid)
            .filter(|k| Some(k) != keep.as_ref())
            .collect();
        b.delete_encryption_keys(ws, &kids).await?;
        crate::executor::kill_at("encryption disable -lost-key", "keys-deleted");
        Ok(report)
    })
    .await?;
    b.compact().await?;
    Ok(report)
}
