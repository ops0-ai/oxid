//! Decrypting state written by OpenTofu with state encryption (`pbkdf2` and `aes_gcm`,
//! design 0007 section 5.9), for `state::remote::prepare_tfstate`. The payload format,
//! the method order (a target's method, then its fallbacks) and how `TF_ENCRYPTION` merges
//! with the configuration's block follow OpenTofu 1.11's `internal/encryption`.

use std::collections::HashMap;

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes128Gcm, Aes256Gcm};
use anyhow::{anyhow, bail, Context, Result};
use base64::Engine;

use crate::config::types::{
    EncryptionBlock, EncryptionConfig, EncryptionTarget, Expression, TemplatePart, Value,
};

/// The variable OpenTofu reads an `encryption` block from (HCL, or JSON when it starts with `{`).
pub const ENV: &str = "TF_ENCRYPTION";

/// The only payload version OpenTofu writes and reads.
const VERSION: &str = "v0";

const HINT: &str = "Export it decrypted (tofu state pull > plain.tfstate, with the encryption \
                    configured) and import that: oxid import tfstate plain.tfstate";

/// Which block of the `encryption` configuration reads the state.
#[derive(Debug, Clone, Copy)]
pub enum Target<'a> {
    /// `state`: imported state (`init`, `sync`, `import tfstate`).
    State,
    /// `remote_state_data_sources`: the `remote_state_data_source` of this name (OpenTofu's
    /// key: `foo[4]`, `submod[1].bar`), else `default`. `None` reads `default` only.
    RemoteState(Option<&'a str>),
}

/// OpenTofu's encrypted payload. `[]byte` fields are base64 in Go's JSON.
#[derive(serde::Deserialize)]
struct Envelope {
    #[serde(default)]
    meta: HashMap<String, String>,
    #[serde(default)]
    encrypted_data: String,
    #[serde(default)]
    encryption_version: String,
}

/// The pbkdf2 key provider's metadata, stored in the payload's `meta`.
#[derive(serde::Deserialize)]
struct Pbkdf2Meta {
    #[serde(default)]
    salt: String,
    #[serde(default)]
    iterations: i64,
    #[serde(default)]
    hash_function: String,
    #[serde(default)]
    key_length: i64,
}

/// Whether `json` is an OpenTofu encrypted payload (its `encryption_version` sigil is set).
pub fn is_encrypted(json: &str) -> bool {
    serde_json::from_str::<Envelope>(json).is_ok_and(|e| !e.encryption_version.is_empty())
}

/// The `encryption` block in `TF_ENCRYPTION`, if set.
pub fn from_env() -> Result<Option<EncryptionConfig>> {
    match std::env::var(ENV) {
        Ok(text) if !text.trim().is_empty() => parse(&text).map(Some).context(ENV),
        _ => Ok(None),
    }
}

/// Parse the contents of an `encryption` block, as OpenTofu reads `TF_ENCRYPTION`.
pub fn parse(text: &str) -> Result<EncryptionConfig> {
    let body = match text.trim_start().starts_with('{') {
        true => {
            let json: serde_json::Value = serde_json::from_str(text).context("invalid JSON")?;
            json_body("", &json)?
        }
        // The parser's error quotes the line, which may hold a passphrase.
        false => crate::hcl::parser::parse_body(text).map_err(|_| {
            anyhow!("invalid HCL (the text is not shown: it may hold a passphrase)")
        })?,
    };
    parse_body(&body)
}

/// The labels block `key` takes inside block `parent` ("" for the `encryption` body); any
/// other key is an attribute (a target's `method` is one).
fn labels(parent: &str, key: &str) -> Option<usize> {
    match (parent, key) {
        ("", "key_provider" | "method") => Some(2),
        ("", "state" | "plan" | "remote_state_data_sources") => Some(0),
        ("remote_state_data_sources", "default") => Some(0),
        ("remote_state_data_sources", "remote_state_data_source") => Some(1),
        ("state" | "plan" | "fallback" | "default" | "remote_state_data_source", "fallback") => {
            Some(0)
        }
        _ => None,
    }
}

/// A JSON body of block `parent` ("" for the `encryption` body) as the HCL body it stands for.
fn json_body(parent: &str, json: &serde_json::Value) -> Result<hcl::Body> {
    let obj = json.as_object().context("expected a JSON object")?;
    let mut body = hcl::Body::builder();
    // `//` is a comment in OpenTofu's JSON.
    for (key, value) in obj.iter().filter(|(k, _)| *k != "//") {
        match labels(parent, key) {
            Some(n) => {
                for block in json_blocks(key, n, value, Vec::new())? {
                    body = body.add_block(block);
                }
            }
            // A string holding an interpolation is a template, as in OpenTofu's JSON (and
            // `json_parser.rs`): `"${var.pass}"` is `var.pass`.
            None => {
                let expr = match value {
                    serde_json::Value::String(s) if s.contains("${") || s.contains("%{") => {
                        hcl::Expression::TemplateExpr(Box::new(hcl::expr::TemplateExpr::Heredoc(
                            hcl::expr::Heredoc::new(hcl::Identifier::unchecked("EOT"), s.clone()),
                        )))
                    }
                    v => hcl::Expression::from(serde_json::from_value::<hcl::Value>(v.clone())?),
                };
                body = body.add_attribute((key.as_str(), expr));
            }
        }
    }
    Ok(body.build())
}

fn json_blocks(
    name: &str,
    labels_left: usize,
    value: &serde_json::Value,
    labels: Vec<String>,
) -> Result<Vec<hcl::Block>> {
    if let serde_json::Value::Array(items) = value {
        let blocks = items
            .iter()
            .map(|v| json_blocks(name, labels_left, v, labels.clone()));
        return Ok(blocks.collect::<Result<Vec<_>>>()?.concat());
    }
    if labels_left == 0 {
        let block = hcl::Block::builder(name)
            .add_labels(labels)
            .add_structures(json_body(name, value)?);
        return Ok(vec![block.build()]);
    }
    let obj = value
        .as_object()
        .with_context(|| format!("{name}: expected an object of labels"))?;
    let mut out = Vec::new();
    for (label, inner) in obj {
        let mut labels = labels.clone();
        labels.push(label.clone());
        out.extend(json_blocks(name, labels_left - 1, inner, labels)?);
    }
    Ok(out)
}

/// The body of an `encryption` block (in a `terraform` block, or `TF_ENCRYPTION`).
pub fn parse_body(body: &hcl::Body) -> Result<EncryptionConfig> {
    let mut cfg = EncryptionConfig::default();
    if let Some(attr) = body.attributes().next() {
        bail!("encryption: unexpected argument `{}`", attr.key);
    }
    for block in body.blocks() {
        match block.identifier() {
            kind @ ("key_provider" | "method") => {
                let [ty, name] = block.labels() else {
                    bail!("encryption: a {kind} block takes a type and a name");
                };
                let config = block
                    .body()
                    .attributes()
                    .map(|a| Ok((a.key.to_string(), expression(&a.key, &a.expr)?)))
                    .collect::<Result<_>>()
                    .with_context(|| {
                        format!("encryption.{kind}.{}.{}", ty.as_str(), name.as_str())
                    })?;
                let block = EncryptionBlock {
                    kind: ty.as_str().to_string(),
                    name: name.as_str().to_string(),
                    config,
                };
                match kind {
                    "key_provider" => cfg.key_providers.push(block),
                    _ => cfg.methods.push(block),
                }
            }
            "state" => cfg.state = Some(parse_target(block.body(), "encryption.state")?),
            "plan" => cfg.plan = Some(parse_target(block.body(), "encryption.plan")?),
            "remote_state_data_sources" => {
                for inner in block.body().blocks() {
                    match (inner.identifier(), inner.labels()) {
                        ("default", []) => {
                            cfg.remote_state_default = Some(parse_target(
                                inner.body(),
                                "remote_state_data_sources.default",
                            )?)
                        }
                        ("remote_state_data_source", [name]) => {
                            cfg.remote_state_data_sources.push((
                                name.as_str().to_string(),
                                parse_target(inner.body(), "remote_state_data_source")?,
                            ))
                        }
                        (other, _) => {
                            bail!(
                                "encryption.remote_state_data_sources: unexpected block `{other}`"
                            )
                        }
                    }
                }
            }
            other => bail!("encryption: unexpected block `{other}`"),
        }
    }
    Ok(cfg)
}

/// An argument's expression. The parser's error quotes the text, which may be a passphrase.
fn expression(key: &str, expr: &hcl::Expression) -> Result<Expression> {
    crate::hcl::parser::hcl_expr_to_expression(expr)
        .map_err(|_| anyhow!("`{key}`: invalid expression (not shown: it may hold a passphrase)"))
}

fn parse_target(body: &hcl::Body, at: &str) -> Result<EncryptionTarget> {
    let mut target = EncryptionTarget {
        method: None,
        enforced: false,
        fallback: None,
    };
    for attr in body.attributes() {
        let expr = expression(&attr.key, &attr.expr)?;
        match attr.key.as_str() {
            "method" => target.method = Some(expr),
            "enforced" => match expr {
                Expression::Literal(Value::Bool(b)) => target.enforced = b,
                _ => bail!("{at}: `enforced` must be true or false"),
            },
            other => bail!("{at}: unexpected argument `{other}`"),
        }
    }
    for block in body.blocks() {
        match block.identifier() {
            "fallback" => {
                target.fallback = Some(Box::new(parse_target(
                    block.body(),
                    &format!("{at}.fallback"),
                )?))
            }
            other => bail!("{at}: unexpected block `{other}`"),
        }
    }
    Ok(target)
}

/// `override` (TF_ENCRYPTION) merged into `base` (the configuration's block), as OpenTofu's
/// `MergeConfigs`: a key provider or method in both keeps the base's arguments the override
/// does not set; a target in both takes the override's `method`, and its `fallback` if any.
pub fn merge(
    base: Option<EncryptionConfig>,
    over: Option<EncryptionConfig>,
) -> Option<EncryptionConfig> {
    let (mut base, over) = match (base, over) {
        (b, None) => return b,
        (None, o) => return o,
        (Some(b), Some(o)) => (b, o),
    };
    fn blocks(into: &mut Vec<EncryptionBlock>, from: Vec<EncryptionBlock>) {
        for mut o in from {
            match into
                .iter_mut()
                .find(|b| b.kind == o.kind && b.name == o.name)
            {
                Some(b) => {
                    // OpenTofu merges only the body; the alias is a field it keeps from the base.
                    o.config.remove("encrypted_metadata_alias");
                    b.config.extend(o.config)
                }
                None => into.push(o),
            }
        }
    }
    fn target(
        b: Option<EncryptionTarget>,
        o: Option<EncryptionTarget>,
    ) -> Option<EncryptionTarget> {
        match (b, o) {
            (b, None) => b,
            (None, o) => o,
            (Some(b), Some(o)) => Some(EncryptionTarget {
                // An override target without `method` has none, as in tofu (which then
                // refuses it); its `fallback` block, when absent, is the base's.
                method: o.method,
                enforced: b.enforced || o.enforced,
                fallback: o.fallback.or(b.fallback),
            }),
        }
    }
    blocks(&mut base.key_providers, over.key_providers);
    blocks(&mut base.methods, over.methods);
    base.state = target(base.state, over.state);
    base.plan = target(base.plan, over.plan);
    base.remote_state_default = target(base.remote_state_default, over.remote_state_default);
    for (name, o) in over.remote_state_data_sources {
        match base
            .remote_state_data_sources
            .iter_mut()
            .find(|(n, _)| *n == name)
        {
            Some((_, b)) => *b = target(Some(b.clone()), Some(o)).expect("both set"),
            None => base.remote_state_data_sources.push((name, o)),
        }
    }
    Some(base)
}

/// The value of root variable `NAME`, for `passphrase = var.NAME`: `Ok(None)` when it has none.
pub type VarLookup<'a> = &'a dyn Fn(&str) -> Result<Option<String>>;

/// Decrypt OpenTofu's encrypted state `json` with `cfg`, trying the target's method and then
/// each fallback, as OpenTofu does. Refused, never returned empty, when no method decrypts it.
pub fn decrypt(
    json: &str,
    cfg: &EncryptionConfig,
    target: Target,
    vars: VarLookup,
) -> Result<String> {
    let envelope: Envelope = serde_json::from_str(json).context("invalid encrypted state")?;
    if envelope.encryption_version != VERSION {
        bail!(
            "invalid encrypted payload version: {} != {VERSION}",
            envelope.encryption_version
        );
    }
    let (mut at, what) = match target {
        Target::State => (cfg.state.as_ref(), "a `state` block".to_string()),
        Target::RemoteState(name) => (
            name.and_then(|n| {
                cfg.remote_state_data_sources
                    .iter()
                    .find(|(k, _)| k == n)
                    .map(|(_, t)| t)
            })
            .or(cfg.remote_state_default.as_ref()),
            match name {
                Some(n) => format!("a `remote_state_data_sources` block (`default`, or `remote_state_data_source \"{n}\"`)"),
                None => "a `remote_state_data_sources { default { ... } }` block".to_string(),
            },
        ),
    };
    if at.is_none() {
        bail!(
            "The state is encrypted (OpenTofu state encryption), and the encryption configuration \
             has no {what} to read it with.\n{HINT}"
        );
    }
    let data = b64(&envelope.encrypted_data).context("invalid encrypted_data")?;
    let mut errors = Vec::new();
    while let Some(t) = at {
        let (kind, name) =
            reference(t.method.as_ref(), "method").context("encryption target `method`")?;
        let method = cfg
            .methods
            .iter()
            .find(|m| m.kind == kind && m.name == name)
            .with_context(|| format!("There is no method \"{kind}\" \"{name}\" block declared in the encryption block."))?;
        match kind.as_str() {
            "unencrypted" => {}
            "aes_gcm" => match aes_gcm(method, cfg, &envelope.meta, &data, vars) {
                Ok(plain) => {
                    return String::from_utf8(plain).context("the decrypted state is not UTF-8")
                }
                Err(e) => errors.push(format!("method.aes_gcm.{name}: {e:#}")),
            },
            other => errors.push(format!(
                "method.{other}.{name}: oxid cannot decrypt with the {other} method"
            )),
        }
        at = t.fallback.as_deref();
    }
    bail!(
        "The state is encrypted (OpenTofu state encryption), and no configured method decrypts \
         it:\n  {}\n{HINT}",
        match errors.is_empty() {
            true => "only `unencrypted` methods are configured".to_string(),
            false => errors.join("\n  "),
        }
    )
}

/// `method.TYPE.NAME` or `key_provider.TYPE.NAME`, as a reference or (JSON) a string.
fn reference(expr: Option<&Expression>, root: &str) -> Result<(String, String)> {
    let parts: Vec<String> = match expr {
        Some(Expression::Reference(p)) => p.clone(),
        Some(Expression::Literal(Value::String(s))) => s.split('.').map(str::to_string).collect(),
        _ => vec![],
    };
    match parts.as_slice() {
        [r, ty, name] if r == root => Ok((ty.clone(), name.clone())),
        _ => bail!("expected a reference of the form {root}.<type>.<name>"),
    }
}

fn aes_gcm(
    method: &EncryptionBlock,
    cfg: &EncryptionConfig,
    meta: &HashMap<String, String>,
    data: &[u8],
    vars: VarLookup,
) -> Result<Vec<u8>> {
    if let Some(other) = method
        .config
        .keys()
        .find(|k| !["keys", "aad"].contains(&k.as_str()))
    {
        bail!("unexpected argument `{other}`");
    }
    let (kind, name) = reference(method.config.get("keys"), "key_provider").context("`keys`")?;
    let kp = cfg
        .key_providers
        .iter()
        .find(|k| k.kind == kind && k.name == name)
        .with_context(|| {
            format!("There is no key_provider \"{kind}\" \"{name}\" block declared in the encryption block.")
        })?;
    let key = match kind.as_str() {
        "pbkdf2" => {
            pbkdf2(kp, meta, vars).with_context(|| format!("key_provider.pbkdf2.{name}"))?
        }
        other => bail!(
            "key_provider.{other}.{name}: oxid does not support the {other} key provider yet \
             (only pbkdf2)"
        ),
    };
    let aad = method_aad(method)?;
    // Go's GCM: a 12-byte nonce, then the ciphertext and its tag.
    if data.len() < 12 {
        bail!("cannot decrypt data because it is too small (likely data corruption)");
    }
    let (nonce, msg) = data.split_at(12);
    let payload = Payload { msg, aad: &aad };
    let nonce = aes_gcm::Nonce::from_slice(nonce);
    let plain = match key.len() {
        16 => Aes128Gcm::new_from_slice(&key)?.decrypt(nonce, payload),
        24 => aes_gcm::AesGcm::<aes_gcm::aes::Aes192, aes_gcm::aead::consts::U12>::new_from_slice(
            &key,
        )?
        .decrypt(nonce, payload),
        32 => Aes256Gcm::new_from_slice(&key)?.decrypt(nonce, payload),
        n => bail!("AES-GCM requires the key length to be one of: 16, 24, 32, received {n} bytes"),
    };
    plain.map_err(|_| anyhow!("decryption failed: wrong passphrase, or the state was changed"))
}

/// An `aes_gcm` method's `aad` (associated data): a literal list of bytes, empty when unset.
fn method_aad(method: &EncryptionBlock) -> Result<Vec<u8>> {
    Ok(match method.config.get("aad") {
        None => Vec::new(),
        Some(Expression::Literal(Value::List(items))) => items
            .iter()
            .map(|v| match v {
                Value::Int(n) => u8::try_from(*n).ok(),
                _ => None,
            })
            .collect::<Option<Vec<u8>>>()
            .context("`aad` must be a list of bytes (0 to 255)")?,
        Some(_) => bail!("`aad` must be a literal list of bytes"),
    })
}

/// A pbkdf2 key provider's literal integer argument `key`, else `default`.
fn int_arg(kp: &EncryptionBlock, key: &str, default: i64) -> Result<i64> {
    match kp.config.get(key) {
        None => Ok(default),
        Some(Expression::Literal(Value::Int(n))) => {
            i64::try_from(*n).context("number out of range")
        }
        Some(_) => bail!("`{key}` must be a literal number"),
    }
}

/// Encrypt the Terraform state `plain` as OpenTofu does with `cfg`'s `state` target (its
/// `method`; fallbacks only decrypt): OpenTofu's envelope, which `tofu` reads with the same
/// configuration. `Ok(None)` when there is no `state` target or its method is `unencrypted`.
/// Only `aes_gcm` with a `pbkdf2` key is written; any other key provider is refused, naming
/// `-unencrypted`.
pub fn encrypt(plain: &str, cfg: &EncryptionConfig, vars: VarLookup) -> Result<Option<String>> {
    use aes_gcm::aead::rand_core::RngCore;
    let Some(target) = cfg.state.as_ref() else {
        return Ok(None);
    };
    let (kind, name) =
        reference(target.method.as_ref(), "method").context("encryption.state `method`")?;
    let method = cfg
        .methods
        .iter()
        .find(|m| m.kind == kind && m.name == name)
        .with_context(|| {
            format!(
                "There is no method \"{kind}\" \"{name}\" block declared in the encryption block."
            )
        })?;
    match kind.as_str() {
        "unencrypted" => return Ok(None),
        "aes_gcm" => {}
        other => bail!(
            "method.{other}.{name}: oxid cannot encrypt with the {other} method; pass \
             -unencrypted to write the state in plain text"
        ),
    }
    let (kp_kind, kp_name) =
        reference(method.config.get("keys"), "key_provider").context("`keys`")?;
    let kp = cfg
        .key_providers
        .iter()
        .find(|k| k.kind == kp_kind && k.name == kp_name)
        .with_context(|| {
            format!("There is no key_provider \"{kp_kind}\" \"{kp_name}\" block declared in the encryption block.")
        })?;
    if kp_kind != "pbkdf2" {
        bail!(
            "key_provider.{kp_kind}.{kp_name}: oxid writes OpenTofu-encrypted state with a \
             pbkdf2 key provider only; pass -unencrypted to write it in plain text, or add a \
             `fallback` block with a pbkdf2 method for the export and let `tofu` re-encrypt it"
        );
    }
    if kp.config.contains_key("chain") {
        bail!("`chain` (a passphrase from another key provider) is not supported by oxid; use `passphrase`");
    }
    let passphrase = passphrase(kp.config.get("passphrase"), vars)?;
    // OpenTofu's pbkdf2 defaults.
    let iterations = int_arg(kp, "iterations", 600_000)?;
    let key_length = int_arg(kp, "key_length", 32)?;
    let salt_length = int_arg(kp, "salt_length", 32)?;
    let hash_function = match kp.config.get("hash_function") {
        None => "sha512".to_string(),
        Some(Expression::Literal(Value::String(s))) => s.clone(),
        Some(_) => bail!("`hash_function` must be a literal string"),
    };
    // OpenTofu's pbkdf2 minimums.
    if passphrase.chars().count() < 16 {
        bail!("the pbkdf2 passphrase must be at least 16 characters (OpenTofu's minimum)");
    }
    if iterations < 200_000 || salt_length < 1 {
        bail!("pbkdf2 needs at least 200000 iterations and a salt (OpenTofu's minimums)");
    }
    let rounds = u32::try_from(iterations).context("invalid number of iterations")?;
    let mut salt = vec![0u8; usize::try_from(salt_length).context("invalid salt_length")?];
    aes_gcm::aead::OsRng.fill_bytes(&mut salt);
    let mut key = vec![0u8; usize::try_from(key_length).context("invalid key_length")?];
    match hash_function.as_str() {
        "sha256" => {
            pbkdf2::pbkdf2_hmac::<sha2::Sha256>(passphrase.as_bytes(), &salt, rounds, &mut key)
        }
        "sha512" => {
            pbkdf2::pbkdf2_hmac::<sha2::Sha512>(passphrase.as_bytes(), &salt, rounds, &mut key)
        }
        other => bail!("invalid hash function name: {other}"),
    }
    let aad = method_aad(method)?;
    let mut nonce = [0u8; 12];
    aes_gcm::aead::OsRng.fill_bytes(&mut nonce);
    let payload = Payload {
        msg: plain.as_bytes(),
        aad: &aad,
    };
    let nonce_ref = aes_gcm::Nonce::from_slice(&nonce);
    let sealed = match key.len() {
        16 => Aes128Gcm::new_from_slice(&key)?.encrypt(nonce_ref, payload),
        24 => aes_gcm::AesGcm::<aes_gcm::aes::Aes192, aes_gcm::aead::consts::U12>::new_from_slice(
            &key,
        )?
        .encrypt(nonce_ref, payload),
        32 => Aes256Gcm::new_from_slice(&key)?.encrypt(nonce_ref, payload),
        n => bail!("AES-GCM requires the key length to be one of: 16, 24, 32, received {n} bytes"),
    }
    .map_err(|_| anyhow!("encryption failed"))?;
    let meta_key = match kp.config.get("encrypted_metadata_alias") {
        None => format!("key_provider.pbkdf2.{}", kp.name),
        Some(Expression::Literal(Value::String(s))) => s.clone(),
        Some(_) => bail!("`encrypted_metadata_alias` must be a literal string"),
    };
    let b64 = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);
    let meta = serde_json::json!({
        "salt": b64(&salt),
        "iterations": iterations,
        "hash_function": hash_function,
        "key_length": key_length,
    });
    let data = [nonce.as_slice(), &sealed].concat();
    let state: serde_json::Value = serde_json::from_str(plain).context("invalid state")?;
    let envelope = serde_json::json!({
        "serial": state.get("serial"),
        "lineage": state.get("lineage"),
        "meta": { meta_key: b64(meta.to_string().as_bytes()) },
        "encrypted_data": b64(&data),
        "encryption_version": VERSION,
    });
    Ok(Some(serde_json::to_string_pretty(&envelope)? + "\n"))
}

/// [`encrypt`] with the `encryption` block of the root configuration in `config_dir` merged
/// with `TF_ENCRYPTION`, its `passphrase = var.NAME` read as the configuration's variables
/// (`-var`, `TF_VAR_`, tfvars, defaults). `Ok(None)` when nothing configures state encryption.
pub fn encrypt_for_config(plain: &str, config_dir: &std::path::Path) -> Result<Option<String>> {
    use crate::config::loader::{detect_mode, ConfigMode};
    let workspace = match detect_mode(config_dir) == ConfigMode::Hcl
        && crate::config::loader::has_config(config_dir)
    {
        // A configuration that does not parse here (export warns about it already) gives no
        // block: then only TF_ENCRYPTION is applied, and that is said.
        true => match crate::hcl::parse_directory(config_dir) {
            Ok(w) => Some(w),
            // The error is not shown: it may quote a line holding a passphrase.
            Err(_) if mentions_encryption(config_dir) => bail!(
                "the configuration could not be read, so its `encryption` block cannot be \
                 applied to the export: pass -unencrypted to write the state in plain text"
            ),
            Err(_) => None,
        },
        false => None,
    };
    let configured = (workspace.as_ref())
        .and_then(|w| w.terraform_settings.as_ref())
        .and_then(|t| t.encryption.clone());
    let Some(cfg) = merge(configured, from_env()?) else {
        return Ok(None);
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
    encrypt(plain, &cfg, &lookup)
}

/// Whether a `.tf` file of `dir` mentions an `encryption` block (read as text: the
/// configuration did not parse).
fn mentions_encryption(dir: &std::path::Path) -> bool {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .any(|e| {
            let p = e.path();
            p.extension().is_some_and(|x| x == "tf" || x == "tofu")
                && std::fs::read_to_string(&p).is_ok_and(|t| t.contains("encryption"))
        })
}

/// The decryption key pbkdf2 derives from the passphrase and the metadata stored with the state.
fn pbkdf2(
    kp: &EncryptionBlock,
    meta: &HashMap<String, String>,
    vars: VarLookup,
) -> Result<Vec<u8>> {
    if kp.config.contains_key("chain") {
        bail!("`chain` (a passphrase from another key provider) is not supported by oxid; use `passphrase`");
    }
    let meta_key = match kp.config.get("encrypted_metadata_alias") {
        None => format!("key_provider.pbkdf2.{}", kp.name),
        Some(Expression::Literal(Value::String(s))) => s.clone(),
        Some(_) => bail!("`encrypted_metadata_alias` must be a literal string"),
    };
    let passphrase = passphrase(kp.config.get("passphrase"), vars)?;
    let raw = meta.get(&meta_key).with_context(|| {
        format!("the state holds no metadata for {meta_key}: it was not encrypted with this key provider")
    })?;
    let m: Pbkdf2Meta = serde_json::from_slice(&b64(raw)?).context("invalid pbkdf2 metadata")?;
    let salt = b64(&m.salt).context("invalid pbkdf2 salt")?;
    if salt.is_empty() || m.iterations == 0 || m.hash_function.is_empty() || m.key_length == 0 {
        bail!("the state's metadata for {meta_key} is incomplete");
    }
    // The count comes from the (possibly untrusted) state: cap it so a crafted file cannot hang a
    // run. 100x OpenTofu's default of 600000.
    let rounds = u32::try_from(m.iterations)
        .ok()
        .filter(|n| *n <= 60_000_000)
        .context("invalid number of iterations")?;
    let mut key = vec![
        0u8;
        usize::try_from(m.key_length)
            .ok()
            .filter(|n| *n <= 64)
            .context("invalid key length")?
    ];
    match m.hash_function.as_str() {
        "sha256" => {
            pbkdf2::pbkdf2_hmac::<sha2::Sha256>(passphrase.as_bytes(), &salt, rounds, &mut key)
        }
        "sha512" => {
            pbkdf2::pbkdf2_hmac::<sha2::Sha512>(passphrase.as_bytes(), &salt, rounds, &mut key)
        }
        other => bail!("invalid hash function name: {other}"),
    }
    Ok(key)
}

/// A `pbkdf2` key provider's passphrase (oxid's own state key, `state::keys`).
pub fn key_provider_passphrase(kp: &EncryptionBlock, vars: VarLookup) -> Result<String> {
    if kp.config.contains_key("chain") {
        bail!("`chain` (a passphrase from another key provider) is not supported by oxid; use `passphrase`");
    }
    passphrase(kp.config.get("passphrase"), vars)
        .with_context(|| format!("key_provider.pbkdf2.{}", kp.name))
}

/// `passphrase`: a literal, or a root variable (`var.NAME`). OpenTofu evaluates any static
/// expression here; oxid does not, and says how to pass the passphrase instead.
fn passphrase(expr: Option<&Expression>, vars: VarLookup) -> Result<String> {
    let pass = match expr {
        None => None,
        Some(Expression::Literal(Value::String(s))) => Some(s.clone()),
        // A template of text only (`"a$${b"`): its text.
        Some(Expression::Template(parts))
            if parts.iter().all(|p| matches!(p, TemplatePart::Literal(_))) =>
        {
            Some(
                parts
                    .iter()
                    .map(|p| match p {
                        TemplatePart::Literal(s) => s.as_str(),
                        _ => "",
                    })
                    .collect(),
            )
        }
        Some(Expression::Reference(p)) if p.len() == 2 && p[0] == "var" => {
            Some(vars(&p[1])?.with_context(|| format!("`passphrase`: var.{} has no value", p[1]))?)
        }
        Some(_) => bail!(
            "`passphrase`: oxid evaluates only a literal or a root variable (var.NAME) here. \
             Pass it as a variable (-var, TF_VAR_name), or set the key provider in {ENV}"
        ),
    };
    pass.filter(|p| !p.is_empty())
        .context("no passphrase provided")
}

fn b64(s: &str) -> Result<Vec<u8>> {
    Ok(base64::engine::general_purpose::STANDARD.decode(s)?)
}
