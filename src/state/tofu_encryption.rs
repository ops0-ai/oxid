//! Decrypting state written by OpenTofu with state encryption (`aes_gcm` with the `pbkdf2`,
//! `aws_kms`, `gcp_kms`, `openbao` or `external` key provider; design 0007 section 5.9), for
//! `state::remote::prepare_tfstate`, and encrypting `state export` the same way. The payload
//! format, each key provider's metadata, the method order (a target's method, then its
//! fallbacks) and how `TF_ENCRYPTION` merges with the configuration's block follow OpenTofu
//! 1.11's `internal/encryption`.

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

/// The most PBKDF2 iterations a state's key metadata may ask for (#168).
const MAX_PBKDF2_ITERATIONS: u32 = 10_000_000;

const HINT: &str = "Pipe it in decrypted, with the encryption configured for tofu, never \
                    writing it to disk: `tofu state pull | oxid import tfstate -`";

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
                let mut config: HashMap<String, Expression> = block
                    .body()
                    .attributes()
                    .map(|a| Ok((a.key.to_string(), expression(&a.key, &a.expr)?)))
                    .collect::<Result<_>>()
                    .with_context(|| {
                        format!("encryption.{kind}.{}.{}", ty.as_str(), name.as_str())
                    })?;
                // A nested block (aws_kms `endpoints`) is kept by name, so it is refused as an
                // argument oxid does not support rather than ignored.
                for inner in block.body().blocks() {
                    config.insert(
                        inner.identifier().to_string(),
                        Expression::Literal(Value::Null),
                    );
                }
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
    let envelope: Envelope = serde_json::from_str(json)
        .map_err(|e| crate::state::models::json_error("invalid encrypted state", &e))?;
    if envelope.encryption_version != VERSION {
        bail!(
            "invalid encrypted payload version: {} != {VERSION}",
            envelope.encryption_version
        );
    }
    let (mut at, what) = select(cfg, target);
    if at.is_none() {
        bail!(
            "The state is encrypted (OpenTofu state encryption), and the encryption configuration \
             has no {what} to read it with.\n{HINT}"
        );
    }
    if let Some(t) = at {
        refuse_unencrypted_when_enforced(t)?;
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

/// The block of `cfg` that reads state for `target` (none: its encryption is disabled), and
/// how to name what is missing.
fn select<'c>(cfg: &'c EncryptionConfig, target: Target) -> (Option<&'c EncryptionTarget>, String) {
    match target {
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
    }
}

/// OpenTofu's rule for state in plain text: accepted when no block of `cfg` applies to
/// `target`, else only when its method or a fallback is `unencrypted` (never under
/// `enforced`, which forbids that method).
pub fn check_plain(cfg: &EncryptionConfig, target: Target) -> Result<()> {
    let (Some(first), what) = select(cfg, target) else {
        return Ok(());
    };
    refuse_unencrypted_when_enforced(first)?;
    let mut at = Some(first);
    while let Some(t) = at {
        if reference(t.method.as_ref(), "method").is_ok_and(|(kind, name)| {
            kind == "unencrypted" && cfg.methods.iter().any(|m| m.kind == kind && m.name == name)
        }) {
            return Ok(());
        }
        at = t.fallback.as_deref();
    }
    bail!(
        "The state is in plain text, and the encryption configuration reads it with {what} \
         that has no `unencrypted` method: refused, as tofu does (encountered unencrypted \
         payload without unencrypted method configured).\n\
         To migrate plain state, as in tofu: declare `method \"unencrypted\" \"migrate\" {{}}`, \
         add `fallback {{ method = method.unencrypted.migrate }}` to that block (without \
         `enforced = true`), run the import, then remove the fallback (and set \
         `enforced = true` if you want it)."
    )
}

/// OpenTofu's rule: a target with `enforced = true` names no `unencrypted` method, its
/// fallbacks included.
fn refuse_unencrypted_when_enforced(target: &EncryptionTarget) -> Result<()> {
    let mut at = Some(target);
    while let (true, Some(t)) = (target.enforced, at) {
        if reference(t.method.as_ref(), "method").is_ok_and(|(kind, _)| kind == "unencrypted") {
            bail!(
                "Unencrypted method is forbidden: Unable to use unencrypted method since the \
                 enforced flag is set."
            );
        }
        at = t.fallback.as_deref();
    }
    Ok(())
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

/// The key provider an `aes_gcm` method's `keys` names, its arguments checked.
fn method_key_provider<'a>(
    method: &EncryptionBlock,
    cfg: &'a EncryptionConfig,
) -> Result<&'a EncryptionBlock> {
    if let Some(other) = method
        .config
        .keys()
        .find(|k| !["keys", "aad"].contains(&k.as_str()))
    {
        bail!("unexpected argument `{other}`");
    }
    let (kind, name) = reference(method.config.get("keys"), "key_provider").context("`keys`")?;
    cfg.key_providers
        .iter()
        .find(|k| k.kind == kind && k.name == name)
        .with_context(|| {
            format!("There is no key_provider \"{kind}\" \"{name}\" block declared in the encryption block.")
        })
}

fn aes_gcm(
    method: &EncryptionBlock,
    cfg: &EncryptionConfig,
    meta: &HashMap<String, String>,
    data: &[u8],
    vars: VarLookup,
) -> Result<Vec<u8>> {
    let kp = method_key_provider(method, cfg)?;
    let at = format!("key_provider.{}.{}", kp.kind, kp.name);
    let key = match kp.kind.as_str() {
        "pbkdf2" => pbkdf2(kp, meta, vars).context(at)?,
        _ => {
            let provider = Kp::resolve(kp, vars).with_context(|| at.clone())?;
            let key = meta_key(kp)?;
            let stored = match meta.get(&key) {
                Some(raw) => Some(
                    serde_json::from_slice(&b64(raw)?)
                        .with_context(|| format!("invalid metadata for {key}"))?,
                ),
                // tofu runs an external key provider without metadata too.
                None if kp.kind == "external" => None,
                None => bail!(
                    "{at}: the state holds no metadata for {key}: it was not encrypted with this \
                     key provider"
                ),
            };
            super::keys::block_on(provider.decryption_key(stored))?.context(at)?
        }
    };
    let aad = method_aad(method)?;
    // Go's GCM: a 12-byte nonce, then the ciphertext and its tag.
    if data.len() < 12 {
        bail!("cannot decrypt data because it is too small (likely data corruption)");
    }
    let (nonce, msg) = data.split_at(12);
    gcm(&key, false, nonce, &aad, msg)?.with_context(|| match kp.kind.as_str() {
        "pbkdf2" => "decryption failed: wrong passphrase, or the state was changed",
        _ => "decryption failed: wrong key, or the state was changed",
    })
}

/// AES-GCM with a 16, 24 or 32-byte key (AES-128, 192 or 256, as Go picks by length) and a
/// 12-byte nonce: `seal` encrypts, else decrypts. `Ok(None)`: the data does not authenticate.
pub(crate) fn gcm(
    key: &[u8],
    seal: bool,
    nonce: &[u8],
    aad: &[u8],
    msg: &[u8],
) -> Result<Option<Vec<u8>>> {
    fn with<C: KeyInit + Aead>(
        key: &[u8],
        seal: bool,
        nonce: &[u8],
        p: Payload,
    ) -> Result<Option<Vec<u8>>> {
        let c = C::new_from_slice(key).map_err(|_| anyhow!("invalid AES key"))?;
        let nonce = aes_gcm::aead::generic_array::GenericArray::from_slice(nonce);
        Ok(match seal {
            true => c.encrypt(nonce, p),
            false => c.decrypt(nonce, p),
        }
        .ok())
    }
    let p = Payload { msg, aad };
    match key.len() {
        16 => with::<Aes128Gcm>(key, seal, nonce, p),
        24 => with::<aes_gcm::AesGcm<aes_gcm::aes::Aes192, aes_gcm::aead::consts::U12>>(
            key, seal, nonce, p,
        ),
        32 => with::<Aes256Gcm>(key, seal, nonce, p),
        n => bail!("AES-GCM requires the key length to be one of: 16, 24, 32, received {n} bytes"),
    }
}

/// Where a key provider's metadata is stored in the payload's `meta`.
fn meta_key(kp: &EncryptionBlock) -> Result<String> {
    match kp.config.get("encrypted_metadata_alias") {
        None => Ok(format!("key_provider.{}.{}", kp.kind, kp.name)),
        Some(Expression::Literal(Value::String(s))) => Ok(s.clone()),
        Some(_) => bail!("`encrypted_metadata_alias` must be a literal string"),
    }
}

/// A key provider other than `pbkdf2`, its arguments read as OpenTofu 1.11 reads them (with
/// their environment fallbacks) and checked, nothing contacted yet.
#[derive(Clone, PartialEq)]
pub enum Kp {
    AwsKms {
        key_id: String,
        key_spec: String,
        region: Option<String>,
        profile: Option<String>,
    },
    GcpKms {
        key: String,
        key_length: usize,
        settings: serde_json::Map<String, serde_json::Value>,
    },
    OpenBao {
        address: String,
        token: Option<String>,
        key_name: String,
        key_length: usize,
        transit: String,
        /// BAO_CACERT, BAO_SKIP_VERIFY and BAO_NAMESPACE, as OpenBao's client reads them.
        ca_cert: Option<String>,
        skip_verify: bool,
        namespace: Option<String>,
    },
    External {
        command: Vec<String>,
    },
}

/// The arguments each key provider takes in oxid (OpenTofu's, less the credential and
/// endpoint settings oxid does not implement: those are refused by name, never ignored).
/// aws_kms's `skip_*` settings are accepted: oxid never makes the STS calls they skip.
pub(crate) fn known_args(kind: &str) -> Option<&'static [&'static str]> {
    Some(match kind {
        "aws_kms" => &[
            "kms_key_id",
            "key_spec",
            "region",
            "profile",
            "skip_credentials_validation",
            "skip_requesting_account_id",
        ],
        "gcp_kms" => &[
            "kms_encryption_key",
            "key_length",
            "access_token",
            "credentials",
            "impersonate_service_account",
            "impersonate_service_account_delegates",
        ],
        "openbao" => &[
            "key_name",
            "key_length",
            "address",
            "token",
            "transit_engine_path",
        ],
        "external" => &["command"],
        _ => return None,
    })
}

fn env_var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

impl Kp {
    /// Read `kp` (not `pbkdf2`), as OpenTofu's `Build` validates it.
    pub fn resolve(kp: &EncryptionBlock, vars: VarLookup) -> Result<Kp> {
        let Some(known) = known_args(&kp.kind) else {
            bail!("oxid does not support the {} key provider", kp.kind);
        };
        if let Some(other) = (kp.config.keys())
            .find(|k| *k != "encrypted_metadata_alias" && !known.contains(&k.as_str()))
        {
            bail!("oxid does not support the `{other}` argument");
        }
        let text = |key: &str| string(kp.config.get(key), vars, key);
        let required = |key: &str| -> Result<String> {
            text(key)?
                .filter(|s| !s.is_empty())
                .with_context(|| format!("`{key}` is required"))
        };
        Ok(match kp.kind.as_str() {
            "aws_kms" => {
                let key_spec = required("key_spec")?;
                if !["AES_256", "AES_128"].contains(&key_spec.as_str()) {
                    bail!("invalid key_spec {key_spec}, expected one of [AES_256 AES_128]");
                }
                let region = text("region")?;
                if region.is_none()
                    && env_var("AWS_REGION")
                        .or(env_var("AWS_DEFAULT_REGION"))
                        .is_none()
                {
                    bail!("the \"region\" attribute or the \"AWS_REGION\" or \"AWS_DEFAULT_REGION\" environment variables must be set.");
                }
                Kp::AwsKms {
                    key_id: required("kms_key_id")?,
                    key_spec,
                    region,
                    profile: text("profile")?,
                }
            }
            "gcp_kms" => {
                let key_length = int_arg(kp, "key_length", 0)?;
                if !(1..=1024).contains(&key_length) {
                    bail!("`key_length` is required, from 1 to 1024 (the GCP limit)");
                }
                let mut settings = serde_json::Map::new();
                // OpenTofu's environment fallbacks.
                for (k, envs) in [
                    ("access_token", &["GOOGLE_OAUTH_ACCESS_TOKEN"][..]),
                    ("credentials", &["GOOGLE_CREDENTIALS"]),
                    (
                        "impersonate_service_account",
                        &[
                            "GOOGLE_BACKEND_IMPERSONATE_SERVICE_ACCOUNT",
                            "GOOGLE_IMPERSONATE_SERVICE_ACCOUNT",
                        ],
                    ),
                ] {
                    if let Some(v) = text(k)?.or_else(|| envs.iter().find_map(|e| env_var(e))) {
                        settings.insert(k.to_string(), v.into());
                    }
                }
                if let Some(d) = list(kp.config.get("impersonate_service_account_delegates"))? {
                    settings.insert("impersonate_service_account_delegates".into(), d.into());
                }
                Kp::GcpKms {
                    key: required("kms_encryption_key")?,
                    key_length: key_length as usize,
                    settings,
                }
            }
            "openbao" => {
                let key_length = int_arg(kp, "key_length", 32)?;
                if ![16, 32, 64].contains(&key_length) {
                    bail!("data key length should one of 16, 32 or 64 bytes: got {key_length}");
                }
                // The OpenBao client's TLS settings oxid does not implement: refused, so the
                // server is never reached some other way than they say.
                if let Some(v) = [
                    "BAO_CAPATH",
                    "BAO_CLIENT_CERT",
                    "BAO_CLIENT_KEY",
                    "BAO_TLS_SERVER_NAME",
                ]
                .into_iter()
                .find(|v| env_var(v).is_some())
                {
                    bail!("oxid does not support {v} for the openbao key provider: unset it");
                }
                let skip_verify = match env_var("BAO_SKIP_VERIFY").as_deref() {
                    None => false,
                    Some("1" | "t" | "T" | "true" | "TRUE" | "True") => true,
                    Some("0" | "f" | "F" | "false" | "FALSE" | "False") => false,
                    Some(_) => bail!("could not parse BAO_SKIP_VERIFY"),
                };
                Kp::OpenBao {
                    ca_cert: env_var("BAO_CACERT"),
                    skip_verify,
                    namespace: env_var("BAO_NAMESPACE"),
                    // `address` wins over BAO_ADDR, then the OpenBao client's default.
                    address: text("address")?
                        .or_else(|| env_var("BAO_ADDR"))
                        .unwrap_or_else(|| "https://127.0.0.1:8200".to_string()),
                    token: text("token")?.or_else(|| env_var("BAO_TOKEN")),
                    key_name: required("key_name")?,
                    key_length: key_length as usize,
                    transit: text("transit_engine_path")?
                        .filter(|s| !s.is_empty())
                        .unwrap_or_else(|| "/transit".to_string()),
                }
            }
            _ => {
                let command = list(kp.config.get("command"))?.unwrap_or_default();
                if command.is_empty() {
                    bail!("the command option is required");
                }
                Kp::External { command }
            }
        })
    }

    /// The key provider's type.
    pub fn kind(&self) -> &'static str {
        match self {
            Kp::AwsKms { .. } => "aws_kms",
            Kp::GcpKms { .. } => "gcp_kms",
            Kp::OpenBao { .. } => "openbao",
            Kp::External { .. } => "external",
        }
    }

    /// The key it names, for messages (never a token).
    pub fn key_ref(&self) -> &str {
        match self {
            Kp::AwsKms { key_id, .. } => key_id,
            Kp::GcpKms { key, .. } => key,
            Kp::OpenBao { key_name, .. } => key_name,
            Kp::External { command } => &command[0],
        }
    }

    fn aws(&self) -> super::keys::Provider {
        match self {
            Kp::AwsKms {
                key_id,
                region,
                profile,
                ..
            } => super::keys::Provider::AwsKms {
                key_id: key_id.clone(),
                region: region.clone(),
                profile: profile.clone(),
            },
            _ => unreachable!("only for aws_kms"),
        }
    }

    /// The decryption key from the metadata OpenTofu stored with the payload (`None`: none).
    pub async fn decryption_key(&self, meta: Option<serde_json::Value>) -> Result<Vec<u8>> {
        let meta = meta.unwrap_or(serde_json::Value::Null);
        let field = |k: &str| -> Result<Vec<u8>> {
            b64(meta[k]
                .as_str()
                .with_context(|| format!("the metadata has no `{k}`"))?)
            .with_context(|| format!("invalid `{k}` in the metadata"))
        };
        match self {
            Kp::AwsKms { .. } => {
                super::keys::aws_decrypt_blob(&self.aws(), &field("ciphertext_blob")?).await
            }
            Kp::GcpKms { key, settings, .. } => {
                let body = serde_json::json!({ "ciphertext": meta["ciphertext"] });
                let out = super::keys::gcp_call(key, settings, "decrypt", body).await?;
                b64(out["plaintext"].as_str().context("gcp_kms: no plaintext")?)
            }
            Kp::OpenBao { .. } => {
                let ct = String::from_utf8(field("ciphertext")?).context("invalid ciphertext")?;
                let out = self
                    .bao("decrypt", serde_json::json!({ "ciphertext": ct }))
                    .await?;
                b64(out["plaintext"].as_str().context("openbao: no plaintext")?)
            }
            Kp::External { command } => {
                let input = serde_json::json!({ "external_data": meta["external_data"] });
                let (keys, _) = external(command, &input).await?;
                keys.decryption_key
                    .filter(|k| !k.is_empty())
                    .context("the external command returned no decryption key")
            }
        }
    }

    /// A new encryption key, and the metadata OpenTofu stores with the payload to decrypt it.
    pub async fn encryption_key(&self) -> Result<(Vec<u8>, serde_json::Value)> {
        let enc = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);
        match self {
            Kp::AwsKms { key_spec, .. } => {
                let (plain, blob) =
                    super::keys::aws_generate_data_key(&self.aws(), key_spec).await?;
                Ok((plain, serde_json::json!({ "ciphertext_blob": enc(&blob) })))
            }
            Kp::GcpKms {
                key,
                key_length,
                settings,
            } => {
                use aes_gcm::aead::rand_core::RngCore;
                let mut plain = vec![0u8; *key_length];
                aes_gcm::aead::OsRng.fill_bytes(&mut plain);
                let body = serde_json::json!({ "plaintext": enc(&plain) });
                let out = super::keys::gcp_call(key, settings, "encrypt", body).await?;
                let ct = out["ciphertext"]
                    .as_str()
                    .context("gcp_kms: no ciphertext")?;
                Ok((plain, serde_json::json!({ "ciphertext": ct })))
            }
            Kp::OpenBao { key_length, .. } => {
                let path = "datakey/plaintext";
                let out = self
                    .bao(path, serde_json::json!({ "bits": key_length * 8 }))
                    .await?;
                let plain = b64(out["plaintext"].as_str().context("openbao: no plaintext")?)?;
                let ct = out["ciphertext"]
                    .as_str()
                    .context("openbao: no ciphertext")?;
                Ok((
                    plain,
                    serde_json::json!({ "ciphertext": enc(ct.as_bytes()) }),
                ))
            }
            Kp::External { command } => {
                let input = serde_json::json!({ "external_data": null });
                let (keys, meta) = external(command, &input).await?;
                let key = (keys.encryption_key.filter(|k| !k.is_empty()))
                    .context("the external command returned no encryption key")?;
                Ok((key, serde_json::json!({ "external_data": meta })))
            }
        }
    }

    /// `POST <address>/v1/<transit_engine_path>/<op>/<key_name>` of OpenBao's transit engine:
    /// its `data`.
    async fn bao(&self, op: &str, body: serde_json::Value) -> Result<serde_json::Value> {
        let Kp::OpenBao {
            address,
            token,
            key_name,
            transit,
            ca_cert,
            skip_verify,
            namespace,
            ..
        } = self
        else {
            unreachable!("only for openbao")
        };
        let mut url = reqwest::Url::parse(address)
            .with_context(|| format!("openbao: invalid address {address}"))?;
        url.path_segments_mut()
            .map_err(|_| anyhow!("openbao: invalid address {address}"))?
            .pop_if_empty()
            .push("v1")
            .extend(transit.split('/').filter(|s| !s.is_empty()))
            .extend(op.split('/'))
            .push(key_name);
        let mut client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(std::time::Duration::from_secs(60))
            .user_agent(concat!("oxid/", env!("CARGO_PKG_VERSION")))
            .danger_accept_invalid_certs(*skip_verify);
        if let Some(path) = ca_cert {
            let pem =
                std::fs::read(path).with_context(|| format!("BAO_CACERT: cannot read {path}"))?;
            client = client.add_root_certificate(
                reqwest::Certificate::from_pem(&pem)
                    .with_context(|| format!("BAO_CACERT {path}"))?,
            );
        }
        let client = client.build()?;
        let send = |url: reqwest::Url| {
            let mut req = client.post(url).json(&body);
            if let Some(t) = token {
                req = req.header("X-Vault-Token", t);
            }
            if let Some(ns) = namespace {
                req = req.header("X-Vault-Namespace", ns);
            }
            req.send()
        };
        let unreachable = |e: reqwest::Error| anyhow!("openbao: {address} is not reachable: {e}");
        let mut resp = send(url.clone()).await.map_err(unreachable)?;
        // A standby node redirects to the active one, once (as OpenBao's client follows it).
        // The token goes with it: only over https (another node of the cluster), or else to the
        // configured address's own scheme, host and port; never over a scheme downgrade (#168).
        if resp.status() == reqwest::StatusCode::TEMPORARY_REDIRECT {
            let to = (resp.headers().get(reqwest::header::LOCATION))
                .and_then(|l| l.to_str().ok())
                .and_then(|l| url.join(l).ok())
                .context("openbao: a redirect without a location")?;
            if to.scheme() != "https" && to.origin() != url.origin() {
                bail!(
                    "openbao: {address} redirected to a URL that is neither https nor its own \
                     scheme, host and port: not followed (the token is not sent there)"
                );
            }
            resp = send(to).await.map_err(unreachable)?;
        }
        let status = resp.status();
        let json =
            crate::provider::registry::read_json_capped(resp, crate::provider::registry::MAX_TOKEN)
                .await
                .unwrap_or_default();
        if !status.is_success() {
            let errors = json["errors"].as_array().map(|e| {
                e.iter()
                    .filter_map(|m| m.as_str())
                    .collect::<Vec<_>>()
                    .join("; ")
            });
            bail!(
                "openbao {op} with key {key_name}: HTTP {status}: {}",
                errors.unwrap_or_default()
            );
        }
        Ok(json["data"].clone())
    }
}

/// The keys an external key provider returns. `[]byte` fields are base64 in Go's JSON.
#[derive(serde::Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct ExternalKeys {
    #[serde(default, deserialize_with = "b64_field")]
    encryption_key: Option<Vec<u8>>,
    #[serde(default, deserialize_with = "b64_field")]
    decryption_key: Option<Vec<u8>>,
}

fn b64_field<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Vec<u8>>, D::Error> {
    let s: Option<String> = serde::Deserialize::deserialize(d)?;
    s.map(|s| b64(&s).map_err(serde::de::Error::custom))
        .transpose()
}

/// OpenTofu's external key provider protocol, version 1: run `command` with `input` on stdin;
/// it writes a header line, then its keys and metadata. Its keys and `meta.external_data`.
async fn external(
    command: &[String],
    input: &serde_json::Value,
) -> Result<(ExternalKeys, serde_json::Value)> {
    #[derive(serde::Deserialize)]
    struct Header {
        #[serde(default)]
        magic: String,
        #[serde(default)]
        version: i64,
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Meta {
        #[serde(default)]
        external_data: serde_json::Value,
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Out {
        #[serde(default)]
        keys: ExternalKeys,
        #[serde(default)]
        meta: Option<Meta>,
    }
    use tokio::io::AsyncWriteExt;
    // The environment providers get: none of oxid's own secrets, nor the variables a key
    // provider reads (`provenance::child_env`).
    let (set, remove) = crate::provenance::child_env(|k| std::env::var(k).ok());
    let mut cmd = tokio::process::Command::new(&command[0]);
    for k in remove {
        cmd.env_remove(k);
    }
    cmd.envs(set)
        .args(&command[1..])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    // As `local-exec`: its own process group, killed whole if it outlives its minute or oxid.
    let (mut child, group) = crate::provider::transport::spawn_tracked(&mut cmd)
        .with_context(|| format!("cannot run the external key provider {}", command[0]))?;
    let mut stdin = child.stdin.take().context("no stdin")?;
    let data = serde_json::to_vec(input)?;
    // The command may exit without reading its input: a failed write is its exit's to explain.
    let write = async move {
        let _ = stdin.write_all(&data).await;
    };
    let cap = crate::provider::registry::MAX_TOKEN;
    let run = async { tokio::join!(write, crate::cloud_auth::output_capped(child, cap)).1 };
    let out = tokio::time::timeout(std::time::Duration::from_secs(60), run)
        .await
        .map_err(|_| anyhow!("the external command did not finish within a minute"))??;
    group.reaped();
    let stderr = String::from_utf8_lossy(&out.stderr);
    if !out.status.success() {
        bail!(
            "the external command exited with an error ({})\n\nStderr:\n-------\n{stderr}",
            out.status
        );
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let Some((header, body)) = stdout.split_once('\n') else {
        bail!("external key provider protocol failure: no header line");
    };
    // A JSON error names only where it is: serde's text may quote the key bytes.
    let at = |e: serde_json::Error| format!("line {}, column {}", e.line(), e.column());
    let header: Header = serde_json::from_str(header).map_err(|e| {
        anyhow!(
            "failed to unmarshal header from external binary (invalid JSON at {})",
            at(e)
        )
    })?;
    if header.magic != "OpenTofu-External-Key-Provider" {
        bail!(
            "invalid magic received from external key provider: {}",
            header.magic
        );
    }
    if header.version != 1 {
        bail!(
            "invalid version number received from external key provider: {}",
            header.version
        );
    }
    // The first JSON value; anything after it is ignored, as Go's json.Decoder does.
    let out: Out = serde_json::Deserializer::from_str(body)
        .into_iter::<Out>()
        .next()
        .unwrap_or_else(|| serde_json::from_str::<Out>(""))
        .map_err(|e| {
            anyhow!(
                "the external command returned an invalid JSON response (at {})\n\nStderr:\n-------\n{stderr}",
                at(e)
            )
        })?;
    Ok((
        out.keys,
        out.meta.map(|m| m.external_data).unwrap_or_default(),
    ))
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
/// The method is `aes_gcm`, with any key provider [`decrypt`] reads; a failure names
/// `-unencrypted`.
pub fn encrypt(plain: &str, cfg: &EncryptionConfig, vars: VarLookup) -> Result<Option<String>> {
    let Some(target) = cfg.state.as_ref() else {
        return Ok(None);
    };
    refuse_unencrypted_when_enforced(target)?;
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
    let kp = method_key_provider(method, cfg)?;
    let at = format!("key_provider.{}.{}", kp.kind, kp.name);
    let (key, meta) = match kp.kind.as_str() {
        "pbkdf2" => pbkdf2_new(kp, vars),
        _ => Kp::resolve(kp, vars).and_then(|p| super::keys::block_on(p.encryption_key())?),
    }
    .with_context(|| format!("{at} (pass -unencrypted to write the state in plain text)"))?;
    let aad = method_aad(method)?;
    let nonce = <Aes256Gcm as aes_gcm::aead::AeadCore>::generate_nonce(&mut aes_gcm::aead::OsRng);
    let sealed = gcm(&key, true, &nonce, &aad, plain.as_bytes())?.context("encryption failed")?;
    let b64 = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);
    let data = [nonce.as_slice(), &sealed].concat();
    let state: serde_json::Value = serde_json::from_str(plain).context("invalid state")?;
    let envelope = serde_json::json!({
        "serial": state.get("serial"),
        "lineage": state.get("lineage"),
        "meta": { meta_key(kp)?: b64(meta.to_string().as_bytes()) },
        "encrypted_data": b64(&data),
        "encryption_version": VERSION,
    });
    Ok(Some(serde_json::to_string_pretty(&envelope)? + "\n"))
}

/// A new pbkdf2 key from the passphrase and a random salt, and its metadata, as OpenTofu
/// writes them.
fn pbkdf2_new(kp: &EncryptionBlock, vars: VarLookup) -> Result<(Vec<u8>, serde_json::Value)> {
    use aes_gcm::aead::rand_core::RngCore;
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
    let meta = serde_json::json!({
        "salt": base64::engine::general_purpose::STANDARD.encode(&salt),
        "iterations": iterations,
        "hash_function": hash_function,
        "key_length": key_length,
    });
    Ok((key, meta))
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
            let name = p.file_name().unwrap_or_default().to_string_lossy();
            [".tf", ".tofu", ".tf.json", ".tofu.json"]
                .iter()
                .any(|x| name.ends_with(x))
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
    let meta_key = meta_key(kp)?;
    let passphrase = passphrase(kp.config.get("passphrase"), vars)?;
    let raw = meta.get(&meta_key).with_context(|| {
        format!("the state holds no metadata for {meta_key}: it was not encrypted with this key provider")
    })?;
    let m: Pbkdf2Meta = serde_json::from_slice(&b64(raw)?).context("invalid pbkdf2 metadata")?;
    let salt = b64(&m.salt).context("invalid pbkdf2 salt")?;
    if salt.is_empty() || m.iterations == 0 || m.hash_function.is_empty() || m.key_length == 0 {
        bail!("the state's metadata for {meta_key} is incomplete");
    }
    // The count comes from the (possibly untrusted) state: cap it so a crafted file cannot slow
    // a run down much (#168). About 16x OpenTofu's default of 600000.
    let rounds = u32::try_from(m.iterations)
        .ok()
        .filter(|n| *n <= MAX_PBKDF2_ITERATIONS)
        .with_context(|| {
            format!("invalid number of iterations (more than {MAX_PBKDF2_ITERATIONS})")
        })?;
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

/// `passphrase`: a literal, or a root variable (`var.NAME`).
fn passphrase(expr: Option<&Expression>, vars: VarLookup) -> Result<String> {
    string(expr, vars, "passphrase")?
        .filter(|p| !p.is_empty())
        .context("no passphrase provided")
}

/// A key provider's list of strings `[...]` (a literal), `None` when unset.
pub(crate) fn list(expr: Option<&Expression>) -> Result<Option<Vec<String>>> {
    match expr {
        None => Ok(None),
        Some(Expression::Literal(Value::List(items))) => items
            .iter()
            .map(|v| v.as_str().map(str::to_string))
            .collect::<Option<Vec<_>>>()
            .map(Some)
            .context("expected a list of strings"),
        Some(_) => bail!("expected a literal list of strings"),
    }
}

/// A key provider's string argument `key`: a literal, or a root variable (`var.NAME`).
/// OpenTofu evaluates any static expression here; oxid does not, and says how to pass the
/// value instead.
fn string(expr: Option<&Expression>, vars: VarLookup, key: &str) -> Result<Option<String>> {
    Ok(match expr {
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
            Some(vars(&p[1])?.with_context(|| format!("`{key}`: var.{} has no value", p[1]))?)
        }
        Some(_) => bail!(
            "`{key}`: oxid evaluates only a literal or a root variable (var.NAME) here. \
             Pass it as a variable (-var, TF_VAR_name), or set the key provider in {ENV}"
        ),
    })
}

fn b64(s: &str) -> Result<Vec<u8>> {
    Ok(base64::engine::general_purpose::STANDARD.decode(s)?)
}
