//! Encryption at rest of oxid's state (design 0008, section 8).
//!
//! Each encrypted workspace has a random 256-bit data key (DEK), wrapped by the configured key
//! provider's key (`state::keys`) in `encryption_keys`. Values are sealed with AES-256-GCM,
//! a random 96-bit nonce each, as the string `oxenc:1:<kid>:<base64(nonce || ciphertext ||
//! tag)>`. The associated data binds a value to where it is stored: the workspace, the table,
//! the row's address (or the journal row's id, the output's name), the column and the
//! attribute, each length-prefixed, so a ciphertext copied to another row or attribute does
//! not open. A move re-binds the moved row (`rebind_*`).
//!
//! What is sealed (mode `sensitive`, the default): each top-level attribute that is marked
//! sensitive, or whose JSON holds one of the run's secrets (8 bytes or longer, see
//! [`secrets_for`]); provider private data and journal objects whole; sensitive outputs and
//! outputs holding a secret. Mode `full` seals every attribute and output value. History rows
//! are sealed by the same rule (they are already masked by the marks). Plan and errored files
//! are sealed whole ([`seal_file`]), with the wrapped DEK in their envelope.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::Aes256Gcm;
use anyhow::{anyhow, bail, Context, Result};
use base64::Engine;

use super::error::Refused;
use super::models::{BatchWrite, ChangeCommit, OutputValue, PendingOp, ResourceState, RowWrite};

/// The prefix of every sealed value.
pub const PREFIX: &str = "oxenc:1:";

/// The shortest secret looked for in values the schema does not mark (as the ephemeral scan).
pub const MIN_SECRET_LEN: usize = 8;

/// Which values a workspace's key seals (decision D3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// What `oxid query` redacts, and every value holding a known secret.
    Sensitive,
    /// Every attribute and output value.
    Full,
}

impl Mode {
    pub fn as_str(self) -> &'static str {
        match self {
            Mode::Sensitive => "sensitive",
            Mode::Full => "full",
        }
    }

    pub fn parse(s: &str) -> Result<Mode> {
        match s {
            "sensitive" => Ok(Mode::Sensitive),
            "full" => Ok(Mode::Full),
            other => bail!("unknown encryption mode {other:?}: use sensitive or full"),
        }
    }
}

/// A data key, wiped when dropped (best effort: copies the optimizer makes are not).
pub struct Dek(pub [u8; 32]);

impl Drop for Dek {
    fn drop(&mut self) {
        zeroize::Zeroize::zeroize(&mut self.0);
    }
}

impl Dek {
    /// A new random key.
    pub fn generate() -> Dek {
        use aes_gcm::aead::rand_core::RngCore;
        let mut k = [0u8; 32];
        aes_gcm::aead::OsRng.fill_bytes(&mut k);
        Dek(k)
    }
}

/// A row of `encryption_keys`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRow {
    pub workspace_id: String,
    pub kid: String,
    pub wrapped_dek: Vec<u8>,
    /// `passphrase`, `aws_kms` or `gcp_kms`.
    pub key_provider: String,
    /// JSON: the passphrase's salt, the KMS key the DEK was wrapped with.
    pub provider_meta: Option<String>,
    pub mode: String,
    pub created_at: String,
    pub retired_at: Option<String>,
}

/// A workspace's unwrapped keys: the current one (new values) and every one its values may
/// still be sealed with (a rekey in progress).
pub struct WorkspaceKeys {
    pub workspace_id: String,
    pub mode: Mode,
    /// The current key row (its wrapped DEK goes into sealed files).
    pub current: KeyRow,
    deks: HashMap<String, Arc<Dek>>,
}

impl std::fmt::Debug for WorkspaceKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkspaceKeys")
            .field("workspace_id", &self.workspace_id)
            .field("mode", &self.mode)
            .field("kid", &self.current.kid)
            .finish_non_exhaustive()
    }
}

impl WorkspaceKeys {
    pub fn new(
        mode: Mode,
        current: KeyRow,
        deks: impl IntoIterator<Item = (String, Arc<Dek>)>,
    ) -> WorkspaceKeys {
        WorkspaceKeys {
            workspace_id: current.workspace_id.clone(),
            mode,
            current,
            deks: deks.into_iter().collect(),
        }
    }

    /// Whether an `enable` of this workspace began and has not finished (its current key row
    /// says so): plain values are then expected beside sealed ones.
    pub fn enable_unfinished(&self) -> bool {
        (self.current.provider_meta.as_deref())
            .and_then(|m| serde_json::from_str::<serde_json::Value>(m).ok())
            .is_some_and(|m| m[COMPACT_PENDING] == true)
    }

    pub fn kid(&self) -> &str {
        &self.current.kid
    }

    /// The kids this keyring opens.
    pub fn kids(&self) -> impl Iterator<Item = &String> {
        self.deks.keys()
    }

    /// HKDF-SHA-256 of the data key of `kid` (none: this keyring does not hold it): a key for
    /// another purpose (plan commitments) that never exposes the data key.
    pub(crate) fn derive(&self, kid: &str, salt: &[u8], info: &[u8]) -> Option<[u8; 32]> {
        (self.deks.get(kid)).map(|d| super::commit_key::hkdf_sha256(&d.0, salt, info))
    }

    /// `plain` sealed with the current key, bound to `at` (see [`aad`]).
    pub fn seal(&self, at: &[&str], plain: &[u8]) -> Result<String> {
        let kid = self.kid();
        let dek = self
            .deks
            .get(kid)
            .context("the workspace's current data key is not unwrapped")?;
        let nonce =
            <Aes256Gcm as aes_gcm::aead::AeadCore>::generate_nonce(&mut aes_gcm::aead::OsRng);
        let aad = aad(kid, &self.workspace_id, at);
        let sealed = Aes256Gcm::new_from_slice(&dek.0)?
            .encrypt(
                &nonce,
                Payload {
                    msg: plain,
                    aad: &aad,
                },
            )
            .map_err(|_| anyhow!("encryption failed"))?;
        let b64 = base64::engine::general_purpose::STANDARD.encode([&nonce[..], &sealed].concat());
        Ok(format!("{PREFIX}{kid}:{b64}"))
    }

    /// The plain bytes of `sealed`, bound to `at`; refused when this keyring lacks its key or it
    /// was sealed for another place (a value copied there).
    pub fn open(&self, at: &[&str], sealed: &str) -> Result<Vec<u8>> {
        let (kid, data) = split(sealed).context("not a sealed value")?;
        let Some(dek) = self.deks.get(kid) else {
            return Err(missing_kid(&self.workspace_id, kid));
        };
        // Named by its place, as a value that does not open is.
        let corrupt = || {
            Refused::with_details(
                "encryption_value_invalid",
                format!(
                    "the sealed value at {} is corrupt. Nothing was written.",
                    at.join(" ")
                ),
                unreadable_at(at),
            )
        };
        let data = base64::engine::general_purpose::STANDARD
            .decode(data)
            .map_err(|_| corrupt())?;
        if data.len() < 12 + 16 {
            return Err(corrupt());
        }
        let (nonce, msg) = data.split_at(12);
        let aad = aad(kid, &self.workspace_id, at);
        Aes256Gcm::new_from_slice(&dek.0)?
            .decrypt(
                aes_gcm::Nonce::from_slice(nonce),
                Payload { msg, aad: &aad },
            )
            .map_err(|_| {
                Refused::with_details(
                    "encryption_value_invalid",
                    format!(
                        "a sealed value at {} does not open with its key: it was changed, or \
                         copied from another row or attribute. Nothing was written.",
                        at.join(" ")
                    ),
                    unreadable_at(at),
                )
            })
    }
}

/// A refusal's details for a sealed value that does not open: where it is, and `unreadable`
/// (what `rekey -drop-unreadable` drops, unlike a plain value where a sealed one belongs).
pub fn unreadable_at(at: &[&str]) -> serde_json::Value {
    serde_json::json!({ "unreadable": true, "at": at.join(" ") })
}

/// The associated data of a value at `at` (table, row, column, attribute), in workspace `ws`,
/// sealed with key `kid`: each field length-prefixed.
fn aad(kid: &str, ws: &str, at: &[&str]) -> Vec<u8> {
    let mut out = b"oxid-state-1".to_vec();
    for part in [kid, ws].iter().chain(at) {
        out.extend((part.len() as u32).to_be_bytes());
        out.extend(part.as_bytes());
    }
    out
}

/// A sealed value's kid and base64 payload.
fn split(s: &str) -> Option<(&str, &str)> {
    s.strip_prefix(PREFIX)?.split_once(':')
}

/// Whether `s` is a sealed value.
pub fn is_sealed(s: &str) -> bool {
    split(s).is_some()
}

/// The kid a sealed value names.
pub fn kid_of(s: &str) -> Option<&str> {
    split(s).map(|(k, _)| k)
}

fn missing_kid(ws: &str, kid: &str) -> anyhow::Error {
    Refused::with_details(
        "encryption_key_missing",
        format!(
            "workspace {ws} holds values encrypted with key {kid}, and no configured key opens \
             it: set the key it was encrypted with (OXID_STATE_PASSPHRASE, or the `encryption` \
             block's key provider). Nothing was written."
        ),
        serde_json::json!({ "workspace_id": ws, "kid": kid }),
    )
}

/// The error of a sealed value met without any key.
fn missing(ws: &str, sealed: &str) -> anyhow::Error {
    missing_kid(ws, kid_of(sealed).unwrap_or("?"))
}

// ─── Per-backend cache ───────────────────────────────────────────────────────

/// What a backend knows of a workspace's keys, for this process (see `state::keys`).
#[derive(Clone, Debug)]
pub enum KeyState {
    /// Not encrypted.
    Plain {
        /// `enforced = true` is configured: writes are refused.
        enforced: bool,
    },
    Keys(Arc<WorkspaceKeys>),
}

/// An unwrapped DEK's cache key: its kid and wrapped bytes.
pub(crate) type DekKey = (String, Vec<u8>);

/// Each backend's keys by workspace, and the DEKs it unwrapped (by kid and wrapped bytes: a
/// key row changed under the process is unwrapped again).
#[derive(Default)]
pub struct KeyCache {
    pub(crate) states: Mutex<HashMap<String, KeyState>>,
    pub(crate) deks: Mutex<HashMap<DekKey, Arc<Dek>>>,
}

impl KeyCache {
    pub fn get(&self, ws: &str) -> Option<KeyState> {
        self.states
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(ws)
            .cloned()
    }

    pub fn put(&self, ws: &str, state: KeyState) {
        self.states
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(ws.to_string(), state);
    }

    /// Read the key rows again on next use (a run took its locks; a command changed keys).
    pub fn forget(&self, ws: &str) {
        self.states
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(ws);
    }
}

// ─── Secrets ─────────────────────────────────────────────────────────────────

/// The secrets a value must not hold in plain text: the run's (sensitive variables, marked
/// values sent to or received from providers, see `eval::run_secrets`) and `own` (the record's
/// marked values), 8 bytes or longer, each also as JSON escapes it.
pub fn secrets_for(own: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut all: Vec<String> = crate::executor::eval::run_secrets()
        .into_iter()
        .chain(own)
        .filter(|s| s.len() >= MIN_SECRET_LEN)
        .collect();
    let escaped: Vec<String> = all
        .iter()
        .filter_map(|s| {
            let j = serde_json::to_string(s).ok()?;
            let inner = j[1..j.len() - 1].to_string();
            (inner != *s).then_some(inner)
        })
        .collect();
    all.extend(escaped);
    all.sort();
    all.dedup();
    all
}

fn holds_secret(text: &str, secrets: &[String]) -> bool {
    secrets.iter().any(|s| text.contains(s.as_str()))
}

/// The top-level attributes the marks `marks` cover (`input["password"]` covers `input`).
fn marked_keys(marks: &[String]) -> Vec<String> {
    marks
        .iter()
        .map(|m| crate::cty::path::path_steps(m).0.to_string())
        .collect()
}

/// The string leaves of the marked top-level attributes of `attrs`: the record's own secrets.
// shortcut: a mark below the top level counts its whole top-level value; follow the path
// (`models::mark_path`) if that seals too much.
fn own_secrets(attrs: &serde_json::Value, marks: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    fn leaves(v: &serde_json::Value, out: &mut Vec<String>) {
        match v {
            serde_json::Value::String(s) => out.push(s.clone()),
            serde_json::Value::Array(a) => a.iter().for_each(|i| leaves(i, out)),
            serde_json::Value::Object(m) => m.values().for_each(|i| leaves(i, out)),
            _ => {}
        }
    }
    if let Some(obj) = attrs.as_object() {
        for k in marked_keys(marks) {
            if k != "id" {
                if let Some(v) = obj.get(&k) {
                    leaves(v, &mut out);
                }
            }
        }
    }
    out
}

// ─── Attributes ──────────────────────────────────────────────────────────────

/// Where a resource row's attribute is: ["resources", address, "attributes", key].
const RESOURCES: &str = "resources";
const HISTORY: &str = "resource_history";

/// `attributes` (a JSON object) with each attribute the mode covers sealed in place (keys
/// kept), for table `table` at `address`. `extra` are more secrets to look for. With `keep`
/// (a re-encryption), values already sealed stay as they are; otherwise every value is plain
/// text, even one that looks sealed (a provider's string starting with the prefix is sealed
/// like any other, never stored as it is).
// The value's place (table, address), what to look for (marks, extra) and what to keep or force.
#[allow(clippy::too_many_arguments)]
fn seal_object(
    k: &WorkspaceKeys,
    table: &str,
    address: &str,
    attributes: &str,
    marks: &[String],
    extra: &[String],
    keep: bool,
    force: &[String],
) -> Result<String> {
    let Ok(serde_json::Value::Object(mut obj)) = serde_json::from_str(attributes) else {
        // Not an object (never written so): sealed whole in full mode or when it holds a
        // secret.
        let secrets = secrets_for(extra.iter().cloned());
        if k.mode == Mode::Full || holds_secret(attributes, &secrets) {
            let sealed = k.seal(&[table, address, "attributes", ""], attributes.as_bytes())?;
            return Ok(serde_json::to_string(&sealed)?);
        }
        return Ok(attributes.to_string());
    };
    let marked = marked_keys(marks);
    let own = own_secrets(&serde_json::Value::Object(obj.clone()), marks);
    let secrets = secrets_for(own.into_iter().chain(extra.iter().cloned()));
    for (key, value) in obj.iter_mut() {
        if let serde_json::Value::String(s) = value {
            if keep && is_sealed(s) {
                continue;
            }
        }
        let text = serde_json::to_string(value)?;
        // A string that only looks sealed is sealed too, so every stored look-alike is real.
        let lookalike = value.as_str().is_some_and(is_sealed);
        let seal = match k.mode {
            Mode::Full => true,
            Mode::Sensitive => {
                lookalike
                    || force.contains(key)
                    || (key != "id" && (marked.contains(key) || holds_secret(&text, &secrets)))
            }
        };
        if seal {
            let sealed = k.seal(&[table, address, "attributes", key], text.as_bytes())?;
            *value = serde_json::Value::String(sealed);
        }
    }
    Ok(serde_json::to_string(&obj)?)
}

/// The top-level attributes of stored `attributes` that are sealed.
fn sealed_keys(attributes: &str) -> Vec<String> {
    if !attributes.contains(PREFIX) {
        return Vec::new();
    }
    match serde_json::from_str::<serde_json::Value>(attributes) {
        Ok(serde_json::Value::Object(m)) => m
            .into_iter()
            .filter(|(_, v)| v.as_str().is_some_and(is_sealed))
            .map(|(k, _)| k)
            .collect(),
        _ => Vec::new(),
    }
}

/// `attributes` with every sealed value opened, but those sealed with key `keep` (left as they
/// are). With `drop`, a value no key opens becomes null (and `dropped` is set) instead of
/// failing.
fn open_object(
    k: Option<&WorkspaceKeys>,
    ws: &str,
    table: &str,
    address: &str,
    attributes: &str,
    drop: Option<&mut bool>,
    keep: Option<&str>,
) -> Result<String> {
    if !attributes.contains(PREFIX) {
        return Ok(attributes.to_string());
    }
    let mut dropped = false;
    let mut open = |at: &[&str], s: &str| -> Result<Option<serde_json::Value>> {
        let opened = match k {
            Some(k) => k.open(at, s),
            None => Err(missing(ws, s)),
        };
        match opened {
            Ok(plain) => Ok(Some(serde_json::from_slice(&plain).with_context(|| {
                format!("a sealed value at {} is not JSON", at.join(" "))
            })?)),
            Err(_) if drop.is_some() => {
                dropped = true;
                Ok(None)
            }
            Err(e) => Err(e),
        }
    };
    let out = match serde_json::from_str::<serde_json::Value>(attributes)? {
        serde_json::Value::String(s) if is_sealed(&s) => {
            match open(&[table, address, "attributes", ""], &s)? {
                Some(v) => v.to_string(),
                None => "{}".to_string(),
            }
        }
        serde_json::Value::Object(mut obj) => {
            for (key, value) in obj.iter_mut() {
                if let serde_json::Value::String(s) = value {
                    if is_sealed(s) && (keep.is_none() || kid_of(s) != keep) {
                        let s = s.clone();
                        *value = open(&[table, address, "attributes", key], &s)?
                            .unwrap_or(serde_json::Value::Null);
                    }
                }
            }
            serde_json::to_string(&obj)?
        }
        _ => attributes.to_string(),
    };
    if let Some(d) = drop {
        *d |= dropped;
    }
    Ok(out)
}

/// A resource row as stored: its attributes and private data sealed by `k` (none: as it is).
pub fn seal_resource<'a>(
    k: Option<&WorkspaceKeys>,
    r: &'a ResourceState,
) -> Result<std::borrow::Cow<'a, ResourceState>> {
    let Some(k) = k else {
        return Ok(std::borrow::Cow::Borrowed(r));
    };
    let mut s = r.clone();
    s.attributes_json = seal_object(
        k,
        RESOURCES,
        &r.address,
        &r.attributes_json,
        &r.sensitive_attrs,
        &[],
        false,
        &[],
    )?;
    s.private = seal_private(Some(k), &r.address, &r.private)?;
    Ok(std::borrow::Cow::Owned(s))
}

/// Tfstate attributes and private data of an import, sealed by `k`, with the state's other
/// sensitive values (`extra`) looked for too.
pub fn seal_imported(
    k: Option<&WorkspaceKeys>,
    address: &str,
    attributes: &str,
    marks: &[String],
    private: Option<Vec<u8>>,
    extra: &[String],
) -> Result<(String, Option<Vec<u8>>)> {
    let Some(k) = k else {
        return Ok((attributes.to_string(), private));
    };
    let attrs = seal_object(k, RESOURCES, address, attributes, marks, extra, false, &[])?;
    let private = match private {
        Some(p) => Some(seal_private(Some(k), address, &p)?),
        None => None,
    };
    Ok((attrs, private))
}

/// The current key row's flag while an `enable` has not finished (see `keys::enable`).
pub const COMPACT_PENDING: &str = "compact_pending";

/// Why an encrypted workspace holds a plain value where only sealed ones belong: an `enable`
/// that has not finished (then running it again is the fix), or else a value written outside
/// oxid, which nothing should seal as if oxid had written it.
fn plain_why(k: &WorkspaceKeys) -> &'static str {
    match k.enable_unfinished() {
        true => PLAIN_UNFINISHED,
        false => PLAIN_OUTSIDE,
    }
}

const PLAIN_UNFINISHED: &str =
    "an `oxid state encryption enable` was interrupted (every command but enable \
            is refused until it finishes: run `oxid state encryption enable` again). Nothing \
            was written.";

/// A plain value no unfinished `enable` explains (and one a re-encryption refuses).
const PLAIN_OUTSIDE: &str =
    "it was written outside oxid (changed by hand, or restored from a backup taken \
            before the workspace was encrypted), so oxid does not trust it. Restore the row from \
            a backup of this workspace's state; `oxid state encryption enable` and `rekey` refuse \
            to seal it (`enable -accept-plain` does, recorded, if a person decides the value is \
            right). Nothing was written.";

/// A stored resource row's values opened. In an encrypted workspace provider private data is
/// always sealed: plain data was written by hand (or by an `enable` that has not finished).
pub fn open_resource(k: Option<&WorkspaceKeys>, r: &mut ResourceState) -> Result<()> {
    r.attributes_json = open_attrs(k, &r.workspace_id, &r.address, &r.attributes_json)?;
    if k.is_some()
        && strict_reads()
        && !r.private.is_empty()
        && !r.private.starts_with(PREFIX.as_bytes())
    {
        return Err(Refused::error(
            "encryption_value_invalid",
            format!(
                "{}'s provider private data is stored in plain text in an encrypted workspace: \
                 {}",
                r.address,
                k.map_or("", plain_why)
            ),
        ));
    }
    r.private = open_private(k, &r.workspace_id, &r.address, &r.private)?;
    Ok(())
}

/// A stored resource row's attributes JSON opened.
pub fn open_attrs(
    k: Option<&WorkspaceKeys>,
    ws: &str,
    address: &str,
    attributes: &str,
) -> Result<String> {
    if let Some(k) = k.filter(|k| k.mode == Mode::Full && strict_reads()) {
        refuse_plain(k, address, attributes, plain_why(k))?;
    }
    open_object(k, ws, RESOURCES, address, attributes, None, None)
}

/// Off while this process re-encrypts a workspace (`state encryption ...`), whose rows are
/// plain and sealed side by side until it finishes.
static RELAXED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Reads of this process accept plain values where an encrypted workspace has only sealed
/// ones (a re-encryption in progress, see [`RELAXED`]).
pub fn relax_strict_reads() {
    RELAXED.store(true, std::sync::atomic::Ordering::SeqCst);
}

fn strict_reads() -> bool {
    !RELAXED.load(std::sync::atomic::Ordering::SeqCst)
}

/// In mode full every stored attribute value is sealed: a plain one was written by hand (a
/// downgrade), refused.
fn refuse_plain(k: &WorkspaceKeys, address: &str, attributes: &str, why: &str) -> Result<()> {
    let Ok(serde_json::Value::Object(m)) = serde_json::from_str::<serde_json::Value>(attributes)
    else {
        return Ok(());
    };
    if let Some((key, _)) = m
        .iter()
        .find(|(_, v)| !v.is_null() && !v.as_str().is_some_and(is_sealed))
    {
        return Err(Refused::error(
            "encryption_value_invalid",
            format!(
                "{address}.{key} is stored in plain text in workspace {}, which is encrypted in \
                 mode full: {}",
                k.workspace_id, why
            ),
        ));
    }
    Ok(())
}

/// The refusal of a plain pending operation in mode full.
fn plain_op(op: &PendingOp, why: &str) -> anyhow::Error {
    Refused::error(
        "encryption_value_invalid",
        format!(
            "the pending operation at {} is stored in plain text in workspace {}, which is \
             encrypted in mode full: {}",
            op.address, op.workspace_id, why
        ),
    )
}

/// The refusal of a plain output in mode full.
fn plain_output(o: &OutputValue, why: &str) -> anyhow::Error {
    Refused::error(
        "encryption_value_invalid",
        format!(
            "output {} is stored in plain text in a workspace encrypted in mode full: {}",
            o.output_name, why
        ),
    )
}

/// For a re-encryption that refuses plain values: the keys it seals with, in mode full.
fn plain_refused(r: &Reseal) -> Option<&WorkspaceKeys> {
    r.to.as_deref()
        .filter(|k| r.refuse_plain && k.mode == Mode::Full)
}

/// Provider private data sealed whole (the sealed string's bytes); empty stays empty.
pub fn seal_private(k: Option<&WorkspaceKeys>, address: &str, private: &[u8]) -> Result<Vec<u8>> {
    seal_private_kept(k, address, private, false)
}

/// [`seal_private`]; with `keep`, data already sealed stays as it is.
fn seal_private_kept(
    k: Option<&WorkspaceKeys>,
    address: &str,
    private: &[u8],
    keep: bool,
) -> Result<Vec<u8>> {
    let sealed = keep && private.starts_with(PREFIX.as_bytes());
    match k {
        Some(k) if !private.is_empty() && !sealed => Ok(k
            .seal(&[RESOURCES, address, "private", ""], private)?
            .into_bytes()),
        _ => Ok(private.to_vec()),
    }
}

pub fn open_private(
    k: Option<&WorkspaceKeys>,
    ws: &str,
    address: &str,
    private: &[u8],
) -> Result<Vec<u8>> {
    if !private.starts_with(PREFIX.as_bytes()) {
        return Ok(private.to_vec());
    }
    let s = std::str::from_utf8(private).context("sealed private data is corrupt")?;
    match k {
        Some(k) => k.open(&[RESOURCES, address, "private", ""], s),
        None => Err(missing(ws, s)),
    }
}

/// A moved row's stored attributes and private data, opened at `from` and sealed again at
/// `to` (`None` when nothing in them is sealed).
pub fn rebind_resource(
    k: Option<&WorkspaceKeys>,
    ws: &str,
    from: &str,
    to: &str,
    attributes: &str,
    private: &[u8],
    marks: &[String],
) -> Result<Option<(String, Vec<u8>)>> {
    if !attributes.contains(PREFIX) && !private.starts_with(PREFIX.as_bytes()) {
        return Ok(None);
    }
    let k = k.ok_or_else(|| missing(ws, attributes))?;
    // What was sealed stays sealed, whatever this command knows of the run's secrets.
    let force = sealed_keys(attributes);
    let attrs = open_object(Some(k), ws, RESOURCES, from, attributes, None, None)?;
    let private = open_private(Some(k), ws, from, private)?;
    let attrs = seal_object(k, RESOURCES, to, &attrs, marks, &[], false, &force)?;
    Ok(Some((attrs, seal_private(Some(k), to, &private)?)))
}

/// A history row's attributes (already masked by the marks) as stored at `address`.
pub fn seal_history(
    k: Option<&WorkspaceKeys>,
    address: &str,
    attributes: Option<&str>,
    extra: &[String],
) -> Result<Option<String>> {
    match (k, attributes) {
        (Some(k), Some(a)) => Ok(Some(seal_object(
            k,
            HISTORY,
            address,
            a,
            &[],
            extra,
            false,
            &[],
        )?)),
        (_, a) => Ok(a.map(str::to_string)),
    }
}

pub fn open_history(
    k: Option<&WorkspaceKeys>,
    ws: &str,
    address: &str,
    attributes: Option<&str>,
) -> Result<Option<String>> {
    // Mode full seals history as it seals rows (#168).
    if let (Some(k), Some(a)) = (
        k.filter(|k| k.mode == Mode::Full && strict_reads()),
        attributes,
    ) {
        refuse_plain(k, address, a, plain_why(k))?;
    }
    attributes
        .map(|a| open_object(k, ws, HISTORY, address, a, None, None))
        .transpose()
}

/// A moved row's history attributes, re-bound from `from` to `to` (`None`: nothing sealed).
pub fn rebind_history(
    k: Option<&WorkspaceKeys>,
    ws: &str,
    from: &str,
    to: &str,
    attributes: &str,
) -> Result<Option<String>> {
    if !attributes.contains(PREFIX) {
        return Ok(None);
    }
    let k = k.ok_or_else(|| missing(ws, attributes))?;
    let force = sealed_keys(attributes);
    let plain = open_object(Some(k), ws, HISTORY, from, attributes, None, None)?;
    Ok(Some(seal_object(
        k,
        HISTORY,
        to,
        &plain,
        &[],
        &[],
        false,
        &force,
    )?))
}

// ─── Journal and outputs ─────────────────────────────────────────────────────

/// A journal row as stored: its planned object sealed whole (a JSON string).
pub fn seal_op<'a>(
    k: Option<&WorkspaceKeys>,
    op: &'a PendingOp,
) -> Result<std::borrow::Cow<'a, PendingOp>> {
    match (k, &op.planned_json) {
        (Some(k), Some(planned)) => {
            let mut s = op.clone();
            let sealed = k.seal(
                &["pending_ops", &op.id, "planned_json", ""],
                planned.as_bytes(),
            )?;
            s.planned_json = Some(serde_json::to_string(&sealed)?);
            Ok(std::borrow::Cow::Owned(s))
        }
        _ => Ok(std::borrow::Cow::Borrowed(op)),
    }
}

pub fn open_op(k: Option<&WorkspaceKeys>, op: &mut PendingOp) -> Result<()> {
    let Some(planned) = &op.planned_json else {
        return Ok(());
    };
    let sealed = match serde_json::from_str::<serde_json::Value>(planned) {
        Ok(serde_json::Value::String(s)) if is_sealed(&s) => Some(s),
        Ok(serde_json::Value::Null) => None,
        _ => {
            // Every journal object of an encrypted workspace is sealed: a plain one was
            // written by hand (#168).
            if let Some(k) = k.filter(|k| k.mode == Mode::Full && strict_reads()) {
                return Err(plain_op(op, plain_why(k)));
            }
            None
        }
    };
    let Some(s) = sealed else {
        return Ok(());
    };
    let plain = match k {
        Some(k) => k.open(&["pending_ops", &op.id, "planned_json", ""], &s)?,
        None => return Err(missing(&op.workspace_id, &s)),
    };
    op.planned_json = Some(String::from_utf8(plain).context("a journal object is not UTF-8")?);
    Ok(())
}

/// An output's value (JSON text) as stored: sealed when sensitive, in full mode, or when it
/// holds a secret.
pub fn seal_output(
    k: Option<&WorkspaceKeys>,
    module_path: &str,
    name: &str,
    value: &str,
    sensitive: bool,
    extra: &[String],
) -> Result<String> {
    let Some(k) = k else {
        return Ok(value.to_string());
    };
    let seal = k.mode == Mode::Full
        || sensitive
        || holds_secret(value, &secrets_for(extra.iter().cloned()));
    match seal {
        true => k.seal(
            &["resource_outputs", module_path, name, ""],
            value.as_bytes(),
        ),
        false => Ok(value.to_string()),
    }
}

pub fn open_output(k: Option<&WorkspaceKeys>, o: &mut OutputValue) -> Result<()> {
    if !is_sealed(&o.output_value) {
        if let Some(k) = k.filter(|k| k.mode == Mode::Full && strict_reads()) {
            if o.output_value != "null" {
                return Err(plain_output(o, plain_why(k)));
            }
        }
        return Ok(());
    }
    let plain = match k {
        Some(k) => k.open(
            &["resource_outputs", &o.module_path, &o.output_name, ""],
            &o.output_value,
        )?,
        None => return Err(missing(&o.workspace_id, &o.output_value)),
    };
    o.output_value = String::from_utf8(plain).context("an output value is not UTF-8")?;
    Ok(())
}

// ─── Change commits ──────────────────────────────────────────────────────────

/// The sealed values of one [`ChangeCommit`] or journal row, owned so a commit can borrow them.
pub enum SealedWrite {
    Change {
        resource: Option<Box<ResourceState>>,
        history: Option<String>,
        journal: Option<PendingOp>,
    },
    Journal(Option<PendingOp>),
}

fn sealed_change(k: Option<&WorkspaceKeys>, c: &ChangeCommit<'_>) -> Result<SealedWrite> {
    let Some(k) = k else {
        return Ok(SealedWrite::Change {
            resource: None,
            history: None,
            journal: None,
        });
    };
    let resource = match c.write {
        RowWrite::Upsert(r, _) => Some(Box::new(seal_resource(Some(k), r)?.into_owned())),
        _ => None,
    };
    Ok(SealedWrite::Change {
        resource,
        history: seal_history(Some(k), c.address, c.history_attributes, &[])?,
        journal: c
            .journal
            .map(|op| seal_op(Some(k), op).map(|o| o.into_owned()))
            .transpose()?,
    })
}

/// Every write of a batch sealed by its workspace's keys (`keys`).
pub fn seal_writes(
    keys: &HashMap<String, Option<Arc<WorkspaceKeys>>>,
    writes: &[BatchWrite<'_>],
) -> Result<Vec<SealedWrite>> {
    writes
        .iter()
        .map(|w| {
            let k = keys.get(w.target().0).and_then(|k| k.as_deref());
            match w {
                BatchWrite::Change(c) => sealed_change(k, c),
                BatchWrite::Journal(op) => Ok(SealedWrite::Journal(
                    k.map(|k| seal_op(Some(k), op).map(|o| o.into_owned()))
                        .transpose()?,
                )),
            }
        })
        .collect()
}

/// `c` with its values replaced by their sealed copies in `s`.
pub fn sealed_commit<'a>(s: &'a SealedWrite, c: &ChangeCommit<'a>) -> ChangeCommit<'a> {
    let SealedWrite::Change {
        resource,
        history,
        journal,
    } = s
    else {
        return *c;
    };
    let mut out = *c;
    if let (Some(r), RowWrite::Upsert(_, v)) = (resource, c.write) {
        out.write = RowWrite::Upsert(r, v);
    }
    if history.is_some() {
        out.history_attributes = history.as_deref();
    }
    if let Some(op) = journal {
        out.journal = Some(op);
    }
    out
}

/// `writes` with their values replaced by their sealed copies in `sealed`.
pub fn sealed_batch<'a>(
    sealed: &'a [SealedWrite],
    writes: &[BatchWrite<'a>],
) -> Vec<BatchWrite<'a>> {
    writes
        .iter()
        .zip(sealed)
        .map(|(w, s)| match (w, s) {
            (BatchWrite::Change(c), s) => BatchWrite::Change(sealed_commit(s, c)),
            (BatchWrite::Journal(_), SealedWrite::Journal(Some(op))) => BatchWrite::Journal(op),
            (w, _) => *w,
        })
        .collect()
}

/// Whether a stored value needs a key to be read.
pub fn sealed_in(s: &str) -> bool {
    s.contains(PREFIX)
}

// ─── Re-encrypting a workspace (enable, rekey, disable) ─────────────────────

/// How `reseal_workspace` rewrites values: opened with `from` (plain values pass), sealed with
/// `to` (none: written plain), the workspace's stored secrets looked for (`secrets`).
#[derive(Clone)]
pub struct Reseal {
    pub from: Option<Arc<WorkspaceKeys>>,
    pub to: Option<Arc<WorkspaceKeys>>,
    /// In mode full, a plain value (written outside oxid) stops it instead of being sealed as
    /// if oxid had written it: `enable` and `rekey` unless an `enable` is unfinished.
    pub refuse_plain: bool,
    /// A value no key opens becomes null and its row is reported (`disable -lost-key`).
    pub drop_unreadable: bool,
    /// Count what would change, write nothing.
    pub dry_run: bool,
    pub secrets: Vec<String>,
}

/// What `reseal_workspace` did: rows rewritten (or to rewrite), and the addresses (and output
/// names) whose values were dropped.
#[derive(Debug, Default)]
pub struct ResealReport {
    pub rows: usize,
    pub dropped: Vec<String>,
}

impl Reseal {
    fn opener(&self) -> Option<&WorkspaceKeys> {
        self.from.as_deref()
    }

    /// Values already sealed with the key they are sealed to stay as they are (a resumed run,
    /// `status`'s count).
    fn keep(&self) -> Option<&str> {
        self.to.as_deref().map(WorkspaceKeys::kid)
    }

    fn kept(&self, sealed: &str) -> bool {
        self.keep().is_some() && kid_of(sealed) == self.keep()
    }

    /// A resource row's (attributes, private) rewritten, `None` when unchanged.
    pub fn resource(
        &self,
        ws: &str,
        address: &str,
        attributes: &str,
        private: &[u8],
        marks: &[String],
        dropped: &mut bool,
    ) -> Result<Option<(String, Vec<u8>)>> {
        if let Some(k) = plain_refused(self) {
            refuse_plain(k, address, attributes, PLAIN_OUTSIDE)?;
            if !private.is_empty() && !private.starts_with(PREFIX.as_bytes()) {
                return Err(Refused::error(
                    "encryption_value_invalid",
                    format!(
                        "{address}'s provider private data is stored in plain text in an \
                         encrypted workspace: {PLAIN_OUTSIDE}"
                    ),
                ));
            }
        }
        let drop = self.drop_unreadable.then_some(&mut *dropped);
        let keep = self.keep();
        let plain = open_object(
            self.opener(),
            ws,
            RESOURCES,
            address,
            attributes,
            drop,
            keep,
        )?;
        let kept = std::str::from_utf8(private).is_ok_and(|p| self.kept(p));
        let private_plain = match open_private(self.opener(), ws, address, private) {
            _ if kept => private.to_vec(),
            Ok(p) => p,
            Err(_) if self.drop_unreadable => {
                *dropped = true;
                Vec::new()
            }
            Err(e) => return Err(e),
        };
        let (attrs, private_new) = match self.to.as_deref() {
            Some(k) => (
                seal_object(
                    k,
                    RESOURCES,
                    address,
                    &plain,
                    marks,
                    &self.secrets,
                    true,
                    &sealed_keys(attributes),
                )?,
                seal_private_kept(Some(k), address, &private_plain, true)?,
            ),
            None => (plain, private_plain),
        };
        Ok((attrs != attributes || private_new != private).then_some((attrs, private_new)))
    }

    /// A history row's attributes rewritten, `None` when unchanged.
    pub fn history(
        &self,
        ws: &str,
        address: &str,
        attributes: &str,
        dropped: &mut bool,
    ) -> Result<Option<String>> {
        let drop = self.drop_unreadable.then_some(&mut *dropped);
        let plain = open_object(
            self.opener(),
            ws,
            HISTORY,
            address,
            attributes,
            drop,
            self.keep(),
        )?;
        let new = match self.to.as_deref() {
            Some(k) => seal_object(
                k,
                HISTORY,
                address,
                &plain,
                &[],
                &self.secrets,
                true,
                &sealed_keys(attributes),
            )?,
            None => plain,
        };
        Ok((new != attributes).then_some(new))
    }

    /// A journal row's planned object rewritten, `None` when unchanged.
    pub fn op(&self, op: &PendingOp, dropped: &mut bool) -> Result<Option<Option<String>>> {
        let sealed = op
            .planned_json
            .as_deref()
            .and_then(|j| serde_json::from_str::<String>(j).ok());
        if sealed.as_deref().is_some_and(|s| self.kept(s)) {
            return Ok(None);
        }
        if plain_refused(self).is_some() {
            let null = op.planned_json.as_deref().is_none_or(|j| j == "null");
            if sealed.is_none() && !null {
                return Err(plain_op(op, PLAIN_OUTSIDE));
            }
        }
        let mut plain = op.clone();
        match open_op(self.opener(), &mut plain) {
            Ok(()) => {}
            Err(_) if self.drop_unreadable => {
                *dropped = true;
                plain.planned_json = None;
            }
            Err(e) => return Err(e),
        }
        let new = seal_op(self.to.as_deref(), &plain)?.planned_json.clone();
        Ok((new != op.planned_json).then_some(new))
    }

    /// An output's stored value (already decrypted from pgcrypto) rewritten, `None` when
    /// unchanged; a dropped one becomes JSON null.
    pub fn output(&self, o: &OutputValue, dropped: &mut bool) -> Result<Option<String>> {
        if self.kept(&o.output_value) {
            return Ok(None);
        }
        if plain_refused(self).is_some() && !is_sealed(&o.output_value) && o.output_value != "null"
        {
            return Err(plain_output(o, PLAIN_OUTSIDE));
        }
        let mut plain = o.clone();
        match open_output(self.opener(), &mut plain) {
            Ok(()) => {}
            Err(_) if self.drop_unreadable => {
                *dropped = true;
                plain.output_value = "null".to_string();
            }
            Err(e) => return Err(e),
        }
        let new = seal_output(
            self.to.as_deref(),
            &o.module_path,
            &o.output_name,
            &plain.output_value,
            o.sensitive,
            &self.secrets,
        )?;
        Ok((new != o.output_value).then_some(new))
    }
}

/// After the n-th committed batch of a re-encryption: the lock renewal and the interrupt
/// handling of [`crate::state::lock::hold_key_change`] run (a backend's batches may never wait
/// otherwise, as SQLite's), a renewal in flight is waited for, and an interrupt or a lost lock
/// stops the change here, where a later run resumes it.
pub async fn batch_done(n: usize) -> anyhow::Result<()> {
    batch_fault(n);
    // The heartbeat starts a renewal now due, and the next batch waits for its answer.
    tokio::task::yield_now().await;
    crate::state::lock::renewal_settled().await;
    match crate::state::lock::stop_requested() {
        true => Err(crate::state::lock::Interrupted.into()),
        false => Ok(()),
    }
}

/// Debug builds only: `OXID_TEST_FAULT=kill-encryption-batch:<n>` ends the process after the
/// n-th committed batch of a re-encryption (the resume tests).
fn batch_fault(n: usize) {
    // A slow batch that waits on nothing (the lease test): 5 s without yielding.
    if crate::executor::test_fault("slow-encryption-batch", "all") {
        // Debug-only fault: how long each batch blocks (`OXID_TEST_BATCH_SECS`, default 5).
        let secs = std::env::var("OXID_TEST_BATCH_SECS")
            .ok()
            .and_then(|s| s.parse().ok());
        std::thread::sleep(std::time::Duration::from_secs(secs.unwrap_or(5)));
    }
    if crate::executor::test_fault("kill-encryption-batch", &n.to_string()) {
        eprintln!("killed after encryption batch {n} (OXID_TEST_FAULT)");
        // A simulated kill (debug builds only): nothing is flushed, as with kill -9.
        #[allow(clippy::disallowed_methods)]
        std::process::exit(137);
    }
}

// ─── Files ───────────────────────────────────────────────────────────────────

/// What a sealed file holds, bound into its associated data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileKind {
    /// A saved plan (`plan -out`).
    Plan,
    /// An errored-objects file (`errored-<run_id>.json`).
    Errored,
}

impl FileKind {
    fn as_str(self) -> &'static str {
        match self {
            FileKind::Plan => "plan",
            FileKind::Errored => "errored",
        }
    }
}

/// The format of a sealed file.
pub const FILE_FORMAT: &str = "oxid-encrypted-1";

/// A sealed file: the workspace's wrapped DEK (so the file opens with the key provider alone,
/// without the database), and the file sealed with it.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct FileEnvelope {
    pub format: String,
    pub workspace_id: String,
    pub kid: String,
    pub key_provider: String,
    #[serde(default)]
    pub provider_meta: Option<String>,
    pub mode: String,
    pub wrapped_dek: String,
    pub ciphertext: String,
}

/// The bytes to write for a file of `kind` holding `plain`: sealed when the workspace is
/// encrypted (`keys`), else as they are.
pub fn seal_file(kind: FileKind, keys: Option<&WorkspaceKeys>, plain: Vec<u8>) -> Result<Vec<u8>> {
    let Some(k) = keys else {
        return Ok(plain);
    };
    let ciphertext = k.seal(&["file", kind.as_str(), "", ""], &plain)?;
    let row = &k.current;
    let envelope = FileEnvelope {
        format: FILE_FORMAT.to_string(),
        workspace_id: k.workspace_id.clone(),
        kid: row.kid.clone(),
        key_provider: row.key_provider.clone(),
        provider_meta: row.provider_meta.clone(),
        mode: row.mode.clone(),
        wrapped_dek: base64::engine::general_purpose::STANDARD.encode(&row.wrapped_dek),
        ciphertext,
    };
    Ok(serde_json::to_vec(&envelope)?)
}

/// The envelope of a sealed file, `None` for a plain one.
pub fn file_envelope(data: &[u8]) -> Option<FileEnvelope> {
    if !data.starts_with(b"{\"format\":\"oxid-encrypted-1\"") {
        return None;
    }
    serde_json::from_slice(data).ok()
}

/// The plain bytes of a file of `kind` that [`seal_file`] wrote: a sealed one is opened with the
/// configured key provider (`state::keys`), a plain one returned as it is.
pub fn open_file(kind: FileKind, data: Vec<u8>) -> Result<Vec<u8>> {
    let Some(envelope) = file_envelope(&data) else {
        return Ok(data);
    };
    let wrapped = base64::engine::general_purpose::STANDARD
        .decode(&envelope.wrapped_dek)
        .map_err(|_| anyhow!("the sealed file is corrupt"))?;
    let row = KeyRow {
        workspace_id: envelope.workspace_id.clone(),
        kid: envelope.kid.clone(),
        wrapped_dek: wrapped,
        key_provider: envelope.key_provider.clone(),
        provider_meta: envelope.provider_meta.clone(),
        mode: envelope.mode.clone(),
        created_at: String::new(),
        retired_at: None,
    };
    let keys = super::keys::unlock_file_key(&row)?;
    keys.open(&["file", kind.as_str(), "", ""], &envelope.ciphertext)
}
