//! The key a saved plan's commitments are keyed with (design 0010, 12.4; ADR 0005): from the
//! workspace's data key when its state is encrypted, else a random key kept by the backend
//! (`StateBackend::plan_key`, PostgreSQL) or, on SQLite, in an owner-only file next to the
//! database (never a table: anyone who can read the database could read it). The key is never
//! logged, never in an error and never in a plan file.

use std::io::Write as _;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, Context, Result};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use zeroize::Zeroize;

use super::backend::StateBackend;

/// HKDF info of a plan commitment key derived from a data key.
const PLAN_INFO: &[u8] = b"oxid plan commitment v1";

/// A plan commitment key, and the kid of the key row it was derived from (none: not derived
/// from a data key). Only the current data key's: a plan sealed with a retired one does not
/// open with the key that replaced it (a rekey changes the key encryption key), so a plan
/// made before a rekey is refused, and one made during an unfinished rekey has the new kid.
/// No `Debug`: it is never printed.
pub struct CommitKey {
    pub key: [u8; 32],
    pub kid: Option<String>,
    /// Made just now (SQLite: there was no key file): no earlier plan was made with it.
    pub made: bool,
}

impl Drop for CommitKey {
    fn drop(&mut self) {
        self.key.zeroize();
    }
}

/// HMAC-SHA-256 of `parts` (concatenated) with `key`, as hex.
pub fn commit(key: &[u8; 32], parts: &[&[u8]]) -> String {
    hex::encode(mac(key, parts).finalize().into_bytes())
}

/// Whether `expected` (hex) is [`commit`] of `parts`: compared in constant time.
pub fn verify(key: &[u8; 32], parts: &[&[u8]], expected: &str) -> bool {
    hex::decode(expected).is_ok_and(|tag| mac(key, parts).verify_slice(&tag).is_ok())
}

fn mac(key: &[u8], parts: &[&[u8]]) -> Hmac<Sha256> {
    let mut m = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes a key of any length");
    parts.iter().for_each(|p| m.update(p));
    m
}

/// The workspace's plan commitment key: derived from its current data key when it is
/// encrypted, else the backend's plan key (PostgreSQL, made by the server on
/// first use) or the key file beside `database` (the SQLite file; none on PostgreSQL).
pub async fn for_workspace(
    backend: &dyn StateBackend,
    workspace_id: &str,
    database: Option<&Path>,
) -> Result<Option<CommitKey>> {
    if let Some(keys) = super::keys::read_keys(backend, workspace_id).await? {
        let key = (keys.derive(keys.kid(), workspace_id.as_bytes(), PLAN_INFO))
            .context("the workspace's current data key is not loaded")?;
        return Ok(Some(CommitKey {
            key,
            kid: Some(keys.kid().to_string()),
            made: false,
        }));
    }
    let (key, made) = match database {
        Some(db) => file_key(db, workspace_id)?,
        None => {
            let stored = zeroize::Zeroizing::new(
                (backend.plan_key(workspace_id).await?)
                    .ok_or_else(|| anyhow!("this state backend keeps no plan key"))?,
            );
            let key = <[u8; 32]>::try_from(stored.as_slice()).map_err(|_| {
                anyhow!(
                    "workspace {workspace_id}'s plan key is not 32 bytes (plan_keys was changed \
                     by hand?): delete its row to have a new one made, then plan again"
                )
            })?;
            (key, false)
        }
    };
    Ok(Some(CommitKey {
        key,
        kid: None,
        made,
    }))
}

/// The directory of a SQLite database's plan keys: `<database>.plan-keys`.
pub fn key_dir(database: &Path) -> PathBuf {
    let mut dir = database.as_os_str().to_owned();
    dir.push(".plan-keys");
    dir.into()
}

/// The plan key of `workspace_id` from its owner-only file beside `database`, made on first use.
/// Written whole under a temporary name and then linked in place (fails if the file exists),
/// so two first `plan -out`s agree on one key: the second reads the first's. `true`: made here.
fn file_key(database: &Path, workspace_id: &str) -> Result<([u8; 32], bool)> {
    let safe = |b: u8| b.is_ascii_alphanumeric() || b == b'-' || b == b'_';
    if workspace_id.is_empty() || !workspace_id.bytes().all(safe) {
        bail!("workspace id {workspace_id:?} cannot name a plan key file");
    }
    let dir = key_dir(database);
    let path = dir.join(workspace_id);
    if let Some(key) = read_key_file(&dir, &path)? {
        return Ok((key, false));
    }
    crate::private_fs::create_dir(&dir)
        .with_context(|| format!("creating the plan key directory {}", dir.display()))?;
    check_owner_only(&dir)?;
    let mut key = [0u8; 32];
    aes_gcm::aead::rand_core::RngCore::fill_bytes(&mut aes_gcm::aead::OsRng, &mut key);
    let tmp = dir.join(format!(".{workspace_id}.{}", uuid::Uuid::new_v4().simple()));
    let written = crate::private_fs::create_new(&tmp)
        .and_then(|mut f| f.write_all(&key).and_then(|()| f.sync_all()));
    let linked = written.and_then(|()| std::fs::hard_link(&tmp, &path));
    let _ = std::fs::remove_file(&tmp);
    match linked {
        Ok(()) => Ok((key, true)),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            key.zeroize();
            let key = read_key_file(&dir, &path)?
                .with_context(|| format!("the plan key file {} disappeared", path.display()))?;
            Ok((key, false))
        }
        Err(e) => {
            key.zeroize();
            Err(e).with_context(|| format!("writing the plan key file {}", path.display()))
        }
    }
}

/// The key in `path` (none: no file yet), refused when it or its directory is not owner-only.
fn read_key_file(dir: &Path, path: &Path) -> Result<Option<[u8; 32]>> {
    match std::fs::symlink_metadata(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
        Ok(_) => {}
    }
    check_owner_only(dir)?;
    check_owner_only(path)?;
    let data = zeroize::Zeroizing::new(
        std::fs::read(path).with_context(|| format!("reading {}", path.display()))?,
    );
    let key = <[u8; 32]>::try_from(data.as_slice()).map_err(|_| {
        anyhow!(
            "the plan key file {} is damaged (not 32 bytes): delete it to have a new one made, \
             then plan again",
            path.display()
        )
    })?;
    Ok(Some(key))
}

/// Refuse `path` unless it is this user's and no one else may read or write it (no symlink;
/// mode 0600 or 0700 on Unix). Windows: the file and directory are made with an owner-only
/// DACL, which is not read back here (`private_fs::writable_only_by_me` is true off Unix).
fn check_owner_only(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = std::fs::symlink_metadata(path)
            .with_context(|| format!("reading {}", path.display()))?;
        // SAFETY: geteuid has no preconditions and cannot fail.
        let uid = unsafe { libc::geteuid() };
        if meta.file_type().is_symlink() || meta.uid() != uid || meta.mode() & 0o077 != 0 {
            return Err(super::error::Refused::error(
                "plan_file_invalid",
                format!(
                    "{} holds plan keys and must be owned by this user and private to it \
                     (mode {:o}, a symlink: {}): run `chmod go= {}` if it is yours, or delete it \
                     to have a new key made. Nothing was written.",
                    path.display(),
                    meta.mode() & 0o777,
                    meta.file_type().is_symlink(),
                    path.display()
                ),
            ));
        }
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// HKDF-SHA-256 (RFC 5869) with one block of output: 32 bytes.
pub fn hkdf_sha256(ikm: &[u8], salt: &[u8], info: &[u8]) -> [u8; 32] {
    let prk = mac(salt, &[ikm]).finalize().into_bytes();
    mac(&prk, &[info, &[1]]).finalize().into_bytes().into()
}
