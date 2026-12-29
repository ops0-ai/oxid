//! The key a saved plan's commitments are keyed with (design 0010, 12.4; ADR 0005): from the
//! workspace's data key when its state is encrypted, else a random key kept by the backend
//! (`StateBackend::plan_key`, PostgreSQL) or, on SQLite, in an owner-only file next to the
//! database (never a table: anyone who can read the database could read it). The key is never
//! logged, never in an error and never in a plan file.

use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, Context, Result};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use zeroize::{Zeroize, Zeroizing};

use super::backend::StateBackend;

/// HKDF info of a plan commitment key derived from a data key.
const PLAN_INFO: &[u8] = b"oxid plan commitment v1";

/// A plan commitment key, and the kid of the key row it was derived from (none: not derived
/// from a data key). Only the current data key's: a plan sealed with a retired one does not
/// open with the key that replaced it (a rekey changes the key encryption key), so a plan
/// made before a rekey is refused, and one made during an unfinished rekey has the new kid.
/// No `Debug`: it is never printed.
pub struct CommitKey {
    pub(crate) key: [u8; 32],
    pub(crate) kid: Option<String>,
    /// Made just now (SQLite: there was no key file): no earlier plan was made with it.
    pub(crate) made: bool,
}

impl Drop for CommitKey {
    fn drop(&mut self) {
        self.key.zeroize();
    }
}

/// HMAC-SHA-256 of `parts` (concatenated) with `key`, as hex.
pub(crate) fn commit(key: &[u8; 32], parts: &[&[u8]]) -> String {
    hex::encode(mac(key, parts).finalize().into_bytes())
}

/// Whether `expected` (hex) is [`commit`] of `parts`: compared in constant time.
pub(crate) fn verify(key: &[u8; 32], parts: &[&[u8]], expected: &str) -> bool {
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
        Some(db) => {
            let (db, ws) = (db.to_path_buf(), workspace_id.to_string());
            let (key, made) = tokio::task::spawn_blocking(move || file_key(&db, &ws))
                .await
                .context("reading the plan key file")??;
            (*key, made)
        }
        None => {
            let stored = Zeroizing::new(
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
fn key_dir(database: &Path) -> PathBuf {
    let mut dir = database.as_os_str().to_owned();
    dir.push(".plan-keys");
    dir.into()
}

/// The plan key of `workspace_id` from its owner-only file beside `database`, made on first use.
/// Written whole under a temporary name and then linked in place (fails if the file exists),
/// so two first `plan -out`s agree on one key: the second reads the first's. `true`: made here.
fn file_key(database: &Path, workspace_id: &str) -> Result<(Zeroizing<[u8; 32]>, bool)> {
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
    check_dir(&dir)?;
    let mut key = Zeroizing::new([0u8; 32]);
    aes_gcm::aead::rand_core::RngCore::fill_bytes(&mut aes_gcm::aead::OsRng, &mut *key);
    let write_new = |p: &Path| {
        crate::private_fs::create_new(p)
            .and_then(|mut f| f.write_all(&*key).and_then(|()| f.sync_all()))
    };
    let tmp = dir.join(format!(".{workspace_id}.{}", uuid::Uuid::new_v4().simple()));
    let linked = write_new(&tmp).and_then(|()| std::fs::hard_link(&tmp, &path));
    let _ = std::fs::remove_file(&tmp);
    let made = match linked {
        Err(e) if e.kind() != std::io::ErrorKind::AlreadyExists => {
            // shortcut: no hard links (FAT, exFAT, some network shares): written in place,
            // exclusively; a second first plan reading it mid-write is refused as damaged once.
            write_new(&path)
        }
        other => other,
    };
    match made {
        Ok(()) => Ok((key, true)),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            let key = read_key_file(&dir, &path)?
                .with_context(|| format!("the plan key file {} disappeared", path.display()))?;
            Ok((key, false))
        }
        Err(e) => Err(e).with_context(|| format!("writing the plan key file {}", path.display())),
    }
}

/// The key in `path` (none: no file yet). Opened without following a symlink and checked on
/// the open handle (no race between the check and the read).
fn read_key_file(dir: &Path, path: &Path) -> Result<Option<Zeroizing<[u8; 32]>>> {
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::custom_flags(&mut opts, libc::O_NOFOLLOW);
    let mut file = match opts.open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        #[cfg(unix)]
        Err(e) if e.raw_os_error() == Some(libc::ELOOP) => {
            return Err(not_private(path, "it is a symlink"))
        }
        Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
    };
    check_dir(dir)?;
    let meta = file
        .metadata()
        .with_context(|| format!("reading {}", path.display()))?;
    if !meta.is_file() {
        return Err(not_private(path, "it is not a file"));
    }
    if check_private(path, &meta)? {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(std::fs::Permissions::from_mode(0o600))
                .with_context(|| format!("making {} private", path.display()))?;
        }
    }
    let mut data = Zeroizing::new(Vec::with_capacity(33));
    (&mut file)
        .take(33)
        .read_to_end(&mut data)
        .with_context(|| format!("reading {}", path.display()))?;
    let key = <[u8; 32]>::try_from(data.as_slice()).map_err(|_| {
        anyhow!(
            "the plan key file {} is damaged (not 32 bytes): delete it to have a new one made, \
             then plan again",
            path.display()
        )
    })?;
    Ok(Some(Zeroizing::new(key)))
}

/// [`check_private`] of the key directory (not followed if a symlink), made 0700 if needed.
fn check_dir(dir: &Path) -> Result<()> {
    let meta =
        std::fs::symlink_metadata(dir).with_context(|| format!("reading {}", dir.display()))?;
    if !meta.is_dir() {
        return Err(not_private(dir, "it is not a directory (a symlink?)"));
    }
    if check_private(dir, &meta)? {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
                .with_context(|| format!("making {} private", dir.display()))?;
        }
    }
    Ok(())
}

/// Refused unless `meta` (of `path`) is this user's and no other user may write it (as
/// `private_fs::writable_only_by_me`); `true` when others may read it, which the caller
/// narrows, with a warning: a CI artifact restore widens modes to 0644/0755.
/// Windows: the file and directory are made with an owner-only DACL (`private_fs`), which is
/// not read back here. shortcut: the owner SID is not compared; read it with GetSecurityInfo
/// once the Windows job covers key files.
fn check_private(path: &Path, meta: &std::fs::Metadata) -> Result<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        // SAFETY: geteuid and getegid have no preconditions and cannot fail.
        let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
        let mode = meta.mode();
        if meta.uid() != uid {
            return Err(not_private(path, "another user owns it"));
        }
        if mode & 0o002 != 0 || (mode & 0o020 != 0 && meta.gid() != gid) {
            return Err(not_private(
                path,
                &format!("other users may write it (mode {:o})", mode & 0o777),
            ));
        }
        if mode & 0o077 != 0 {
            eprintln!(
                "warning: {} was readable by other users (mode {:o}) and is now private. If \
                 others could read it, delete it and plan again to replace the key.",
                path.display(),
                mode & 0o777
            );
            return Ok(true);
        }
    }
    #[cfg(not(unix))]
    let _ = (path, meta);
    Ok(false)
}

fn not_private(path: &Path, why: &str) -> anyhow::Error {
    super::error::Refused::error(
        "plan_file_invalid",
        format!(
            "{} holds plan keys and must be this user's alone, but {why}: delete it to have a \
             new key made, then plan again. Nothing was written.",
            path.display()
        ),
    )
}

/// HKDF-SHA-256 (RFC 5869) with one block of output: 32 bytes.
pub fn hkdf_sha256(ikm: &[u8], salt: &[u8], info: &[u8]) -> [u8; 32] {
    let mut prk: [u8; 32] = mac(salt, &[ikm]).finalize().into_bytes().into();
    let out = mac(&prk, &[info, &[1]]).finalize().into_bytes().into();
    prk.zeroize();
    out
}
