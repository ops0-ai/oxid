//! Owner-only directories and files for state and logs (0700 / 0600 on Unix; on Windows
//! created with a DACL for the owner and SYSTEM only, in place of the inherited one).

use std::fs::File;
#[cfg(not(windows))]
use std::fs::OpenOptions;
use std::io;
use std::path::Path;

/// Create `dir` and any missing parents owner-only (0700 on Unix). Existing directories are
/// left as they are.
pub fn create_dir(dir: &Path) -> io::Result<()> {
    #[cfg(windows)]
    {
        // Each missing directory, from the top, created with the owner-only DACL.
        let missing: Vec<&Path> = dir
            .ancestors()
            .take_while(|d| !d.as_os_str().is_empty() && !d.is_dir())
            .collect();
        for d in missing.into_iter().rev() {
            let name = windows::wide(d.as_os_str());
            // SAFETY: a NUL-terminated wide path and a security descriptor that outlive the call.
            let made = windows::with_owner_only(|sa| unsafe {
                windows_sys::Win32::Storage::FileSystem::CreateDirectoryW(name.as_ptr(), sa)
            })?;
            if made == 0 {
                let e = io::Error::last_os_error();
                // Made by someone else meanwhile: left as it is, as on Unix.
                if !d.is_dir() {
                    return Err(e);
                }
            }
        }
        Ok(())
    }
    #[cfg(not(windows))]
    {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        builder.create(dir)
    }
}

/// Open `path` for appending, creating it owner-only (0600 on Unix). An existing file keeps
/// its mode, with a warning when other users may read it.
pub fn open_append(path: &Path) -> io::Result<File> {
    warn_if_readable_by_others(path);
    #[cfg(windows)]
    {
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_GENERIC_WRITE, FILE_WRITE_DATA, OPEN_ALWAYS,
        };
        // Append only, as std's `append(true)`; the DACL applies only if this creates it.
        windows::create(path, FILE_GENERIC_WRITE & !FILE_WRITE_DATA, OPEN_ALWAYS, 0)
    }
    #[cfg(not(windows))]
    {
        let mut opts = OpenOptions::new();
        opts.append(true).create(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
        opts.open(path)
    }
}

/// [`open_append`] for a log file, which may hold secrets. A character device or a FIFO
/// (`/dev/stderr`, a pipe; through a symbolic link too) is used as it is. Otherwise a symbolic
/// link (not followed), what is not a regular file, and another user's file are refused; the
/// user's own file that others may read or write is made 0600 first, with a note.
// shortcut: on Windows only the link is refused, not a file whose DACL lets others read it;
// reading the DACL's entries is the upgrade.
pub fn open_log(path: &Path) -> io::Result<File> {
    let refuse = |why: &str| {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("{} {why}", path.display()),
        )
    };
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_OPEN_REPARSE_POINT, FILE_GENERIC_WRITE, FILE_WRITE_DATA, OPEN_ALWAYS,
        };
        const REPARSE_POINT: u32 = 0x400;
        let access = FILE_GENERIC_WRITE & !FILE_WRITE_DATA;
        let file = windows::create(path, access, OPEN_ALWAYS, FILE_FLAG_OPEN_REPARSE_POINT)?;
        let meta = file.metadata()?;
        if meta.file_attributes() & REPARSE_POINT != 0 {
            return Err(refuse(
                "is a symbolic link or junction: give the file itself",
            ));
        }
        if !meta.is_file() {
            return Err(refuse("is not a regular file"));
        }
        Ok(file)
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
        let stream =
            |m: &std::fs::Metadata| m.file_type().is_char_device() || m.file_type().is_fifo();
        let open = |follow: bool| {
            let mut opts = OpenOptions::new();
            opts.append(true).create(true).mode(0o600);
            if !follow {
                opts.custom_flags(libc::O_NOFOLLOW);
            }
            opts.open(path)
        };
        let file = match open(false) {
            // `/dev/stderr` is a link (to `/proc/self/fd/2` on Linux): a link to a device or
            // a FIFO is followed, the device checked again once open.
            Err(e) if e.raw_os_error() == Some(libc::ELOOP) => {
                match std::fs::metadata(path).is_ok_and(|m| stream(&m)) {
                    true => open(true)?,
                    false => return Err(refuse("is a symbolic link: give the file itself")),
                }
            }
            other => other?,
        };
        let meta = file.metadata()?;
        if stream(&meta) {
            return Ok(file);
        }
        if !meta.is_file() {
            return Err(refuse("is not a regular file"));
        }
        // SAFETY: geteuid has no preconditions and cannot fail.
        if meta.uid() != unsafe { libc::geteuid() } {
            return Err(refuse("belongs to another user"));
        }
        if meta.mode() & 0o077 != 0 {
            // fchmod of the open descriptor: the file checked is the file changed.
            file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
            eprintln!(
                "Note: {} was readable by other users (mode {:o}); it is now 0600",
                path.display(),
                meta.mode() & 0o777
            );
        }
        Ok(file)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = refuse;
        open_append(path)
    }
}

/// Create the new file `path` for writing, owner-only (0600 on Unix); fails if it exists.
pub fn create_new(path: &Path) -> io::Result<File> {
    #[cfg(windows)]
    {
        use windows_sys::Win32::Foundation::GENERIC_WRITE;
        use windows_sys::Win32::Storage::FileSystem::CREATE_NEW;
        windows::create(path, GENERIC_WRITE, CREATE_NEW, 0)
    }
    #[cfg(not(windows))]
    {
        let mut opts = OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
        opts.open(path)
    }
}

/// Windows: give the existing `path` the owner-only DACL (for a file another library created,
/// under a fresh random name). A file system without ACLs (FAT) keeps what it has, as chmod
/// does nothing there.
#[cfg(windows)]
pub(crate) fn owner_only(path: &Path) {
    use windows_sys::Win32::Security::Authorization::{SetNamedSecurityInfoW, SE_FILE_OBJECT};
    use windows_sys::Win32::Security::{
        GetSecurityDescriptorDacl, ACL, DACL_SECURITY_INFORMATION,
        PROTECTED_DACL_SECURITY_INFORMATION,
    };
    let name = windows::wide(path.as_os_str());
    // SAFETY: the descriptor (and the DACL pointing into it) outlives the calls; the name is
    // a NUL-terminated wide string.
    let rc = windows::with_owner_only(|sa| unsafe {
        let (mut present, mut defaulted, mut dacl) = (0, 0, std::ptr::null_mut::<ACL>());
        match GetSecurityDescriptorDacl(
            (*sa).lpSecurityDescriptor,
            &mut present,
            &mut dacl,
            &mut defaulted,
        ) {
            0 => io::Error::last_os_error().raw_os_error().unwrap_or(1) as u32,
            _ => SetNamedSecurityInfoW(
                name.as_ptr(),
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                dacl,
                std::ptr::null(),
            ),
        }
    });
    let e = match rc {
        Ok(0) => return,
        Ok(rc) => io::Error::from_raw_os_error(rc as i32),
        Err(e) => e,
    };
    tracing::warn!("{}: no owner-only DACL: {e}", path.display());
}

#[cfg(windows)]
mod windows {
    use std::io;
    use std::path::Path;
    use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;

    pub fn wide(s: &std::ffi::OsStr) -> Vec<u16> {
        use std::os::windows::ffi::OsStrExt;
        s.encode_wide().chain([0]).collect()
    }

    /// Run `f` with security attributes carrying a protected DACL: full control for the
    /// object's owner (OWNER RIGHTS) and SYSTEM, inherited by what a directory holds.
    pub fn with_owner_only<T>(f: impl FnOnce(*const SECURITY_ATTRIBUTES) -> T) -> io::Result<T> {
        use windows_sys::Win32::Foundation::LocalFree;
        use windows_sys::Win32::Security::Authorization::{
            ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1,
        };
        let sddl = wide("D:P(A;OICI;FA;;;OW)(A;OICI;FA;;;SY)".as_ref());
        let mut sd = std::ptr::null_mut();
        // SAFETY: a NUL-terminated SDDL string; the descriptor it returns is freed with
        // LocalFree, as the function requires, after `f` last used it.
        unsafe {
            if ConvertStringSecurityDescriptorToSecurityDescriptorW(
                sddl.as_ptr(),
                SDDL_REVISION_1,
                &mut sd,
                std::ptr::null_mut(),
            ) == 0
            {
                return Err(io::Error::last_os_error());
            }
            let sa = SECURITY_ATTRIBUTES {
                nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
                lpSecurityDescriptor: sd,
                bInheritHandle: 0,
            };
            let out = f(&sa);
            LocalFree(sd);
            Ok(out)
        }
    }

    /// Open `path` with `access`, `disposition` and `flags` (`FILE_FLAG_*`), a new file
    /// getting the owner-only DACL as it is created (no moment where it has the inherited one).
    pub fn create(
        path: &Path,
        access: u32,
        disposition: u32,
        flags: u32,
    ) -> io::Result<std::fs::File> {
        use std::os::windows::io::FromRawHandle;
        use windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE;
        use windows_sys::Win32::Storage::FileSystem::{
            CreateFileW, FILE_ATTRIBUTE_NORMAL, FILE_SHARE_DELETE, FILE_SHARE_READ,
            FILE_SHARE_WRITE,
        };
        let name = wide(path.as_os_str());
        // SAFETY: a NUL-terminated wide path and security attributes that outlive the call;
        // the handle returned is owned by the File.
        let handle = with_owner_only(|sa| unsafe {
            CreateFileW(
                name.as_ptr(),
                access,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                sa,
                disposition,
                FILE_ATTRIBUTE_NORMAL | flags,
                std::ptr::null_mut(),
            )
        })?;
        if handle == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: a valid handle we own.
        Ok(unsafe { std::fs::File::from_raw_handle(handle) })
    }
}

/// Warn when the file at `path` exists and is group- or world-readable.
// shortcut: Windows does not warn about a DACL readable by others (only files oxid creates
// get the owner-only DACL); reading the DACL's entries is the upgrade.
/// Unix: `path` itself (not followed) belongs to this user and other users may not write it:
/// no world write bit, and a group write bit only for this user's own group (a umask of 002
/// with a group per user). Elsewhere: true (Windows ACLs are not read here).
pub fn writable_only_by_me(path: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        std::fs::symlink_metadata(path).is_ok_and(|m| {
            // SAFETY: geteuid and getegid have no preconditions and cannot fail.
            let (uid, gid) = unsafe { (libc::geteuid(), libc::getegid()) };
            m.uid() == uid && m.mode() & 0o002 == 0 && (m.mode() & 0o020 == 0 || m.gid() == gid)
        })
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        true
    }
}

pub fn warn_if_readable_by_others(path: &Path) {
    #[cfg(unix)]
    {
        use colored::Colorize;
        use std::os::unix::fs::PermissionsExt;
        let Ok(meta) = std::fs::metadata(path) else {
            return;
        };
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o044 != 0 {
            eprintln!(
                "{}",
                format!(
                    "Warning: {} is readable by other users (mode {:o}) and may hold secrets; \
                     run `chmod 600 {}`",
                    path.display(),
                    mode,
                    path.display()
                )
                .yellow()
            );
        }
    }
    #[cfg(not(unix))]
    let _ = path;
}
