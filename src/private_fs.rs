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
        windows::create(path, FILE_GENERIC_WRITE & !FILE_WRITE_DATA, OPEN_ALWAYS)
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

/// Create the new file `path` for writing, owner-only (0600 on Unix); fails if it exists.
pub fn create_new(path: &Path) -> io::Result<File> {
    #[cfg(windows)]
    {
        use windows_sys::Win32::Foundation::GENERIC_WRITE;
        use windows_sys::Win32::Storage::FileSystem::CREATE_NEW;
        windows::create(path, GENERIC_WRITE, CREATE_NEW)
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

    /// Open `path` with `access` and `disposition`, a new file getting the owner-only DACL
    /// as it is created (no moment where it has the inherited one).
    pub fn create(path: &Path, access: u32, disposition: u32) -> io::Result<std::fs::File> {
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
                FILE_ATTRIBUTE_NORMAL,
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
