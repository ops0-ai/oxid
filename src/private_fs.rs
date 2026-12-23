//! Owner-only directories and files for state and logs (0700 / 0600 on Unix; on Windows a
//! DACL for the owner and SYSTEM only, in place of the inherited one).

use std::fs::{File, OpenOptions};
use std::io;
use std::path::Path;

/// Create `dir` and any missing parents owner-only (0700 on Unix). Existing directories are
/// left as they are.
pub fn create_dir(dir: &Path) -> io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    // The topmost directory this creates: its DACL reaches what is created below it.
    #[cfg(windows)]
    let top = dir
        .ancestors()
        .take_while(|d| !d.as_os_str().is_empty() && !d.exists())
        .last()
        .map(Path::to_path_buf);
    builder.create(dir)?;
    #[cfg(windows)]
    if let Some(top) = top {
        owner_only(&top);
    }
    Ok(())
}

/// Open `path` for appending, creating it owner-only (0600 on Unix). An existing file keeps
/// its mode, with a warning when other users may read it.
pub fn open_append(path: &Path) -> io::Result<File> {
    warn_if_readable_by_others(path);
    let mut opts = OpenOptions::new();
    opts.append(true).create(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
    #[cfg(windows)]
    let existed = path.exists();
    let file = opts.open(path)?;
    #[cfg(windows)]
    if !existed {
        owner_only(path);
    }
    Ok(file)
}

/// Create the new file `path` for writing, owner-only (0600 on Unix); fails if it exists.
pub fn create_new(path: &Path) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
    let file = opts.open(path)?;
    #[cfg(windows)]
    owner_only(path);
    Ok(file)
}

/// Windows: give `path` a protected DACL granting full control to its owner and SYSTEM
/// only, inherited by what a directory holds. A file system without ACLs (FAT) keeps what it
/// has, as chmod does nothing there.
#[cfg(windows)]
pub(crate) fn owner_only(path: &Path) {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Foundation::LocalFree;
    use windows_sys::Win32::Security::Authorization::{
        ConvertStringSecurityDescriptorToSecurityDescriptorW, SetNamedSecurityInfoW,
        SDDL_REVISION_1, SE_FILE_OBJECT,
    };
    use windows_sys::Win32::Security::{
        GetSecurityDescriptorDacl, ACL, DACL_SECURITY_INFORMATION,
        PROTECTED_DACL_SECURITY_INFORMATION, PSECURITY_DESCRIPTOR,
    };
    let wide = |s: &std::ffi::OsStr| s.encode_wide().chain([0]).collect::<Vec<u16>>();
    // OW: whoever owns the object (OWNER RIGHTS); SY: SYSTEM; OICI: files and directories
    // inside inherit it. P: nothing inherited from above.
    let sddl = wide("D:P(A;OICI;FA;;;OW)(A;OICI;FA;;;SY)".as_ref());
    let name = wide(path.as_os_str());
    // SAFETY: NUL-terminated wide strings that outlive the calls; the descriptor is freed
    // with LocalFree as ConvertStringSecurityDescriptorToSecurityDescriptorW requires, after
    // its DACL (which points into it) was last used.
    let rc = unsafe {
        let mut sd: PSECURITY_DESCRIPTOR = std::ptr::null_mut();
        if ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut sd,
            std::ptr::null_mut(),
        ) == 0
        {
            io::Error::last_os_error().raw_os_error().unwrap_or(1) as u32
        } else {
            let (mut present, mut defaulted, mut dacl) = (0, 0, std::ptr::null_mut::<ACL>());
            let rc = match GetSecurityDescriptorDacl(sd, &mut present, &mut dacl, &mut defaulted) {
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
            };
            LocalFree(sd);
            rc
        }
    };
    if rc != 0 {
        tracing::warn!(
            "{}: no owner-only DACL: {}",
            path.display(),
            io::Error::from_raw_os_error(rc as i32)
        );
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
