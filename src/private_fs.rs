//! Owner-only directories and files for state and logs (0700 / 0600 on Unix).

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
    builder.create(dir)
}

/// Open `path` for appending, creating it owner-only (0600 on Unix). An existing file keeps
/// its mode, with a warning when other users may read it.
pub fn open_append(path: &Path) -> io::Result<File> {
    warn_if_readable_by_others(path);
    let mut opts = OpenOptions::new();
    opts.append(true).create(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
    opts.open(path)
}

/// Create the new file `path` for writing, owner-only (0600 on Unix); fails if it exists.
pub fn create_new(path: &Path) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut opts, 0o600);
    opts.open(path)
}

/// Warn when the file at `path` exists and is group- or world-readable.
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
