//! Where a module call's source lives on disk. Local paths only for now; registry, git and
//! https sources are installed by `oxid init` (design 0002, T8).

use std::path::{Component, Path, PathBuf};

use anyhow::{bail, Result};

/// The directory of a module call's `source`, relative to the working directory as
/// `caller_dir` is: `./x` and `../x` resolve against `caller_dir`, the calling module's
/// directory, and are normalized without a leading `./` (the value of `path.module`).
/// `package_root` is the root of the remote package the caller was installed from, which a
/// local path may not leave; `None` for the configuration's own files.
pub fn resolve_source(
    source: &str,
    version: Option<&str>,
    caller_dir: &Path,
    package_root: Option<&Path>,
) -> Result<PathBuf> {
    if !(source.starts_with("./") || source.starts_with("../")) {
        bail!("source \"{source}\": only local paths (starting with ./ or ../) are supported yet");
    }
    if version.is_some() {
        bail!(
            "source \"{source}\": `version` applies only to registry modules, not to a local path"
        );
    }
    let dir = normalize(&caller_dir.join(source));
    if let Some(root) = package_root {
        if !dir.starts_with(normalize(root)) {
            bail!(
                "source \"{source}\": a local path may not leave the package it is in ({})",
                root.display()
            );
        }
    }
    Ok(dir)
}

/// `path` with `.` and `name/..` removed lexically, as OpenTofu joins module paths (no
/// symlinks are followed); `..` above the start is kept. An empty result is `.`.
fn normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for c in path.components() {
        match c {
            Component::CurDir => {}
            Component::ParentDir
                if matches!(out.components().next_back(), Some(Component::Normal(_))) =>
            {
                out.pop();
            }
            // `/..` is `/`
            Component::ParentDir if out.has_root() => {}
            other => out.push(other),
        }
    }
    match out.as_os_str().is_empty() {
        true => PathBuf::from("."),
        false => out,
    }
}
