//! The `local` backend reader (design 0008, 5.1): OpenTofu's layout, `path` (default
//! `terraform.tfstate`) for `default`, `<workspace_dir>/<ws>/terraform.tfstate` for the others
//! (`workspace_dir` default `terraform.tfstate.d`). Paths are relative to `base`.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use super::{text, Read, Settings};

/// The state file of `workspace`, relative to the configuration's directory.
pub fn state_path(settings: &Settings, workspace: &str) -> PathBuf {
    match workspace {
        "default" => PathBuf::from(text(settings, "path").unwrap_or("terraform.tfstate")),
        ws => Path::new(text(settings, "workspace_dir").unwrap_or("terraform.tfstate.d"))
            .join(ws)
            .join("terraform.tfstate"),
    }
}

/// The non-default workspaces that have a state file, sorted.
pub fn workspaces(settings: &Settings, base: &Path) -> Vec<String> {
    let dir = base.join(text(settings, "workspace_dir").unwrap_or("terraform.tfstate.d"));
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.path().join("terraform.tfstate").is_file())
        .filter_map(|e| e.file_name().to_str().map(str::to_string))
        .collect();
    names.sort();
    names
}

/// Read the state of `workspace`, relative to the working directory.
pub async fn read(settings: &Settings, workspace: &str) -> Result<Read> {
    read_in(settings, workspace, Path::new(".")).await
}

/// Read the state of `workspace` from files relative to `base`.
pub async fn read_in(settings: &Settings, workspace: &str, base: &Path) -> Result<Read> {
    // `..` would name the default state's directory, `C:` a drive-relative path on Windows.
    if matches!(workspace, "" | "." | "..") || workspace.contains([':', '/', '\\']) {
        anyhow::bail!("backend \"local\": no state file for a workspace named {workspace:?}");
    }
    let path = base.join(state_path(settings, workspace));
    let source = path.display().to_string();
    let is_file = tokio::fs::metadata(&path).await.is_ok_and(|m| m.is_file());
    let state = match is_file {
        true => Some(
            (tokio::fs::read_to_string(&path).await)
                .with_context(|| format!("Failed to read {source}"))?,
        ),
        false => None,
    };
    // An empty file (left by `tofu init -migrate-state`) holds no state.
    let state = state.filter(|s| !s.trim().is_empty());
    Ok(Read {
        version: super::version_of(state.as_deref(), Default::default()),
        state,
        source,
        notes: Vec::new(),
    })
}
