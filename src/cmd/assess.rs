//! `oxid migration assess` (design 0010, 6): a versioned report of whether each workspace is
//! ready to move to oxid, from static checks and, with `-check-credentials`, one read-only call
//! per backend. Filled in by track A.

use anyhow::Result;

use super::not_built;
use crate::Cli;

#[derive(clap::Args)]
pub struct AssessArgs {
    /// Assess this workspace (repeatable; default: the selected one)
    #[arg(long = "workspace", value_name = "NAME")]
    pub workspaces: Vec<String>,
    /// Assess every workspace the backend holds
    #[arg(long)]
    pub all_workspaces: bool,
    /// Backend settings (a file or KEY=VALUE, repeatable), as `oxid init -backend-config`
    #[arg(long = "backend-config", value_name = "PATH_OR_KEY=VALUE")]
    pub backend_config: Vec<String>,
    /// Also make one read-only metadata call per backend, and read HCP Terraform's
    /// dependencies (GET only)
    #[arg(long)]
    pub check_credentials: bool,
    /// Write a diagnostic bundle (report, versions, masked log) to this file
    #[arg(long, value_name = "FILE")]
    pub bundle: Option<std::path::PathBuf>,
    /// Print the report as one JSON document on stdout
    #[arg(long)]
    pub json: bool,
}

/// A workspace to assess or verify: the oxid workspace, the Terraform workspace it reads, and
/// the configured source.
pub struct Resolved {
    pub workspace: String,
    pub terraform_workspace: String,
    pub source: Option<crate::state::source::Source>,
}

/// The workspaces `names` (none: the selected one) name, with `backend_config`.
pub async fn resolve(
    _cli: &Cli,
    _names: &[String],
    _backend_config: &[String],
) -> Result<Vec<Resolved>> {
    Ok(Vec::new())
}

pub async fn run(_cli: &Cli, _args: &AssessArgs) -> Result<()> {
    Err(not_built("oxid migration assess"))
}
