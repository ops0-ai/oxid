//! `oxid migration verify` (design 0010, 8): the runner. Plans with the reference OpenTofu and
//! with oxid on a copy of the state in a temporary directory, never touching the source; the
//! comparison is the library's `migration::verify`. Filled in by track V.

use anyhow::Result;

use super::not_built;
use crate::migration::verify::report::VerifyReport;
use crate::state::models::Workspace;
use crate::Cli;

/// The reference binary and the accepted differences (verify, cutover, reconfirm).
#[derive(clap::Args, Clone, Default)]
pub struct ReferenceArgs {
    /// The OpenTofu binary to compare with (not in agent mode)
    #[arg(long, value_name = "PATH")]
    pub reference: Option<std::path::PathBuf>,
    /// The pinned OpenTofu release to download and compare with: 1.11.5 or 1.12.16
    #[arg(long, value_name = "VERSION")]
    pub reference_version: Option<String>,
    /// Accepted differences (a JSON list, kept in the repository)
    #[arg(long, value_name = "FILE")]
    pub accepted: Option<std::path::PathBuf>,
}

#[derive(clap::Args)]
pub struct VerifyArgs {
    #[command(flatten)]
    pub reference: ReferenceArgs,
    /// Keep the temporary directory (it holds a copy of the state)
    #[arg(long)]
    pub keep: bool,
    /// Backend settings (a file or KEY=VALUE, repeatable), as `oxid init -backend-config`
    #[arg(long = "backend-config", value_name = "PATH_OR_KEY=VALUE")]
    pub backend_config: Vec<String>,
    /// Print the report as one JSON document on stdout
    #[arg(long)]
    pub json: bool,
}

/// How a verify runs, from the command line or a migration step.
#[derive(Clone, Default)]
pub struct VerifyOptions {
    pub reference: ReferenceArgs,
    pub keep: bool,
    pub backend_config: Vec<String>,
}

/// The state both engines plan from.
pub enum StateCopy {
    /// oxid's state of the workspace, exported.
    Export,
    /// The source's state (`reconfirm`).
    Source(String),
}

/// Verify `ws` from `state`.
pub async fn verify(
    _cli: &Cli,
    _options: &VerifyOptions,
    _ws: &Workspace,
    _state: StateCopy,
) -> Result<VerifyReport> {
    Err(not_built("oxid migration verify"))
}

pub async fn run(_cli: &Cli, _args: &VerifyArgs) -> Result<()> {
    Err(not_built("oxid migration verify"))
}
