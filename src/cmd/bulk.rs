//! `oxid migration bulk <assess|verify|cutover>` (design 0010, 9.3): one step for many
//! workspaces, canary first. Filled in by track M.

use anyhow::Result;
use clap::Subcommand;

use super::not_built;
use crate::Cli;

#[derive(Subcommand)]
pub enum BulkCommands {
    /// Assess every workspace of the inventory
    Assess(BulkArgs),
    /// Verify every workspace of the inventory
    Verify(BulkArgs),
    /// Cut every workspace of the inventory over (for a human only)
    Cutover(BulkArgs),
}

#[derive(clap::Args)]
pub struct BulkArgs {
    /// The workspaces, as JSON lines `{"name", "dir", "workspace"}`
    #[arg(long, value_name = "FILE")]
    pub inventory: std::path::PathBuf,
    /// How many to run at a time
    #[arg(long, value_name = "N", default_value = "4")]
    pub concurrency: usize,
    /// The entry to run alone first (default: the first)
    #[arg(long, value_name = "NAME")]
    pub canary: Option<String>,
    /// Print the result as one JSON document on stdout
    #[arg(long)]
    pub json: bool,
}

impl BulkCommands {
    pub fn args(&self) -> &BulkArgs {
        match self {
            BulkCommands::Assess(a) | BulkCommands::Verify(a) | BulkCommands::Cutover(a) => a,
        }
    }
}

pub async fn run(_cli: &Cli, command: &BulkCommands) -> Result<()> {
    Err(not_built(match command {
        BulkCommands::Assess(_) => "oxid migration bulk assess",
        BulkCommands::Verify(_) => "oxid migration bulk verify",
        BulkCommands::Cutover(_) => "oxid migration bulk cutover",
    }))
}
