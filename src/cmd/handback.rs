//! `oxid migration handback` (design 0010, 9.2): refuse oxid's writes and export the current
//! state for Terraform to take back. Filled in by track M.

use anyhow::Result;

use super::migration::MigrationCommands;
use super::not_built;
use crate::Cli;

pub async fn run(_cli: &Cli, _command: &MigrationCommands) -> Result<()> {
    Err(not_built("oxid migration handback"))
}
