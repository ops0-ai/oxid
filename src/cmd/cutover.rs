//! `oxid migration cutover` (design 0010, 9.1): final sync, verify and take-over of a frozen
//! workspace, each step refused on its precondition. Filled in by track M.

use anyhow::Result;

use super::migration::MigrationCommands;
use super::not_built;
use crate::Cli;

pub async fn run(_cli: &Cli, _command: &MigrationCommands) -> Result<()> {
    Err(not_built("oxid migration cutover"))
}
