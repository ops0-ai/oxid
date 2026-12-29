//! `oxid migration status` (design 0010, 5.7): the record, the source watch's result and the
//! recent events. Filled in by track M.

use anyhow::Result;

use super::migration::MigrationCommands;
use super::not_built;
use crate::Cli;

pub async fn run(_cli: &Cli, _command: &MigrationCommands) -> Result<()> {
    Err(not_built("oxid migration status"))
}
