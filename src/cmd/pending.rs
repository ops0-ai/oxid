//! `oxid state pending inspect` and `reconcile` (design 0010, 10.1, 10.3): show unfinished
//! provider operations, and resolve one by reading its object back. Filled in by track C.

use anyhow::Result;

use super::not_built;
use crate::Cli;

#[derive(clap::Args)]
pub struct InspectArgs {
    /// Only this resource address
    pub address: Option<String>,
    /// Print the result as one JSON document on stdout
    #[arg(long)]
    pub json: bool,
}

#[derive(clap::Args)]
pub struct ReconcileArgs {
    /// Resource address
    pub address: String,
    /// The provider's read becomes the row
    #[arg(long)]
    pub accept_read: bool,
    /// The stored row stays as it is
    #[arg(long)]
    pub keep_state: bool,
    /// The object does not exist: the row, if any, is removed
    #[arg(long)]
    pub absent: bool,
    /// Print the result as one JSON document on stdout
    #[arg(long)]
    pub json: bool,
}

pub async fn inspect(_cli: &Cli, _args: &InspectArgs) -> Result<()> {
    Err(not_built("oxid state pending inspect"))
}

pub async fn reconcile(_cli: &Cli, _args: &ReconcileArgs) -> Result<()> {
    Err(not_built("oxid state pending reconcile"))
}
