//! `oxid migration`: move a workspace from Terraform or OpenTofu to oxid, and back (design
//! 0010, 14). A workspace migration; a schema migration of oxid's database is `oxid state
//! migrate`.

use anyhow::Result;
use clap::Subcommand;

use super::{assess, bulk, cutover, handback, not_built, status, verify};
use crate::Cli;

#[derive(Subcommand)]
pub enum MigrationCommands {
    /// Report whether each workspace is ready to move to oxid (reads only; no provider, no
    /// backend write). Records that this workspace was assessed; nothing is refused until `oxid
    /// migration verify` snapshots it
    Assess(assess::AssessArgs),

    /// Plan with OpenTofu and oxid on a copy of the state and compare (runs provider reads;
    /// needs read-only credentials and a trusted checkout)
    Verify(verify::VerifyArgs),

    /// Record that Terraform's writers are paused (a person's attestation)
    Freeze {
        /// What was paused, and how (the attestation)
        #[arg(long, value_name = "TEXT")]
        paused: String,
        /// Who paused them (default: the run's actor)
        #[arg(long, value_name = "NAME")]
        by: Option<String>,
        #[arg(long = "backend-config", value_name = "PATH_OR_KEY=VALUE")]
        backend_config: Vec<String>,
        /// Print the result as one JSON document on stdout
        #[arg(long)]
        json: bool,
    },

    /// Final sync, verify and take over a frozen workspace
    Cutover {
        #[arg(long = "backend-config", value_name = "PATH_OR_KEY=VALUE")]
        backend_config: Vec<String>,
        #[command(flatten)]
        reference: verify::ReferenceArgs,
        /// Print the result as one JSON document on stdout
        #[arg(long)]
        json: bool,
    },

    /// Hand the workspace back to Terraform: refuse oxid writes, export current state
    Handback {
        /// Write the export to this file instead of stdout (required with -json)
        #[arg(long = "out", value_name = "FILE")]
        out_file: Option<String>,
        /// Write it in plain text even when the configuration encrypts state
        #[arg(long)]
        unencrypted: bool,
        /// Export even when the Terraform state was written since (as `oxid state export`)
        #[arg(long)]
        force: bool,
        /// Go back to oxid_owned before the export is pushed
        #[arg(long)]
        cancel: bool,
        #[arg(long = "backend-config", value_name = "PATH_OR_KEY=VALUE")]
        backend_config: Vec<String>,
        /// Print the result as one JSON document on stdout
        #[arg(long)]
        json: bool,
    },

    /// End the source watch after the old backend is decommissioned or archived (for a human
    /// only)
    Retire {
        /// That the old backend is decommissioned or archived (the attestation)
        #[arg(long, value_name = "TEXT")]
        attest: String,
        /// Print the result as one JSON document on stdout
        #[arg(long)]
        json: bool,
    },

    /// Show the workspace's migration, check its source, list recent events
    Status {
        /// How many recent events and verifies to list
        #[arg(long, value_name = "N", default_value = "10")]
        history: usize,
        /// Do not read the source
        #[arg(long)]
        no_watch: bool,
        #[arg(long = "backend-config", value_name = "PATH_OR_KEY=VALUE")]
        backend_config: Vec<String>,
        /// Print the result as one JSON document on stdout
        #[arg(long)]
        json: bool,
    },

    /// Accept the source's new version after a Terraform write, with a fresh verify
    Reconfirm {
        /// Take the source's newer state into the workspace
        #[arg(long)]
        adopt_source: bool,
        #[command(flatten)]
        reference: verify::ReferenceArgs,
        #[arg(long = "backend-config", value_name = "PATH_OR_KEY=VALUE")]
        backend_config: Vec<String>,
        /// Print the result as one JSON document on stdout
        #[arg(long)]
        json: bool,
    },

    /// Abandon the workspace's migration (before cut-over)
    Abort {
        /// Print the result as one JSON document on stdout
        #[arg(long)]
        json: bool,
    },

    /// Run a migration step for many workspaces, canary first
    Bulk {
        #[command(subcommand)]
        command: bulk::BulkCommands,
    },
}

impl MigrationCommands {
    /// Whether `-json` was given: the result, or the error, is one document on stdout.
    pub fn json(&self) -> bool {
        match self {
            MigrationCommands::Assess(a) => a.json,
            MigrationCommands::Verify(v) => v.json,
            MigrationCommands::Bulk { command } => command.args().json,
            MigrationCommands::Freeze { json, .. }
            | MigrationCommands::Cutover { json, .. }
            | MigrationCommands::Handback { json, .. }
            | MigrationCommands::Retire { json, .. }
            | MigrationCommands::Status { json, .. }
            | MigrationCommands::Reconfirm { json, .. }
            | MigrationCommands::Abort { json } => *json,
        }
    }
}

/// Run `oxid migration <command>`.
pub async fn run(cli: &Cli, command: &MigrationCommands) -> Result<()> {
    match command {
        MigrationCommands::Assess(args) => assess::run(cli, args).await,
        MigrationCommands::Verify(args) => verify::run(cli, args).await,
        MigrationCommands::Cutover { .. } => cutover::run(cli, command).await,
        MigrationCommands::Handback { .. } => handback::run(cli, command).await,
        MigrationCommands::Status { .. } => status::run(cli, command).await,
        MigrationCommands::Bulk { command } => bulk::run(cli, command).await,
        MigrationCommands::Freeze { .. } => Err(not_built("oxid migration freeze")),
        MigrationCommands::Retire { .. } => Err(not_built("oxid migration retire")),
        MigrationCommands::Reconfirm { .. } => Err(not_built("oxid migration reconfirm")),
        MigrationCommands::Abort { .. } => Err(not_built("oxid migration abort")),
    }
}
