#![allow(dead_code)]

use std::path::Path;
use std::sync::Arc;

/// SIGPIPE stays ignored (Rust's default): with it fatal, a write to a provider's unix socket
/// after the provider closed it killed oxid on Linux mid-run. A closed stdout or stderr (`oxid
/// graph | head`) instead exits quietly with the status a SIGPIPE death gives, unless a run has
/// started (`stdout::run_started`): that finishes, its output dropped.
fn quiet_broken_stdout() {
    let default = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let msg = info
            .payload()
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| info.payload().downcast_ref::<&str>().copied())
            .unwrap_or("");
        // Windows names a closed pipe "The pipe is being closed. (os error 232)" (or 109).
        let broken = ["Broken pipe", "(os error 232)", "(os error 109)"];
        let printing = ["failed printing to stdout", "failed printing to stderr"];
        if printing.iter().any(|p| msg.starts_with(p)) && broken.iter().any(|b| msg.contains(b)) {
            telemetry::exit(141);
        }
        default(info);
    }));
}

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use colored::Colorize;
use tracing::Instrument;

#[macro_use]
mod stdout;

mod agent;
mod cli_json;
mod cloud_auth;
mod cmd;
mod config;
mod cty;
mod dag;
mod executor;
mod hcl;
mod migration;
mod os_process;
mod output;
mod plan_file;
mod planner;
mod private_fs;
mod provenance;
mod provider;
mod recovery;
mod revision;
mod root_identity;
mod state;
mod svchost;
mod telemetry;

use config::loader;
use config::types::StateBackendConfig;
use executor::engine::{PlanOptions, ResourceEngine};
use provider::manager::ProviderManager;
use state::backend::StateBackend;
use state::models::{ResourceFilter, ResourceState};
#[cfg(feature = "postgres")]
use state::postgres::PostgresBackend;
use state::query::{execute_query, QueryFormat};
use state::sqlite::SqliteBackend;

/// oxid - Standalone infrastructure engine
#[derive(Parser)]
#[command(name = "oxid", version, about, long_about = None)]
struct Cli {
    /// Configuration directory, or a single .tf, .tf.json, .tofu, .tofu.json or oxid .yaml file
    #[arg(short, long, default_value = ".", global = true)]
    config: String,

    /// Enable verbose logging
    #[arg(short, long, global = true)]
    verbose: bool,

    /// Write structured JSON logs to a file (for Datadog, Splunk, ELK)
    #[arg(long, global = true)]
    log_file: Option<String>,

    /// Why this run is made, recorded with it in `runs.reason` (`OXID_REASON` too)
    #[arg(long, global = true, value_name = "TEXT")]
    reason: Option<String>,

    /// Working directory for .oxid state and cache
    #[arg(short, long, default_value = ".oxid", global = true)]
    working_dir: String,

    /// Maximum parallelism for resource operations
    #[arg(short, long, default_value = "10", global = true)]
    parallelism: usize,

    /// How long to retry taking state locks another run holds, e.g. 30s or 5m (as
    /// Terraform's `-lock-timeout`; default 0s: fail at once)
    #[arg(long, global = true, default_value = "0s", value_parser = parse_lock_timeout)]
    lock_timeout: std::time::Duration,

    /// `-input=false`: never ask anything; apply and destroy then need `-auto-approve`
    /// (`TF_INPUT=false` or `0` too)
    #[arg(long, global = true, value_name = "BOOL", default_value = "true", num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
    input: bool,

    /// Switch to this directory before anything else (before the command, as OpenTofu's
    /// `-chdir`)
    #[arg(long, value_name = "DIR")]
    chdir: Option<std::path::PathBuf>,

    /// Print no colors (`NO_COLOR=1` too)
    #[arg(long, global = true)]
    no_color: bool,

    /// Accepted for compatibility, no effect: oxid always takes its per-resource locks
    #[arg(long, global = true, value_name = "BOOL", num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
    lock: Option<bool>,

    /// Accepted for compatibility, no effect
    #[arg(long, global = true)]
    compact_warnings: bool,

    /// Accepted for compatibility, no effect
    #[arg(long, global = true)]
    concise: bool,

    /// Accepted for compatibility, no effect (oxid prints each warning once)
    #[arg(long, global = true, value_name = "BOOL", num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
    consolidate_warnings: Option<bool>,

    /// Accepted for compatibility, no effect
    #[arg(long, global = true, value_name = "BOOL", num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
    consolidate_errors: Option<bool>,

    /// Which deprecation warnings of module calls to show: `module:all` (the default) or
    /// `module:none` (`module:local` shows all for now); those of the root module always show
    #[arg(long, global = true, value_name = "LEVEL", value_parser = ["module:all", "module:local", "module:none"])]
    deprecation: Option<String>,

    /// Accepted for compatibility, no effect: oxid never prints secrets on request
    #[arg(long, global = true)]
    show_sensitive: bool,

    /// Plan or apply an empty workspace even though the configuration has Terraform state
    /// (a backend or a state file) that was never imported
    #[arg(long, global = true)]
    allow_empty_state: bool,

    /// Plan or apply changes to resources last written from a configuration (git commit) this
    /// one does not contain, which oxid otherwise refuses (`stale_config`); recorded in the run
    #[arg(long, global = true)]
    allow_stale: bool,

    /// As -allow-stale, for this resource address only (repeatable): any other refused
    /// change still refuses the run
    #[arg(long = "allow-stale-for", global = true, value_name = "ADDRESS")]
    allow_stale_for: Vec<String>,

    /// `apply PLANFILE`: apply a saved plan although a provider is configured for another
    /// cloud account, region or tenant than when it was made; recorded in the run
    #[arg(long, global = true)]
    allow_other_identity: bool,

    /// `sync`, `import tfstate`: accept a state whose lineage differs from the one the workspace
    /// was imported from (`tofu init -migrate-state` makes a new one); `init`: take the
    /// backend's lineage and serial for a workspace imported before; recorded in the run
    #[arg(long, global = true)]
    adopt_lineage: bool,

    /// `init`, `import tfstate`: import a state although another workspace already holds half
    /// or more of its objects
    #[arg(long, global = true)]
    allow_shared_objects: bool,

    /// `apply`: take a workspace that mirrors Terraform state (`oxid sync`) over, so oxid owns it
    /// from now on; recorded in the run
    #[arg(long, global = true)]
    take_over: bool,

    /// `init`, `import tfstate`, `sync`: refuse (exit 1) a state with fields oxid does not
    /// keep, and fail when what oxid wrote differs from the state it read (the rows stay)
    #[arg(long, global = true)]
    strict_fidelity: bool,

    /// Set a variable, as `NAME=VALUE` (repeatable; overrides .tfvars files and TF_VAR_*)
    #[arg(long = "var", global = true, value_name = "NAME=VALUE")]
    var: Vec<String>,

    /// Load variables from a .tfvars or .tfvars.json file (repeatable)
    #[arg(long = "var-file", global = true, value_name = "FILE")]
    var_file: Vec<std::path::PathBuf>,

    #[command(subcommand)]
    command: Commands,
}

/// The plan modes of design 0007 on plan, apply and destroy.
#[derive(clap::Args)]
struct PlanModeArgs {
    /// Force replacement of this resource instance, even if the plan would otherwise update it
    /// or do nothing (repeatable)
    #[arg(long, value_name = "ADDRESS")]
    replace: Vec<String>,

    /// Select the refresh-only planning mode: check whether remote objects still match the
    /// last apply, proposing no change to undo what changed outside oxid (an apply saves what
    /// it found to state and root outputs)
    #[arg(long)]
    refresh_only: bool,

    /// Leave out this resource and what depends on it; a destroy keeps it and what it
    /// depends on (repeatable; not with -target)
    #[arg(long, value_name = "ADDRESS")]
    exclude: Vec<String>,

    /// Read `-exclude` addresses from this file, one per line, `#` starting a comment
    /// (repeatable)
    #[arg(long, value_name = "FILE")]
    exclude_file: Vec<std::path::PathBuf>,

    /// Read `-target` addresses from this file, one per line, `#` starting a comment
    /// (repeatable)
    #[arg(long, value_name = "FILE")]
    target_file: Vec<std::path::PathBuf>,
}

impl PlanModeArgs {
    /// The plan's options: these flags with `-target`, `-refresh` and `-destroy`, refused in
    /// OpenTofu's words where they cannot be combined.
    fn options(&self, target: &[String], refresh: bool, destroy: bool) -> Result<PlanOptions> {
        let mut targets = target.to_vec();
        targets.extend(read_address_files(&self.target_file)?);
        let mut excludes = self.exclude.clone();
        excludes.extend(read_address_files(&self.exclude_file)?);
        let opts = PlanOptions {
            refresh,
            refresh_only: self.refresh_only,
            destroy,
            targets,
            excludes,
            replace: self.replace.clone(),
        };
        check_plan_modes(&opts)?;
        Ok(opts)
    }
}

/// OpenTofu's refusals of plan options that cannot be combined.
fn check_plan_modes(opts: &PlanOptions) -> Result<()> {
    if !opts.targets.is_empty() && !opts.excludes.is_empty() {
        bail!(
            "Invalid combination of arguments\nThe target and exclude planning options are \
             mutually-exclusive. Each plan must use either only the target options or only the \
             exclude options."
        );
    }
    if opts.refresh_only && !opts.refresh {
        bail!(
            "Incompatible refresh options\nIt doesn't make sense to use -refresh-only at the same \
             time as -refresh=false, because oxid would have nothing to do."
        );
    }
    if opts.refresh_only && opts.destroy {
        bail!(
            "Incompatible plan mode options\nThe -destroy and -refresh-only options are \
             mutually-exclusive."
        );
    }
    if !opts.replace.is_empty() && (opts.destroy || opts.refresh_only) {
        bail!(
            "Unsupported plan mode\nForcing resource instance replacement (with -replace=...) is \
             allowed only in normal planning mode."
        );
    }
    Ok(())
}

/// The addresses of `-target-file` or `-exclude-file` files: one per line, surrounding space
/// and a `#` comment ignored; a line with no address is OpenTofu's error.
fn read_address_files(files: &[std::path::PathBuf]) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for file in files {
        let text = std::fs::read_to_string(file)
            .map_err(|e| anyhow::anyhow!("open {}: {e}", file.display()))?;
        let text = text.strip_prefix('\u{feff}').unwrap_or(&text);
        let before = out.len();
        for (n, line) in text.lines().enumerate() {
            let address = strip_comment(line).trim();
            if !address.is_empty() {
                out.push(address.to_string());
            } else if !line.trim_start().starts_with('#') {
                bail!(
                    "Variable name required\n  on {} line {}:\nMust begin with a variable name.",
                    file.display(),
                    n + 1
                );
            }
        }
        // An empty -target-file would otherwise select everything (a whole destroy).
        if out.len() == before {
            bail!("{} names no address", file.display());
        }
    }
    Ok(out)
}

/// `line` up to a `#` outside a quoted instance key (`a["#1"]` keeps its `#`).
fn strip_comment(line: &str) -> &str {
    let (mut quoted, mut escaped) = (false, false);
    for (i, c) in line.char_indices() {
        match c {
            _ if escaped => escaped = false,
            '\\' if quoted => escaped = true,
            '"' => quoted = !quoted,
            '#' if !quoted => return &line[..i],
            _ => {}
        }
    }
    line
}

#[derive(Subcommand)]
enum Commands {
    /// Initialize project: download providers, create state database
    Init {
        /// Select the newest provider and module versions allowed by the configuration, ignoring
        /// the versions recorded in .terraform.lock.hcl and modules.lock.json, and fetch git
        /// refs again (`-upgrade` also works)
        #[arg(long)]
        upgrade: bool,

        /// Install providers only from this directory, never a registry (repeatable; the
        /// unpacked or packed layout of a filesystem mirror), as OpenTofu's `-plugin-dir`
        #[arg(long = "plugin-dir", value_name = "PATH")]
        plugin_dir: Vec<std::path::PathBuf>,

        /// Backend settings (a file or KEY=VALUE), merged into the backend block to read the
        /// existing Terraform state; oxid keeps its own state in its database
        #[arg(long = "backend-config", value_name = "PATH_OR_KEY=VALUE")]
        backend_config: Vec<String>,

        /// `-backend=false`: install modules and providers only; open no state database and
        /// import nothing (a preflight, with `oxid validate`)
        #[arg(long, value_name = "BOOL", num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
        backend: Option<bool>,

        /// Accepted for compatibility, no effect (modules are always installed)
        #[arg(long, value_name = "BOOL", num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
        get: Option<bool>,

        /// With -adopt-lineage: take the backend's lineage even when its state is not what
        /// `oxid state export` writes now (compare `tofu state pull` with `oxid state list`
        /// first). For a human only
        #[arg(long)]
        force: bool,

        /// Accepted for compatibility, no effect
        #[arg(long)]
        reconfigure: bool,

        /// Accepted for compatibility, no effect
        #[arg(long)]
        migrate_state: bool,

        /// Accepted for compatibility, no effect
        #[arg(long)]
        force_copy: bool,

        /// `readonly`: fail rather than add, change or remove any entry of
        /// .terraform.lock.hcl, and install what it records
        #[arg(long, value_name = "MODE", value_parser = ["readonly"])]
        lockfile: Option<String>,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// Show execution plan (resource-level create/update/delete)
    Plan {
        /// Plan only specific resource address(es)
        #[arg(short, long)]
        target: Vec<String>,

        /// Print the plan as one JSON document (as `oxid show --json`)
        #[arg(long, conflicts_with = "ui_json")]
        json: bool,

        /// `-json`: stream OpenTofu's machine-readable UI, one JSON message per line
        #[arg(long = "ui-json", hide = true)]
        ui_json: bool,

        /// Refresh state from cloud providers before planning (default: true)
        #[arg(long, value_name = "BOOL", default_value = "true", num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
        refresh: bool,

        /// Generate a destroy plan (mark all resources for deletion)
        #[arg(long)]
        destroy: bool,

        /// Save the plan to a file, to inspect with `oxid show` and apply with
        /// `oxid apply <file>`. The file holds sensitive values in plain text (owner-only, 0600).
        #[arg(long = "out")]
        out_file: Option<String>,

        /// Exit status 0: no changes, 1: error, 2: changes (resources or outputs)
        #[arg(long)]
        detailed_exitcode: bool,

        #[command(flatten)]
        mode: PlanModeArgs,
    },

    /// Show a saved plan file (from `oxid plan -out=<file>`), or with `-json` and no file the
    /// state, as `tofu show -json`
    Show {
        /// Path to saved plan file
        plan_file: Option<String>,

        /// Output as JSON (machine-parseable)
        #[arg(long, alias = "ui-json")]
        json: bool,
    },

    /// Apply infrastructure changes with resource-level parallelism
    Apply {
        /// A plan saved by `oxid plan -out`: applied as it is, without a new plan or a prompt
        plan_file: Option<String>,

        /// Apply only specific resource address(es)
        #[arg(short, long)]
        target: Vec<String>,

        /// Skip confirmation prompt
        #[arg(long)]
        auto_approve: bool,

        /// Stream OpenTofu's machine-readable UI, one JSON message per line (`-json`; needs
        /// `-auto-approve` or a plan file)
        #[arg(long, alias = "ui-json")]
        json: bool,

        /// Refresh state from cloud providers before planning (default: true; a plan file is
        /// applied as saved)
        #[arg(long, value_name = "BOOL", default_value = "true", num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
        refresh: bool,

        /// With -take-over: take the workspace over even when the Terraform state it mirrors
        /// was written since the last sync (or cannot be read)
        #[arg(long)]
        force: bool,

        /// With -take-over: the backend settings `oxid init -backend-config` was given (a file
        /// or KEY=VALUE, repeatable), to read the live Terraform state
        #[arg(long = "backend-config", value_name = "PATH_OR_KEY=VALUE")]
        backend_config: Vec<String>,

        #[command(flatten)]
        mode: PlanModeArgs,
    },

    /// Destroy infrastructure in reverse dependency order
    Destroy {
        /// Destroy only specific resource address(es)
        #[arg(short, long)]
        target: Vec<String>,

        /// Skip confirmation prompt
        #[arg(long)]
        auto_approve: bool,

        /// Refresh what is destroyed from the providers first (default: true)
        #[arg(long, value_name = "BOOL", default_value = "true", num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
        refresh: bool,

        /// Succeed even when `lifecycle { destroy = false }` left objects in place (forgotten)
        #[arg(long)]
        suppress_forget_errors: bool,

        /// Stream OpenTofu's machine-readable UI, one JSON message per line (`-json`; needs
        /// `-auto-approve`)
        #[arg(long, alias = "ui-json")]
        json: bool,

        #[command(flatten)]
        mode: PlanModeArgs,
    },

    /// Update state and root outputs to match the remote objects, changing no infrastructure
    /// (`apply -refresh-only -auto-approve`)
    Refresh {
        /// Refresh only specific resource address(es) and what they depend on
        #[arg(short, long)]
        target: Vec<String>,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// Mark a resource instance as tainted, so the next plan replaces it
    Taint {
        /// Resource instance address (e.g. aws_instance.web, module.a.aws_instance.b[0])
        address: String,

        /// Succeed, with a warning, when the instance is not in state
        #[arg(long)]
        allow_missing: bool,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// Remove the tainted mark of a resource instance
    Untaint {
        /// Resource instance address
        address: String,

        /// Succeed, with a warning, when the instance is not in state
        #[arg(long)]
        allow_missing: bool,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// Sync state from a Terraform backend, a tfstate file or standard input (read-only mirror)
    Sync {
        /// Path to a local .tfstate file, `-` for standard input (overrides the backend)
        #[arg(long)]
        state_file: Option<String>,

        /// As --state-file: a .tfstate file, or `-` for standard input
        #[arg(value_name = "FILE", conflicts_with = "state_file")]
        file: Option<String>,

        /// Without a file: the backend settings `oxid init -backend-config` was given (a file
        /// or KEY=VALUE, repeatable), merged into the backend block to read it
        #[arg(long = "backend-config", value_name = "PATH_OR_KEY=VALUE")]
        backend_config: Vec<String>,

        /// While a workspace is handed back (`oxid migration handback`): mirror a source
        /// Terraform wrote on top of oxid's export although objects in it differ from oxid's
        #[arg(long)]
        accept_source: bool,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// Manage state
    State {
        #[command(subcommand)]
        command: StateCommands,
    },

    /// Import existing infrastructure: `oxid import ADDRESS ID` (as OpenTofu), or a subcommand
    #[command(args_conflicts_with_subcommands = true, arg_required_else_help = true)]
    Import {
        #[command(subcommand)]
        command: Option<ImportCommands>,

        /// Resource address (e.g. aws_instance.web), as `oxid import resource`
        #[arg(requires = "id")]
        address: Option<String>,

        /// Provider resource ID
        id: Option<String>,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// Run a SQL query against the state database
    Query {
        /// SQL query to execute (SELECT only)
        #[arg(required_unless_present = "schema")]
        sql: Option<String>,

        /// Output format: table, json, csv
        #[arg(short, long, default_value = "table")]
        format: String,

        /// List the tables a query can read and their columns instead (JSON with --format json).
        /// The `runs` columns about who started a run (actor, agent, CI, reason, ...) are
        /// attribution, not authentication: whoever starts oxid can set them
        #[arg(long, conflicts_with = "sql")]
        schema: bool,
    },

    /// Manage workspaces
    Workspace {
        #[command(subcommand)]
        command: WorkspaceCommands,
    },

    /// Show dependency graph as DOT
    Graph {
        /// Graph type: resource or module
        #[arg(short = 'T', long, default_value = "resource")]
        graph_type: String,
    },

    /// List providers and their versions
    Providers {
        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// Detect drift between state and real infrastructure
    ///
    /// Exit status: 0 no drift, 1 error, 2 drift found.
    Drift {
        /// Skip provider refresh (only compare config vs state addresses)
        #[arg(long)]
        no_refresh: bool,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// Show output values from state
    Output {
        /// Show a specific output by name
        name: Option<String>,

        /// Output as JSON (Terraform-compatible format)
        #[arg(long, alias = "ui-json")]
        json: bool,

        /// Print one string, number or bool output as is (no quotes), for scripts
        #[arg(long, requires = "name", conflicts_with = "json")]
        raw: bool,
    },

    /// Validate configuration without running anything
    Validate {
        /// Print the result as JSON, in the format of `tofu validate -json`
        #[arg(long, alias = "ui-json")]
        json: bool,

        /// Accepted for compatibility, no effect (oxid has no `test`)
        #[arg(long)]
        no_tests: bool,
    },

    /// Show the oxid version, the platform and the provider versions in .terraform.lock.hcl
    Version {
        /// Print it as JSON, in the format of `tofu version -json`
        #[arg(long, alias = "ui-json")]
        json: bool,
    },

    /// Assess blast radius of a resource change
    BlastRadius {
        /// Resource address (e.g. aws_vpc.main). Omit when using --plan.
        resource: Option<String>,

        /// Auto-detect changed resources from a plan and show blast radius for each
        #[arg(long)]
        plan: bool,

        /// Only show resources that exist in state (deployed)
        #[arg(long)]
        state: bool,

        /// Show upstream dependencies instead of downstream dependents
        #[arg(long, alias = "why")]
        reverse: bool,
    },

    /// Show change history for a resource
    History {
        /// Resource address (e.g. aws_vpc.main)
        address: String,

        /// Maximum number of history entries to show
        #[arg(short = 'n', long, default_value = "20")]
        limit: usize,

        /// Output as JSON
        #[arg(long, alias = "ui-json")]
        json: bool,
    },

    /// Watch Terraform/OpenTofu JSON output and emit structured logs
    /// Usage: terraform apply -json | oxid watch --log-file ./oxid.log
    Watch,

    /// Move a workspace from Terraform or OpenTofu to oxid, and back (a workspace migration;
    /// a schema migration of oxid's database is `oxid state migrate`)
    Migration {
        #[command(subcommand)]
        command: cmd::migration::MigrationCommands,
    },
}

#[derive(Subcommand)]
enum StateCommands {
    /// List the resource addresses in state, one per line
    List {
        /// Only these addresses, and what is inside them (`module.a`, `aws_instance.web` and
        /// its instances), as `tofu state list ADDRESS...`
        addresses: Vec<String>,

        /// Filter by resource type (`aws_vpc` or `type=aws_vpc`), `status=` or `module=`;
        /// comma-separated filters must all match
        #[arg(long)]
        filter: Option<String>,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// Show details for a specific resource
    Show {
        /// Resource address (e.g. aws_instance.web)
        address: String,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// Remove a resource, or every resource in a module instance, from state without destroying it
    Rm {
        /// Resource address, or module instance (`module.a`, `module.a[0]`), to remove
        address: String,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// Move a resource, or every resource in a module instance, to a new address in state
    Mv {
        /// Source resource address, or module instance
        source: String,
        /// Destination resource address, or module instance
        destination: String,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// Release a lock left behind by a crashed run (use `__workspace__` for the workspace lock),
    /// or with `--run <id>` every lock of that run (marking it crashed if still running)
    Unlock {
        /// Locked resource address
        #[arg(required_unless_present = "run", conflicts_with = "run")]
        address: Option<String>,

        /// Release all the locks of this run (an id from `runs`)
        #[arg(long)]
        run: Option<String>,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// Save the objects a failed run could not, from its `.oxid/errored-<run_id>.json`
    Recover {
        /// The errored-objects file
        file: String,
    },

    /// Write the workspace's state as a Terraform state file (format version 4), to stdout or
    /// `-out FILE` (owner-only, 0600), for Terraform or OpenTofu to take over. It holds
    /// sensitive values in plain text, as Terraform state does (`state pull`: to stdout), unless
    /// the configuration's `encryption` block (or TF_ENCRYPTION) has a `state` method: then it
    /// is encrypted as OpenTofu writes it (pbkdf2 and aes_gcm). Its lineage is the imported
    /// state's and its serial above it, so `tofu state push` takes it without `-force`; so it is
    /// refused when that Terraform state was written after oxid last read it (`-force`). An
    /// encrypted export is not read by `tofu state push`: use
    /// `oxid state export -unencrypted | tofu state push -`, which writes nothing to disk
    #[command(visible_alias = "pull")]
    Export {
        /// Write it to this file instead of stdout
        #[arg(long = "out")]
        out_file: Option<String>,
        /// Write it in plain text even when the configuration encrypts state
        #[arg(long)]
        unencrypted: bool,
        /// Export even when the Terraform state it was imported or synced from was written
        /// since (or cannot be read): pushing it then overwrites those changes
        #[arg(long)]
        force: bool,
        /// The backend settings `oxid init -backend-config` was given (a file or KEY=VALUE,
        /// repeatable), to read the live Terraform state the export is checked against
        #[arg(long = "backend-config", value_name = "PATH_OR_KEY=VALUE")]
        backend_config: Vec<String>,
    },

    /// Encryption at rest of this workspace's state (see docs/encryption.md)
    Encryption {
        #[command(subcommand)]
        command: EncryptionCommands,
    },

    /// Operations started but never saved (oxid killed mid-apply): see `oxid plan`
    Pending {
        #[command(subcommand)]
        command: PendingCommands,
    },

    /// PostgreSQL: create the read-only role `oxid query` runs as (oxid_query_<database>_<schema>)
    SetupQueryRole,

    /// PostgreSQL: enforce writes in the database. Makes a NOLOGIN owner role own oxid's tables
    /// and write functions and a writers group that may only call those functions; run once,
    /// as the login that owns the tables (with CREATEROLE)
    SetupRoles {
        /// Revoke CREATE on a `public` schema from PUBLIC without asking (on PostgreSQL 14 and
        /// older that affects other applications in the database)
        #[arg(long)]
        auto_approve: bool,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// PostgreSQL: let a role write state within a scope (repeat for more scopes). Creates
    /// the role (with a login and OXID_WRITER_PASSWORD's password with -login) unless
    /// -existing
    GrantWriter {
        /// The writer role (a login per pipeline, team or person)
        role: String,

        /// Workspaces it may write (required): a name or a glob, `*` matching any text
        /// (`-workspace '*'` for every workspace)
        #[arg(long)]
        workspace: Option<String>,

        /// Module it may write, and the modules inside it (`module.team_a`); `""` for the
        /// root module only. Default: any
        #[arg(long)]
        module: Option<String>,

        /// Resource types it may write: a type or a glob (`aws_iam_*`). Default: any
        #[arg(long = "type")]
        type_glob: Option<String>,

        /// It may pin and unpin the workspace (needs a whole-workspace scope)
        #[arg(long)]
        pin: bool,

        /// A plan login: it reads state and records `plan -out` runs, and the database refuses
        /// its apply, import, `state rm` and locks (only with -workspace)
        #[arg(long)]
        plan_only: bool,

        /// Give the role a login, with the password in OXID_WRITER_PASSWORD
        #[arg(long)]
        login: bool,

        /// The role exists already: give it the scope anyway
        #[arg(long)]
        existing: bool,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// PostgreSQL: remove a writer role's scopes (one with -scope), and its writer membership
    /// when none is left. The role itself stays
    RevokeWriter {
        /// The writer role
        role: String,

        /// Only this scope (an id from `oxid state writers`)
        #[arg(long)]
        scope: Option<i64>,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// PostgreSQL: who may write this state: each writer role's scopes, and every login that
    /// bypasses them
    Writers {
        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// Use another provider for every resource that uses FROM (`[<host>/]<namespace>/<type>`),
    /// as `tofu state replace-provider`. The configuration's required_providers must name TO.
    ReplaceProvider {
        /// The provider the resources use now (e.g. hashicorp/aws)
        from: String,
        /// The provider they use afterwards (e.g. registry.example.com/acme/aws)
        to: String,

        /// Skip the confirmation prompt
        #[arg(long)]
        auto_approve: bool,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// Apply the state database's pending schema migrations and print each version (every
    /// other command applies them on first use too). A schema migration of oxid's database;
    /// moving a workspace from Terraform or OpenTofu to oxid is `oxid migration`
    Migrate {
        /// Only list the pending migrations; change nothing. On PostgreSQL, opening the
        /// database still creates an empty OXID_DATABASE_SCHEMA that does not exist yet
        #[arg(long)]
        dry_run: bool,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
enum PendingCommands {
    /// Forget the pending operations of an address (the object does not exist, or was
    /// imported), so it can be created again. The objects journaled there (a deposed or
    /// replaced old object, which still exists and no row tracks) are kept, unless -all
    Clear {
        /// Resource address
        address: String,

        /// Also forget the objects journaled there: they are no longer destroyed or tracked
        #[arg(long)]
        all: bool,
    },

    /// Show unfinished provider operations, their runs and locks (reads only)
    Inspect(cmd::pending::InspectArgs),

    /// Read an unfinished operation's object back and record what is true
    Reconcile(cmd::pending::ReconcileArgs),
}

#[derive(Subcommand)]
enum EncryptionCommands {
    /// Encrypt the workspace's state with the configured key (OXID_STATE_PASSPHRASE or the
    /// `encryption` block), in batches; resumes an interrupted run. Backups taken before keep
    /// their plain text
    Enable {
        /// `sensitive` (default) or `full`; must match OXID_STATE_ENCRYPTION_MODE
        #[arg(long)]
        mode: Option<String>,
        /// Seal plain values found in an encrypted workspace (written outside oxid) as they
        /// are, recorded in its key row; refused in agent mode
        #[arg(long)]
        accept_plain: bool,
        /// Skip the confirmation prompt
        #[arg(long)]
        auto_approve: bool,
    },
    /// Mode, key provider, key id, rows not yet encrypted, and whether 0.10's
    /// OXID_STATE_ENCRYPTION_KEY is still needed
    Status {
        #[arg(long)]
        json: bool,
    },
    /// Re-wrap the workspace's data key with a new key (old one in OXID_STATE_OLD_PASSPHRASE or
    /// OXID_STATE_OLD_ENCRYPTION); no value changes
    RotateKey,
    /// A new data key under a new key, every value encrypted again (someone with the key left,
    /// a suspected leak); resumes an interrupted run
    Rekey {
        /// Drop (null) each value no key opens, listing its row, instead of stopping at it
        #[arg(long)]
        drop_unreadable: bool,
        /// Skip the confirmation prompt
        #[arg(long)]
        auto_approve: bool,
    },
    /// Decrypt everything and stop encrypting. With -lost-key: the key is gone, so drop every
    /// value no key opens (each address is listed) instead
    Disable {
        #[arg(long)]
        lost_key: bool,
        /// Skip the confirmation prompt
        #[arg(long)]
        auto_approve: bool,
    },
}

#[derive(Subcommand)]
enum ImportCommands {
    /// Import from a .tfstate file (local path, `-` for standard input, or auto-detect remote
    /// backend)
    Tfstate {
        /// Path to .tfstate file, or `-` to read it from standard input (`tofu state pull |
        /// oxid import tfstate -`); omit to auto-detect the backend from .tf files
        path: Option<String>,

        /// With no path: backend settings merged into the configuration's backend block to
        /// read it (a partial configuration), as `init -backend-config`
        #[arg(long = "backend-config", value_name = "PATH_OR_KEY=VALUE")]
        backend_config: Vec<String>,

        /// Import into a workspace oxid wrote to since its last import (refused otherwise):
        /// the import only adds rows, so objects oxid destroyed since come back and outputs
        /// revert. For a human only (refused in agent mode)
        #[arg(long)]
        force: bool,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },

    /// Import a single resource by provider ID
    Resource {
        /// Resource address (e.g. aws_instance.web)
        address: String,
        /// Provider resource ID
        id: String,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },
}

#[derive(Subcommand)]
enum WorkspaceCommands {
    /// List all workspaces
    List {
        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },
    /// Create a new workspace
    New {
        /// Workspace name
        name: String,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },
    /// Select a workspace
    Select {
        /// Workspace name
        name: String,

        /// Create the workspace if it does not exist
        #[arg(long, value_name = "BOOL", default_value = "false", num_args = 0..=1, require_equals = true, default_missing_value = "true", action = clap::ArgAction::Set)]
        or_create: bool,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },
    /// Print the name of the selected workspace
    Show {
        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },
    /// Delete a workspace
    Delete {
        /// Workspace name
        name: String,

        /// Delete it even if it still tracks resources (they are forgotten, not destroyed)
        #[arg(long)]
        force: bool,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },
    /// Pin the selected workspace to a commit: plans and applies then need a configuration
    /// whose git commit contains it
    Pin {
        /// A commit or ref of the configuration's git repository
        reference: String,

        /// Move the pin to each commit an apply wholly applies (applies then run one at a time)
        #[arg(long)]
        advance: bool,

        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },
    /// Remove the selected workspace's pin
    Unpin {
        /// Print the result as one JSON document on stdout (`-json` too); other output goes
        /// to stderr
        #[arg(long)]
        json: bool,
    },
}

const DEFAULT_WORKSPACE: &str = "default";

/// Whether log lines, provider lines oxid forwards too, are colored: never with `-no-color`;
/// otherwise as the `colored` crate decides for the rest of the output (`CLICOLOR_FORCE` set
/// and not `0` colors, then `NO_COLOR` set does not, then `CLICOLOR=0` does not), but by
/// whether standard error, where log lines go, is a terminal.
fn log_colors(no_color: bool) -> bool {
    use std::io::IsTerminal;
    let set = |k: &str| std::env::var(k).ok().map(|v| v != "0");
    if no_color {
        return false;
    }
    if set("CLICOLOR_FORCE") == Some(true) {
        return true;
    }
    if set("NO_COLOR").is_some() {
        return false;
    }
    set("CLICOLOR").unwrap_or(true) && std::io::stderr().is_terminal()
}

/// `-var` and `-var-file` in command-line order: as in Terraform, a later one overrides an earlier.
fn cli_vars_in_order(matches: &clap::ArgMatches) -> Vec<crate::hcl::CliVar> {
    // Global args land on the subcommand's matches.
    let m = matches.subcommand().map_or(matches, |(_, sub)| sub);
    let mut out: Vec<(usize, crate::hcl::CliVar)> = Vec::new();
    if let (Some(idx), Some(vals)) = (m.indices_of("var"), m.get_many::<String>("var")) {
        out.extend(
            idx.zip(vals)
                .map(|(i, v)| (i, crate::hcl::CliVar::Var(v.clone()))),
        );
    }
    if let (Some(idx), Some(vals)) = (
        m.indices_of("var_file"),
        m.get_many::<std::path::PathBuf>("var_file"),
    ) {
        out.extend(
            idx.zip(vals)
                .map(|(i, f)| (i, crate::hcl::CliVar::File(f.clone()))),
        );
    }
    out.sort_by_key(|(i, _)| *i);
    out.into_iter().map(|(_, v)| v).collect()
}

fn parse_lock_timeout(s: &str) -> std::result::Result<std::time::Duration, String> {
    state::lock::parse_duration(s).map_err(|e| e.to_string())
}

/// Clap suggests hidden commands on a typo (`oxid migrate`: `migration`): drop those, so a
/// typo reads as before they were added, `unrecognized subcommand` and the usage.
fn hide_hidden_suggestions(
    command: &clap::Command,
    args: &[std::ffi::OsString],
    e: &mut clap::Error,
) {
    use clap::error::{ContextKind, ContextValue};
    if e.kind() != clap::error::ErrorKind::InvalidSubcommand {
        return;
    }
    let mut current = command;
    for word in args.iter().skip(1) {
        if let Some(sub) = current.find_subcommand(word) {
            current = sub;
        }
    }
    let Some(ContextValue::Strings(names)) = e.get(ContextKind::SuggestedSubcommand) else {
        return;
    };
    let shown: Vec<String> = (names.iter())
        .filter(|n| current.find_subcommand(n).is_none_or(|s| !s.is_hide_set()))
        .cloned()
        .collect();
    if !shown.is_empty() {
        e.insert(
            ContextKind::SuggestedSubcommand,
            ContextValue::Strings(shown),
        );
        return;
    }
    e.remove(ContextKind::SuggestedSubcommand);
    // An empty tip list still renders a blank line.
    if matches!(e.get(ContextKind::Suggested), Some(ContextValue::StyledStrs(t)) if t.is_empty()) {
        e.remove(ContextKind::Suggested);
    }
}

/// Exit status 2 means "changes present" under `-detailed-exitcode`: usage errors exit 1, as
/// in OpenTofu (help and version still exit 0).
fn usage_error(e: clap::Error) -> ! {
    if !e.use_stderr() {
        e.exit()
    }
    let _ = e.print();
    telemetry::exit(1)
}

/// Terraform spells long flags with one dash (`-refresh=false`); clap wants two, and would read
/// `-target=x` as `-t` with the value `arget=x`. A one-dash word naming any long flag of the
/// CLI gets a second dash; any other one-dash word longer than one letter (`-chdir=x` after
/// the command, `-foo`) is refused rather than read as short flags. Arguments after `--` are
/// left as they are.
fn tf_style_args(
    command: &clap::Command,
    args: Vec<std::ffi::OsString>,
) -> std::result::Result<Vec<std::ffi::OsString>, String> {
    fn long_names(c: &clap::Command, out: &mut std::collections::HashSet<String>) {
        for a in c.get_arguments() {
            out.extend(a.get_long().map(str::to_string));
            out.extend(
                a.get_all_aliases()
                    .into_iter()
                    .flatten()
                    .map(str::to_string),
            );
        }
        for sub in c.get_subcommands().filter(|s| !s.is_hide_set()) {
            long_names(sub, out);
        }
    }
    let mut known = std::collections::HashSet::new();
    long_names(command, &mut known);
    let has_long = |c: &clap::Command, name: &str| {
        c.get_arguments().any(|a| {
            a.get_long() == Some(name) || a.get_all_aliases().is_some_and(|v| v.contains(&name))
        })
    };
    let mut after_dashes = false;
    // The (sub)command the words so far name, for `-json`.
    let mut current = command;
    args.into_iter()
        .enumerate()
        .map(|(i, a)| {
            after_dashes |= a == "--";
            let s = a.to_string_lossy();
            // OpenTofu's local-backend options: refused, as ignoring them would write state
            // somewhere the user did not ask for.
            let bare = s
                .trim_start_matches('-')
                .split('=')
                .next()
                .unwrap_or_default();
            if i > 0
                && !after_dashes
                && s.starts_with('-')
                && matches!(bare, "state" | "state-out" | "backup")
                // oxid's own flags of that name (`blast-radius --state`) stay.
                && !has_long(current, bare)
            {
                return Err(format!(
                    "oxid keeps state in its database (`-w`, `OXID_DATABASE_URL`); `-{bare}` is \
                     not supported"
                ));
            }
            let Some(name) = s.strip_prefix('-').filter(|r| !r.starts_with('-')) else {
                if let Some(sub) = (i > 0 && !after_dashes)
                    .then(|| current.find_subcommand(s.as_ref()))
                    .flatten()
                {
                    current = sub;
                }
                return Ok(a);
            };
            let name = name.split('=').next().unwrap_or_default();
            match () {
                _ if i == 0 || after_dashes || name.chars().count() <= 1 => Ok(a),
                // Terraform's `-json` (the streaming UI on plan, apply and destroy) and oxid's
                // `--json` (`plan --json`: the plan document) differ.
                _ if s == "-json" && has_long(current, "ui-json") => Ok("--ui-json".into()),
                _ if s == "-json" && has_long(current, "json") => Ok("--json".into()),
                _ if s == "-json" => Err("flag provided but not defined: -json".to_string()),
                // A hidden command's flags count only on that command: they change no other
                // command's errors.
                _ if known.contains(name) || has_long(current, name) => Ok(format!("-{s}").into()),
                _ => Err(format!("flag provided but not defined: -{name}")),
            }
        })
        .collect()
}

/// OpenTofu's `TF_CLI_ARGS` and `TF_CLI_ARGS_<command>` (`TF_CLI_ARGS_state_list`): shell
/// words inserted right after the command's name, those of the command's own variable first,
/// before the arguments given on the command line.
fn with_env_args(
    command: &clap::Command,
    mut args: Vec<std::ffi::OsString>,
) -> std::result::Result<Vec<std::ffi::OsString>, String> {
    // The command: the first argument naming one, past the global options and their values.
    let takes_value = |word: &str| {
        command.get_arguments().any(|a| {
            let named = match word.strip_prefix("--").or_else(|| word.strip_prefix('-')) {
                Some(n) if n.chars().count() == 1 => a.get_short() == n.chars().next(),
                Some(n) => a.get_long() == Some(n),
                None => false,
            };
            named && a.get_action().takes_values() && !a.is_require_equals_set()
        })
    };
    let mut i = 1;
    let (mut at, sub) = loop {
        let Some(word) = args.get(i).map(|a| a.to_string_lossy().into_owned()) else {
            return Ok(args);
        };
        if let Some(sub) = command.find_subcommand(&word) {
            break (i, sub);
        }
        i += if takes_value(&word) { 2 } else { 1 };
    };
    let mut name = args[at].to_string_lossy().replace('-', "_");
    if let Some(nested) = args.get(at + 1).map(|a| a.to_string_lossy().into_owned()) {
        if sub.find_subcommand(&nested).is_some() {
            name = format!("{name}_{}", nested.replace('-', "_"));
            at += 1;
        }
    }
    for var in ["TF_CLI_ARGS".to_string(), format!("TF_CLI_ARGS_{name}")] {
        let Ok(value) = std::env::var(&var) else {
            continue;
        };
        let words =
            shlex::split(&value).ok_or_else(|| format!("{var} is not valid shell words"))?;
        args.splice(at + 1..at + 1, words.into_iter().map(Into::into));
    }
    Ok(args)
}

#[tokio::main]
async fn main() -> Result<()> {
    quiet_broken_stdout();
    // Before any signal handler: whether `nohup` left SIGHUP ignored.
    state::lock::hangup_ignored();

    // As OpenTofu: a flag given again (`TF_CLI_ARGS` and the command line) takes the last
    // value, and a boolean flag also takes `=true` or `=false` (`-destroy=${DESTROY}`).
    fn tofu_flags(c: clap::Command) -> clap::Command {
        let subs: Vec<String> = c.get_subcommands().map(|s| s.get_name().into()).collect();
        let c = c
            .args_override_self(true)
            .mut_args(|a| match a.get_action() {
                clap::ArgAction::SetTrue if a.get_long().is_some() => a
                    .action(clap::ArgAction::Set)
                    .value_parser(clap::value_parser!(bool))
                    .num_args(0..=1)
                    .require_equals(true)
                    .default_missing_value("true")
                    .default_value("false")
                    .hide_default_value(true)
                    .hide_possible_values(true)
                    .value_name("BOOL"),
                _ => a,
            });
        (subs.iter()).fold(c, |c, s| c.mut_subcommand(s, tofu_flags))
    }
    let mut command = tofu_flags(<Cli as clap::CommandFactory>::command());
    command.build();
    let mut args: Vec<std::ffi::OsString> = std::env::args_os().collect();
    // As `tofu -version`: the `version` command, among the global flags before any command.
    let flags = (args.iter().skip(1))
        .take_while(|a| a.to_string_lossy().starts_with('-'))
        .count();
    if let Some(v) = (args[1..=flags].iter_mut()).find(|a| *a == "-version" || *a == "--version") {
        *v = "version".into();
    }
    let given = args.clone();
    let args = with_env_args(&command, args)
        .and_then(|args| tf_style_args(&command, args))
        .unwrap_or_else(|e| {
            report_usage_error(&command, &given, &e);
            eprintln!("Error: {e}\n\nFor more help, run: oxid --help");
            telemetry::exit(1)
        });
    // A usage error (not `--help`) as `-json` asks for it too, then clap's text.
    let usage = |mut e: clap::Error| -> ! {
        hide_hidden_suggestions(&command, &args, &mut e);
        if e.use_stderr() {
            let message = e.render().to_string();
            report_usage_error(
                &command,
                &given,
                message.trim_start_matches("error: ").trim(),
            );
        }
        usage_error(e)
    };
    let matches = match command.clone().try_get_matches_from(args.clone()) {
        Ok(matches) => matches,
        Err(e) => usage(e),
    };
    let mut cli =
        <Cli as clap::FromArgMatches>::from_arg_matches(&matches).unwrap_or_else(|e| usage(e));
    if let Some(dir) = &cli.chdir {
        if let Err(e) = std::env::set_current_dir(dir) {
            let message = format!("Error handling -chdir option: chdir {}: {e}", dir.display());
            if json_document(&cli.command) {
                print_error_document(&state::error::Refused::error("usage", message.clone()));
            }
            eprintln!("{message}");
            telemetry::exit(1);
        }
    }
    // The `encryption` block that names the state's key is the root configuration's.
    state::keys::set_config_dir(Path::new(&cli.config));
    // The plan options of plan, apply, destroy and refresh, checked here (after -chdir, which
    // the address files are relative to), where unknown flags were refused.
    let plan_opts = match &cli.command {
        Commands::Plan {
            target,
            refresh,
            destroy,
            mode,
            ..
        } => mode.options(target, *refresh, *destroy),
        // `cmd_apply` refuses the other plan options with a saved plan; this one it cannot tell
        // from `-target`.
        Commands::Apply {
            plan_file: Some(_),
            mode,
            ..
        } if !mode.target_file.is_empty() => Err(anyhow::anyhow!(
            "-target-file cannot be used with a saved plan: plan with -target-file and -out \
             instead."
        )),
        Commands::Apply {
            target,
            refresh,
            mode,
            ..
        } => mode.options(target, *refresh, false),
        Commands::Destroy {
            target,
            refresh,
            mode,
            ..
        } => mode.options(target, *refresh, true),
        Commands::Refresh { target, .. } => Ok(PlanOptions {
            refresh_only: true,
            targets: target.clone(),
            ..PlanOptions::default()
        }),
        _ => Ok(PlanOptions::default()),
    }
    .unwrap_or_else(|e| {
        if json_document(&cli.command) {
            print_error_document(&e);
        }
        eprintln!("Error: {e}\n\nFor more help, run: oxid --help");
        telemetry::exit(1)
    });
    if cli.no_color {
        colored::control::set_override(false);
    }
    // As OpenTofu: TF_INPUT set to false (Go's ParseBool spellings) turns input off, never on.
    if std::env::var("TF_INPUT")
        .is_ok_and(|v| matches!(v.as_str(), "0" | "f" | "F" | "false" | "FALSE" | "False"))
    {
        cli.input = false;
    }
    crate::hcl::set_cli_vars(cli_vars_in_order(&matches));
    revision::set_allow_stale(cli.allow_stale, cli.allow_stale_for.clone());
    provenance::allow_other_identity(cli.allow_other_identity);
    TAKE_OVER.store(
        take_over(&cli) && matches!(cli.command, Commands::Apply { .. }),
        std::sync::atomic::Ordering::Relaxed,
    );
    ADOPT_LINEAGE.store(cli.adopt_lineage, std::sync::atomic::Ordering::Relaxed);
    config::module_install::set_working_dir(&cli.working_dir);

    // Before the root span, which carries it.
    let captured = provenance::init(cli.reason.as_deref());
    telemetry::init(&telemetry::Options {
        verbose: cli.verbose,
        log_file: cli.log_file.clone(),
        // Log lines follow NO_COLOR, CLICOLOR and whether stderr is a terminal too.
        no_color: !log_colors(cli.no_color),
        otel: !matches!(cli.command, Commands::Watch),
    });
    for warning in &captured.warnings {
        tracing::warn!("{warning}");
    }

    executor::provider_functions::set_cache_dir(format!("{}/providers", cli.working_dir).into());
    let streaming = matches!(
        cli.command,
        Commands::Plan { ui_json: true, .. }
            | Commands::Apply { json: true, .. }
            | Commands::Destroy { json: true, .. }
    );
    if streaming {
        if let Err(e) = output::json_ui::start() {
            telemetry::shutdown();
            return Err(e);
        }
    }
    // The subcommand path (`state rm`, `import tfstate`); never an argument.
    let mut command = Vec::new();
    let mut m = &matches;
    while let Some((name, sub)) = m.subcommand() {
        command.push(name);
        m = sub;
    }
    let root = telemetry::root_span(&captured.provenance, &command.join(" "));
    // `--json` of design 0007, 5.12: stdout gets one document, everything else goes to stderr.
    let document = json_document(&cli.command);
    if document {
        cli_json::enable();
    }
    let text_to_stderr = match document.then(StdoutToStderr::new).transpose() {
        Ok(guard) => guard,
        Err(e) => {
            print_error_document(&e);
            telemetry::shutdown();
            return Err(e);
        }
    };
    // A panic prints no document (design 0004's panic hook comes with the 0.11 envelope).
    let result = async {
        refuse_human_only(&cli)?;
        // Every state-writing run records its root (design 0009, 5.2): found once, here.
        let writes = matches!(
            cli.command,
            Commands::Plan { .. }
                | Commands::Apply { .. }
                | Commands::Refresh { .. }
                | Commands::Destroy { .. }
                | Commands::Taint { .. }
                | Commands::Untaint { .. }
                | Commands::Import { .. }
                | Commands::Init { .. }
                | Commands::Sync { .. }
                | Commands::Migration { .. }
                | Commands::State {
                    command: StateCommands::Rm { .. }
                        | StateCommands::Mv { .. }
                        | StateCommands::Recover { .. }
                        | StateCommands::ReplaceProvider { .. }
                }
        );
        if writes {
            let dir = config_dir(Path::new(&cli.config));
            root_identity::set_current(root_identity::detect(dir).await);
        }
        let result = match cli.command {
            Commands::Init {
                upgrade,
                ref plugin_dir,
                ref backend_config,
                ref lockfile,
                force,
                backend,
                ..
            } => {
                let readonly = lockfile.is_some();
                if force && !cli.adopt_lineage {
                    bail!("-force is read by -adopt-lineage only");
                }
                let no_backend = backend == Some(false);
                cmd_init(
                    &cli,
                    upgrade,
                    plugin_dir,
                    backend_config,
                    readonly,
                    no_backend,
                )
                .await
            }
            Commands::Plan {
                json,
                ref out_file,
                detailed_exitcode,
                ..
            } => match cmd_plan(&cli, &plan_opts, json, out_file.as_deref())
                .await
                .inspect_err(|e| {
                    // `plan --json` (the plan document): an agent reads a refusal there too.
                    if json && refusal(e).is_some() {
                        print_error_document(e);
                    }
                }) {
                Ok(true) if detailed_exitcode => {
                    use std::io::Write;
                    match std::io::stdout().flush() {
                        Ok(()) => Err(ExitStatus(2).into()),
                        Err(e) => Err(e.into()),
                    }
                }
                r => r.map(|_| ()),
            },
            Commands::Show {
                ref plan_file,
                json,
            } => match plan_file {
                Some(plan_file) => cmd_show(&cli, plan_file, json).await,
                None if json => cmd_show_state(&cli).await,
                None => Err(anyhow::anyhow!(
                    "oxid show needs a plan file (from `oxid plan -out=FILE`); `oxid show -json` \
                     prints the state"
                )),
            },
            Commands::Apply {
                ref plan_file,
                auto_approve,
                ..
            } => cmd_apply(&cli, &plan_opts, auto_approve, plan_file.as_deref()).await,
            Commands::Destroy {
                auto_approve,
                suppress_forget_errors,
                ..
            } => cmd_destroy(&cli, &plan_opts, auto_approve, suppress_forget_errors).await,
            Commands::Refresh { .. } => cmd_apply(&cli, &plan_opts, true, None).await,
            Commands::Taint {
                ref address,
                allow_missing,
                ..
            } => cmd_taint(&cli, address, true, allow_missing).await,
            Commands::Untaint {
                ref address,
                allow_missing,
                ..
            } => cmd_taint(&cli, address, false, allow_missing).await,
            Commands::Sync {
                ref state_file,
                ref file,
                ref backend_config,
                ..
            } => {
                cmd_sync(
                    &cli,
                    state_file.as_deref().or(file.as_deref()),
                    backend_config,
                )
                .await
            }
            Commands::State { ref command } => cmd_state(&cli, command).await,
            Commands::Import {
                ref command,
                ref address,
                ref id,
                json,
            } => match (command, address, id) {
                (Some(command), _, _) => cmd_import(&cli, command).await,
                (None, Some(address), Some(id)) => {
                    let (address, id) = (address.clone(), id.clone());
                    cmd_import(&cli, &ImportCommands::Resource { address, id, json }).await
                }
                _ => unreachable!("clap requires a subcommand or ADDRESS and ID"),
            },
            Commands::Query {
                ref sql,
                ref format,
                schema,
            } => match sql {
                Some(sql) if !schema => cmd_query(&cli, sql, format).await,
                _ => cmd_query_schema(&cli, format).await,
            },
            Commands::Workspace { ref command } => cmd_workspace(&cli, command).await,
            Commands::Graph { ref graph_type } => cmd_graph(&cli, graph_type).await,
            Commands::Providers { .. } => cmd_providers(&cli).await,
            Commands::Drift { no_refresh, .. } => cmd_drift(&cli, !no_refresh).await,
            Commands::Output {
                ref name,
                json,
                raw,
            } => cmd_output(&cli, name.as_deref(), json, raw).await,
            Commands::Validate { json, .. } => cmd_validate(&cli, json),
            Commands::Version { json } => cmd_version(json),
            Commands::BlastRadius {
                ref resource,
                plan,
                state,
                reverse,
            } => cmd_blast_radius(&cli, resource.as_deref(), plan, state, reverse).await,
            Commands::History {
                ref address,
                limit,
                json,
            } => cmd_history(&cli, address, limit, json).await,
            Commands::Watch => cmd_watch().await,
            Commands::Migration { ref command } => cmd::migration::run(&cli, command).await,
        };
        // A failed or refused run, not an exit status: the code only, as on node spans.
        if result
            .as_ref()
            .is_err_and(|e| e.downcast_ref::<ExitStatus>().is_none())
        {
            tracing::Span::current().record("otel.status_code", "ERROR");
        }
        result
    }
    .instrument(root)
    .await;
    drop(text_to_stderr);
    if document {
        // Drift's exit status 2 is a result: its payload, not an error.
        let printed = match &result {
            Err(e) if e.downcast_ref::<ExitStatus>().is_none() => {
                serde_json::to_string(&cli_json::ErrorDocument::from_error(e)).ok()
            }
            _ => cli_json::take(),
        };
        if let Some(doc) = printed {
            println!("{doc}");
        }
    }
    // The root span has ended: flushed with everything else.
    if let Some(ExitStatus(code)) = result.as_ref().err().and_then(|e| e.downcast_ref()) {
        telemetry::exit(*code);
    }
    if let (Some(e), true) = (result.as_ref().err(), output::json_ui::enabled()) {
        // Reported as a diagnostic message; failed resources were reported already.
        output::json_ui::flush_warnings();
        if e.downcast_ref::<output::json_ui::Reported>().is_none() {
            output::json_ui::error(e);
        }
        if e.downcast_ref::<state::lock::Interrupted>().is_none() {
            provider::transport::kill_live_providers();
            telemetry::exit(1);
        }
    }
    if let Some(e) = result.as_ref().err() {
        if e.downcast_ref::<state::lock::Interrupted>().is_some() {
            provider::transport::kill_live_providers();
            finish_dropped_run(&cli.working_dir).await;
            let (taken, kept) = (
                LOCKS_TAKEN.load(std::sync::atomic::Ordering::SeqCst),
                LOCKS_NOT_RELEASED.load(std::sync::atomic::Ordering::SeqCst),
            );
            let said = match (taken, kept) {
                (false, _) => "Interrupted.",
                (true, true) => {
                    "Interrupted. Its state locks could not be released (see above): run \
                         `oxid state unlock --run <id>`, or other runs wait for them to expire."
                }
                (true, false) => "Interrupted. State locks were released.",
            };
            eprintln!("\n{}", said.yellow());
            telemetry::exit(130);
        }
    }
    // Providers still running (an error left them up) are killed now, not at exit: on Windows
    // tokio reads their stdout and stderr on blocking threads, which the runtime waits for as
    // `main` returns and which end only when the provider does (it hung there before).
    provider::transport::kill_live_providers();
    telemetry::shutdown();
    // The error Rust prints on return, masked as every other sink is.
    result.map_err(|e| anyhow::anyhow!(executor::eval::mask_run_secrets(&format!("{e:?}"))))
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

/// The exit status of a command that has already printed its outcome (2: changes under
/// `-detailed-exitcode`, or drift; 1: `validate -json` found errors). `main` exits with it once
/// the root span has ended, so the span is exported; it is never reported as an error.
#[derive(Debug)]
struct ExitStatus(i32);

impl std::fmt::Display for ExitStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "exit status {}", self.0)
    }
}

impl std::error::Error for ExitStatus {}

/// Whether the command was given design 0007's `--json` (5.12): its result, or its error, is
/// then one document on stdout. Not the `--json` that `plan`, `show`, `apply`, `destroy`,
/// `output`, `validate`, `version` and `history` had before, which keeps its own output.
fn json_document(command: &Commands) -> bool {
    match command {
        Commands::Init { json, .. }
        | Commands::Refresh { json, .. }
        | Commands::Taint { json, .. }
        | Commands::Untaint { json, .. }
        | Commands::Providers { json }
        | Commands::Sync { json, .. }
        | Commands::Drift { json, .. } => *json,
        Commands::Import { command, json, .. } => {
            *json
                || matches!(
                    command,
                    Some(
                        ImportCommands::Tfstate { json: true, .. }
                            | ImportCommands::Resource { json: true, .. }
                    )
                )
        }
        Commands::State {
            command:
                StateCommands::List { json, .. }
                | StateCommands::Show { json, .. }
                | StateCommands::Rm { json, .. }
                | StateCommands::Mv { json, .. }
                | StateCommands::Unlock { json, .. }
                | StateCommands::ReplaceProvider { json, .. }
                | StateCommands::Migrate { json, .. }
                | StateCommands::SetupRoles { json, .. }
                | StateCommands::GrantWriter { json, .. }
                | StateCommands::RevokeWriter { json, .. }
                | StateCommands::Writers { json },
        } => *json,
        Commands::Workspace {
            command:
                WorkspaceCommands::List { json }
                | WorkspaceCommands::Show { json }
                | WorkspaceCommands::New { json, .. }
                | WorkspaceCommands::Select { json, .. }
                | WorkspaceCommands::Delete { json, .. }
                | WorkspaceCommands::Pin { json, .. }
                | WorkspaceCommands::Unpin { json },
        } => *json,
        Commands::State {
            command:
                StateCommands::Pending {
                    command:
                        PendingCommands::Inspect(cmd::pending::InspectArgs { json, .. })
                        | PendingCommands::Reconcile(cmd::pending::ReconcileArgs { json, .. }),
                },
        } => *json,
        Commands::Migration { command } => command.json(),
        _ => false,
    }
}

/// The source of a state given as a file or on standard input: its lineage identifies it.
fn stdin_source(json: &str, label: &str) -> state::source::Source {
    let (lineage, serial) = state::source::lineage_serial(json);
    state::source::Source {
        label: label.to_string(),
        lineage,
        serial,
        ..Default::default()
    }
}

/// `e` as the error document, on stdout.
fn print_error_document(e: &anyhow::Error) {
    if let Ok(doc) = serde_json::to_string(&cli_json::ErrorDocument::from_error(e)) {
        println!("{doc}");
    }
}

/// A command line refused before it was parsed (`-state`, an unknown flag), with code `usage`,
/// as `-json` reports an error when the command line asks for it: a diagnostic in the UI
/// stream of `plan -json`, `apply -json` and `destroy -json`, or the error document of a
/// command with 5.12's `--json`. Otherwise nothing: the caller prints the error.
fn report_usage_error(command: &clap::Command, args: &[std::ffi::OsString], message: &str) {
    const STREAMS: [&str; 3] = ["plan", "apply", "destroy"];
    // `--json` that keeps its own output (`plan --json` is the plan document).
    const OWN_JSON: [&str; 8] = [
        "plan", "show", "apply", "destroy", "output", "validate", "version", "history",
    ];
    // shortcut: the words as typed, not those TF_CLI_ARGS adds (the expansion is what failed,
    // or ran before the refusal); read the expanded words if `-json` there needs it.
    let mut current = command;
    let mut path = Vec::new();
    let (mut ui_json, mut json) = (false, false);
    for word in args.iter().skip(1).map(|a| a.to_string_lossy()) {
        if word == "--" {
            break;
        }
        match word.as_ref() {
            "-json" | "-json=true" | "--ui-json" => ui_json = true,
            "--json" | "--json=true" => json = true,
            w => {
                if let Some(sub) = current.find_subcommand(w) {
                    current = sub;
                    path.push(sub.get_name().to_string());
                }
            }
        }
    }
    let Some(top) = path.first().map(String::as_str) else {
        return;
    };
    let e = state::error::Refused::error("usage", message);
    if STREAMS.contains(&top) && (ui_json || (json && top != "plan")) {
        if output::json_ui::start().is_ok() {
            output::json_ui::error(&e);
        }
    } else if (ui_json || json)
        && !OWN_JSON.contains(&top)
        && current
            .get_arguments()
            .any(|a| a.get_long() == Some("json"))
    {
        print_error_document(&e);
    }
}

/// `oxid show -json` without a plan file: the selected workspace's state in OpenTofu's
/// `show -json` format (an OpenTofu format: sensitive values as tofu shows them, marked).
async fn cmd_show_state(cli: &Cli) -> Result<()> {
    let backend = open_backend_read(&cli.working_dir).await?;
    backend.initialize_read().await?;
    let ws = selected_workspace(cli, &*backend).await?;
    let mut rows = backend
        .list_resources(&ws.id, &ResourceFilter::default())
        .await?;
    rows.sort_by_cached_key(|r| output::formatter::tofu_order(&r.address));
    let mut dependencies = match load_selected_workspace(cli) {
        Ok(w) => configured_dependencies(&w, &rows),
        Err(_) => Default::default(),
    };
    let mut resources = Vec::new();
    // Each provider's schema loaded once (it can be large), not once per resource.
    let mut schemas = std::collections::HashMap::new();
    for r in &rows {
        let source = row_provider_source(r);
        if !schemas.contains_key(&source) {
            schemas.insert(source.clone(), row_schemas(cli, r).await);
        }
        let marks = marks_by_schemas(r, schemas[&source].as_ref());
        if !marks.is_empty() {
            refuse_secret_output("`oxid show -json`")?;
        }
        let values: serde_json::Value = serde_json::from_str(&r.attributes_json)
            .with_context(|| format!("{}: stored attributes are not JSON", r.address))?;
        let mut object = output::formatter::resource_object(
            &r.address,
            &row_provider_instance(&r.provider_source),
            instance_key(&r.address),
            r.schema_version.unwrap_or(0).into(),
            r.status == state::models::status::TAINTED,
            Some(&values),
            &marks,
        );
        object.depends_on = dependencies.remove(&r.address).unwrap_or_default();
        resources.push(object);
    }
    let mut outputs = std::collections::BTreeMap::new();
    for o in backend.list_outputs(&ws.id, Some("")).await? {
        if let Some(e) = o.decrypt_error {
            bail!("{e}");
        }
        if o.sensitive {
            refuse_secret_output("`oxid show -json`")?;
        }
        let value: serde_json::Value = serde_json::from_str(&o.output_value)
            .unwrap_or_else(|_| serde_json::Value::String(o.output_value.clone()));
        let entry = serde_json::json!({
            "sensitive": o.sensitive,
            "type": state::models::cty_type(&value),
            "value": value,
        });
        outputs.insert(o.output_name, entry);
    }
    let values = cli_json::StateValues {
        outputs,
        root_module: output::formatter::state_root_module(resources),
    };
    let doc = cli_json::ShowState::new(Some(values));
    if agent::mode::agent_mode() {
        let config = load_selected_workspace(cli).ok();
        refuse_remote_sensitive(&*backend, &ws.id, config.as_ref(), "`oxid show -json`").await?;
    }
    println!("{}", serde_json::to_string(&doc)?);
    Ok(())
}

// ─── Agent mode: values read from another state (design 0009, 9.1) ───

/// Whether `ws` (or any module it calls) declares a `data "terraform_remote_state"`.
fn declares_remote_state(ws: &config::types::WorkspaceConfig) -> bool {
    let data = ws
        .data_sources
        .iter()
        .chain(ws.checks.iter().filter_map(|c| c.data.as_ref()));
    data.clone()
        .any(|d| d.resource_type == "terraform_remote_state")
        || (ws.modules.iter())
            .filter_map(|m| m.child.as_deref())
            .any(declares_remote_state)
}

// The provenance entry [`run_provenance`] writes for a run that read a
// `terraform_remote_state` (`executor::eval::read_remote_sensitive`).
use state::models::READ_REMOTE_SENSITIVE;

/// Whether agent mode refuses to print values for workspace `ws_id`
/// (`state::models::remote_values_refused`): `config` is the configuration (`None`: it does
/// not load, so it may declare one). Never outside agent mode.
async fn remote_values_refused(
    backend: &dyn StateBackend,
    ws_id: &str,
    config: Option<&config::types::WorkspaceConfig>,
) -> Result<bool> {
    if !agent::mode::agent_mode() {
        return Ok(false);
    }
    let reads = backend.remote_sensitive_reads(ws_id).await?;
    let declares = config.is_none_or(declares_remote_state);
    let current = executor::eval::read_remote_sensitive() == Some(true);
    Ok(state::models::remote_values_refused(
        reads, declares, current,
    ))
}

/// Refused (`sensitive_output`, naming `what`) when [`remote_values_refused`].
async fn refuse_remote_sensitive(
    backend: &dyn StateBackend,
    ws_id: &str,
    config: Option<&config::types::WorkspaceConfig>,
    what: &str,
) -> Result<()> {
    match remote_values_refused(backend, ws_id, config).await? {
        true => Err(remote_sensitive_refusal(what)),
        false => Ok(()),
    }
}

/// A plan that will read a `terraform_remote_state` only at apply (its settings depend on
/// what the apply makes, or it `depends_on` a changing resource) may read a sensitive output
/// then: it counts as having read one, recorded before the apply's run starts.
///
/// A whole plan (refresh on, no `-target` or `-exclude`, not a destroy) whose
/// `terraform_remote_state`s all have no instances (`count = 0`, an empty `for_each`, a module
/// with none) read none and deferred none: it read nothing sensitive (`false`), so the
/// workspace is not refused for good. Only `plan` and `apply` without a plan file decide it.
fn note_unread_remote(
    plan: &executor::engine::PlanSummary,
    workspace: &config::types::WorkspaceConfig,
    opts: &PlanOptions,
) {
    let remote =
        |c: &&executor::engine::PlannedChange| c.address.contains("data.terraform_remote_state.");
    let unread = (plan.changes.iter().filter(remote))
        .any(|c| (c.planned_state.as_ref()).is_none_or(executor::unknown::contains_unknown));
    if unread {
        executor::eval::note_remote_read(true);
    }
    let whole =
        opts.refresh && !opts.destroy && opts.targets.is_empty() && opts.excludes.is_empty();
    if whole
        && executor::eval::read_remote_sensitive().is_none()
        && declares_remote_state(workspace)
        && !plan.changes.iter().any(|c| remote(&c))
    {
        executor::eval::note_remote_read(false);
    }
}

/// The refusal of [`refuse_remote_sensitive`].
fn remote_sensitive_refusal(what: &str) -> anyhow::Error {
    state::error::Refused::error(
        "sensitive_output",
        format!(
            "{what} would print values in plain text, and oxid is in agent mode (OXID_AGENT_ID \
             or an agent runtime was detected): this workspace reads, or has read, another state \
             through `terraform_remote_state` that has sensitive outputs, or a run that did not \
             record whether it did wrote it (oxid 0.11.2 or older, or an import or sync of \
             Terraform state), and oxid cannot tell which values came from them, so a human must \
             read this. `oxid plan` and `oxid apply` still work (the plan they show is not \
             masked; the outputs apply lists are). Once a run read a sensitive output nothing \
             lifts this, by design; for a mirror or copy of Terraform state, a human's take-over \
             and an apply that reads no sensitive output does; for oxid 0.11.2 history, a newer \
             0.11.3 apply that reads the remote state and finds no sensitive output (by a human \
             if needed). A human may run the same command."
        ),
    )
}

/// The instance key of `address` as state JSON writes `index`: a number or a string.
fn instance_key(address: &str) -> Option<serde_json::Value> {
    let key = config::address::Address::parse(address).ok()?.key?;
    Some(state::models::instance_key(key))
}

fn resolve_backend_config() -> StateBackendConfig {
    if let Ok(url) = std::env::var("OXID_DATABASE_URL") {
        let schema = std::env::var("OXID_DATABASE_SCHEMA").unwrap_or_else(|_| "public".to_string());
        StateBackendConfig::Postgres {
            connection_string: url,
            schema,
        }
    } else {
        StateBackendConfig::Sqlite {
            path: "oxid.db".to_string(),
        }
    }
}

/// The SQLite state database's file, when state is kept in SQLite.
fn sqlite_database(working_dir: &str) -> Option<std::path::PathBuf> {
    match resolve_backend_config() {
        StateBackendConfig::Sqlite { path } => Some(format!("{working_dir}/{path}").into()),
        _ => None,
    }
}

async fn open_backend(working_dir: &str) -> Result<Box<dyn StateBackend>> {
    open_backend_as(working_dir, true, false).await
}

/// [`open_backend`] for a command that changes no state, to open with
/// `StateBackend::initialize_read` (design 0010, 4.4).
async fn open_backend_read(working_dir: &str) -> Result<Box<dyn StateBackend>> {
    open_backend_as(working_dir, true, true).await
}

/// [`open_backend`]; `announce`: print which backend on stderr (not for `workspace show`);
/// `read`: the command changes no state.
async fn open_backend_as(
    working_dir: &str,
    announce: bool,
    #[cfg_attr(not(feature = "postgres"), allow(unused_variables))] read: bool,
) -> Result<Box<dyn StateBackend>> {
    let config = resolve_backend_config();
    match config {
        StateBackendConfig::Sqlite { path } => {
            let db_path = format!("{}/{}", working_dir, path);
            if announce {
                eprintln!(
                    "  {} Using {} backend ({})",
                    "→".blue(),
                    "SQLite".bold(),
                    db_path
                );
            }
            Ok(Box::new(SqliteBackend::open(&db_path)?))
        }
        #[cfg(feature = "postgres")]
        StateBackendConfig::Postgres {
            connection_string,
            schema,
        } => {
            let shown = state::error::redact_url(&connection_string);
            if announce {
                eprintln!(
                    "  {} Using {} backend ({}, schema: {})",
                    "→".blue(),
                    "PostgreSQL".bold(),
                    shown.rsplit('@').next().unwrap_or("(hidden)"),
                    schema
                );
            }
            let mut backend =
                PostgresBackend::connect_with(&connection_string, &schema, !read).await?;
            if let Ok(url) = std::env::var("OXID_QUERY_DATABASE_URL") {
                backend = backend.with_query_url(&url);
            }
            Ok(state::bounded::wrap(Box::new(backend)))
        }
        #[cfg(not(feature = "postgres"))]
        StateBackendConfig::Postgres { .. } => {
            bail!("PostgreSQL backend requires the 'postgres' feature. Rebuild with: cargo build --features postgres")
        }
    }
}

/// The workspace this process uses when set: `OXID_WORKSPACE`, else `TF_WORKSPACE` (as in
/// OpenTofu), as (variable, name). An empty variable is unset. Checked as `workspace select`.
fn workspace_override() -> Result<Option<(&'static str, String)>> {
    for var in ["OXID_WORKSPACE", "TF_WORKSPACE"] {
        match std::env::var(var) {
            Ok(name) if name.is_empty() => {}
            Ok(name) => {
                check_workspace_name(&name)
                    .with_context(|| format!("Invalid workspace name set using {var}"))?;
                return Ok(Some((var, name)));
            }
            Err(std::env::VarError::NotUnicode(_)) => {
                bail!("Invalid workspace name set using {var}: it is not valid UTF-8")
            }
            Err(std::env::VarError::NotPresent) => {}
        }
    }
    Ok(None)
}

/// The workspace in use: `OXID_WORKSPACE` or `TF_WORKSPACE` (see [`workspace_override`]), else
/// the one chosen by `oxid workspace select` (`<working dir>/.workspace`), else `default`.
/// The configuration, with `terraform.workspace` set to the selected workspace.
/// A configuration error on one line: `<file>:<line>: <message>` for a parse error.
fn config_error_line(e: &anyhow::Error) -> String {
    let file = (e.chain())
        .find_map(|c| (c.to_string().strip_prefix("Failed to parse HCL in: ")).map(str::to_string));
    let parse = (e.chain()).find_map(|c| c.downcast_ref::<::hcl::edit::parser::Error>());
    match (file, parse) {
        (Some(f), Some(p)) => format!("{f}:{}: {}", p.location().line(), p.message()),
        _ => format!("{e:#}"),
    }
}

fn load_selected_workspace(cli: &Cli) -> Result<config::types::WorkspaceConfig> {
    let mut workspace = loader::load_workspace(Path::new(&cli.config))?;
    workspace.workspace_name = selected_workspace_name(cli)?;
    Ok(workspace)
}

/// The selected workspace (see [`load_selected_workspace`]), read once per command: a
/// `workspace select` in another terminal meanwhile cannot give the configuration one
/// workspace's name and the state another's.
fn selected_workspace_name(cli: &Cli) -> Result<String> {
    let mut selected = SELECTED_WORKSPACE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(name) = &*selected {
        return Ok(name.clone());
    }
    let name = read_selected_workspace_name(cli)?;
    // Debug builds: `reselect:default`, another terminal selects `default` right after.
    if executor::test_fault("reselect", DEFAULT_WORKSPACE) {
        std::fs::write(format!("{}/.workspace", cli.working_dir), DEFAULT_WORKSPACE)?;
    }
    *selected = Some(name.clone());
    Ok(name)
}

/// The workspace this command selected, once read (or selected by it).
static SELECTED_WORKSPACE: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

fn read_selected_workspace_name(cli: &Cli) -> Result<String> {
    if let Some((_, name)) = workspace_override()? {
        return Ok(name);
    }
    let path = format!("{}/.workspace", cli.working_dir);
    let Ok(file) = std::fs::read_to_string(&path) else {
        return Ok(DEFAULT_WORKSPACE.to_string());
    };
    // Only a trailing newline is dropped: trimming more would select another workspace.
    let name = file.strip_suffix('\n').unwrap_or(&file);
    let name = name.strip_suffix('\r').unwrap_or(name);
    if name.is_empty() {
        return Ok(DEFAULT_WORKSPACE.to_string());
    }
    check_workspace_name(name).with_context(|| {
        format!("{path} selects a workspace that cannot exist; run `oxid workspace select <name>`")
    })?;
    Ok(name.to_string())
}

/// As in OpenTofu, a workspace name must be one `url.PathEscape` leaves as it is: ASCII
/// letters, digits and `-_.~$&+:=@`. The empty name is refused too: an empty `.workspace`
/// selects `default`. So are `.` and `..`, which name directories in the local backend's layout.
fn check_workspace_name(name: &str) -> Result<()> {
    let safe = |c: char| c.is_ascii_alphanumeric() || "-_.~$&+:=@".contains(c);
    if name.is_empty() || !name.chars().all(safe) || name == "." || name == ".." {
        bail!(
            "The workspace name {name:?} is not allowed. The name must contain only URL safe\n\
             characters, and no path separators."
        );
    }
    Ok(())
}

/// [`check_workspace_name`] for a workspace about to be created: no `:` either (`C:` is a
/// drive on Windows, `a:b` a stream). Existing workspaces with one stay usable.
fn check_new_workspace_name(name: &str) -> Result<()> {
    check_workspace_name(name)?;
    if name.contains(':') {
        bail!("The workspace name {name:?} is not allowed: a new workspace name may not hold `:`.");
    }
    Ok(())
}

async fn selected_workspace(
    cli: &Cli,
    backend: &dyn StateBackend,
) -> Result<state::models::Workspace> {
    let name = selected_workspace_name(cli)?;
    match backend.get_workspace(&name).await? {
        Some(ws) => Ok(ws),
        None if name == DEFAULT_WORKSPACE => bail!("No default workspace. Run 'oxid init' first."),
        None => match workspace_override()? {
            // `init` reads the Terraform workspace TF_WORKSPACE names, else the one named so.
            Some(("OXID_WORKSPACE", _)) => match std::env::var("TF_WORKSPACE") {
                Ok(tf) if !tf.is_empty() => bail!(
                    "The workspace '{name}' set by OXID_WORKSPACE does not exist. Unset or change OXID_WORKSPACE, or run `TF_WORKSPACE={tf} OXID_WORKSPACE={name} oxid init` to create it from Terraform workspace \"{tf}\"."
                ),
                _ => bail!(
                    "The workspace '{name}' set by OXID_WORKSPACE does not exist. Unset or change OXID_WORKSPACE, or run `OXID_WORKSPACE={name} oxid init` to create it from Terraform workspace \"{name}\" (`TF_WORKSPACE=default OXID_WORKSPACE={name} oxid init` from Terraform's default)."
                ),
            },
            Some((var, _)) => bail!(
                "The workspace '{name}' set by {var} does not exist. Unset or change {var}, or run `{var}={name} oxid init` to create it."
            ),
            None => bail!(
                "The selected workspace '{name}' does not exist. Run `oxid workspace select default` or `oxid workspace new {name}`."
            ),
        },
    }
}

/// [`state_secrets`] and the values of the sensitive outputs in `outputs`.
async fn workspace_secrets(
    backend: &dyn StateBackend,
    workspace_id: &str,
    outputs: &[state::models::OutputValue],
) -> Result<executor::engine::Secrets> {
    let mut hidden = Vec::new();
    for r in backend
        .list_resources(workspace_id, &ResourceFilter::default())
        .await?
    {
        if let Ok(state) = serde_json::from_str(&r.attributes_json) {
            executor::engine::masked_strings(&r.sensitive_attrs, &state, &mut hidden);
        }
    }
    for o in outputs
        .iter()
        .filter(|o| o.sensitive && o.decrypt_error.is_none())
    {
        let v = serde_json::from_str(&o.output_value)
            .unwrap_or_else(|_| serde_json::Value::String(o.output_value.clone()));
        // The whole value is marked: every leaf of it.
        executor::engine::masked_strings(
            &["v".to_string()],
            &serde_json::json!({ "v": v }),
            &mut hidden,
        );
    }
    executor::engine::Secrets::new(&hidden)
}

/// The sensitive values of every resource in the workspace: `history` masks them where they
/// show in old rows of a resource no longer in state.
async fn state_secrets(
    backend: &dyn StateBackend,
    workspace_id: &str,
) -> Result<executor::engine::Secrets> {
    let mut hidden = Vec::new();
    for r in backend
        .list_resources(workspace_id, &ResourceFilter::default())
        .await?
    {
        if let Ok(state) = serde_json::from_str(&r.attributes_json) {
            executor::engine::masked_strings(&r.sensitive_attrs, &state, &mut hidden);
        }
    }
    executor::engine::Secrets::new(&hidden)
}

/// Providers the configuration needs, in every module, by registry address: (source,
/// version constraint), merging `provider` blocks (source defaults to hashicorp/<name>) with
/// `required_providers`, which takes precedence (the correct source for non-hashicorp
/// providers), and, as in OpenTofu, those only implied by resource and data source types
/// (`null_resource`: hashicorp/null). Each module's constraints all hold (joined).
/// Of the providers `recorded` in state (as rows store them), those `configured` lacks, by a
/// key of their own: each fully qualified source, once. The built-in provider and module or
/// aliased configurations (which need their `provider` block anyway) are left out.
fn state_only_providers(
    configured: &std::collections::BTreeMap<String, (String, Option<String>)>,
    recorded: &[String],
) -> Vec<(String, String)> {
    use state::models::{provider_fqn, DEFAULT_PROVIDER_HOST, OPENTOFU_PROVIDER_HOST};
    // One provider on either default registry (as plan sees it, `moved_provider`): a row
    // recorded under the other one is the configured provider's.
    let twin = |fqn: &str| match fqn.split_once('/') {
        Some((DEFAULT_PROVIDER_HOST, rest)) => format!("{OPENTOFU_PROVIDER_HOST}/{rest}"),
        Some((OPENTOFU_PROVIDER_HOST, rest)) => format!("{DEFAULT_PROVIDER_HOST}/{rest}"),
        _ => fqn.to_string(),
    };
    let known: std::collections::HashSet<String> = (configured.values())
        .filter_map(|(s, _)| provider_fqn(s))
        .flat_map(|fqn| [twin(&fqn), fqn])
        .collect();
    let mut out: Vec<(String, String)> = Vec::new();
    for raw in recorded {
        let instance = state::models::provider_instance(raw);
        if provider::manager::instance_module(&instance).is_some() {
            continue;
        }
        let (source, alias) = provider::manager::split_instance(&instance);
        let Some(fqn) = provider_fqn(source).filter(|_| alias.is_none()) else {
            continue;
        };
        if executor::builtin_provider::is_builtin(&fqn)
            || executor::builtin_provider::is_builtin(source)
            || known.contains(&fqn)
            || out.iter().any(|(_, s)| *s == fqn)
        {
            continue;
        }
        out.push((format!("state: {fqn}"), fqn));
    }
    out
}

fn configured_providers(
    workspace: &config::types::WorkspaceConfig,
) -> std::collections::BTreeMap<String, (String, Option<String>)> {
    let mut out: std::collections::BTreeMap<String, (String, Option<String>)> =
        std::collections::BTreeMap::new();
    for (_, ws) in executor::engine::config_tree(workspace) {
        let mut providers = std::collections::BTreeMap::new();
        for provider in &ws.providers {
            providers.insert(
                provider.name.clone(),
                (provider.source.clone(), provider.version_constraint.clone()),
            );
        }
        if let Some(ref tf) = ws.terraform_settings {
            for (name, req) in &tf.required_providers {
                let existing_version = providers.get(name).and_then(|(_, v)| v.clone());
                providers.insert(
                    name.clone(),
                    (req.source.clone(), req.version.clone().or(existing_version)),
                );
            }
        }
        let scoped = ws.checks.iter().filter_map(|c| c.data.as_ref());
        for r in (ws.resources.iter().chain(&ws.data_sources).chain(scoped)).chain(&ws.ephemerals) {
            let name = dag::resource_graph::provider_local_name(r);
            if !providers.contains_key(name) {
                providers.insert(
                    name.to_string(),
                    (dag::resource_graph::default_source(name), None),
                );
            }
        }
        for (source, version) in providers.into_values() {
            // The built-in `terraform` provider (terraform_data) is not a registry provider.
            if executor::builtin_provider::is_builtin(&source) {
                continue;
            }
            let key = match source.matches('/').count() {
                1 => format!("registry.terraform.io/{}", source.to_ascii_lowercase()),
                _ => source.to_ascii_lowercase(),
            };
            let entry = out.entry(key).or_insert((source, None));
            if let Some(v) = version {
                entry.1 = match entry.1.take() {
                    Some(have) if have.split(", ").any(|h| h == v) => Some(have),
                    Some(have) => Some(format!("{have}, {v}")),
                    None => Some(v),
                };
            }
        }
    }
    out
}

/// The stored rows of the selected workspace, from which commands that read no data source
/// expand a `count` or `for_each` waiting for one (design 0002, 4.3); none before `oxid init`.
async fn rows_for_graph(cli: &Cli) -> Result<Vec<ResourceState>> {
    let sqlite = matches!(resolve_backend_config(), StateBackendConfig::Sqlite { ref path }
        if !Path::new(&format!("{}/{}", cli.working_dir, path)).exists());
    if sqlite {
        return Ok(Vec::new());
    }
    let backend = open_backend(&cli.working_dir).await?;
    let Some(ws) = backend
        .get_workspace(&selected_workspace_name(cli)?)
        .await?
    else {
        return Ok(Vec::new());
    };
    backend
        .list_resources(&ws.id, &ResourceFilter::default())
        .await
}

/// A stored row's module path (`module.a[0]`) without instance keys (`module.a`).
fn config_path_of(module_path: &str) -> String {
    let m = config::address::ModuleInstance::parse(module_path).unwrap_or_default();
    executor::eval::config_path(&m)
}

fn provider_manager(working_dir: &str) -> ProviderManager {
    let cache_dir = std::path::PathBuf::from(format!("{}/providers", working_dir));
    ProviderManager::new(cache_dir)
}

/// OpenTofu's warning that providers installed from local directories (`installed`, their
/// sources) are locked for this platform only.
fn warn_incomplete_lock(pm: &ProviderManager, installed: &[String]) -> Result<()> {
    let lock = provider::lockfile::LockFile::load(Path::new(provider::lockfile::LOCK_FILE_NAME))?;
    let mut incomplete = Vec::new();
    for source in installed {
        let address = pm.instance_key(source)?;
        let only_local = (lock.providers.get(&address))
            .is_some_and(|p| !p.hashes.iter().any(|h| h.starts_with("zh:")));
        if only_local {
            incomplete.push(
                address
                    .trim_start_matches("registry.terraform.io/")
                    .to_string(),
            );
        }
    }
    if incomplete.is_empty() {
        return Ok(());
    }
    incomplete.sort();
    let platform = provider::install::current_platform();
    eprintln!(
        "\n{} Incomplete lock file information for providers\n\n\
         Due to your customized provider installation methods, oxid was forced to calculate lock \
         file checksums locally for the following providers:\n  - {}\n\n\
         The current {} file only includes checksums for {platform}, so oxid running on another \
         platform will fail to install these providers.\n\n\
         To add checksums for another platform, run `tofu providers lock -platform=linux_amd64` \
         or `terraform providers lock -platform=linux_amd64` (oxid reads the lock file they \
         write).\n",
        "Warning:".yellow().bold(),
        incomplete.join("\n  - "),
        provider::lockfile::LOCK_FILE_NAME,
    );
    Ok(())
}

// ─── Commands ────────────────────────────────────────────────────────────────

/// OpenTofu's warning that `dev_overrides` are in effect (`init`: its variant for init).
fn warn_dev_overrides(pm: &ProviderManager, init: bool) -> Result<()> {
    let overrides = pm.dev_overrides()?;
    if overrides.is_empty() {
        return Ok(());
    }
    let mut detail = String::from(
        "The following provider development overrides are set in the CLI configuration:\n",
    );
    for (provider, dir) in &overrides {
        detail.push_str(&format!(" - {provider} in {}\n", dir.display()));
    }
    detail.push_str(match init {
        true => "\nSkip oxid init when using provider development overrides. It is not necessary and may error unexpectedly.",
        false => "\nThe behavior may therefore not match any released version of the provider and applying changes may cause the state to become incompatible with published releases.",
    });
    let summary = "Provider development overrides are in effect";
    match output::json_ui::enabled() {
        true => output::json_ui::diagnostic("warning", summary, &detail, None),
        false => eprintln!("\n{} {summary}\n\n{detail}\n", "Warning:".yellow().bold()),
    }
    Ok(())
}

async fn cmd_init(
    cli: &Cli,
    upgrade: bool,
    plugin_dirs: &[std::path::PathBuf],
    backend_config: &[String],
    readonly_lock: bool,
    // `-backend=false`: no state database, no import (design 0009, 8).
    no_backend: bool,
) -> Result<()> {
    tracing::info!(event = "command.init", config = %cli.config, "Initializing project");
    if upgrade && readonly_lock {
        bail!("The -upgrade flag conflicts with -lockfile=readonly.");
    }
    let config_path = Path::new(&cli.config);
    let working_dir = &cli.working_dir;
    // The workspace rule: where the state lands, and which Terraform workspace
    // is read.
    let dest = selected_workspace_name(cli)?;
    let tf_ws = tf_workspace(&dest);
    if !no_backend {
        refuse_tofu_selection(config_path, &dest)?;
    }
    // A state file oxid cannot find (`path = var.p`): init still succeeds, with nothing
    // imported; plan and apply refuse the empty workspace until it is imported.
    let literal = refuse_non_literal_path(configured_backend(config_path).ok().flatten().as_ref());
    let configured = match literal {
        _ if no_backend => None,
        Err(e) => {
            eprintln!(
                "{} {e:#}\n  Nothing was imported. If that state is empty, plan and apply with \
                 --allow-empty-state.",
                "warning:".yellow().bold()
            );
            None
        }
        Ok(()) => configured_source(config_path, backend_config)?,
    };

    // An existing state database is read first: a workspace imported before reads nothing.
    let existing = !no_backend && state_database_exists(working_dir);
    let mut backend = match existing {
        true => {
            let b = open_backend(working_dir).await?;
            b.initialize().await?;
            Some(b)
        }
        false => None,
    };
    let ws_now = match &backend {
        Some(b) => b.get_workspace(&dest).await?,
        None => None,
    };
    // A workspace a run wrote was imported or applied before, even if it is empty now
    // (destroyed): importing again would bring back what was destroyed, or fail on a backend
    // gone since. A run that wrote nothing (an import killed before it committed) does not
    // count, so the next init imports.
    let fresh = match (&backend, &ws_now) {
        (Some(b), Some(ws)) => !state_written(&**b, &ws.id).await?,
        _ => true,
    };
    // A new workspace's first write makes its key: a key setup oxid cannot honour is refused
    // now, before anything is imported, created or downloaded. A workspace with state keeps
    // the warning and stays plain, as before.
    if fresh && !no_backend {
        state::keys::check_setup()?;
    }
    if let (Some(b), Some(ws), false) = (&backend, &ws_now, fresh) {
        // The Terraform workspace the workspace was imported from, as `sync` reads.
        let (_, stored) = stored_source(&**b, ws).await?;
        let tf_ws = guard_tf_workspace(ws, stored.as_ref());
        match (cli.adopt_lineage, &configured) {
            (true, Some(c)) => adopt_backend_lineage(cli, &**b, ws, c, config_path, &tf_ws).await?,
            _ => {
                let partial = !backend_config.is_empty();
                check_source(&**b, ws, configured.as_ref(), config_path, &tf_ws, partial).await?
            }
        }
    }
    // Read before anything is created: a refused or failed read leaves no database and no
    // workspace behind (design 0008, 11).
    let found = match (fresh, &configured) {
        (true, Some(c)) => {
            let mut found = read_source(config_path, c, &tf_ws).await?;
            found.0.partial = !backend_config.is_empty();
            if found.1.is_some() {
                refuse_enforced(root_settings(cli)?.as_ref(), "state", "oxid init")
                    .context("Found existing Terraform state to import")?;
            }
            Some(found)
        }
        _ => None,
    };
    // PostgreSQL stores a sensitive output of a workspace that is not encrypted with
    // pgcrypto and OXID_STATE_ENCRYPTION_KEY: without either key, refused now, before any
    // provider is installed or any row written.
    if let Some((_, Some(json), _)) = &found {
        let pg = !matches!(resolve_backend_config(), StateBackendConfig::Sqlite { .. });
        let sensitive = serde_json::from_str::<serde_json::Value>(json).is_ok_and(|v| {
            (v["outputs"].as_object().into_iter().flatten()).any(|(_, o)| o["sensitive"] == true)
        });
        let pgcrypto_key = std::env::var("OXID_STATE_ENCRYPTION_KEY").is_ok_and(|k| !k.is_empty());
        if pg && sensitive && !pgcrypto_key && !matches!(state::keys::configured(), Ok(Some(_))) {
            bail!(
                "This Terraform state has sensitive outputs, and PostgreSQL state needs a key to \
                 store them: set OXID_STATE_PASSPHRASE (or configure an `encryption` block, or \
                 TF_ENCRYPTION) to encrypt the workspace's state, or OXID_STATE_ENCRYPTION_KEY \
                 for the database's pgcrypto. Nothing was changed."
            );
        }
    }
    // A named workspace with no Terraform workspace of its own, in a project whose default
    // Terraform workspace has state: which one is meant is not known, so nothing is guessed.
    let tf_ws_set = std::env::var("TF_WORKSPACE").is_ok_and(|v| !v.is_empty());
    if let (Some((src, None, _)), Some(c), false) = (&found, &configured, tf_ws_set) {
        let http = matches!(c, Configured::Backend(t, _) if t == "http");
        if tf_ws != DEFAULT_WORKSPACE && !http {
            let (default_src, json, _) = read_source(config_path, c, DEFAULT_WORKSPACE).await?;
            if json.is_some() {
                bail!(
                    "Terraform workspace \"{tf_ws}\" has no state ({}), but this \
                     configuration's default Terraform workspace does ({}).\n  To import that \
                     state into workspace \"{dest}\": `TF_WORKSPACE=default OXID_WORKSPACE={dest} \
                     oxid init`.\n  To start \"{dest}\" empty, as a new Terraform workspace: \
                     `TF_WORKSPACE={tf_ws} OXID_WORKSPACE={dest} oxid init`.\n  Nothing was \
                     changed.",
                    src.label,
                    default_src.label
                );
            }
        }
    }
    // Create working directory structure
    private_fs::create_dir(Path::new(working_dir))?;
    private_fs::create_dir(&Path::new(working_dir).join("providers"))?;
    let backend = match backend.take() {
        Some(b) => Some(b),
        None if no_backend => None,
        None => {
            let b = open_backend(working_dir).await?;
            b.initialize().await?;
            Some(b)
        }
    };
    if let (Some(backend), Some((source, Some(json), _))) = (&backend, &found) {
        // By name: another first `init` of this workspace may create (and import into) it
        // at any time, and it is not another workspace holding this state.
        if let Some(lineage) = &source.lineage {
            refuse_lineage_elsewhere(&**backend, lineage, Some(&dest)).await?;
        }
        // Debug builds: another `init` imports while this one is between its checks, until the
        // file `OXID_TEST_PAUSE_FILE` names exists (`<file>.ready` says this one got here).
        if let Some(file) = std::env::var_os("OXID_TEST_PAUSE_FILE")
            .filter(|_| executor::test_fault("pause-between-checks", "init"))
        {
            let file = std::path::PathBuf::from(file);
            std::fs::write(file.with_extension("ready"), "")?;
            while !file.exists() {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
        refuse_shared_objects(cli, &**backend, json, Some(&dest)).await?;
    }
    if let Some(backend) = &backend {
        // Create default workspace
        if backend.get_workspace(DEFAULT_WORKSPACE).await?.is_none() {
            backend.create_workspace(DEFAULT_WORKSPACE).await?;
        }
        // As `tofu init`: the workspace TF_WORKSPACE (or OXID_WORKSPACE) names is created.
        if backend.get_workspace(&dest).await?.is_none() {
            backend.create_workspace(&dest).await?;
            let var = workspace_override()?.map_or(".oxid/.workspace", |(v, _)| v);
            eprintln!("  {} Created workspace \"{dest}\" ({var})", "→".blue());
        }
    }

    if no_backend && !backend_config.is_empty() {
        eprintln!(
            "  {} -backend-config is ignored with -backend=false",
            "→".blue()
        );
    } else if !backend_config.is_empty() {
        let state = match std::env::var("OXID_DATABASE_URL") {
            Ok(_) => "PostgreSQL (OXID_DATABASE_URL)".to_string(),
            Err(_) => format!("{working_dir}/oxid.db"),
        };
        // Without a backend block there is nothing to read with it (tofu warns too).
        let used = match configured_backend(config_path).ok().flatten() {
            Some(_) => "used to read the Terraform state only",
            None => "ignored",
        };
        eprintln!(
            "  {} -backend-config is {used}: oxid keeps state in {state}",
            "→".blue()
        );
    }

    // Modules first: they add provider requirements (design 0002, 4.7).
    if loader::detect_mode(config_path) == loader::ConfigMode::Hcl {
        config::module_install::install(config_path, upgrade).await?;
    }

    // Load config and download providers if config exists
    let mode = loader::detect_mode(config_path);
    let mut installed_providers = Vec::new();
    if mode != loader::ConfigMode::Yaml || config_path.exists() {
        match loader::load_workspace(config_path) {
            Ok(workspace) => {
                let pm = provider_manager(working_dir)
                    .with_upgrade(upgrade)
                    .with_readonly_lock(readonly_lock)
                    .with_plugin_dirs(plugin_dirs.to_vec());
                warn_dev_overrides(&pm, true)?;
                let project = Path::new(provider::install::PROJECT_PLUGIN_DIR);
                if project.is_dir() && !pm.installation()?.uses_dir(project) {
                    eprintln!(
                        "{} {} is ignored: oxid does not install providers from the project's own \
                         directory unless you name it, since a repository could ship an unsigned \
                         provider there (OpenTofu searches it implicitly). To use it, run `oxid init \
                         -plugin-dir={}` or name it in a provider_installation filesystem_mirror.",
                        "Warning:".yellow().bold(),
                        project.display(),
                        project.display()
                    );
                }
                let (mut downloaded, mut cached) = (0, 0);
                // Installed from a local directory: locked by this platform's hash only.
                let mut local = Vec::new();

                let mut providers_to_download = configured_providers(&workspace);
                // As `tofu init`: the providers the state records for resources the
                // configuration no longer has are installed and locked too, so their destroy
                // can be planned.
                let mut recorded: Vec<String> = match &found {
                    Some((_, Some(json), _)) => state::models::TfState::parse(json)
                        .map(|s| s.resources.iter().map(|r| r.provider.clone()).collect())
                        .unwrap_or_default(),
                    _ => Vec::new(),
                };
                if let Some(backend) = &backend {
                    if let Some(ws) = backend.get_workspace(&dest).await? {
                        let rows = backend
                            .list_resources(&ws.id, &ResourceFilter::default())
                            .await?;
                        recorded.extend(rows.into_iter().map(|r| r.provider_source));
                    }
                }
                for (name, source) in state_only_providers(&providers_to_download, &recorded) {
                    providers_to_download.insert(name, (source, None));
                }

                // Each provider that failed, with its error.
                let mut failed: Vec<(String, String, Option<String>)> = Vec::new();
                // Installed or re-verified concurrently; reported in a stable order.
                let installs = futures::future::join_all(providers_to_download.values().map(
                    |(source, version_constraint)| {
                        let version = version_constraint.as_deref().unwrap_or(">= 0.0.0");
                        tracing::info!(provider = %source, version = %version, "Installing provider");
                        let pm = &pm;
                        async move { (source, pm.ensure_provider(source, version).await) }
                    },
                ))
                .await;
                for (source, installed) in installs {
                    if let Ok(p) = &installed {
                        let status = match () {
                            _ if p.h1.is_empty() => "dev_override",
                            _ if p.cached => "cached",
                            _ if p.local => "local",
                            _ => "installed",
                        };
                        installed_providers.push(cli_json::InitProvider {
                            source: source.clone(),
                            status,
                            path: p.shown_path().display().to_string(),
                        });
                    }
                    match installed {
                        // A `dev_overrides` build: used as it is, never installed or locked.
                        Ok(p) if p.h1.is_empty() => {
                            println!(
                                "  {} {} overridden by dev_overrides ({})",
                                "-".dimmed(),
                                source.bold(),
                                p.shown_path().display()
                            );
                        }
                        Ok(p) if p.cached => {
                            println!(
                                "  {} Using cached provider {} ({})",
                                "-".dimmed(),
                                source.bold(),
                                p.shown_path().display()
                            );
                            cached += 1;
                        }
                        Ok(p) => {
                            println!(
                                "  {} {} ({})",
                                "+".green(),
                                source.bold(),
                                p.shown_path().display()
                            );
                            if p.local {
                                local.push(source.clone());
                            }
                            downloaded += 1;
                        }
                        Err(e) => {
                            println!("  {} {} — {:#}", "✗".red().bold(), source.bold(), e);
                            let human = refusal(&e)
                                .filter(|r| r.code == "approval_required")
                                .map(|r| r.to_string());
                            failed.push((source.clone(), format!("{e:#}"), human));
                        }
                    }
                }
                if downloaded > 0 || cached > 0 {
                    println!();
                }
                if downloaded > 0 {
                    println!(
                        "{} Downloaded {} provider(s).",
                        "✓".green().bold(),
                        downloaded
                    );
                }
                if cached > 0 {
                    println!(
                        "{} Using {} cached provider(s).",
                        "✓".green().bold(),
                        cached
                    );
                }
                warn_incomplete_lock(&pm, &local)?;
                // A provider that failed verification must fail init, so CI notices.
                if !failed.is_empty() {
                    let names: Vec<&str> = failed.iter().map(|(s, ..)| s.as_str()).collect();
                    let failures: Vec<serde_json::Value> = (failed.iter())
                        .map(|(source, error, _)| {
                            serde_json::json!({"source": source, "error": error})
                        })
                        .collect();
                    // Agent mode refused one (a dev_overrides entry, an unlocked local
                    // install, skipping signatures): that is the run's refusal, for a human.
                    if let Some(human) = failed.iter().find_map(|(.., h)| h.clone()) {
                        return Err(state::error::Refused::with_details(
                            "approval_required",
                            human,
                            serde_json::json!({ "failed": failures }),
                        ));
                    }
                    // Each provider's error in `details` for `--json` (the code stays
                    // `internal`: an install failure has none of its own).
                    return Err(state::error::Refused::with_details(
                        "internal",
                        format!(
                            "{} provider(s) could not be installed: {}",
                            failed.len(),
                            names.join(", ")
                        ),
                        serde_json::json!({ "failed": failures }),
                    ));
                }
                // Every provider installed: entries nothing uses any more leave the lock file.
                let keep = (providers_to_download.values())
                    .map(|(source, _)| pm.lock_address(source))
                    .collect::<Result<std::collections::BTreeSet<_>>>()?;
                pm.prune_lock(&keep)?;
            }
            // A broken configuration fails init; no configuration yet is fine.
            Err(e) if loader::has_config(config_path) => return Err(e),
            Err(_) => {}
        }
    }

    // Import the Terraform state read above.
    let mut imported_state = None;
    // The workspace this init made a mirror of Terraform state, if any.
    let mut mirrored = None;
    let Some(backend) = backend else {
        output::formatter::print_success("Project initialized successfully.");
        println!(
            "No state database was opened and nothing was imported (-backend=false); run `oxid \
             init` before `oxid plan`."
        );
        cli_json::emit(cli_json::Init {
            providers: installed_providers,
            imported_state: None,
        });
        return Ok(());
    };
    let ws = backend
        .get_workspace(&dest)
        .await?
        .context("Workspace missing after init")?;
    // Only an init that read the backend lists its other workspaces (a re-init reads nothing).
    let read_backend = found.is_some();
    match found {
        Some((source, Some(state_json), notes)) => {
            println!();
            println!(
                "  {} Found existing Terraform state: {}",
                "→".blue(),
                source.label
            );
            for note in &notes {
                eprintln!("  {} {note}", "!".yellow());
            }
            let remote = remote_configured(config_path);
            let operation = import_operation(Ownership::Never, &source, remote);
            let (result, fidelity) = with_workspace_lock(cli, &*backend, &ws.id, async {
                // Checked again under the lock: another `init` may have imported meanwhile,
                // into this workspace (and written to it since) or another one.
                refuse_reimport(&*backend, &ws, false, remote).await?;
                if let Some(lineage) = &source.lineage {
                    refuse_lineage_elsewhere(&*backend, lineage, Some(&ws.name)).await?;
                }
                refuse_shared_objects(cli, &*backend, &state_json, Some(&ws.name)).await?;
                import_in_run(
                    cli,
                    &*backend,
                    &ws.id,
                    &state_json,
                    Some(&source),
                    operation,
                )
                .await
            })
            .await?;
            mirrored = (operation == "sync").then(|| ws.name.clone());
            println!(
                "  {} Imported {} resource(s) from {}",
                "✓".green().bold(),
                result.imported,
                source.label
            );
            if result.skipped > 0 {
                println!(
                    "  {} Skipped {} (already exist)",
                    "!".yellow(),
                    result.skipped
                );
            }
            imported_state = Some(cli_json::InitImport {
                source: source.label.clone(),
                imported: result.imported,
                skipped: result.skipped,
                fidelity,
            });
        }
        // A new configuration (its backend holds no state yet): safe to plan.
        Some((source, None, _)) if source.backend || tf_ws != DEFAULT_WORKSPACE => {
            println!(
                "  {} No Terraform state at {}; nothing imported",
                "→".blue(),
                source.label
            );
            record_import(&*backend, &ws.id, 0, Some(&source)).await?;
        }
        Some(_) => {}
        None => {}
    }
    if tf_ws == DEFAULT_WORKSPACE && read_backend {
        hint_other_workspaces(&*backend, config_path, configured.as_ref()).await?;
    }

    output::formatter::print_success("Project initialized successfully.");
    if let Some(name) = &mirrored {
        if matches!(resolve_backend_config(), StateBackendConfig::Sqlite { .. }) {
            eprintln!(
                "{} the state of workspace \"{name}\" is now only in {working_dir}/oxid.db on \
                 this machine; teams set OXID_DATABASE_URL",
                "warning:".yellow().bold()
            );
        }
        println!(
            "\nTerraform still owns workspace \"{name}\" (a read-only mirror): plan, query, \
             output and drift work. To move it to oxid, a person stops Terraform writers, then \
             runs `oxid sync`, `oxid plan -detailed-exitcode` and `oxid apply -take-over`, or \
             follows `oxid migration` for a verified, recorded cut-over."
        );
    }
    hint_gitignore(working_dir).await;
    cli_json::emit(cli_json::Init {
        providers: installed_providers,
        imported_state,
    });
    Ok(())
}

/// In a git repository where the working directory is not ignored: a one-line hint, since
/// the state database and saved plans hold secrets in plain text. Writes nothing.
async fn hint_gitignore(working_dir: &str) {
    // Only inside a repository: elsewhere `git` may not be installed (on macOS its stub would
    // offer to install it).
    let Some(cwd) = std::env::current_dir()
        .ok()
        .filter(|d| d.ancestors().any(|a| a.join(".git").exists()))
    else {
        return;
    };
    // 1: not ignored (0: ignored; 128 or no git: nothing to say). Through the guard's hardened
    // git: the repository's config must not run a command (`core.fsmonitor`, hooks).
    let not_ignored = (revision::git(&cwd, &["check-ignore", "-q", "--", working_dir]).await)
        .is_some_and(|(code, _)| code == 1);
    if not_ignored {
        let dir = working_dir.trim_start_matches("./");
        println!(
            "  {} git does not ignore {dir}/, which holds the state, secrets included: add \
             `{dir}/`, `tfplan` and `*.tfplan` to .gitignore.",
            "!".yellow()
        );
    }
}

// ─── Adoption: where the Terraform state lives ───

/// How the configuration's Terraform state is read: OpenTofu's local file layout (no backend,
/// or `backend "local"`), or a backend reader, `-backend-config` merged into its settings.
enum Configured {
    Local(state::backends::Settings),
    Backend(String, state::backends::Settings),
}

impl Configured {
    /// The hash of what a backend reads for Terraform workspace `tf_ws`; `None` for files.
    fn hash(&self, tf_ws: &str) -> Option<String> {
        match self {
            Configured::Local(_) => None,
            Configured::Backend(t, s) => Some(state::source::settings_hash(t, s, tf_ws)),
        }
    }

    /// [`Configured::hash`] of the settings as written (no environment variable, URL queries
    /// dropped): `state::source::config_hash`.
    fn config_hash(&self, tf_ws: &str) -> Option<String> {
        match self {
            Configured::Local(_) => None,
            Configured::Backend(t, s) => Some(state::source::config_hash(t, s, tf_ws)),
        }
    }

    async fn read(&self, config_path: &Path, tf_ws: &str) -> Result<state::backends::Read> {
        match self {
            Configured::Local(s) => {
                state::backends::local::read_in(s, tf_ws, config_dir(config_path)).await
            }
            Configured::Backend(t, s) => {
                println!();
                println!(
                    "  {} Fetching Terraform state from the {t} backend",
                    "→".blue()
                );
                state::backends::read(t, s, tf_ws).await.with_context(|| {
                    format!("Could not read the Terraform state in the {t} backend")
                })
            }
        }
    }
}

/// The configuration's state source (`None`: YAML configuration, which has no backend).
fn configured_source(config_path: &Path, backend_config: &[String]) -> Result<Option<Configured>> {
    if loader::detect_mode(config_path) != loader::ConfigMode::Hcl {
        return Ok(Some(Configured::Local(Default::default())));
    }
    let settings = match loader::has_config(config_path) {
        true => crate::hcl::parse_directory(config_path)?.terraform_settings,
        false => None,
    };
    let (backend, json) = match settings {
        Some(t) => (t.backend, t.backend_settings),
        None => (None, None),
    };
    let extra = backend_config_settings(backend_config)?;
    Ok(Some(match backend {
        // `-backend-config` without a backend block says nothing to read (tofu warns too).
        None => Configured::Local(Default::default()),
        Some(b) => {
            refuse_non_literal_path(Some(&b))?;
            let (backend_type, mut settings) = state::remote::reader_settings(&b, json.as_ref())?;
            settings.extend(extra);
            match backend_type.as_str() {
                "local" => Configured::Local(settings),
                _ => Configured::Backend(backend_type, settings),
            }
        }
    }))
}

/// `-backend-config` values merged as OpenTofu's partial configuration: a file of `key =
/// value` arguments, or `key=value` (later values win).
fn backend_config_settings(values: &[String]) -> Result<state::backends::Settings> {
    let mut out = state::backends::Settings::new();
    for value in values {
        let path = Path::new(value);
        if path.is_file() {
            let text = std::fs::read_to_string(path)
                .with_context(|| format!("Failed to read -backend-config file {value}"))?;
            let parsed: state::backends::Settings = ::hcl::from_str(&text)
                .with_context(|| format!("-backend-config file {value} is not HCL arguments"))?;
            out.extend(parsed);
        } else if let Some((k, v)) = value.split_once('=') {
            out.insert(k.trim().to_string(), v.to_string().into());
        } else {
            bail!("-backend-config={value}: not a file, and not key=value");
        }
    }
    Ok(out)
}

/// The Terraform workspace `init`, `sync` and `import tfstate` read for oxid workspace `dest`:
/// TF_WORKSPACE when set, otherwise the destination's name.
fn tf_workspace(dest: &str) -> String {
    std::env::var("TF_WORKSPACE")
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| dest.to_string())
}

/// Refuse when tofu has another workspace selected (`.terraform/environment`) and neither
/// TF_WORKSPACE nor OXID_WORKSPACE says which to read.
fn refuse_tofu_selection(config_path: &Path, dest: &str) -> Result<()> {
    let set = |k: &str| std::env::var(k).is_ok_and(|v| !v.is_empty());
    if set("TF_WORKSPACE") || set("OXID_WORKSPACE") {
        return Ok(());
    }
    let file = config_dir(config_path)
        .join(".terraform")
        .join("environment");
    let selected = std::fs::read_to_string(file).unwrap_or_default();
    let selected = selected.trim();
    if !selected.is_empty() && selected != dest {
        bail!(
            "tofu has workspace \"{selected}\" selected (.terraform/environment) and oxid \
             \"{dest}\": say which Terraform workspace to import, `TF_WORKSPACE={selected} oxid \
             init` or `TF_WORKSPACE={dest} oxid init`. Nothing was imported."
        );
    }
    Ok(())
}

/// Read the Terraform state of `tf_ws`: where it came from (to record), the state made ready
/// to import (`None`: none there yet), and what the reader asks to print.
async fn read_source(
    config_path: &Path,
    configured: &Configured,
    tf_ws: &str,
) -> Result<(state::source::Source, Option<String>, Vec<String>)> {
    let read = configured.read(config_path, tf_ws).await?;
    let json = read
        .state
        .map(|json| {
            state::remote::prepare_tfstate(json, Some(config_path))
                .with_context(|| read.source.clone())
        })
        .transpose()?;
    let (lineage, serial) = json
        .as_deref()
        .map(state::source::lineage_serial)
        .unwrap_or_default();
    let source = state::source::Source {
        label: read.source,
        hash: configured.hash(tf_ws),
        lineage,
        serial,
        // A backend without workspaces (http) holds `default`'s state, whatever lands where.
        workspace: Some(match configured {
            Configured::Backend(t, _) if t == "http" => DEFAULT_WORKSPACE.to_string(),
            _ => tf_ws.to_string(),
        }),
        backend: matches!(configured, Configured::Backend(..)),
        partial: false,
        config_hash: configured.config_hash(tf_ws),
    };
    Ok((source, json, read.notes))
}

/// A refusal with code `state_mismatch` for workspace `ws`, which holds `stored`; `tf_ws` is
/// the Terraform workspace this directory reads.
fn state_mismatch(
    ws: &str,
    stored: Option<&state::source::Source>,
    tf_ws: &str,
    why: String,
) -> anyhow::Error {
    let from = stored.map_or("its own state".to_string(), |s| s.label.clone());
    state::error::Refused::with_details(
        "state_mismatch",
        format!(
            "Workspace \"{ws}\" holds the state imported from {from}, and {why}. One workspace \
             holds one state: import this one into a workspace of its own, \
             `TF_WORKSPACE={tf_ws} OXID_WORKSPACE=<name> oxid init` (TF_WORKSPACE names the \
             Terraform workspace to read, OXID_WORKSPACE where it lands). Nothing was imported \
             or changed."
        ),
        serde_json::json!({ "workspace": ws, "source": stored }),
    )
}

/// The recorded source of workspace `ws` (its newest import or sync that recorded one).
async fn stored_source(
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
) -> Result<(state::models::Origin, Option<state::source::Source>)> {
    let origin = backend.workspace_origin(&ws.id).await?;
    let stored =
        (origin.source.as_ref()).and_then(|(_, p)| state::source::Source::from_provenance(p));
    Ok((origin, stored))
}

/// Refuse with `state_mismatch` when this directory's state is not the one workspace `ws` was
/// imported from, without the network: a backend is compared by its
/// settings' hash, a local state file by its lineage. A workspace with no recorded source
/// (0.10) only warns when a local state file's objects are mostly not in it. A workspace
/// imported with `-backend-config` is compared only when this init passes it too
/// (`partial`): without it, what the settings name cannot be known, and tofu keeps the
/// settings of its last init the same way.
async fn check_source(
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    configured: Option<&Configured>,
    config_path: &Path,
    tf_ws: &str,
    partial: bool,
) -> Result<()> {
    let (_, stored) = stored_source(backend, ws).await?;
    match (configured, &stored) {
        (Some(Configured::Backend(..)), Some(s)) if s.partial && !partial => {}
        (Some(c @ Configured::Backend(t, _)), Some(s)) if s.hash.is_some() => {
            if c.hash(tf_ws) != s.hash {
                return Err(state_mismatch(
                    &ws.name,
                    stored.as_ref(),
                    tf_ws,
                    format!(
                        "this configuration's {t} backend settings (for Terraform workspace \
                         \"{tf_ws}\") name another state: the backend settings changed since this \
                         workspace was imported, or this is another project"
                    ),
                ));
            }
        }
        (Some(c @ Configured::Local(_)), _) => {
            let read = c.read(config_path, tf_ws).await?;
            let Some(json) = read.state else {
                return Ok(());
            };
            let (lineage, _) = state::source::lineage_serial(&json);
            match &stored {
                Some(s) if s.lineage.is_some() && lineage.is_some() && s.lineage != lineage => {
                    return Err(state_mismatch(
                        &ws.name,
                        stored.as_ref(),
                        tf_ws,
                        format!(
                            "{} holds another state (lineage {}, not {})",
                            read.source,
                            lineage.unwrap_or_default(),
                            s.lineage.clone().unwrap_or_default()
                        ),
                    ));
                }
                Some(_) => {}
                None => warn_foreign_objects(backend, ws, &read.source, &json).await?,
            }
        }
        _ => {}
    }
    Ok(())
}

/// What [`source_check`] found (design 0009, 5.2, step 1).
enum SourceCheck {
    Matched,
    Mismatch(String),
    NotCompared,
}

/// The Terraform workspace a run's source check, `sync` and `apply -take-over` read for `ws`:
/// TF_WORKSPACE when set, else the one its stored source names, else the workspace's name.
fn guard_tf_workspace(
    ws: &state::models::Workspace,
    stored: Option<&state::source::Source>,
) -> String {
    (std::env::var("TF_WORKSPACE").ok().filter(|v| !v.is_empty()))
        .or_else(|| stored.and_then(|s| s.workspace.clone()))
        .unwrap_or_else(|| ws.name.clone())
}

/// Whether this root's state source (`configured`, with `backend_config`; `None` when the
/// configuration does not parse) is the one `stored` records, offline: a backend by its
/// settings' hash (`config_hash` when recorded; a 0.11.2 `hash` that differs only maybe
/// because of this run's environment or a URL query is not compared), a local state file by
/// its lineage. A partial source is compared only when `backend_config` is given; a source
/// recorded from a file or standard input (no hash) is not compared with a backend.
async fn source_check(
    stored: Option<&state::source::Source>,
    configured: Option<&Configured>,
    config_path: &Path,
    tf_ws: &str,
    backend_config: &[String],
) -> Result<SourceCheck> {
    let (Some(stored), Some(configured)) = (stored, configured) else {
        return Ok(SourceCheck::NotCompared);
    };
    let differs = |what: String| Ok(SourceCheck::Mismatch(what));
    match configured {
        Configured::Backend(..) if stored.partial && backend_config.is_empty() => {
            Ok(SourceCheck::NotCompared)
        }
        Configured::Backend(t, settings) if stored.hash.is_some() => {
            let same = match &stored.config_hash {
                Some(_) => same_settings(stored, configured, tf_ws),
                None if configured.hash(tf_ws) == stored.hash => true,
                // Maybe only this run's environment (TF_HTTP_ADDRESS, ...) or a rotated query.
                None if state::source::env_supplied(t, settings) => {
                    return Ok(SourceCheck::NotCompared)
                }
                None => false,
            };
            match same {
                true => Ok(SourceCheck::Matched),
                false => differs(format!("its {t} backend settings name another state")),
            }
        }
        Configured::Backend(..) => Ok(SourceCheck::NotCompared),
        Configured::Local(settings) => {
            let read = state::backends::local::read_in(settings, tf_ws, config_dir(config_path));
            let Some(json) = read.await?.state else {
                return Ok(SourceCheck::NotCompared);
            };
            match (&stored.lineage, state::source::lineage_serial(&json).0) {
                (Some(was), Some(is)) if *was == is => Ok(SourceCheck::Matched),
                (Some(was), Some(is)) => {
                    differs(format!("its local state file has lineage {is}, not {was}"))
                }
                _ => Ok(SourceCheck::NotCompared),
            }
        }
    }
}

/// `state_mismatch`: workspace `ws` holds the state of `stored`, and this root's backend names
/// another (`why`).
fn source_mismatch(
    ws: &state::models::Workspace,
    stored: &state::source::Source,
    why: &str,
) -> anyhow::Error {
    state::error::Refused::with_details(
        "state_mismatch",
        format!(
            "Workspace \"{}\" holds the state of {}; this root's backend names another state \
             ({why}). Set OXID_WORKSPACE for this root. Nothing was changed.",
            ws.name, stored.label
        ),
        serde_json::json!({ "workspace": ws.name, "source": stored }),
    )
}

// ─── The cross-root guard (design 0009, 5.2) ───

/// Which command the cross-root guard checks: a plan (refused only when it deletes, replaces
/// or forgets), an apply (refused when it changes anything, unless the root moved and the
/// apply is whole), or any other state write (refused on any difference).
#[derive(Debug, Clone, Copy)]
enum RootCheck {
    Plan,
    Apply { targeted: bool },
    Other,
}

/// What step 1 left to decide once the plan is known: the identity recorded and this run's,
/// and whether the recorded root's directory is gone from this checkout of the repository.
struct Pending {
    recorded: root_identity::RootIdentity,
    now: root_identity::RootIdentity,
    moved: bool,
}

/// The cross-root guard's checks before any provider call or write: step 1 compares the state
/// source offline (`state_mismatch` on a mismatch, passed when it matches); step 2 the root
/// identity the newest writing run recorded with this run's. For `Other` a difference is
/// refused here; for `Plan` and `Apply` it is returned, for [`decide_root`]. An accident guard,
/// not a security control: the checkout says what it likes.
async fn refuse_other_root(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    kind: RootCheck,
    backend_config: &[String],
) -> Result<Option<Pending>> {
    let (_, stored) = stored_source(backend, ws).await?;
    let config_path = Path::new(&cli.config);
    // A configuration that does not parse is not compared: state commands mend a broken root.
    let configured = configured_source(config_path, backend_config)
        .ok()
        .flatten();
    let tf_ws = guard_tf_workspace(ws, stored.as_ref());
    let source = source_check(
        stored.as_ref(),
        configured.as_ref(),
        config_path,
        &tf_ws,
        backend_config,
    );
    match (source.await?, &stored) {
        (SourceCheck::Matched, _) => return Ok(None),
        // Compared only with flags given (`source_check`): they name another state, or this is
        // another root.
        (SourceCheck::Mismatch(_), Some(stored)) if stored.partial => {
            return Err(state_mismatch(
                &ws.name,
                Some(stored),
                &tf_ws,
                "it was read with -backend-config settings that this run's -backend-config \
                 flags do not name: pass the same -backend-config flags as `oxid init`, or, when \
                 this root holds another state, set OXID_WORKSPACE for this root"
                    .to_string(),
            ))
        }
        (SourceCheck::Mismatch(why), Some(stored)) => {
            return Err(source_mismatch(ws, stored, &why))
        }
        _ => {}
    }
    let Some(now) = root_identity::current() else {
        return Ok(None);
    };
    let recorded = (backend.workspace_root_identity(&ws.id).await?)
        .and_then(|v| serde_json::from_value::<root_identity::RootIdentity>(v).ok());
    let Some(recorded) = recorded else {
        return Ok(None);
    };
    if root_identity::compare(&recorded, &now) != root_identity::Compared::Differs {
        return Ok(None);
    }
    let moved = recorded.repo == now.repo
        && root_moved(config_dir(config_path), &recorded.path, &now.path).await;
    let pending = Pending {
        recorded,
        now,
        moved,
    };
    match kind {
        RootCheck::Other => Err(other_root(ws, &pending)),
        _ => Ok(Some(pending)),
    }
}

/// Whether the root recorded at `path` (below the repository's top level) was moved to this
/// root's path `now`: git tracks nothing at `path` now, no configuration file is left on disk
/// there, and `now` appeared where `path` went away. Committed, in the last commit that touched
/// `path`: absent from its first parent, which held `path`, and present in it. Not committed
/// yet: staged, and not in HEAD, which holds `path`. A directory never committed, one still on
/// disk, or a root that was there before (another root of the repository) is not a move.
async fn root_moved(dir: &Path, path: &str, now: &str) -> bool {
    if root_identity::path_tracked(dir, path).await != Some(false) {
        return false;
    }
    let appeared = match in_tree(dir, "HEAD", path).await {
        true => {
            !in_tree(dir, "HEAD", now).await
                && root_identity::path_tracked(dir, now).await == Some(true)
        }
        false => {
            let spec = format!(":(top,literal){path}");
            let last = revision::git(dir, &["rev-list", "-1", "HEAD", "--", &spec]).await;
            let Some((0, last)) = last.filter(|(_, out)| !out.trim().is_empty()) else {
                return false;
            };
            let (after, before) = (last.trim().to_string(), format!("{}^", last.trim()));
            in_tree(dir, &after, now).await
                && in_tree(dir, &before, path).await
                && !in_tree(dir, &before, now).await
        }
    };
    if !appeared {
        return false;
    }
    let Some((0, top)) = revision::git(dir, &["rev-parse", "--show-toplevel"]).await else {
        return false;
    };
    let config = |name: &str| {
        [".tf", ".tf.json", ".tofu", ".tofu.json"]
            .iter()
            .any(|x| name.ends_with(x))
    };
    let left = std::fs::read_dir(Path::new(top.trim()).join(path)).is_ok_and(|entries| {
        entries
            .flatten()
            .any(|e| config(&e.file_name().to_string_lossy()))
    });
    !left
}

/// Whether commit `rev` holds `path` (below the repository's top level).
async fn in_tree(dir: &Path, rev: &str, path: &str) -> bool {
    let object = format!("{rev}:{path}");
    matches!(
        revision::git(dir, &["cat-file", "-e", &object]).await,
        Some((0, _))
    )
}

/// Step 2 of the guard once the plan is known: a plan is refused when it deletes, replaces or
/// forgets; an apply when it changes anything (a take-over counts), unless the recorded root's
/// directory is gone and the apply is whole (a moved root, which it records anew, also with no
/// changes: see [`root_move_unrecorded`]). Any other run let through records no identity, so it
/// cannot claim the workspace for this root.
fn decide_root(
    ws: &state::models::Workspace,
    pending: &Pending,
    kind: RootCheck,
    plan: &executor::engine::PlanSummary,
    take_over: bool,
) -> Result<()> {
    use executor::engine::ResourceAction as A;
    let changes = take_over
        || !plan.deposed.is_empty()
        || (plan.changes.iter()).any(|c| !matches!(c.action, A::NoOp | A::Read))
        || plan.outputs.iter().any(|o| o.action != A::NoOp);
    let refused = match kind {
        RootCheck::Plan => {
            !plan.deposed.is_empty()
                || (plan.changes.iter())
                    .any(|c| matches!(c.action, A::Delete | A::Replace | A::Forget))
        }
        RootCheck::Apply { targeted } => changes && (!pending.moved || targeted),
        RootCheck::Other => true,
    };
    if refused {
        return Err(other_root(ws, pending));
    }
    let whole_move = matches!(kind, RootCheck::Apply { targeted: false }) && pending.moved;
    let records = matches!(kind, RootCheck::Apply { .. }) && (changes || whole_move);
    if !records {
        root_identity::set_current(None);
    }
    if whole_move && !changes {
        ROOT_MOVE_UNRECORDED.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    Ok(())
}

/// An accepted apply of a moved root with no changes: it records the new root in a run of its
/// own, as one with changes does, so a second move is compared with this place.
static ROOT_MOVE_UNRECORDED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// See [`ROOT_MOVE_UNRECORDED`].
fn root_move_unrecorded() -> bool {
    ROOT_MOVE_UNRECORDED.load(std::sync::atomic::Ordering::Relaxed)
}

/// Two identities of one root in one repository whose origin URLs differ only in their host.
fn same_repo_other_host(a: &root_identity::RootIdentity, b: &root_identity::RootIdentity) -> bool {
    let repo_path = |r: &str| {
        r.strip_prefix("url:")
            .and_then(|r| r.split_once('/'))
            .map(|(_, p)| p.to_string())
    };
    a.path.eq_ignore_ascii_case(&b.path)
        && a.repo != b.repo
        && repo_path(&a.repo).is_some()
        && repo_path(&a.repo) == repo_path(&b.repo)
}

/// The guard's refusal (`state_mismatch`), naming both roots.
fn other_root(ws: &state::models::Workspace, p: &Pending) -> anyhow::Error {
    let shown = |r: &root_identity::RootIdentity| match r.path.as_str() {
        "" => format!("{} (the top level)", r.repo),
        path => format!("{} {path}", r.repo),
    };
    state::error::Refused::with_details(
        "state_mismatch",
        format!(
            "Workspace \"{}\" was last written from {}, and this is {}. {} Nothing was changed.",
            ws.name,
            shown(&p.recorded),
            shown(&p.now),
            if same_repo_other_host(&p.recorded, &p.now) {
                "Both name the same repository through different hosts (an SSH host alias such \
                 as git@github-work:): give every checkout the same origin URL with `git remote \
                 set-url origin URL`."
            } else {
                "Set OXID_WORKSPACE for this root. If the root moved, commit the move and apply \
                 the whole configuration from its new place."
            }
        ),
        serde_json::json!({ "workspace": ws.name, "recorded": p.recorded, "now": p.now }),
    )
}

/// A workspace without a recorded source (imported or applied by 0.10) next to a local state
/// file whose managed objects are mostly not in it: a warning only, so a leftover file never
/// blocks an upgrade.
async fn warn_foreign_objects(
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    file: &str,
    json: &str,
) -> Result<()> {
    let (matching, total) = objects_in(backend, &ws.id, json).await?;
    if matching * 2 < total {
        eprintln!(
            "{} {file} holds Terraform state whose objects are mostly not in workspace \"{}\" \
             ({matching} of {total} are). If it is another project's state, import it into its \
             own workspace: `TF_WORKSPACE={} OXID_WORKSPACE=<new name> oxid init`. Nothing was \
             changed.",
            "warning:".yellow().bold(),
            ws.name,
            tf_workspace(&ws.name)
        );
    }
    Ok(())
}

/// How many of the managed objects (type and id) of Terraform state `json` workspace `ws_id`
/// holds, of how many.
async fn objects_in(backend: &dyn StateBackend, ws_id: &str, json: &str) -> Result<(usize, usize)> {
    let tf: serde_json::Value = serde_json::from_str(json).unwrap_or_default();
    let objects: Vec<(String, String)> = (tf["resources"].as_array().into_iter().flatten())
        .filter(|r| r["mode"] == "managed")
        .flat_map(|r| {
            let t = r["type"].as_str().unwrap_or_default().to_string();
            (r["instances"].as_array().into_iter().flatten())
                .filter_map(move |i| Some((t.clone(), i["attributes"]["id"].as_str()?.to_string())))
        })
        .collect();
    if objects.is_empty() {
        return Ok((0, 0));
    }
    let rows = backend
        .list_resources(ws_id, &ResourceFilter::default())
        .await?;
    let here: std::collections::HashSet<(String, String)> = (rows.iter())
        .filter_map(|r| {
            let attrs: serde_json::Value = serde_json::from_str(&r.attributes_json).ok()?;
            Some((r.resource_type.clone(), attrs["id"].as_str()?.to_string()))
        })
        .collect();
    let matching = objects.iter().filter(|o| here.contains(*o)).count();
    Ok((matching, objects.len()))
}

/// Refuse importing a state into the workspace named `except` when another workspace already
/// holds at least half of its managed objects (design 0008, 10.3): two workspaces would manage
/// the same objects. `-allow-shared-objects` imports anyway. One that holds the state's lineage
/// too is refused as `refuse_lineage_elsewhere` does: it imported this very state.
async fn refuse_shared_objects(
    cli: &Cli,
    backend: &dyn StateBackend,
    json: &str,
    except: Option<&str>,
) -> Result<()> {
    if cli.allow_shared_objects {
        return Ok(());
    }
    let lineage = serde_json::from_str::<serde_json::Value>(json)
        .ok()
        .and_then(|v| v["lineage"].as_str().map(str::to_string));
    for w in backend.list_workspaces().await? {
        if Some(w.name.as_str()) == except {
            continue;
        }
        let (matching, total) = objects_in(backend, &w.id, json).await?;
        if total > 0 && matching * 2 >= total {
            // Read again, after its rows: the list may predate the import that wrote both.
            let now = backend.get_workspace(&w.name).await?;
            if let Some(l) = lineage
                .as_deref()
                .filter(|l| now.is_some_and(|n| n.lineage == *l))
            {
                return Err(state::error::Refused::lineage_taken(l, &w.name));
            }
            return Err(state::error::Refused::with_details(
                "state_mismatch",
                format!(
                    "Workspace \"{}\" already holds {matching} of this state's {total} objects: \
                     two workspaces would manage the same objects, and one's apply would change \
                     what the other plans. Use that workspace (`OXID_WORKSPACE={}`), or pass \
                     -allow-shared-objects if they really must share them. Nothing was imported.",
                    w.name, w.name
                ),
                serde_json::json!({ "workspace": w.name, "matching": matching, "objects": total }),
            ));
        }
    }
    Ok(())
}

/// `init -adopt-lineage` on a workspace imported before (by 0.10, say, which kept no lineage, or
/// after `tofu init -migrate-state` made a new one): take the backend's lineage and serial, so
/// `state export` hands the state back without `tofu state push -force` (design 0009, 4.5).
/// Refused on a mirror (`oxid sync -adopt-lineage` reads the contents too); otherwise only
/// when the backend holds exactly what `oxid state export` writes now, unless `-force` (a
/// human, after comparing). Refused too when the backend has no state, when another
/// workspace holds that lineage, or when the state's objects are mostly not this workspace's.
/// An owned workspace stays owned (`adopt-lineage`), a copy stays a copy (`import`).
async fn adopt_backend_lineage(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    configured: &Configured,
    config_path: &Path,
    tf_ws: &str,
) -> Result<()> {
    const OPERATION: &str = "adopt-lineage";
    let force = matches!(cli.command, Commands::Init { force: true, .. });
    let (origin, _) = stored_source(backend, ws).await?;
    let class = ownership(&origin);
    let checked = async {
        let what = "`oxid init -adopt-lineage` would replace the lineage that the migration's \
                    source fingerprints record";
        (cmd::guard::refuse_lineage_or_delete(backend, ws).await)
            .map_err(|e| refused_as(e, what))?;
        if class == Ownership::Mirror {
            return Err(state::error::Refused::error(
                "mirror_workspace",
                format!(
                    "Workspace \"{}\" mirrors Terraform state: `init -adopt-lineage` would take \
                     the backend's lineage without its contents. Run `oxid sync -adopt-lineage`, \
                     which reads both. Nothing was changed.",
                    ws.name
                ),
            ));
        }
        if force {
            return agent::mode::refuse_in_agent_mode("-force");
        }
        refuse_unready_schemas(
            cli,
            backend,
            ws,
            "the providers' schemas are not installed: run `oxid init` once without \
             -adopt-lineage, then again with it",
        )
        .await
    };
    if let Err(e) = checked.await {
        return Err(record_refusal(backend, &ws.id, OPERATION, None, e).await);
    }
    let (source, json, _) = match read_source(config_path, configured, tf_ws).await {
        Ok(read) => read,
        Err(e) if !force => {
            let e = adopt_refused(ws, &format!("the backend could not be read ({e:#})"));
            return Err(record_refusal(backend, &ws.id, OPERATION, None, e).await);
        }
        Err(e) => return Err(e),
    };
    let (Some(json), Some(lineage)) = (json, source.lineage.clone()) else {
        bail!(
            "-adopt-lineage: {} holds no Terraform state with a lineage to adopt. Nothing was \
             changed.",
            source.label
        );
    };
    if !force {
        let ours = String::from_utf8(export_tfstate(cli, backend, ws).await?)?;
        if !migration::fidelity::same_content(&ours, &json) {
            let why = format!(
                "{} does not hold what `oxid state export` writes now (Terraform wrote it since, \
                 or oxid applied to workspace \"{}\" since the import)",
                source.label, ws.name
            );
            let e = adopt_refused(ws, &why);
            return Err(record_refusal(backend, &ws.id, OPERATION, None, e).await);
        }
    }
    refuse_lineage_elsewhere(backend, &lineage, Some(&ws.name)).await?;
    let (matching, total) = objects_in(backend, &ws.id, &json).await?;
    if matching * 2 < total {
        bail!(
            "-adopt-lineage: {} holds Terraform state whose objects are mostly not in workspace \
             \"{}\" ({matching} of {total} are): it is another state, so its lineage is not \
             this workspace's. Nothing was changed.",
            source.label,
            ws.name
        );
    }
    let serial = source.serial.unwrap_or(0);
    let operation = match class {
        Ownership::Owned => OPERATION,
        _ => "import",
    };
    with_workspace_lock(cli, backend, &ws.id, async {
        // Checked again under the lock: no oxid write since what was compared.
        if backend.workspace_origin(&ws.id).await?.last_write != origin.last_write {
            let e = adopt_refused(ws, "oxid wrote the workspace while it was compared");
            return Err(record_refusal(backend, &ws.id, OPERATION, None, e).await);
        }
        let provenance = with_state_source(run_provenance(None), Some(&source));
        let run = begin_run(backend, &ws.id, operation, 0, &provenance).await?;
        let set = backend
            .set_workspace_lineage(
                &ws.id,
                &lineage,
                serial as i64,
                state::lock::process_holder(),
            )
            .await;
        let status = if set.is_ok() { "succeeded" } else { "failed" };
        let finished = finish_run(backend, &run, status, 0, 0, None, None).await;
        set.and(finished)
    })
    .await?;
    println!(
        "  {} Workspace \"{}\" adopted lineage {lineage} (serial {serial}) from {}",
        "✓".green().bold(),
        ws.name,
        source.label
    );
    Ok(())
}

/// `backend_changed` for an `-adopt-lineage` the content rule refuses.
fn adopt_refused(ws: &state::models::Workspace, why: &str) -> anyhow::Error {
    state::error::Refused::error(
        "backend_changed",
        format!(
            "-adopt-lineage: {why}, so taking its lineage could hide a Terraform write. Compare \
             `tofu state pull` with `oxid state list` (an apply by oxid since the import makes \
             them differ by design), then pass -force to adopt it anyway. Workspace \"{}\" was \
             not changed.",
            ws.name
        ),
    )
}

/// Refused (`not_initialized`, with `message`) unless the configuration loads and every
/// provider workspace `ws`'s rows name has a cached schema: without them the export oxid
/// compares falls back to stored marks, which can differ from what Terraform wrote (design
/// 0009, 4.5).
async fn refuse_unready_schemas(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    message: &str,
) -> Result<()> {
    let refused = || state::error::Refused::error("not_initialized", message);
    if load_selected_workspace(cli).is_err() {
        return Err(refused());
    }
    let pm = provider_manager(&cli.working_dir).cache_only();
    let mut seen = std::collections::HashSet::new();
    for r in backend
        .list_resources(&ws.id, &ResourceFilter::default())
        .await?
    {
        let source = row_provider_source(&r);
        if !source.is_empty()
            && seen.insert(source.clone())
            && locked_schema(&pm, &source).await.is_err()
        {
            return Err(refused());
        }
    }
    Ok(())
}

/// Refuse importing a state whose lineage a workspace other than the one named `except`
/// already holds (design 0008, 10.3).
async fn refuse_lineage_elsewhere(
    backend: &dyn StateBackend,
    lineage: &str,
    except: Option<&str>,
) -> Result<()> {
    let own = match except {
        Some(name) => backend.get_workspace(name).await?.map(|w| w.id),
        None => None,
    };
    let Some(id) = backend
        .workspace_with_lineage(lineage, own.as_deref().unwrap_or(""))
        .await?
    else {
        return Ok(());
    };
    // Listed after the lookup, so a workspace created since (maybe the one named `except`, by
    // another `init`) is in it.
    let name = (backend.list_workspaces().await?.into_iter())
        .find(|w| w.id == id)
        .map_or(id, |w| w.name);
    if Some(name.as_str()) == except {
        return Ok(());
    }
    Err(state::error::Refused::lineage_taken(lineage, &name))
}

/// Refuse a state whose lineage is not the workspace's (another state, or one `tofu init
/// -migrate-state` gave a new lineage) unless `-adopt-lineage`.
fn check_lineage(
    cli: &Cli,
    ws: &state::models::Workspace,
    stored: Option<&state::source::Source>,
    incoming: &state::source::Source,
) -> Result<()> {
    let (Some(old), Some(new)) = (
        stored.and_then(|s| s.lineage.as_deref()),
        incoming.lineage.as_deref(),
    ) else {
        return Ok(());
    };
    if old != new && !cli.adopt_lineage {
        return Err(state_mismatch(
            &ws.name,
            stored,
            &(incoming.workspace.clone()).unwrap_or_else(|| tf_workspace(&ws.name)),
            format!(
                "the state given ({}) has lineage {new}, not {old}: it is another state, or its \
                 lineage changed (`tofu init -migrate-state` makes a new one); in that case pass \
                 -adopt-lineage",
                incoming.label
            ),
        ));
    }
    Ok(())
}

/// A workspace's class (design 0009, 4.1), read from the operation of its newest state-writing
/// run (`Origin::last_write`), the same way by 0.11.2: `sync` a mirror, `import` a copy, any
/// other operation (`import -force` and `adopt-lineage` included) owned by oxid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ownership {
    Never,
    Mirror,
    Copy,
    Owned,
}

fn ownership(origin: &state::models::Origin) -> Ownership {
    match origin.last_write.as_ref().map(|(_, op)| op.as_str()) {
        None => Ownership::Never,
        Some("sync") => Ownership::Mirror,
        Some("import") => Ownership::Copy,
        Some(_) => Ownership::Owned,
    }
}

/// Whether the configuration names a backend oxid reads over the network (anything but no
/// backend or `backend "local"`); one that does not parse counts, so a broken configuration
/// never makes a writable copy (design 0009, 4.2).
fn remote_configured(config_path: &Path) -> bool {
    !matches!(
        configured_backend(config_path),
        Ok(None | Some(config::types::BackendConfig::Local { .. }))
    )
}

/// The operation an import of `source` into a workspace of class `class` records (design
/// 0009, 4.2, rows 1, 6 to 11): into an owned workspace `import -force` (it stays owned);
/// state Terraform still writes (a backend, or any state while the configuration names one)
/// `sync`, a mirror; else `import`, a copy.
fn import_operation(
    class: Ownership,
    source: &state::source::Source,
    remote: bool,
) -> &'static str {
    match class {
        Ownership::Owned => "import -force",
        _ if source.backend || remote => "sync",
        _ => "import",
    }
}

/// Refuse a write to a workspace that mirrors Terraform state (its newest state-writing run is
/// a `sync`), with code `mirror_workspace`.
async fn refuse_mirror(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
) -> Result<()> {
    cmd::guard::refuse_write(cli, backend, ws).await?;
    let (origin, stored) = stored_source(backend, ws).await?;
    if ownership(&origin) == Ownership::Mirror {
        // What oxid read itself it reads again; standard input is piped again.
        let current = match &stored {
            Some(s) if s.backend => "`oxid sync` reads it again to keep it current".to_string(),
            Some(s) if s.label != "standard input" => {
                format!("`oxid sync {}` reads it again to keep it current", s.label)
            }
            _ => "`tofu state pull | oxid sync -` keeps it current".to_string(),
        };
        let from = stored.map_or("Terraform state".to_string(), |s| s.label);
        return Err(state::error::Refused::error(
            "mirror_workspace",
            format!(
                "Workspace \"{}\" mirrors {from}: Terraform/OpenTofu still owns it ({current}). \
                 To move it to oxid, freeze the old backend for writers and run `oxid apply \
                 -take-over`.",
                ws.name
            ),
        ));
    }
    Ok(())
}

/// Refuse (`backend_changed`) unless the Terraform state this configuration's backend holds now
/// (where `tofu state push` writes) is one oxid has seen: same lineage, and a serial no higher
/// than the one oxid last imported or synced, or exactly the resources and outputs of `ours`
/// (the export about to be written, already pushed there). Run before `state export` and
/// `apply -take-over`, so neither silently drops a Terraform apply oxid has not seen. Fails
/// closed: a backend that cannot be read, settings oxid did not keep (`-backend-config`) or
/// that changed since, another Terraform workspace selected (for the export only), or an empty
/// backend where oxid
/// read a state, are refused too. `-force` skips it, for a human only. Returns the serial the
/// backend holds, when it holds a state: the export is written one above it, so a Terraform
/// write after this read makes `tofu state push` refuse it.
async fn refuse_backend_changed(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    ours: Option<&str>,
    force: bool,
    backend_config: &[String],
) -> Result<Option<u64>> {
    let checked = refuse_backend_changed_version(cli, backend, ws, ours, force, backend_config);
    Ok(checked.await?.0)
}

/// [`refuse_backend_changed`], also returning the version of the state it read, where the
/// backend gives one (design 0010, 9.1 step 6): cutover refuses unless it is the final sync's.
/// None when nothing was read (`-force`, no stored source, no state there): a caller
/// comparing versions must never count `(None, None)`, or a `None` version, as a match.
async fn refuse_backend_changed_version(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    ours: Option<&str>,
    force: bool,
    backend_config: &[String],
) -> Result<(Option<u64>, Option<state::source::SourceVersion>)> {
    if force {
        agent::mode::refuse_in_agent_mode("-force")?;
        return Ok((None, None));
    }
    let (_, Some(stored)) = stored_source(backend, ws).await? else {
        return Ok((None, None));
    };
    let config_path = Path::new(&cli.config);
    // A take-over writes nothing to the backend: it reads what sync reads.
    let tf_ws = match ours {
        Some(_) => (stored.workspace.clone()).unwrap_or_else(|| tf_workspace(&ws.name)),
        None => guard_tf_workspace(ws, Some(&stored)),
    };
    let refused = |what: String| {
        state::error::Refused::error(
            "backend_changed",
            format!(
                "{what}. On a workspace that mirrors it, `oxid sync` brings in those changes; \
                 otherwise compare the two states (`tofu state pull`, `oxid state list`). Pass \
                 -force to go ahead and overwrite it. Nothing was changed."
            ),
        )
    };
    let configured = configured_source(config_path, backend_config)?.ok_or_else(|| {
        refused("This configuration has no backend oxid can read to check the live state".into())
    })?;
    if stored.partial && backend_config.is_empty() {
        return Err(refused(format!(
            "Workspace \"{}\" was imported with -backend-config settings, which oxid does not \
             keep, so it cannot read the live Terraform state to check it: pass the same \
             -backend-config flags as `oxid init`",
            ws.name
        )));
    }
    if stored.partial && !same_settings(&stored, &configured, &tf_ws) {
        return Err(partial_mismatch(ws, &stored, &tf_ws));
    }
    // `tofu state push` writes the export to the workspace selected now.
    let selected = selected_tf_workspace(config_path).filter(|s| ours.is_some() && *s != tf_ws);
    if let Some(selected) = selected {
        return Err(state::error::Refused::error(
            "backend_changed",
            format!(
                "Terraform workspace \"{selected}\" is selected (TF_WORKSPACE or \
                 .terraform/environment), but workspace \"{}\" holds the state of Terraform \
                 workspace \"{tf_ws}\", and `tofu state push` writes to the one selected. Select \
                 the one it came from (`tofu workspace select {tf_ws}`, or \
                 `TF_WORKSPACE={tf_ws}`) and export again. -force would export anyway, and a \
                 push would then replace the state of Terraform workspace \"{selected}\" with \
                 this one. Nothing was changed.",
                ws.name
            ),
        ));
    }
    if !stored.partial && stored.hash.is_some() && configured.hash(&tf_ws) != stored.hash {
        return Err(refused(format!(
            "The backend settings changed since workspace \"{}\" was imported from {}: oxid \
             cannot tell whether the state they name is that one",
            ws.name, stored.label
        )));
    }
    // `Configured::read` is not used: it prints to stdout, where the export may be going.
    let read = async {
        let read = match &configured {
            Configured::Backend(t, s) => state::backends::read(t, s, &tf_ws).await?,
            Configured::Local(s) => {
                state::backends::local::read_in(s, &tf_ws, config_dir(config_path)).await?
            }
        };
        let json = (read.state.filter(|j| !j.trim().is_empty()))
            .map(|j| state::remote::prepare_tfstate(j, Some(config_path)))
            .transpose()?;
        anyhow::Ok((read.source, json, read.version))
    };
    let (label, now, version) = read.await.map_err(|e| {
        refused(format!(
            "Could not read the Terraform state this configuration names, to check that nobody \
             wrote it since oxid read {} ({e:#})",
            stored.label
        ))
    })?;
    let Some(now) = now else {
        return match stored.serial {
            None => Ok((None, None)),
            Some(was) => Err(refused(format!(
                "There is no Terraform state at {label}, but workspace \"{}\" holds serial {was} \
                 from {}: oxid cannot see the live state (it was imported from a file or standard \
                 input, or moved). Compare the serials by hand",
                ws.name, stored.label
            ))),
        };
    };
    let (lineage, serial) = state::source::lineage_serial(&now);
    let moved = match (&stored.lineage, &lineage, stored.serial, serial) {
        (Some(was), Some(is), _, _) if was != is => format!("its lineage is {is} now, not {was}"),
        (_, _, Some(was), Some(is)) if is == was => return Ok((Some(is), version)),
        (_, _, Some(was), Some(is)) if is > was => {
            format!("its serial is {is} now, above the {was} oxid last read")
        }
        // A restored backup, or a state someone pushed with -force.
        (_, _, Some(was), Some(is)) => {
            format!("its serial is {is} now, below the {was} oxid last read")
        }
        _ => "oxid cannot compare its serial with the one it read".to_string(),
    };
    // Exactly what this export writes (pushed there before): nothing to lose.
    if lineage == stored.lineage
        && ours.is_some_and(|ours| migration::fidelity::same_content(ours, &now))
    {
        return Ok((serial, version));
    }
    Err(refused(format!(
        "The Terraform state at {label} was written after oxid last read it: {moved}. Someone may \
         have applied with Terraform or OpenTofu since, and their changes are not in workspace \
         \"{}\"",
        ws.name
    )))
}

/// What `state export` writes, and where (design 0010, 9.2 step 5).
struct ExportOptions {
    out_file: Option<String>,
    unencrypted: bool,
    force: bool,
    backend_config: Vec<String>,
}

/// An export written: its path (none: standard output), serial and lineage.
struct Exported {
    path: Option<String>,
    serial: i64,
    lineage: String,
}

/// The body of `oxid state export` under the workspace lock the caller holds (`locks`), for
/// `state export` and `oxid migration handback` (design 0010, 9.2 step 5): the current state,
/// at the backend's serial plus one, to `-out` (else standard output), encrypted as the
/// configuration says unless `-unencrypted`; then the workspace serial raised to the export's,
/// in a `state export` run.
async fn export_locked(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    locks: &[state::models::Lock],
    options: &ExportOptions,
) -> Result<Exported> {
    anyhow::ensure!(
        locks.iter().any(|l| {
            l.resource_address == state::models::WORKSPACE_LOCK_ADDRESS
                && l.workspace_id == ws.id
                && l.locked_by == state::lock::process_holder()
        }),
        "an export needs this process to hold workspace \"{}\"'s lock",
        ws.name
    );
    let ExportOptions {
        out_file,
        unencrypted,
        force,
        backend_config,
    } = options;
    // Never over a file: it may be the Terraform state oxid imported from.
    let exists = |path: &str| {
        // A directory or a device (`/dev/null`) is no state to keep a backup of.
        let file = std::fs::symlink_metadata(path).is_ok_and(|m| m.is_file() || m.is_symlink());
        match file {
            true => anyhow::anyhow!(
                "{path} already exists (it may be the Terraform state oxid imported from). \
                 Export to another file and move them into place: `oxid state export \
                 -out=oxid.tfstate`, then `mv {path} {path}.pre-oxid && mv oxid.tfstate \
                 {path}`. Nothing was written."
            ),
            false => anyhow::anyhow!(
                "{path} exists and is not a file: export to a file that does not exist yet \
                 (`oxid state export -out=oxid.tfstate`). Nothing was written."
            ),
        }
    };
    if let Some(path) = out_file.as_deref() {
        if std::fs::symlink_metadata(path).is_ok() {
            return Err(exists(path));
        }
    }
    // An empty workspace never imported: its state pushed over Terraform's would
    // empty it.
    if !cli.allow_empty_state
        && backend.count_resources(&ws.id).await? == 0
        && backend.list_runs(&ws.id, 1).await?.is_empty()
    {
        bail!(
            "Workspace \"{}\" is empty and was never imported or applied: its export \
             would be an empty state, which pushed over Terraform's would remove every \
             resource from it. Run `oxid init` (it imports the configuration's state) or \
             pass --allow-empty-state if that is what you want. Nothing was written.",
            ws.name
        );
    }
    let json = export_tfstate_as(cli, backend, ws, true).await?;
    let plain = String::from_utf8(json).context("export is not UTF-8")?;
    let live =
        refuse_backend_changed(cli, backend, ws, Some(&plain), *force, backend_config).await?;
    // One above the serial the backend holds, not above oxid's own: a Terraform write
    // after the check then makes `tofu state push` refuse this export.
    let plain = match live {
        Some(serial) => with_serial(&plain, serial + 1)?,
        None => plain,
    };
    // The snapshot's lineage, read under the lock (not the workspace passed in, read before).
    let (lineage, serial) = state::source::lineage_serial(&plain);
    let lineage = lineage.context("the export has no lineage")?;
    let exported_serial = serial.unwrap_or(0) as i64;
    let digest = export_digest(&plain);
    let mut json = plain.clone().into_bytes();
    let mut encrypted = false;
    if !unencrypted {
        if let Some(sealed) =
            state::tofu_encryption::encrypt_for_config(&plain, Path::new(&cli.config))
                .context("Encrypting the export as the configuration's `encryption` block says (pass -unencrypted to write it in plain text)")?
        {
            json = sealed.into_bytes();
            encrypted = true;
        }
    }
    match out_file {
        Some(path) => {
            use std::io::Write;
            // Written whole to an owner-only (0600) temporary file next to it, then
            // linked into place, which fails if the name exists: never a partial file.
            let dir = Path::new(path)
                .parent()
                .filter(|d| !d.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            let mut tmp = tempfile::NamedTempFile::new_in(dir)
                .with_context(|| format!("Failed to create a file in {}", dir.display()))?;
            // tempfile's 0600 means nothing on Windows: the directory's ACL would apply.
            #[cfg(windows)]
            private_fs::owner_only(tmp.path());
            tmp.write_all(&json)
                .and_then(|()| tmp.as_file().sync_all())
                .with_context(|| format!("Failed to write {path}"))?;
            match tmp.persist_noclobber(path) {
                Err(e) if e.error.kind() == std::io::ErrorKind::AlreadyExists => {
                    return Err(exists(path))
                }
                done => done.with_context(|| format!("Failed to write {path}"))?,
            };
            match encrypted {
                true => eprintln!(
                    "  {} Wrote {path} (encrypted as the configuration's `encryption` block says)",
                    "→".blue()
                ),
                false => eprintln!(
                    "  {} Wrote {path} (it holds sensitive values in plain text)",
                    "→".blue()
                ),
            }
        }
        None => {
            use std::io::Write;
            std::io::stdout().write_all(&json)?;
        }
    }
    // Once written: the workspace's serial is raised to the export's (it never goes
    // down), so an export with no backend state to go by (one above the workspace
    // serial) is still above every earlier one. A write: in a run of its own, under the
    // workspace lock the caller holds. A login that cannot write is only warned.
    // What was exported, for the sync that ends a handback (design 0010, 9.2): every later
    // oxid write raises the workspace serial, so that serial is not the export's.
    let mut provenance = run_provenance(None);
    if let Some(d) = provenance.details.as_mut().and_then(|d| d.as_object_mut()) {
        d.insert(
            EXPORT_KEY.into(),
            serde_json::json!({ "serial": exported_serial, "lineage": lineage, "sha256": digest }),
        );
    }
    let bumped = async {
        let run = begin_run(backend, &ws.id, "state export", 0, &provenance).await?;
        let set = backend
            .set_workspace_lineage(
                &ws.id,
                &lineage,
                exported_serial,
                state::lock::process_holder(),
            )
            .await;
        let status = if set.is_ok() { "succeeded" } else { "failed" };
        let finished = finish_run(backend, &run, status, 0, 0, None, None).await;
        set.and(finished)
    }
    .await;
    if let Err(e) = bumped {
        eprintln!(
            "warning: this export was not recorded and the workspace's serial was not raised \
             ({e:#}): exporting again before a change writes the same serial, which `tofu \
             state push` refuses; and `oxid sync` will not hand the workspace back after this \
             file is pushed (it needs a recorded export: since the handback, or since oxid's \
             last write): export again with a login that can write"
        );
    }
    Ok(Exported {
        path: out_file.clone(),
        serial: exported_serial,
        lineage,
    })
}

/// The provenance entry of a `state export` run: `{serial, lineage, sha256}` of what it wrote.
const EXPORT_KEY: &str = "export";

/// SHA-256 of a state's content as [`migration::fidelity::same_content`] compares it
/// (resources and outputs, order-free), without the sensitive marks, which the configuration
/// decides at each export and a push may not keep: two states with one digest are the same
/// objects.
fn export_digest(state_json: &str) -> Option<String> {
    use sha2::Digest;
    let (resources, outputs) = migration::fidelity::content_of(state_json)?;
    let resources = without_marks(resources);
    let text = canonical_json(&serde_json::json!([resources, outputs]));
    Some(hex::encode(sha2::Sha256::digest(text.as_bytes())))
}

/// `content_of`'s resources without each instance's `sensitive_attributes`.
fn without_marks(mut resources: serde_json::Value) -> serde_json::Value {
    for r in resources
        .as_object_mut()
        .into_iter()
        .flat_map(|m| m.values_mut())
    {
        for i in (r["instances"].as_object_mut().into_iter()).flat_map(|m| m.values_mut()) {
            if let Some(o) = i.as_object_mut() {
                o.remove("sensitive_attributes");
            }
        }
    }
    resources
}

/// `v` as JSON text with every object's keys sorted.
fn canonical_json(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::Object(m) => {
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            let fields: Vec<String> = keys
                .into_iter()
                .map(|k| {
                    format!(
                        "{}:{}",
                        serde_json::Value::from(k.as_str()),
                        canonical_json(&m[k])
                    )
                })
                .collect();
            format!("{{{}}}", fields.join(","))
        }
        serde_json::Value::Array(a) => {
            format!(
                "[{}]",
                a.iter().map(canonical_json).collect::<Vec<_>>().join(",")
            )
        }
        other => other.to_string(),
    }
}

/// The field of a handback record's `verify_json` naming the handback's own export run
/// (`{"run_id", "holder"}`, set by `oxid migration handback`): only that run counts, never
/// another export run a login could record by hand.
const HANDBACK_EXPORT: &str = "handback_export";

/// The succeeded `state export` runs that may have written what ends a handback, newest first:
/// started at or after the record moved to `hand_back_pending`, and, when the record names its
/// export run (`verify_json.handback_export`), that run alone.
async fn handback_exports(
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    record: &state::models::MigrationRecordRow,
) -> Result<Vec<(state::models::RunRecord, serde_json::Value)>> {
    let named: Option<serde_json::Value> = (record.verify_json.as_deref())
        .and_then(|v| serde_json::from_str::<serde_json::Value>(v).ok())
        .map(|v| v[HANDBACK_EXPORT].clone())
        .filter(|v| !v.is_null());
    let time = |s: &str| chrono::DateTime::parse_from_rfc3339(s).ok();
    let since = time(&record.state_changed_at);
    let runs = backend.provenance_runs(&ws.id, EXPORT_KEY, 50).await?;
    Ok(runs
        .into_iter()
        .filter(|(r, e)| {
            r.operation == "state export"
                && r.status == state::models::run_status::SUCCEEDED
                && e["serial"].is_i64()
                // A time that cannot be read is not after the handback.
                && matches!((time(&r.started_at), since), (Some(r), Some(s)) if r >= s)
                && named.as_ref().is_none_or(|n| {
                    n["run_id"].as_str() == Some(r.id.as_str())
                        && n["holder"].as_str() == r.holder.as_deref()
                })
        })
        .collect())
}

/// The newest succeeded `state export` run's record of what it wrote, if any.
async fn last_export(
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
) -> Result<Option<(state::models::RunRecord, serde_json::Value)>> {
    let runs = backend.provenance_runs(&ws.id, EXPORT_KEY, 20).await?;
    Ok(runs.into_iter().find(|(r, e)| {
        r.operation == "state export"
            && r.status == state::models::run_status::SUCCEEDED
            && e["serial"].is_i64()
    }))
}

/// Whether `configured` (with this run's `-backend-config`) names what `stored` was read with:
/// its `config_hash` when recorded (0.11.3), else its `hash`.
fn same_settings(stored: &state::source::Source, configured: &Configured, tf_ws: &str) -> bool {
    match &stored.config_hash {
        Some(h) => configured.config_hash(tf_ws).as_ref() == Some(h),
        None => configured.hash(tf_ws) == stored.hash,
    }
}

/// `state_mismatch` for a workspace imported with `-backend-config` whose flags are not given
/// again, or name other settings.
fn partial_mismatch(
    ws: &state::models::Workspace,
    stored: &state::source::Source,
    tf_ws: &str,
) -> anyhow::Error {
    state_mismatch(
        &ws.name,
        Some(stored),
        tf_ws,
        "it was read with -backend-config settings that this run's -backend-config flags do \
         not name (pass the same -backend-config flags as `oxid init`)"
            .to_string(),
    )
}

/// `apply -take-over` of a remote backend's state into a SQLite file (design 0009, 4.6): two CI
/// jobs, each with a SQLite copy of its own, could each take the backend over, so a CI run is
/// refused and anyone else warned.
async fn refuse_sqlite_take_over(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
) -> Result<()> {
    if !matches!(resolve_backend_config(), StateBackendConfig::Sqlite { .. }) {
        return Ok(());
    }
    let (_, stored) = stored_source(backend, ws).await?;
    if !stored.is_some_and(|s| s.backend) && !remote_configured(Path::new(&cli.config)) {
        return Ok(());
    }
    // A detected CI system (Atlantis by its own variables), or `CI` set.
    let ci = provenance::current().provenance.initiator_kind.as_deref() == Some("ci")
        || std::env::var("CI")
            .is_ok_and(|v| !v.is_empty() && v != "0" && !v.eq_ignore_ascii_case("false"));
    let what = format!(
        "workspace \"{}\" is in {}/oxid.db, a SQLite file on this machine only: another \
         machine's copy can take the same backend over",
        ws.name, cli.working_dir
    );
    if ci {
        return Err(state::error::Refused::error(
            "mirror_workspace",
            format!(
                "-take-over from CI is refused: {what}. Take over from the shared database: set \
                 OXID_DATABASE_URL (PostgreSQL), import there, and take over once. Nothing was \
                 changed."
            ),
        ));
    }
    eprintln!(
        "{} {what}; teams set OXID_DATABASE_URL and take over from the shared database.",
        "warning:".yellow().bold()
    );
    Ok(())
}

/// `state_json` (as `export_tfstate` writes it, pretty-printed) with its top-level serial set.
fn with_serial(state_json: &str, serial: u64) -> Result<String> {
    const KEY: &str = "\n  \"serial\": ";
    let start = state_json.find(KEY).context("the export has no serial")? + KEY.len();
    let len = state_json[start..]
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(0);
    anyhow::ensure!(len > 0, "the export's serial is not a number");
    Ok(format!(
        "{}{serial}{}",
        &state_json[..start],
        &state_json[start + len..]
    ))
}

/// The Terraform workspace selected now: TF_WORKSPACE, else tofu's `.terraform/environment`.
fn selected_tf_workspace(config_path: &Path) -> Option<String> {
    let file = config_dir(config_path)
        .join(".terraform")
        .join("environment");
    (std::env::var("TF_WORKSPACE").ok().filter(|w| !w.is_empty()))
        .or_else(|| std::fs::read_to_string(file).ok())
        .map(|w| w.trim().to_string())
        .filter(|w| !w.is_empty())
}

/// `terraform.workspace` follows the Terraform workspace the oxid workspace was imported from.
async fn imported_workspace_name(
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
) -> Option<String> {
    let (_, stored) = stored_source(backend, ws).await.ok()?;
    stored?.workspace.filter(|w| w != &ws.name)
}

/// Where Terraform workspace `tf_ws` of this configuration's backend holds state, read without
/// output; `None` when it holds none, or the backend has no workspaces (http).
async fn named_tf_state(config_path: &Path, tf_ws: &str) -> Result<Option<String>> {
    let Some(c) = configured_source(config_path, &[])? else {
        return Ok(None);
    };
    let read = match &c {
        Configured::Local(s) => {
            state::backends::local::read_in(s, tf_ws, config_dir(config_path)).await?
        }
        Configured::Backend(t, _) if t == "http" => return Ok(None),
        Configured::Backend(t, s) => state::backends::read(t, s, tf_ws).await?,
    };
    Ok(read.state.map(|_| read.source))
}

/// After a first `init` of `default` read the backend: the other Terraform workspaces it has
/// that no workspace of this database holds (by stored settings hash, or a local file's
/// lineage), and how to import each. A listing that fails is one warning.
async fn hint_other_workspaces(
    backend: &dyn StateBackend,
    config_path: &Path,
    configured: Option<&Configured>,
) -> Result<()> {
    let names = match configured {
        Some(Configured::Local(settings)) => {
            state::backends::local::workspaces(settings, config_dir(config_path))
        }
        Some(Configured::Backend(t, settings)) => {
            match state::backends::workspaces(t, settings).await {
                Ok(names) => names,
                Err(e) => {
                    eprintln!(
                        "{} could not list the {t} backend's other workspaces: {e:#}",
                        "warning:".yellow().bold()
                    );
                    return Ok(());
                }
            }
        }
        None => return Ok(()),
    };
    if names.is_empty() {
        return Ok(());
    }
    let mut held = Vec::new();
    for w in backend.list_workspaces().await? {
        if let (_, Some(s)) = stored_source(backend, &w).await? {
            held.push(s);
        }
    }
    for ws in names {
        let imported = match configured {
            Some(c @ Configured::Backend(..)) => {
                let hash = c.hash(&ws);
                held.iter().any(|s| s.hash.is_some() && s.hash == hash)
            }
            Some(Configured::Local(settings)) => {
                let read = state::backends::local::read_in(settings, &ws, config_dir(config_path));
                let lineage = (read.await.ok().and_then(|r| r.state))
                    .and_then(|j| state::source::lineage_serial(&j).0);
                lineage.is_some_and(|l| held.iter().any(|s| s.lineage.as_ref() == Some(&l)))
            }
            None => false,
        };
        if !imported {
            // With OXID_WORKSPACE set, TF_WORKSPACE alone would land in that workspace.
            let into = match std::env::var("OXID_WORKSPACE") {
                Ok(v) if !v.is_empty() => " OXID_WORKSPACE=<name>",
                _ => "",
            };
            eprintln!(
                "  {} Terraform workspace \"{ws}\" has state too: import it with \
                 `TF_WORKSPACE={ws}{into} oxid init`",
                "!".yellow()
            );
        }
    }
    Ok(())
}

/// Refused (`not_initialized`) when the SQLite state database does not exist: plan, apply and
/// destroy would create an empty one (design 0009, 8).
fn refuse_uninitialized(working_dir: &str) -> Result<()> {
    if state_database_exists(working_dir) {
        return Ok(());
    }
    Err(state::error::Refused::error(
        "not_initialized",
        format!(
            "No oxid state database here ({working_dir}/oxid.db): run `oxid init` first. \
             Nothing was created."
        ),
    ))
}

/// Whether the state database exists already (a PostgreSQL one always counts).
fn state_database_exists(working_dir: &str) -> bool {
    match resolve_backend_config() {
        StateBackendConfig::Sqlite { path } => {
            Path::new(&format!("{working_dir}/{path}")).is_file()
        }
        #[allow(unreachable_patterns)] // without the postgres feature
        _ => true,
    }
}

/// The `terraform { backend }` of the configuration at `config_path`, if any.
fn configured_backend(config_path: &Path) -> Result<Option<config::types::BackendConfig>> {
    Ok(match loader::detect_mode(config_path) {
        loader::ConfigMode::Hcl => crate::hcl::parse_directory(config_path)?
            .terraform_settings
            .and_then(|t| t.backend),
        loader::ConfigMode::Yaml => None,
    })
}

/// The directory holding the configuration at `config_path` (a directory or a single file).
fn config_dir(config_path: &Path) -> &Path {
    match config_path.is_file() {
        true => config_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new(".")),
        false => config_path,
    }
}

/// The local state file of a configuration with no backend or `backend "local"`.
fn local_tfstate_path(
    dir: &Path,
    backend: Option<&config::types::BackendConfig>,
) -> std::path::PathBuf {
    match backend {
        Some(config::types::BackendConfig::Local { path: Some(p), .. }) => dir.join(p),
        _ => dir.join("terraform.tfstate"),
    }
}

/// Design 0007, 4.9: a `backend "local"` whose `path` is an expression (`path = var.p`) names a
/// file oxid cannot find, as oxid does not evaluate backend settings: refused where the file
/// would be read, rather than reading the expression's text as a path.
fn refuse_non_literal_path(backend: Option<&config::types::BackendConfig>) -> Result<()> {
    if let Some(config::types::BackendConfig::Local {
        path: Some(path),
        non_literal,
    }) = backend
    {
        if non_literal.iter().any(|a| a == "path") {
            bail!(
                "backend \"local\": `path` reads `{path}`; oxid does not evaluate backend \
                 settings. Import the state yourself: `tofu state pull | oxid import tfstate -`"
            );
        }
    }
    Ok(())
}

/// The root configuration's `terraform` settings, for a command that does not load it (`state
/// rm`, `taint`): `None` without one.
fn root_settings(cli: &Cli) -> Result<Option<config::types::TerraformSettings>> {
    let path = Path::new(&cli.config);
    if loader::detect_mode(path) != loader::ConfigMode::Hcl || !loader::has_config(path) {
        return Ok(None);
    }
    // These commands read no other part of the configuration: one that does not parse must not
    // block them (`state rm` is how a broken state is mended).
    match crate::hcl::parse_module_dir(path) {
        Ok(parsed) => Ok(parsed.terraform_settings),
        Err(e) => {
            eprintln!(
                "{} the configuration could not be read, so its encryption settings are not \
                 checked: {e:#}",
                "warning:".yellow().bold()
            );
            Ok(None)
        }
    }
}

/// Design 0007, 5.9: `encryption { state { enforced = true } }` (`target` "state") or `plan {
/// enforced = true }` ("plan") asks that the state or plan never be written unencrypted. oxid's
/// database and plan files are not encrypted by the block, so `command`, which writes them, is
/// refused.
fn refuse_enforced(
    settings: Option<&config::types::TerraformSettings>,
    target: &str,
    command: &str,
) -> Result<()> {
    refuse_unencrypted(settings, target, command, false)
}

/// [`refuse_enforced`], and with `plain` (this write is not encrypted: the workspace is not)
/// refused even when a key is configured.
fn refuse_unencrypted(
    settings: Option<&config::types::TerraformSettings>,
    target: &str,
    command: &str,
    plain: bool,
) -> Result<()> {
    let encryption = state::tofu_encryption::merge(
        settings.and_then(|t| t.encryption.clone()),
        state::tofu_encryption::from_env()?,
    );
    let enforced = match target {
        "plan" => encryption.as_ref().and_then(|e| e.plan.as_ref()),
        _ => encryption.as_ref().and_then(|e| e.state.as_ref()),
    }
    .is_some_and(|t| t.enforced);
    // oxid encrypts its state and plan files with the configured key: the backend then refuses
    // any plain write itself (`state::keys::write_keys`).
    if !enforced || (!plain && matches!(state::keys::configured(), Ok(Some(_)))) {
        return Ok(());
    }
    let what = match target {
        "plan" => "the plan file",
        _ => "state",
    };
    Err(state::error::Refused::with_details(
        "encryption_enforced",
        format!(
            "terraform.encryption.{target} sets `enforced = true`, and `{command}` would write \
             {what} unencrypted: the block names no key oxid encrypts its state with (a pbkdf2, \
             aws_kms, gcp_kms, openbao or external key provider in the `state` target's aes_gcm \
             method), or that \
             key cannot be read. Configure one (or set OXID_STATE_PASSPHRASE), or remove \
             `enforced = true`."
        ),
        serde_json::json!({ "target": target, "command": command }),
    ))
}

/// Import `state_json` into the workspace in a run of its own (`operation`, see
/// [`import_operation`]), begun first so the rows are written inside it (design 0008, 22.5).
/// The run tells plan that an empty workspace is really empty; a failed import (which wrote
/// nothing) is recorded as refused, so it does not. A `sync` over rows a copy holds replaces
/// them, as `oxid sync` does (rows Terraform deleted go); otherwise rows are only added.
async fn import_in_run(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws_id: &str,
    state_json: &str,
    source: Option<&state::source::Source>,
    operation: &'static str,
) -> Result<(
    state::models::ImportResult,
    migration::fidelity::FidelityReport,
)> {
    refuse_unknown_fields(cli, state_json)?;
    let mut provenance = with_state_source(run_provenance(None), source);
    let named_before = note_not_kept(backend, ws_id, state_json, &mut provenance).await;
    let replace = operation == "sync" && backend.count_resources(ws_id).await? > 0;
    let run = begin_run(backend, ws_id, operation, 0, &provenance).await?;
    let holder = state::lock::process_holder();
    // Its deposed objects are journaled in the import's transaction.
    let result = match replace {
        true => (backend
            .sync_tfstate(ws_id, state_json, Some(&run.id), holder)
            .await)
            .map(|r| state::models::ImportResult {
                imported: r.updated,
                skipped: 0,
                warnings: Vec::new(),
                written: r.written,
            }),
        false => (backend.import_tfstate(ws_id, state_json, Some(&run.id), holder)).await,
    };
    match result {
        Ok(r) => {
            let n = r.imported as i32;
            // Under -strict-fidelity a difference ends the run `failed` (the rows are written).
            match report_fidelity(cli, state_json, &r.written, r.skipped, named_before) {
                Ok(fidelity) => {
                    finish_run(backend, &run, "succeeded", n, 0, None, None).await?;
                    Ok((r, fidelity))
                }
                Err(e) => {
                    let message = run_error_message(&format!("{e:#}"));
                    let code = Some("unsupported");
                    let _ = finish_run(backend, &run, "failed", n, 0, code, Some(&message)).await;
                    Err(e)
                }
            }
        }
        Err(e) => {
            let message = run_error_message(&format!("{e:#}"));
            let code = Some("import_failed");
            let _ = finish_run(backend, &run, "refused", 0, 0, code, Some(&message)).await;
            Err(e)
        }
    }
}

/// The run's provenance key holding the names of the fields an import or sync did not keep.
const FIDELITY_NOT_KEPT: &str = "fidelity_not_kept";

/// Records in `provenance` which fields of `state_json` are not kept, and says whether the
/// workspace's last import or sync recorded the same ones: its report then names them in one
/// line (design 0010, 7), not again in full.
async fn note_not_kept(
    backend: &dyn StateBackend,
    ws_id: &str,
    state_json: &str,
    provenance: &mut state::models::RunProvenance,
) -> bool {
    let fields = serde_json::json!(migration::fidelity::not_kept_fields(state_json));
    let before = (backend.provenance_runs(ws_id, FIDELITY_NOT_KEPT, 1).await)
        .ok()
        .and_then(|runs| runs.into_iter().next())
        .map(|(_, v)| v);
    if let Some(d) = provenance.details.as_mut().and_then(|d| d.as_object_mut()) {
        d.insert(FIDELITY_NOT_KEPT.into(), fields.clone());
    }
    fields.as_array().is_some_and(|f| !f.is_empty()) && before == Some(fields)
}

/// `-strict-fidelity`, before an import or sync writes anything: refuse a state with fields
/// oxid does not keep (design 0010, 7).
fn refuse_unknown_fields(cli: &Cli, state_json: &str) -> Result<()> {
    if !strict_fidelity(cli) {
        return Ok(());
    }
    let unknown = migration::fidelity::unknown_fields(state_json);
    if unknown.is_empty() {
        return Ok(());
    }
    Err(state::error::Refused::with_details(
        "unsupported",
        format!(
            "-strict-fidelity: this state has fields oxid does not keep ({}). Nothing was \
             written.",
            unknown.join(", ")
        ),
        serde_json::json!({ "unknown_fields": unknown }),
    ))
}

/// `-strict-fidelity` on `init`, `import tfstate` and `sync` (design 0010, 14).
fn strict_fidelity(cli: &Cli) -> bool {
    cli.strict_fidelity
}

/// After an import or sync committed: its fidelity report on stderr (design 0010, 7); with
/// `-strict-fidelity` a difference fails the command, the rows written and the run succeeded.
/// `skipped`: instances an import left out (already in the workspace); `named_before`: see
/// [`note_not_kept`].
fn report_fidelity(
    cli: &Cli,
    state_json: &str,
    written: &state::models::Written,
    skipped: usize,
    named_before: bool,
) -> Result<migration::fidelity::FidelityReport> {
    let report = migration::fidelity::compare_skipping(state_json, written, skipped);
    for line in report.lines_named_before(named_before) {
        eprintln!("{line}");
    }
    if strict_fidelity(cli) && !report.differences.is_empty() {
        return Err(state::error::Refused::with_details(
            "unsupported",
            format!(
                "-strict-fidelity: what oxid wrote differs from the state it read at {} \
                 place(s), listed above; the rows are written and the run is recorded as \
                 failed.",
                report.differences.len()
            ),
            serde_json::json!({ "fidelity_differences": report.differences.len() }),
        ));
    }
    Ok(report)
}

/// Refuses importing again into workspace `ws` once oxid wrote to it since it was imported (or
/// synced): an import only adds rows, so it would track again what oxid destroyed and revert
/// the outputs. `force` imports anyway (not in agent mode). Read under the workspace lock.
/// `remote`: the configuration names a remote backend, so a workspace with no recorded source
/// (applied by 0.10, or created by oxid) is refused too (design 0009, 4.2, row 10).
async fn refuse_reimport(
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    force: bool,
    remote: bool,
) -> Result<()> {
    let (origin, stored) = stored_source(backend, ws).await?;
    let owned = ownership(&origin) == Ownership::Owned && (stored.is_some() || remote);
    let Some((_, op)) = origin.last_write.as_ref().filter(|_| owned) else {
        return Ok(());
    };
    match force {
        true => agent::mode::refuse_in_agent_mode("-force"),
        false => Err(state::error::Refused::error(
            "mirror_workspace",
            format!(
                "Workspace \"{}\" is oxid's, and oxid has written to it since (its last write: \
                 {op}): importing again only adds rows, so objects oxid destroyed \
                 since would be tracked again and its outputs reverted. oxid owns this \
                 workspace; to keep a workspace that mirrors Terraform state, use `oxid sync`. \
                 Pass -force to import anyway. Nothing was imported.",
                ws.name
            ),
        )),
    }
}

/// Record that the workspace's state was imported (`imported` resources, possibly none), so
/// plan knows an empty workspace is really empty.
async fn record_import(
    backend: &dyn StateBackend,
    ws_id: &str,
    imported: usize,
    source: Option<&state::source::Source>,
) -> Result<()> {
    let n = imported as i32;
    let provenance = with_state_source(run_provenance(None), source);
    let run = begin_run(backend, ws_id, "import", n, &provenance).await?;
    finish_run(backend, &run, "succeeded", n, 0, None, None).await
}

/// `p` with where its state came from, `provenance_json.state_source`.
fn with_state_source(
    mut p: state::models::RunProvenance,
    source: Option<&state::source::Source>,
) -> state::models::RunProvenance {
    if let Some(source) = source {
        let details = p
            .details
            .get_or_insert_with(|| serde_json::json!({ "v": 1 }));
        if let Some(d) = details.as_object_mut() {
            d.insert(
                state::source::KEY.into(),
                serde_json::to_value(source).unwrap_or_default(),
            );
            if ADOPT_LINEAGE.load(std::sync::atomic::Ordering::Relaxed) {
                d.insert("adopt_lineage".into(), true.into());
            }
        }
    }
    p
}

/// `-adopt-lineage` was given: recorded with the source it adopted.
static ADOPT_LINEAGE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// The saved plan an apply applies, for its run row.
struct PlanOrigin {
    sha256: String,
    made_by: Option<state::models::PlanMaker>,
}

/// Who started this run, for its row: this process's capture, its lock holder, the trace and
/// the cloud identities its providers were configured with so far, and the saved plan it
/// applies.
fn run_provenance(plan: Option<&PlanOrigin>) -> state::models::RunProvenance {
    let mut p = provenance::current().provenance.clone();
    p.holder = state::lock::process_holder().to_string();
    p.agent_id = state::lock::agent_id().map(String::from);
    let details = p
        .details
        .get_or_insert_with(|| serde_json::json!({ "v": 1 }));
    let mut source = |field: &str, label: &str| {
        if let Some(d) = details.as_object_mut() {
            let sources = d.entry("sources").or_insert_with(|| serde_json::json!({}));
            if let Some(sources) = sources.as_object_mut() {
                sources.insert(field.into(), label.into());
            }
        }
    };
    if p.trace_id.is_none() {
        p.trace_id = telemetry::trace_id();
        if p.trace_id.is_some() {
            source("trace_id", "otel");
        }
    }
    if let Some(plan) = plan {
        p.plan_sha256 = Some(plan.sha256.clone());
        source("plan_sha256", "plan");
        let mut entry = serde_json::json!({ "sha256": plan.sha256 });
        if let Some(made_by) = &plan.made_by {
            entry["made_by"] = serde_json::to_value(made_by).unwrap_or_default();
        }
        if let Some(d) = details.as_object_mut() {
            d.insert("plan".into(), entry);
        }
    }
    p.cloud_identities = provenance::cloud_identities();
    // The configuration revision, and `-allow-stale` with what it let through (design 0008, 21).
    if let Some(current) = revision::current() {
        p.revision = current.revision;
    }
    // A cutover starts after startup stored TAKE_OVER, so its apply is read here.
    if TAKE_OVER.load(std::sync::atomic::Ordering::Relaxed) || cutover_active() {
        if let Some(d) = details.as_object_mut() {
            d.insert("take_over".into(), true.into());
            if let Some(c) = cutover_run() {
                d.insert("migration".into(), c.migration_id.into());
            }
        }
    }
    if provenance::other_identity_allowed() {
        if let Some(d) = details.as_object_mut() {
            d.insert("allow_other_identity".into(), true.into());
        }
    }
    if let (Some(read), Some(d)) = (
        executor::eval::read_remote_sensitive(),
        details.as_object_mut(),
    ) {
        d.insert(READ_REMOTE_SENSITIVE.into(), read.into());
    }
    if let (Some(identity), Some(d)) = (root_identity::current(), details.as_object_mut()) {
        d.insert(
            root_identity::KEY.into(),
            serde_json::to_value(identity).unwrap_or_default(),
        );
    }
    if let (Some(warned), Some(d)) = (revision::stale_guard_warning(), details.as_object_mut()) {
        d.insert("stale_guard_warning".into(), warned);
    }
    if revision::allow_stale() {
        p.allow_stale = Some(true);
        let overridden = revision::overridden();
        if let Some(d) = details.as_object_mut() {
            d.insert("stale_overridden".into(), serde_json::json!(overridden));
        }
    }
    p
}

/// `-allow-stale`, `-allow-stale-for` and `-allow-other-identity` are for a human (team-trust
/// T2).
fn refuse_agent_override() -> Result<()> {
    if provenance::other_identity_allowed() {
        agent::mode::refuse_in_agent_mode("-allow-other-identity")?;
    }
    match revision::allow_stale() {
        true => agent::mode::refuse_in_agent_mode("-allow-stale (or -allow-stale-for)"),
        false => Ok(()),
    }
}

/// `apply -take-over` was given: recorded in the run.
static TAKE_OVER: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// What a cutover hands its take-over apply (design 0010, 9.1 step 6). Set only through
/// [`set_cutover_run`], whose guard clears it: a take-over is a cutover's exactly while this is
/// set, so nothing of it (`take_over`, the migration id) reaches a later run.
#[derive(Debug, Clone, Default, serde::Deserialize)]
#[serde(default)]
struct CutoverRun {
    /// The take-over run's id, stored in the record before the apply (step 0 matches it).
    run_id: Option<String>,
    /// Recorded in the take-over run's provenance (`details.migration`).
    migration_id: String,
    /// The cutover's `-backend-config`, for the take-over's read of the source.
    backend_config: Vec<String>,
    /// The final sync's fingerprint: the take-over's read must be that object.
    source_version: Option<state::source::SourceVersion>,
}

static CUTOVER_RUN: std::sync::Mutex<Option<CutoverRun>> = std::sync::Mutex::new(None);

/// Clears the cutover's take-over settings when dropped.
#[must_use = "the take-over is a cutover's only while the guard lives"]
struct CutoverGuard(());

impl Drop for CutoverGuard {
    fn drop(&mut self) {
        *CUTOVER_RUN.lock().unwrap_or_else(|e| e.into_inner()) = None;
    }
}

/// `oxid migration cutover`: `cmd_apply` in this process is its take-over, with `run`, until
/// the guard returned is dropped (hold it across `cmd_apply`).
fn set_cutover_run(run: CutoverRun) -> CutoverGuard {
    *CUTOVER_RUN.lock().unwrap_or_else(|e| e.into_inner()) = Some(run);
    CutoverGuard(())
}

/// The cutover's take-over settings, while a cutover applies.
fn cutover_run() -> Option<CutoverRun> {
    CUTOVER_RUN
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

/// Whether a cutover's take-over is applying in this process.
fn cutover_active() -> bool {
    cutover_run().is_some()
}

/// `migration_precondition` (`noop_plan`): a cutover's take-over that would `what`.
fn cutover_refused(
    ws: &state::models::Workspace,
    what: String,
    changed: Vec<String>,
) -> anyhow::Error {
    state::error::Refused::with_details(
        "migration_precondition",
        format!(
            "The take-over of workspace \"{}\" {what}. A cut-over moves ownership only; plan \
             with `oxid plan`, make the configuration match what Terraform applied, verify \
             again and rerun `oxid migration cutover`. Nothing was applied.",
            ws.name,
        ),
        serde_json::json!({ "precondition": "noop_plan", "changes": changed }),
    )
}

/// Before planning: a cutover's take-over plans the whole configuration with refresh, never
/// from a saved plan (design 0010, 9.1 step 6).
fn refuse_cutover_flags(
    ws: &state::models::Workspace,
    opts: &PlanOptions,
    plan_file: Option<&str>,
) -> Result<()> {
    let partial = [
        (plan_file.is_some(), "a saved plan"),
        (!opts.refresh, "-refresh=false"),
        (opts.refresh_only, "-refresh-only"),
        (!opts.targets.is_empty(), "-target"),
        (!opts.excludes.is_empty(), "-exclude"),
        (!opts.replace.is_empty(), "-replace"),
    ];
    match partial.iter().find(|(given, _)| *given) {
        Some((_, flag)) => Err(cutover_refused(
            ws,
            format!("must plan the whole configuration with refresh, not with {flag}"),
            Vec::new(),
        )),
        None => Ok(()),
    }
}

/// `migration_precondition` (`noop_plan`) for a cutover's take-over whose plan changes
/// anything (design 0010, 9.1 step 6): the addresses it would change. A data source's read and
/// a check block's read change nothing.
fn refuse_cutover_changes(
    ws: &state::models::Workspace,
    plan: &executor::engine::PlanSummary,
) -> Result<()> {
    use executor::engine::ResourceAction;
    let resources = (plan.changes.iter())
        .filter(|c| !matches!(c.action, ResourceAction::NoOp | ResourceAction::Read) || c.refreshed)
        .map(|c| c.address.clone());
    let outputs = (plan.outputs.iter())
        .filter(|o| o.action != ResourceAction::NoOp)
        .map(|o| format!("output.{}", o.name));
    let mut changed: Vec<String> = resources.chain(outputs).collect();
    changed.extend(
        plan.deposed
            .iter()
            .map(|d| format!("{} (deposed)", d.address)),
    );
    let counted = plan.imports + plan.moves() + plan.forgets;
    if changed.is_empty() && counted == 0 {
        return Ok(());
    }
    Err(cutover_refused(
        ws,
        format!(
            "is not a no-op: it changes {}",
            match changed.is_empty() {
                true => "the addresses of objects (imports or moves)".to_string(),
                false => changed.join(", "),
            }
        ),
        changed,
    ))
}

/// Just before a take-over's run is recorded (under its locks): a migration recorded since the
/// plan refuses a bare take-over (an abort or a freeze from another host during a long plan),
/// and a cutover's source is read again, still the final sync's object.
async fn recheck_take_over(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    cutover: Option<&CutoverRun>,
    backend_config: &[String],
) -> Result<()> {
    cmd::guard::refuse_take_over(backend, ws).await?;
    if let Some(c) = cutover {
        let read = refuse_backend_changed_version(cli, backend, ws, None, false, backend_config);
        refuse_other_version(ws, c, read.await?.1.as_ref())?;
    }
    Ok(())
}

/// `migration_precondition` (`fingerprint`) unless the take-over read the object the final
/// sync read (design 0010, 9.1 step 6). A read that gives no version never matches.
fn refuse_other_version(
    ws: &state::models::Workspace,
    cutover: &CutoverRun,
    read: Option<&state::source::SourceVersion>,
) -> Result<()> {
    let same = match (&cutover.source_version, read) {
        (Some(want), Some(now)) => want.same_object(now) == Some(true),
        _ => false,
    };
    if same {
        return Ok(());
    }
    Err(state::error::Refused::with_details(
        "migration_precondition",
        format!(
            "The Terraform state of workspace \"{}\" is not the one the final sync read (it \
             changed since, or its version cannot be told): the take-over would own state \
             nobody verified. Run `oxid migration cutover` again. Nothing was applied.",
            ws.name
        ),
        serde_json::json!({
            "precondition": "fingerprint",
            "expected": cutover.source_version,
            "read": read,
        }),
    ))
}

/// This apply takes the workspace over: `-take-over`, or a cutover's take-over.
fn take_over(cli: &Cli) -> bool {
    cli.take_over || cutover_active()
}

/// The workspaces of this state that were imported from Terraform state and are written by
/// oxid since (not `sync` mirrors), for `terraform_remote_state` to warn when it reads the
/// state one of them was imported from (frozen since). Best effort: a failure warns of nothing.
/// Also installs the reader of an oxid workspace's outputs (design 0009, section 7).
async fn note_managed_states(backend: &Arc<dyn StateBackend>) {
    // Weak: the process-wide reader must not keep the database open after the command ends
    // (a SQLite connection left open keeps its WAL file beside the database).
    let reader = Arc::downgrade(backend);
    executor::builtin_provider::set_output_reader(Arc::new(move |name: String| {
        let backend = reader.upgrade();
        Box::pin(async move {
            let backend = backend.context("the state database is closed")?;
            let ws = backend
                .get_workspace(&name)
                .await?
                .with_context(|| format!("there is no oxid workspace \"{name}\""))?;
            backend.list_outputs(&ws.id, Some("")).await
        })
    }));
    let backend = &**backend;
    let mut managed = Vec::new();
    for ws in backend.list_workspaces().await.unwrap_or_default() {
        let Ok((origin, Some(source))) = stored_source(backend, &ws).await else {
            continue;
        };
        let class = ownership(&origin);
        if class == Ownership::Mirror {
            continue;
        }
        managed.push(executor::builtin_provider::ManagedState {
            workspace: ws.name,
            hash: source.hash,
            lineage: source.lineage,
            written: class == Ownership::Owned,
        });
    }
    executor::builtin_provider::set_managed_states(managed);
}

/// This run's configuration revision (design 0008, 21.4), made current for the run. Warns
/// when git fails inside a repository, and fails when the configuration changed since it was
/// loaded (a checkout in between): the revision would not describe what is applied.
async fn detect_revision(cli: &Cli, workspace: &config::types::WorkspaceConfig) -> Result<()> {
    let config = Path::new(&cli.config);
    let dir = match config.is_file() {
        true => config.parent().unwrap_or(Path::new(".")),
        false => config,
    };
    let dir = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    // Local modules; those installed under `.terraform/` are pinned by their own source.
    let modules: Vec<std::path::PathBuf> = executor::engine::config_tree(workspace)
        .into_iter()
        .flat_map(|(_, ws)| ws.modules.iter().map(|m| m.dir.clone()))
        .filter(|d| !d.components().any(|c| c.as_os_str() == ".terraform"))
        .collect();
    let var_files: Vec<std::path::PathBuf> = crate::hcl::cli_vars()
        .iter()
        .filter_map(|v| match v {
            crate::hcl::CliVar::File(f) => Some(f.clone()),
            crate::hcl::CliVar::Var(_) => None,
        })
        .collect();
    let yaml = matches!(loader::detect_mode(dir), loader::ConfigMode::Yaml);
    let strict = revision::stale_guard()? == revision::StaleGuard::Strict;
    let mut current = revision::detect(dir, &modules, &var_files, yaml).await;
    current.strict = strict;
    if !current.changed_since_load.is_empty() {
        let files: Vec<String> = (current.changed_since_load.iter())
            .map(|p| p.display().to_string())
            .collect();
        bail!(
            "The configuration changed while oxid read it (a git checkout or an edit at the same \
             time?): {}. Nothing was planned or applied; run the command again.",
            files.join(", ")
        );
    }
    if let Some(e) = &current.git_error {
        let detail = format!(
            "{} is inside a git repository, but git failed: {e}\nThis run records no commit, so \
             the stale-config guard cannot check it, and resources it writes record no commit \
             for later runs to check. For \"dubious ownership\" (a checkout owned by another \
             user, as in many CI containers), run `git config --global --add safe.directory \
             <path>`.",
            dir.display()
        );
        match output::json_ui::enabled() {
            true => output::json_ui::warn_later("git failed in this repository", &detail),
            false => eprintln!(
                "\n{} git failed in this repository\n{detail}\n",
                "Warning:".yellow().bold()
            ),
        }
    }
    revision::set_current(current);
    Ok(())
}

/// Refuse with `pin_not_satisfied` unless this run's commit contains the workspace's pin
/// (design 0008, 21.6).
async fn check_pin(ws: &state::models::Workspace, apply: bool) -> Result<()> {
    let (Some(pin), Some(current)) = (&ws.pin, revision::current()) else {
        return Ok(());
    };
    match revision::check_pin(&current, pin, apply).await {
        None => Ok(()),
        Some(why) => Err(state::error::Refused::with_details(
            "pin_not_satisfied",
            format!(
                "Workspace \"{}\" is pinned to commit {}{why}. Or run `oxid workspace unpin`.",
                ws.name,
                revision::short(&pin.commit)
            ),
            serde_json::json!({
                "pin": {"commit": pin.commit, "advance": pin.advance},
                "current_commit": current.revision.commit,
                "current_dirty": current.revision.dirty,
            }),
        )),
    }
}

/// After a successful apply in advance mode, under its locks: the pin moves to this run's commit
/// (design 0008, 21.6), by compare and set from the pin it checked. A partial apply does not.
/// A full apply with no changes in advance mode: the pin still moves to this commit, which
/// the infrastructure now wholly matches. Under the workspace lock, as an advancing apply, and
/// recorded as an `apply` run with the move.
async fn advance_pin_unchanged(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    opts: &PlanOptions,
) -> Result<()> {
    let commit = revision::current().and_then(|c| c.revision.commit);
    let moves = (ws.pin.as_ref())
        .is_some_and(|p| p.advance && commit.is_some() && commit.as_ref() != Some(&p.commit));
    if !moves || !opts.targets.is_empty() || !opts.excludes.is_empty() {
        return Ok(());
    }
    let all = [state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
    let locks = acquire_run_locks(backend, &ws.id, &all, cli.lock_timeout).await?;
    let moved = async {
        // The pin as it is now, checked again: it may have moved meanwhile.
        let ws_now = backend.get_workspace(&ws.name).await?.unwrap_or(ws.clone());
        let (Some(pin), Some(to)) = (ws_now.pin.clone(), commit.clone()) else {
            return Ok(());
        };
        if !pin.advance || pin.commit == to {
            return Ok(());
        }
        check_pin(&ws_now, true).await?;
        let record = serde_json::json!({ "from": pin.commit, "to": to });
        let provenance = with_pin_record(run_provenance(None), record);
        let run = begin_run(backend, &ws.id, "apply", 0, &provenance).await?;
        let advanced = advance_pin(backend, &ws_now, opts).await;
        let status = if advanced.is_ok() {
            "succeeded"
        } else {
            "failed"
        };
        finish_run(backend, &run, status, 0, 0, None, None).await?;
        advanced
    }
    .await;
    release_run_locks(backend, &locks).await;
    moved
}

async fn advance_pin(
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    opts: &PlanOptions,
) -> Result<()> {
    let (Some(pin), Some(current)) = (&ws.pin, revision::current()) else {
        return Ok(());
    };
    // Set to stay put since this run took its locks.
    if !pin.advance {
        return Ok(());
    }
    let (Some(commit), tree) = (current.revision.commit, current.revision.tree) else {
        return Ok(());
    };
    if !opts.targets.is_empty() || !opts.excludes.is_empty() {
        eprintln!(
            "{} the pin of workspace \"{}\" stays at {}: a -target or -exclude apply applies only part of commit {}.",
            "warning:".yellow().bold(),
            ws.name,
            revision::short(&pin.commit),
            revision::short(&commit)
        );
        return Ok(());
    }
    if commit == pin.commit {
        return Ok(());
    }
    let new = state::models::Pin {
        commit: commit.clone(),
        tree,
        advance: true,
    };
    let moved = backend
        .set_workspace_pin(
            &ws.id,
            Some(&new),
            Some(&pin.commit),
            state::lock::process_holder(),
        )
        .await
        .context("advancing the workspace pin failed")?;
    match moved {
        true => println!(
            "Workspace \"{}\" pin advanced to {}.",
            ws.name,
            revision::short(&commit)
        ),
        false => eprintln!(
            "{} the pin of workspace \"{}\" was changed during this apply, so it was not advanced to {}.",
            "warning:".yellow().bold(),
            ws.name,
            revision::short(&commit)
        ),
    }
    Ok(())
}

/// Debug builds: with `OXID_TEST_BARRIER=<path>`, wait between plan and locks until `<path>`
/// exists, after creating `<path>.ready.<pid>` (design 0008, 21.8).
fn test_barrier() {
    #[cfg(debug_assertions)]
    if let Ok(path) = std::env::var("OXID_TEST_BARRIER") {
        let _ = std::fs::write(format!("{path}.ready.{}", std::process::id()), "");
        let started = std::time::Instant::now();
        while !Path::new(&path).exists() && started.elapsed().as_secs() < 60 {
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
    }
}

/// The stale-write guard (design 0008, 21.5) over `plan`'s changes, on the rows as stored now:
/// refuses with `stale_config` (unless `-allow-stale`), prints the warnings and notes, and
/// tells the writers which rows keep their writer. `quiet`: refuse only, print nothing (a check
/// before the prompt that is made again under the locks).
async fn stale_guard(
    backend: &dyn StateBackend,
    ws_id: &str,
    plan: &executor::engine::PlanSummary,
    quiet: bool,
) -> Result<()> {
    use executor::engine::ResourceAction as A;
    use revision::Check;
    let Some(current) = revision::current() else {
        return Ok(());
    };
    if plan.refresh_only {
        return Ok(());
    }
    let rows = backend
        .list_resources(ws_id, &ResourceFilter::default())
        .await?;
    let rows: std::collections::HashMap<&str, &state::models::ResourceState> =
        rows.iter().map(|r| (r.address.as_str(), r)).collect();
    let creates: Vec<String> = (plan.changes.iter())
        .filter(|c| c.action == A::Create || c.importing.is_some())
        .map(|c| c.address.clone())
        .collect();
    let deleted = backend.deleted_by(ws_id, &creates).await?;
    // Who wrote each row, for the refusal (team-trust T4).
    let run_ids: Vec<String> = (rows.values().map(|r| &r.revision))
        .chain(deleted.values())
        .filter_map(|r| r.run_id.clone())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let writers = backend.run_writers(&run_ids).await?;
    let mut items = Vec::new();
    for c in &plan.changes {
        if executor::engine::is_data_address(&c.address) || c.refreshed {
            continue;
        }
        let row = rows.get(c.moved_from.as_deref().unwrap_or(&c.address));
        // A `moved` block or a changed `lifecycle { destroy }` rewrites the row's writer.
        let rewrites = c.save_skip_destroy.is_some() || c.moved_from.is_some();
        let check = revision::classify(&c.action, row.is_some(), c.importing.is_some(), rewrites);
        let (action, kind, writer) = match (check, row) {
            (Check::Row(action, kind), Some(r)) => (action, kind, r.revision.clone()),
            (Check::Recreate, _) => match deleted.get(&c.address) {
                Some(w) => ("re-create", revision::Kind::Removal, w.clone()),
                None => continue,
            },
            (Check::Row(..), None) | (Check::Exempt(_), _) => continue,
        };
        let run = writer
            .run_id
            .as_ref()
            .and_then(|id| writers.get(id))
            .cloned();
        items.push(revision::Item {
            address: c.address.clone(),
            action,
            kind,
            writer,
            run,
            last_write: row.map(|r| r.updated_at.clone()),
        });
    }
    let outcome = revision::guard(&current, items).await;
    // `-allow-stale` lets every refusal through, `-allow-stale-for` only its addresses.
    let refused: Vec<revision::Finding> = (outcome.refused.iter())
        .filter(|f| !revision::stale_allowed(&f.address, f.writer.run_id.as_deref()))
        .cloned()
        .collect();
    if !refused.is_empty() {
        return Err(state::error::Refused::with_details(
            "stale_config",
            format!(
                "Refusing to change resources last written from a configuration this one does \
                 not contain:\n{}\n{}",
                revision::describe(&current, &refused),
                stale_hint(&current, &refused, &creates)
            ),
            revision::details(&current, &refused),
        ));
    }
    revision::set_keep(outcome.keep);
    revision::set_warned(&outcome.warned);
    revision::set_overridden(
        (outcome.refused.iter())
            .map(|f| (f.address.clone(), f.writer.run_id.clone()))
            .collect(),
    );
    if quiet {
        return Ok(());
    }
    let warn = |summary: &str, detail: String| match output::json_ui::enabled() {
        true => output::json_ui::warn_later(summary, &detail),
        false => eprintln!("\n{} {summary}\n{detail}\n", "Warning:".yellow().bold()),
    };
    if !outcome.refused.is_empty() {
        warn(
            "-allow-stale: changing resources last written from a configuration this one does not contain",
            revision::describe(&current, &outcome.refused),
        );
    }
    if !outcome.warned.is_empty() {
        warn(
            "Changing resources whose last writer cannot be checked (they keep that writer)",
            revision::warned_text(&current, &outcome.warned),
        );
    }
    // Also without a commit when git failed inside a repository: the guard is not on there,
    // and should not look on (outside a repository it is off, as documented).
    let checking = current.revision.commit.is_some() || current.git_error.is_some();
    if outcome.unrecorded > 0 && checking {
        let this = match current.revision.commit {
            Some(_) => "",
            None => " This run records no commit either (git failed), so nothing it writes can be checked later.",
        };
        warn(
            "Some changes cannot be checked for stale configuration",
            format!(
                "{} of the resources this plan changes have no recorded configuration revision \
                 (written before oxid 0.11, imported from Terraform state, or from outside a git \
                 repository).{this}",
                outcome.unrecorded
            ),
        );
    }
    if !outcome.runs_gone.is_empty() {
        warn(
            "Some last writers' runs are no longer recorded",
            format!(
                "The runs that last wrote {} were deleted from the runs table, so whether a later \
                 run changed them from another commit cannot be checked, and only commits made \
                 after their last write count as containing their writer. Keep runs that last \
                 wrote a resource (see docs/concurrency.md).",
                outcome.runs_gone.join(", ")
            ),
        );
    }
    Ok(())
}

/// What to do about a `stale_config` refusal: the narrowest way forward first (team-trust T4).
fn stale_hint(
    current: &revision::Current,
    refused: &[revision::Finding],
    creates: &[String],
) -> String {
    let mut hint = match current.revision.commit {
        None if current.git_error.is_some() => "Fix git in this repository (for \"dubious \
                 ownership\", `git config --global --add safe.directory <path>`, or run as the \
                 checkout's owner) and plan again: oxid then checks that it contains the commits \
                 that wrote these resources."
            .to_string(),
        None => "Run from a git checkout of this configuration: oxid then checks that it contains \
                 the commits that wrote these resources."
            .to_string(),
        Some(_) => "Merge or rebase onto those commits and plan again (or fetch the full history)."
            .to_string(),
    };
    // Only removals of addresses this configuration no longer declares: its new resources can
    // still be created alone.
    let creates: Vec<&String> = (creates.iter())
        .filter(|a| !refused.iter().any(|f| &f.address == *a))
        .collect();
    if !creates.is_empty()
        && refused
            .iter()
            .all(|f| matches!(f.action, "delete" | "forget"))
    {
        let targets: Vec<String> = creates.iter().map(|a| format!("-target={a}")).collect();
        hint.push_str(&format!(
            " To create only your new resources now: `oxid apply {}`.",
            targets.join(" ")
        ));
    }
    let only: Vec<String> = (refused.iter())
        .map(|f| format!("-allow-stale-for={}", f.address))
        .collect();
    hint.push_str(&format!(
        " To apply this configuration over them anyway (taking them over, e.g. after a squash \
         merge of the branch that wrote them), a human passes {} once (or -allow-stale for \
         every one), recorded in the run: those resources then record this commit, and later \
         changes from it or its descendants need no flag.",
        only.join(" ")
    ));
    hint
}

/// `call` (a run's row at its start and end, releasing its locks) bounded on the client side,
/// so a database gone silent does not hang the run's start or exit.
async fn bounded_call<T>(call: impl std::future::Future<Output = Result<T>>) -> Result<T> {
    // The pool's wait for a connection (PostgreSQL, `OXID_PG_ACQUIRE_TIMEOUT_SECS`), then 30 s
    // for the statement itself; 2 s once the database is known gone or a second interrupt
    // asked to stop now (the errored file is written already).
    let deadline = match executor::journal::database_down() || state::lock::stopping_now() {
        true => std::time::Duration::from_secs(2),
        false => executor::journal::acquire_wait() + std::time::Duration::from_secs(30),
    };
    match tokio::time::timeout(deadline, call).await {
        Ok(done) => done,
        Err(_) => bail!("the state database did not answer within {deadline:?}"),
    }
}

/// The error code of a failed apply or destroy run: `interrupted` when an interrupt stopped it.
fn failed_code() -> &'static str {
    match state::lock::signalled() {
        true => "interrupted",
        false => "apply_failed",
    }
}

/// A run row being written: its id, operation, and when it began.
struct Run {
    id: String,
    workspace_id: String,
    operation: &'static str,
    started: std::time::Instant,
}

/// The run this process has begun and not finished: (workspace id, run id). An exit that skips
/// `finish_run` (a second Ctrl-C) finishes it there, so it is not left `running` with no lock
/// (nothing would ever reap it, and its operations would keep blocking their addresses).
static OPEN_RUN: std::sync::Mutex<Option<(String, String)>> = std::sync::Mutex::new(None);

fn open_run() -> std::sync::MutexGuard<'static, Option<(String, String)>> {
    OPEN_RUN.lock().unwrap_or_else(|p| p.into_inner())
}

/// After a second interrupt (the work was dropped): finish the open run as interrupted, or, if
/// the database refuses, mark this process's runs crashed (`release_holder`). Bounded; best
/// effort.
async fn finish_dropped_run(working_dir: &str) {
    let Some((workspace_id, run_id)) = open_run().take() else {
        return;
    };
    let finished = async {
        let backend = open_backend_as(working_dir, false, false).await?;
        let message = "interrupted twice: stopped at once, without waiting for providers";
        let failed =
            (backend.complete_run(&run_id, "failed", 0, 0, Some("interrupted"), Some(message)))
                .await;
        if failed.is_err() {
            backend
                .release_holder(&workspace_id, state::lock::process_holder())
                .await?;
        }
        anyhow::Ok(())
    };
    if let Err(e) = bounded_call(finished).await {
        eprintln!(
            "{} run {run_id} could not be recorded as finished ({e:#}); run `oxid state unlock --run {run_id}`.",
            "warning:".yellow().bold()
        );
    }
}

/// `provenance` with its [`READ_REMOTE_SENSITIVE`] entry: a run that read no
/// `terraform_remote_state` (a state edit, an import, a sync) carries the newest state-writing
/// run's value forward, `null` when none is known.
async fn with_remote_read(
    backend: &dyn StateBackend,
    workspace_id: &str,
    provenance: &state::models::RunProvenance,
) -> Result<state::models::RunProvenance> {
    let mut p = provenance.clone();
    let Some(d) = p.details.as_mut().and_then(|d| d.as_object_mut()) else {
        return Ok(p);
    };
    if !d.contains_key(READ_REMOTE_SENSITIVE) {
        let newest = backend.remote_sensitive_reads(workspace_id).await?.newest;
        d.insert(READ_REMOTE_SENSITIVE.into(), newest.into());
    }
    Ok(p)
}

/// Start a run: its row, the root span's `oxid.run.id`, and the `run.started` audit event.
async fn begin_run(
    backend: &dyn StateBackend,
    workspace_id: &str,
    operation: &'static str,
    resources_planned: i32,
    provenance: &state::models::RunProvenance,
) -> Result<Run> {
    begin_run_as(
        backend,
        workspace_id,
        None,
        operation,
        resources_planned,
        provenance,
    )
    .await
}

/// `provenance` with the `kid` of the workspace's current data key (design 0010, 12.1 and
/// 16.2), for a state-writing run or an `encryption disable` (before it removes the key): the
/// evidence that the workspace was encrypted. Unchanged for other runs or plain workspaces.
async fn with_kid(
    backend: &dyn StateBackend,
    workspace_id: &str,
    operation: &str,
    mut provenance: state::models::RunProvenance,
) -> state::models::RunProvenance {
    let writes = !state::models::NON_WRITING_OPERATIONS.contains(&operation)
        || operation.starts_with("encryption disable");
    if !writes {
        return provenance;
    }
    // Best effort: a login that may not read the key table still runs (the write that unlocks
    // the key refuses on its own).
    let rows = match backend.encryption_keys(workspace_id).await {
        Ok(rows) => rows,
        Err(e) => {
            tracing::debug!(error = %format!("{e:#}"), "no kid recorded in the run");
            return provenance;
        }
    };
    let current = rows.iter().find(|r| r.retired_at.is_none());
    if let (Some(key), Some(d)) = (
        current,
        provenance.details.as_mut().and_then(|d| d.as_object_mut()),
    ) {
        d.insert("kid".into(), key.kid.clone().into());
    }
    provenance
}

/// [`begin_run`] with the run's id chosen by the caller (a cutover's stored run id, design
/// 0010, 9.1), else a new one.
async fn begin_run_as(
    backend: &dyn StateBackend,
    workspace_id: &str,
    run_id: Option<&str>,
    operation: &'static str,
    resources_planned: i32,
    provenance: &state::models::RunProvenance,
) -> Result<Run> {
    stdout::run_started();
    let started = std::time::Instant::now();
    let provenance = with_remote_read(backend, workspace_id, provenance).await?;
    let provenance = &with_kid(backend, workspace_id, operation, provenance).await;
    // Bounded as the run's end is: a database gone silent must not hang its start either.
    let id = bounded_call(async {
        // Debug builds: a database that never answers the run's first record.
        if executor::test_fault("hang-start-run", "run") {
            std::future::pending::<()>().await;
        }
        match run_id {
            Some(id) => {
                backend
                    .start_run_with_id(workspace_id, id, operation, resources_planned, provenance)
                    .await
            }
            None => {
                backend
                    .start_run(workspace_id, operation, resources_planned, provenance)
                    .await
            }
        }
    })
    .await?;
    record_on_root(&id, provenance);
    telemetry::audit_run_started(provenance, &id, operation);
    *open_run() = Some((workspace_id.to_string(), id.clone()));
    executor::kill_at(operation, "begun");
    Ok(Run {
        id,
        workspace_id: workspace_id.to_string(),
        operation,
        started,
    })
}

/// The run's id, and the saved plan it applies, on the root span: no child span is open at
/// any run site.
fn record_on_root(run_id: &str, provenance: &state::models::RunProvenance) {
    let root = tracing::Span::current();
    root.record("oxid.run.id", run_id);
    if let Some(sha256) = &provenance.plan_sha256 {
        root.record("oxid.plan.sha256", sha256.as_str());
    }
}

/// Complete a run, and emit `run.completed` whether or not its row could be written: the event
/// reports the run's outcome, and a lost row write must not also lose the audit record.
async fn finish_run(
    backend: &dyn StateBackend,
    run: &Run,
    status: &str,
    resources_succeeded: i32,
    resources_failed: i32,
    error_code: Option<&str>,
    // A refusal's, as `record_refusal` records it, or a failed apply's errors (masked)
    error_message: Option<&str>,
) -> Result<()> {
    executor::kill_at(run.operation, "written");
    let written = bounded_call(backend.complete_run(
        &run.id,
        status,
        resources_succeeded,
        resources_failed,
        error_code,
        error_message,
    ))
    .await;
    if open_run().as_ref().is_some_and(|(_, id)| *id == run.id) {
        *open_run() = None;
    }
    // Its own row refused (crashed meanwhile, `lease_expired`, while this machine slept): its
    // operations are over now, so it is marked as such (`unlocked`), not left blocking them.
    if written.is_err() {
        let released = backend.release_holder(&run.workspace_id, state::lock::process_holder());
        if let Err(e) = bounded_call(released).await {
            tracing::warn!(error = %format!("{e:#}"), "Failed to release this run's holder");
        }
    }
    telemetry::audit_run_completed(
        &run.id,
        run.operation,
        status,
        error_code,
        resources_succeeded,
        resources_failed,
        run.started,
    );
    executor::kill_at(run.operation, "finished");
    written
}

/// Whether workspace `ws_id` holds state, or a run wrote it (an import or apply, even if it is
/// empty now: destroyed), or recorded where it came from. A run that wrote nothing (an import
/// killed before it committed) does not count.
async fn state_written(backend: &dyn StateBackend, ws_id: &str) -> Result<bool> {
    if backend.count_resources(ws_id).await? > 0 {
        return Ok(true);
    }
    let origin = backend.workspace_origin(ws_id).await?;
    Ok(origin.last_write.is_some() || origin.source.is_some())
}

/// Refuse to plan an empty workspace whose configuration has Terraform state that was never
/// imported (no run ever wrote it): every resource would be planned as a duplicate create.
/// `default` is refused when the configuration's state may exist; another workspace when its
/// own Terraform workspace's state does (`terraform.tfstate.d/<ws>`, `env:/<ws>/<key>`, ...),
/// read to find out: a new Terraform workspace starts empty.
async fn check_state_imported(
    cli: &Cli,
    workspace: &config::types::WorkspaceConfig,
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
) -> Result<()> {
    use config::types::BackendConfig;
    if cli.allow_empty_state || state_written(backend, &ws.id).await? {
        return Ok(());
    }
    if ws.name != DEFAULT_WORKSPACE {
        let tf_ws = tf_workspace(&ws.name);
        let name = &ws.name;
        let found = named_tf_state(Path::new(&cli.config), &tf_ws)
            .await
            .with_context(|| {
                format!(
                    "Workspace \"{name}\" is empty and was never imported, and the state of \
                     Terraform workspace \"{tf_ws}\" could not be checked; run `OXID_WORKSPACE=\
                     {name} oxid init`, or pass --allow-empty-state if it really is empty"
                )
            })?;
        if let Some(source) = found {
            let pin = match tf_ws == *name {
                true => String::new(),
                false => format!("TF_WORKSPACE={tf_ws} "),
            };
            bail!(
                "Workspace \"{name}\" is empty, but Terraform workspace \"{tf_ws}\" has state \
                 ({source}) that was never imported, so every resource would be planned as \
                 new.\n  Run `{pin}OXID_WORKSPACE={name} oxid init` first, which imports it, or \
                 pass --allow-empty-state if that state really is empty."
            );
        }
        return Ok(());
    }
    let configured = workspace
        .terraform_settings
        .as_ref()
        .and_then(|t| t.backend.as_ref());
    // Where its state file is cannot be known: it may hold state.
    refuse_non_literal_path(configured).context(
        "The workspace is empty and was never imported; pass --allow-empty-state if that state \
         really is empty",
    )?;
    let source = match configured {
        None | Some(BackendConfig::Local { .. }) => {
            let path = local_tfstate_path(Path::new(&workspace.root_dir), configured);
            path.is_file().then(|| path.display().to_string())
        }
        Some(BackendConfig::S3 { bucket, key, .. }) => Some(format!("s3://{bucket}/{key}")),
        Some(BackendConfig::Other { backend_type, .. }) => {
            Some(format!("the {backend_type} backend"))
        }
    };
    if let Some(source) = source {
        // `oxid init` only where it can read that backend; otherwise the pull that works.
        let readable = match configured {
            Some(BackendConfig::Other { backend_type, .. }) => matches!(
                backend_type.as_str(),
                "gcs" | "http" | "pg" | "remote" | "cloud" | "local"
            ),
            _ => true,
        };
        let fix = match readable {
            true => "Run `oxid init` first, which imports it".to_string(),
            false => format!(
                "Import it through tofu: `TF_WORKSPACE={} tofu state pull | oxid import \
                 tfstate -`",
                ws.name
            ),
        };
        bail!(
            "Workspace \"{}\" is empty, but the configuration has Terraform state ({}) that \
             was never imported, so every resource would be planned as new.\n  \
             {fix}, or pass --allow-empty-state if that state really is empty.",
            ws.name,
            source
        );
    }
    Ok(())
}

/// The warning for `-target` or `-exclude` (as OpenTofu's), naming the resources the plan
/// leaves out that read an attribute of an instance it updates or replaces: they keep values
/// computed from the old object until they are planned too.
fn warn_targeting(
    workspace: &config::types::WorkspaceConfig,
    opts: &PlanOptions,
    plan: &executor::engine::PlanSummary,
) {
    if opts.targets.is_empty() && opts.excludes.is_empty() {
        return;
    }
    // Only a warning: a failure to work out the list does not stop the run.
    let stale = left_out_dependents(workspace, plan).unwrap_or_else(|e| {
        tracing::warn!(error = %format!("{e:#}"), "Failed to list the dependents -target leaves out");
        Vec::new()
    });
    print_targeting(&stale, false, !opts.excludes.is_empty());
}

/// OpenTofu's deprecation warnings after a plan, each once: a deprecated root variable given a
/// value (always), then those collected while planning the module calls, unless
/// `-deprecation=module:none`.
fn warn_deprecations(
    cli: &Cli,
    workspace: &config::types::WorkspaceConfig,
    plan: &executor::engine::PlanSummary,
) {
    let root = (workspace.variables.iter().filter(|v| v.from_input)).filter_map(|v| {
        Some(executor::engine::Warning {
            summary: "Deprecated variable used from the root module".to_string(),
            detail: format!(
                "The root variable \"{}\" is deprecated with the following message: {}",
                v.name,
                v.deprecated.as_ref()?
            ),
        })
    });
    // shortcut: `module:local` shows every module call's warnings, as a collected warning does
    // not say whether its call's source is local; filter there once it does.
    let modules = match cli.deprecation.as_deref() {
        Some("module:none") => &[][..],
        _ => &plan.deprecations[..],
    };
    let mut shown: Vec<executor::engine::Warning> = Vec::new();
    for w in root.chain(modules.iter().cloned()) {
        if shown.contains(&w) {
            continue;
        }
        match output::json_ui::enabled() {
            true => output::json_ui::warn_later(&w.summary, &w.detail),
            false => eprintln!(
                "\n{} {}\n\n{}\n",
                "Warning:".yellow().bold(),
                w.summary,
                w.detail
            ),
        }
        shown.push(w);
    }
}

/// The `-target` (or, with `exclude`, `-exclude`) warning, listing `stale`: dependents left
/// out (see [`warn_targeting`]). A destroy takes the targets' dependents too, and keeps what the
/// excluded depend on.
fn print_targeting(stale: &[String], destroy: bool, exclude: bool) {
    output::json_ui::warn_later(
        "Resource targeting is in effect",
        "You are creating a plan with either the -target option or the -exclude option, which means that the result of this plan may not represent all of the changes requested by the current configuration.\n\nThe -target and -exclude options are not for routine use, and are provided only for exceptional situations such as recovering from errors or mistakes, or when oxid specifically suggests to use it as part of an error message.",
    );
    if output::json_ui::enabled() {
        return;
    }
    // OpenTofu's summary line, as the probes compare it.
    let warning = "Warning:".yellow().bold();
    if destroy && exclude {
        eprintln!(
            "\n{warning} Resource targeting is in effect: the excluded resources and what they \
             depend on are kept, everything else is planned for destruction; run `oxid plan` to \
             see what else is pending.\n"
        );
    } else if destroy {
        eprintln!(
            "\n{warning} Resource targeting is in effect: only the targeted resources and those \
             that depend on them are planned for destruction; run `oxid plan` to see what else \
             is pending.\n"
        );
    } else if stale.is_empty() && exclude {
        eprintln!(
            "\n{warning} Resource targeting is in effect: the excluded resources and what \
             depends on them are left out of this plan; run `oxid plan` to see what else is \
             pending.\n"
        );
    } else if stale.is_empty() {
        eprintln!(
            "\n{warning} Resource targeting is in effect: only the targeted resources and what \
             they depend on are planned; run `oxid plan` to see what else is pending.\n"
        );
    } else {
        eprintln!(
            "\n{warning} Resource targeting is in effect, and it leaves out resources that read \
             an attribute this run changes. They keep the old values until they are planned too \
             (plan them too, or run `oxid plan`):"
        );
        for address in stale {
            eprintln!("  - {address}");
        }
        eprintln!();
    }
}

/// The resources a targeted plan leaves out whose configuration references an instance it
/// updates or replaces, sorted.
fn left_out_dependents(
    workspace: &config::types::WorkspaceConfig,
    plan: &executor::engine::PlanSummary,
) -> Result<Vec<String>> {
    use executor::engine::ResourceAction;
    let changes = |c: &&executor::engine::PlannedChange| {
        matches!(c.action, ResourceAction::Update | ResourceAction::Replace)
    };
    if !plan.changes.iter().any(|c| changes(&c)) {
        return Ok(Vec::new());
    }
    let provider_map = executor::engine::build_provider_map(workspace);
    let var_defaults = executor::engine::build_variable_defaults(workspace)?;
    // For a warning: data values untyped (a set read as a list) only fail it.
    let scope = executor::engine::EvalScope::default();
    let built =
        executor::engine::plan_graph(workspace, &provider_map, &var_defaults, plan, &scope)?;
    let (graph, node_map) = (built.graph, built.nodes);
    let planned: std::collections::HashSet<&str> =
        plan.changes.iter().map(|c| c.address.as_str()).collect();
    let mut stale: Vec<String> = plan
        .changes
        .iter()
        .filter(changes)
        .filter_map(|c| node_map.get(c.address.as_str()))
        .flat_map(|&idx| dag::resource_graph::edges_out(&graph, idx))
        .filter(|(_, e)| matches!(e, dag::resource_graph::DependencyEdge::Implicit))
        .map(|(n, _)| &graph[n])
        // Outputs depending on the targets are planned with them.
        .filter(|n| matches!(n, dag::resource_graph::DagNode::Resource { .. }))
        .map(|n| n.address())
        .filter(|a| !planned.contains(a))
        .map(str::to_string)
        .collect();
    stale.sort();
    stale.dedup();
    Ok(stale)
}

/// How to make a new plan in place of a stale one: the same command, with the same plan options
/// (and plan file). A plan made from a checkout older than the change that made this one stale
/// would revert that change.
fn replan_advice(opts: &PlanOptions, plan_file: Option<&str>, auto_approve: bool) -> String {
    let flag = |name: &str, values: &[String]| -> String {
        (values.iter())
            .map(|v| format!(" {}", shell_word(&format!("-{name}={v}"))))
            .collect()
    };
    let t = format!(
        "{}{}{}{}",
        if opts.refresh_only {
            " -refresh-only"
        } else {
            ""
        },
        flag("target", &opts.targets),
        flag("exclude", &opts.excludes),
        flag("replace", &opts.replace)
    );
    let run = match plan_file {
        Some(f) => {
            let f = shell_word(f);
            format!("`oxid plan{t} -out={f}`, then `oxid apply {f}`")
        }
        None => format!(
            "`oxid apply{t}{}`",
            if auto_approve { " -auto-approve" } else { "" }
        ),
    };
    // An Atlantis workflow step (it sets these for each step): plans are made by a comment.
    if std::env::var_os("PULL_NUM").is_some() && std::env::var_os("PLANFILE").is_some() {
        return "Plan again: comment `atlantis plan` on the pull request, then `atlantis apply`."
            .to_string();
    }
    format!(
        "Plan again: run {run}, with the same -var, -var-file, -c and -w options as before. Pull \
         first if your checkout may be older than the change that made this plan stale: a plan \
         made from it would revert that change."
    )
}

/// `s` as one shell word: quoted unless every character is safe unquoted (brackets are not,
/// in zsh).
fn shell_word(s: &str) -> String {
    let safe = |c: char| c.is_ascii_alphanumeric() || "_-.,/:=@+".contains(c);
    match s.chars().all(safe) {
        true => s.to_string(),
        false => format!("'{}'", s.replace('\'', "'\\''")),
    }
}

async fn cmd_plan(
    cli: &Cli,
    opts: &PlanOptions,
    json: bool,
    out_file: Option<&str>,
) -> Result<bool> {
    let (targets, destroy) = (opts.targets.as_slice(), opts.destroy);
    let mut workspace = load_selected_workspace(cli)?;
    if out_file.is_some() {
        refuse_enforced(
            workspace.terraform_settings.as_ref(),
            "plan",
            "oxid plan -out",
        )?;
    }
    // Hashed with the configuration just loaded: an edit during the plan must not be bound to it.
    let digests = out_file
        .map(|_| plan_file::digests(cli, &workspace))
        .transpose()?;
    // Without a lock file a provider release between plan and apply would go unnoticed.
    if matches!(digests, Some((_, None))) && !configured_providers(&workspace).is_empty() {
        bail!(
            "-out needs .terraform.lock.hcl to bind the plan to its provider versions: run `oxid init` first."
        );
    }

    // Validate count/for_each references before planning
    let validation_errors = dag::validation::validate_count_references(&workspace);
    if !validation_errors.is_empty() {
        dag::validation::print_validation_errors(&validation_errors);
        bail!("Validation failed.");
    }

    // After the configuration is checked: its errors come first.
    refuse_uninitialized(&cli.working_dir)?;
    let backend: Arc<dyn StateBackend> = Arc::from(open_backend_read(&cli.working_dir).await?);
    backend.initialize_read().await?;

    let ws = selected_workspace(cli, &*backend).await?;
    if let Some(name) = imported_workspace_name(&*backend, &ws).await {
        workspace.workspace_name = name;
    }
    if let Err(e) = refuse_agent_override() {
        let operation = state::models::PLAN_OPERATION;
        return Err(record_refusal(&*backend, &ws.id, operation, None, e).await);
    }
    let other_root = match refuse_other_root(cli, &*backend, &ws, RootCheck::Plan, &[]).await {
        Ok(pending) => pending,
        Err(e) => {
            let operation = state::models::PLAN_OPERATION;
            return Err(record_refusal(&*backend, &ws.id, operation, None, e).await);
        }
    };
    // A plan writes no state: on a database it may only read, reaping is skipped.
    if let Err(e) = reap_dead_runs(&*backend, &ws.id).await {
        if !read_only(&*backend) {
            return Err(e);
        }
        tracing::debug!(error = %format!("{e:#}"), "Dead runs were not reaped (read-only)");
    }
    check_pending(cli, &*backend, &ws.id, None, true).await?;
    cmd::guard::watch(cli, &*backend, &ws).await?;
    check_state_imported(cli, &workspace, &*backend, &ws).await?;
    detect_revision(cli, &workspace).await?;
    note_managed_states(&backend).await;
    // Destroy and refresh-only plans are not checked (design 0008, 21.7).
    let pinned = match destroy || opts.refresh_only {
        true => Ok(()),
        false => check_pin(&ws, false).await,
    };
    if let Err(e) = pinned {
        return Err(
            record_refusal(&*backend, &ws.id, state::models::PLAN_OPERATION, None, e).await,
        );
    }

    // With --json, stdout carries only the JSON plan: progress goes to stderr.
    let progress_to_stderr = json.then(StdoutToStderr::new).transpose()?;
    let pm = Arc::new(provider_manager(&cli.working_dir));
    warn_dev_overrides(&pm, false)?;
    let engine = ResourceEngine::new(pm, cli.parallelism)
        .mask_unchanged(json || out_file.is_some())
        .working_dir(&cli.working_dir);

    // A refusal of the plan (a lazy `unsupported`, design 0007 3, 6.6) is a refused run.
    // Only a refusal: a plan wrote no run row for any other error (a busy database included).
    let plan = match engine.plan(&workspace, &*backend, &ws.id, opts).await {
        Ok(plan) => plan,
        Err(e) if refusal(&e).is_some() => {
            let operation = state::models::PLAN_OPERATION;
            return Err(record_refusal(&*backend, &ws.id, operation, None, e).await);
        }
        Err(e) => return Err(e),
    };
    note_unread_remote(&plan, &workspace, opts);
    engine.shutdown().await?;
    if let Some(pending) = &other_root {
        if let Err(e) = decide_root(&ws, pending, RootCheck::Plan, &plan, false) {
            let operation = state::models::PLAN_OPERATION;
            return Err(record_refusal(&*backend, &ws.id, operation, None, e).await);
        }
    }
    // Refused plans are shown (a reviewer sees what was refused) and never saved.
    if !destroy {
        if let Err(e) = stale_guard(&*backend, &ws.id, &plan, false).await {
            drop(progress_to_stderr);
            if !json && !output::json_ui::enabled() {
                output::formatter::print_resource_plan(&plan, targets);
            }
            let operation = state::models::PLAN_OPERATION;
            return Err(record_refusal(&*backend, &ws.id, operation, None, e).await);
        }
    }
    // A plan does not promise a change its apply refuses (`quarantined`).
    if let Err(e) = refuse_quarantined(cli, &*backend, &ws.id, &plan, opts).await {
        drop(progress_to_stderr);
        if !json && !output::json_ui::enabled() {
            output::formatter::print_resource_plan(&plan, targets);
        }
        let operation = state::models::PLAN_OPERATION;
        return Err(record_refusal(&*backend, &ws.id, operation, None, e).await);
    }

    // Save plan to file if -out is specified: owner-only (it holds sensitive values)
    if let (Some(path), Some((config_sha256, lock_sha256))) = (out_file, digests) {
        if plan_file::lock_digest()? != lock_sha256 {
            bail!(
                ".terraform.lock.hcl changed during the plan (a provider was added to it), so the plan was not saved: run `oxid plan -out` again."
            );
        }
        let mut provenance = run_provenance(None);
        let p = &provenance;
        let made_by = state::models::PlanMaker {
            invocation_id: p.invocation_id.clone(),
            initiator_kind: p.initiator_kind.clone(),
            actor: p.actor.clone(),
            actor_source: p.actor_source.clone(),
            agent: p.agent.clone(),
            ci_system: p.ci_system.clone(),
            ci_run_url: p.ci_run_url.clone(),
            vcs_commit: p.vcs_commit.clone(),
            reason: p.reason.clone(),
            trace_id: p.trace_id.clone(),
        };
        let keys = state::keys::write_keys(&*backend, &ws.id).await?;
        let mut saved = plan_file::SavedPlan {
            oxid_version: env!("CARGO_PKG_VERSION").to_string(),
            workspace: ws.name.clone(),
            workspace_id: ws.id.clone(),
            config_sha256,
            lock_sha256,
            destroy,
            targets: targets.to_vec(),
            excludes: opts.excludes.clone(),
            replace: opts.replace.clone(),
            refresh_only: opts.refresh_only,
            ephemeral_variables: plan_file::ephemeral_variables(&workspace),
            // Their commitments, filled in by `plan_file::write`.
            variables: Default::default(),
            var_options: plan_file::var_options(),
            made_by: Some(provenance::sanitize_plan_maker(made_by)),
            revision: revision::current().map(|c| c.revision),
            secrets: Vec::new(),
            read_remote_sensitive: executor::eval::read_remote_sensitive(),
            show_refused: {
                let reads = backend.remote_sensitive_reads(&ws.id).await?;
                let current = executor::eval::read_remote_sensitive() == Some(true);
                state::models::remote_values_refused(
                    reads,
                    declares_remote_state(&workspace),
                    current,
                )
            },
            allow_stale_for: match cli.allow_stale {
                // -allow-stale is not carried: it names no address.
                true => Vec::new(),
                false => revision::overridden_writers(),
            },
            cloud_identities: provenance::cloud_identities(),
            plan: &plan,
            sha256: String::new(),
        };
        let db = sqlite_database(&cli.working_dir);
        let key = state::commit_key::for_workspace(&*backend, &ws.id, db.as_deref()).await?;
        let sha256 = plan_file::write(path, &mut saved, keys.as_deref(), key.as_ref(), &workspace)?;
        // Then its run row, best effort: the file does not need it (it names its maker).
        provenance.plan_sha256 = Some(sha256);
        let planned = (plan.creates + plan.updates + plan.deletes + plan.replaces) as i32;
        record_plan_run(&*backend, &ws.id, &provenance, planned).await;
        println!(
            "\nSaved plan to {}. To view: {}. To apply exactly this plan: {}",
            path.bold(),
            format!("oxid show {}", path).cyan(),
            format!("oxid apply {}", path).cyan(),
        );
    }

    drop(progress_to_stderr);
    if json && plan_json_has_sensitive(&output::formatter::plan_json(&plan)) {
        refuse_secret_output("`oxid plan --json`")?;
    }
    if json {
        refuse_remote_sensitive(&*backend, &ws.id, Some(&workspace), "`oxid plan --json`").await?;
    }
    if json {
        output::formatter::print_plan_json(&plan);
    } else if output::json_ui::enabled() {
        output::json_ui::refresh_only_drift(&plan);
        output::json_ui::plan(&plan, false);
        output::json_ui::check_results(&plan.checks);
    } else {
        output::formatter::print_resource_plan(&plan, targets);
        output::formatter::print_check_results(&plan.checks);
    }
    match destroy {
        true if !targets.is_empty() || !opts.excludes.is_empty() => {
            print_targeting(&[], true, !opts.excludes.is_empty())
        }
        _ => warn_targeting(&workspace, opts, &plan),
    }
    warn_deprecations(cli, &workspace, &plan);
    output::json_ui::flush_warnings();
    Ok(plan.has_changes()
        || plan
            .outputs
            .iter()
            .any(|o| o.action != executor::engine::ResourceAction::NoOp))
}

/// How long `plan -out` waits for its run row: PostgreSQL's pool and statement timeouts are
/// much longer, and the plan never waits on its row for long (design 0006, 3.4).
const PLAN_RUN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Record a `plan -out` run, best effort: a failure is one warning and never fails the plan.
async fn record_plan_run(
    backend: &dyn StateBackend,
    workspace_id: &str,
    provenance: &state::models::RunProvenance,
    planned: i32,
) {
    let warning = "warning:".yellow().bold();
    let recorded = tokio::time::timeout(PLAN_RUN_TIMEOUT, async {
        if executor::test_fault("fail-plan-run", "plan") {
            bail!("injected plan run failure");
        }
        backend
            .record_plan_run(workspace_id, provenance, planned)
            .await
    })
    .await;
    match recorded {
        Ok(Ok(run_id)) => {
            record_on_root(&run_id, provenance);
            telemetry::audit_run_started(provenance, &run_id, state::models::PLAN_OPERATION);
        }
        Ok(Err(e)) => eprintln!("{warning} the plan was saved, but its run was not recorded: {e:#}"),
        // The INSERT may still complete after this.
        Err(_) => eprintln!(
            "{warning} the plan was saved, but recording its run did not finish within {}s; it may not have been recorded",
            PLAN_RUN_TIMEOUT.as_secs()
        ),
    }
}

/// Sends stdout to stderr until dropped: every print, including the engine's progress lines.
struct StdoutToStderr(Option<std::fs::File>);

impl StdoutToStderr {
    fn new() -> Result<Self> {
        Ok(Self(Some(os_process::redirect_stdout(false)?)))
    }
}

impl Drop for StdoutToStderr {
    fn drop(&mut self) {
        if let Some(saved) = self.0.take() {
            os_process::restore_stdout(saved);
        }
    }
}

/// Write `data` to `path`, readable by the owner only (0600 on Unix), replacing the file.
/// A child process without oxid's own secrets (provenance::child_env's list).
trait RemoveOxidSecrets {
    fn envs_remove_oxid_secrets(&mut self) -> &mut Self;
}

impl RemoveOxidSecrets for std::process::Command {
    fn envs_remove_oxid_secrets(&mut self) -> &mut Self {
        for name in provenance::child_env(|k| std::env::var(k).ok()).1 {
            self.env_remove(name);
        }
        self
    }
}

/// Write `data` to `path`, owner-only, whole or not at all: a new private file beside it, then
/// renamed over it, so a process stopped midway (a second Ctrl-C while the errored file is
/// rewritten) leaves the old file or the new one, never none or a truncated one.
fn write_private_file(path: &Path, data: &[u8]) -> Result<()> {
    use std::io::Write;
    let name = path
        .file_name()
        .map(|n| n.to_string_lossy())
        .unwrap_or_default();
    let temp = path.with_file_name(format!(".{name}.{}.tmp", uuid::Uuid::new_v4().simple()));
    let written = (|| {
        let mut file = private_fs::create_new(&temp)?;
        file.write_all(data)?;
        file.sync_all()?;
        std::fs::rename(&temp, path)
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    Ok(written?)
}

async fn cmd_show(cli: &Cli, plan_file: &str, json: bool) -> Result<()> {
    use executor::engine::PlanSummary;

    let saved = plan_file::read_plan_file(plan_file, &mut None)?;
    let plan: PlanSummary = saved.plan;

    // From the file alone (its plan read a sensitive remote output), then as for the state;
    // the human form too, which shows the plan's values.
    if agent::mode::agent_mode() {
        let what = match json {
            true => format!("`oxid show -json {plan_file}`"),
            false => format!("`oxid show {plan_file}`"),
        };
        if saved.show_refused || saved.read_remote_sensitive == Some(true) {
            return Err(remote_sensitive_refusal(&what));
        }
        // As for the state, when the plan's workspace is in this directory's database; from
        // another directory the file's own flag decided.
        if state_database_exists(&cli.working_dir) {
            let backend = open_backend_read(&cli.working_dir).await?;
            backend.initialize_read().await?;
            let here = backend.list_workspaces().await?;
            if here.iter().any(|w| w.id == saved.workspace_id) {
                let config = load_selected_workspace(cli).ok();
                refuse_remote_sensitive(&*backend, &saved.workspace_id, config.as_ref(), &what)
                    .await?;
            }
        }
    }
    if json {
        let what = format!("`oxid show -json {plan_file}`");
        if plan_json_has_sensitive(&output::formatter::plan_json(&plan)) {
            refuse_secret_output(&what)?;
        }
        output::formatter::print_plan_json(&plan);
    } else {
        output::formatter::print_resource_plan(&plan, &[]);
    }
    Ok(())
}

async fn cmd_apply(
    cli: &Cli,
    opts: &PlanOptions,
    auto_approve: bool,
    plan_file: Option<&str>,
) -> Result<()> {
    let targets = opts.targets.as_slice();
    // Debug builds: this apply runs as a cutover's take-over (tests of its `noop_plan` stop),
    // with what the cutover would hand it as `OXID_TEST_CUTOVER_RUN` (JSON) when set.
    let _cutover = match executor::test_fault("cutover", "apply") {
        true => match std::env::var("OXID_TEST_CUTOVER_RUN") {
            Ok(run) => Some(set_cutover_run(serde_json::from_str(&run)?)),
            // A cutover flag without the run it hands over: never a take-over.
            Err(_) => bail!("a cutover's take-over needs its run (OXID_TEST_CUTOVER_RUN)"),
        },
        false => None,
    };
    tracing::info!(
        event = "command.apply",
        config = %cli.config,
        auto_approve = auto_approve,
        targets = ?targets,
        plan_file = ?plan_file,
        "Starting apply"
    );
    // A saved plan is applied as it was made: its options are the plan's.
    let given = [
        ("-target", !targets.is_empty()),
        ("-exclude", !opts.excludes.is_empty()),
        ("-replace", !opts.replace.is_empty()),
        ("-refresh-only", opts.refresh_only),
    ];
    if let (Some(_), Some((flag, _))) = (plan_file, given.iter().find(|(_, g)| *g)) {
        bail!("{flag} cannot be used with a saved plan: plan with {flag} and -out instead.");
    }
    let cutover = cutover_run();
    let (force, backend_config) = match (&cli.command, &cutover) {
        // A cutover's take-over reads the source with the cutover's -backend-config.
        (_, Some(c)) => (false, c.backend_config.as_slice()),
        (
            Commands::Apply {
                force,
                backend_config,
                ..
            },
            None,
        ) => (*force, backend_config.as_slice()),
        _ => (false, &[][..]),
    };
    if !backend_config.is_empty() && !take_over(cli) {
        bail!("-backend-config is read by -take-over only");
    }
    // A saved plan was approved when it was saved, as in Terraform.
    let auto_approve = auto_approve || plan_file.is_some();
    if output::json_ui::enabled() && !auto_approve {
        bail!(
            "Plan file or auto-approve required\noxid cannot ask for interactive approval when -json is set. You can either apply a saved plan file, or enable the -auto-approve option."
        );
    }
    if !auto_approve {
        require_input(cli)?;
    }
    let mut workspace = load_selected_workspace(cli)?;
    let mut operation = match opts.refresh_only {
        true => state::models::operation::REFRESH,
        false => "apply",
    };
    let command = match opts.refresh_only {
        true => "oxid refresh",
        false => "oxid apply",
    };
    refuse_enforced(workspace.terraform_settings.as_ref(), "state", command)?;
    let here = plan_file
        .map(|_| plan_file::digests(cli, &workspace))
        .transpose()?;

    // Validate count/for_each references before applying
    let validation_errors = dag::validation::validate_count_references(&workspace);
    if !validation_errors.is_empty() {
        dag::validation::print_validation_errors(&validation_errors);
        bail!("Validation failed.");
    }

    // After the configuration is checked: its errors come first.
    refuse_uninitialized(&cli.working_dir)?;
    let backend: Arc<dyn StateBackend> = Arc::from(open_backend(&cli.working_dir).await?);
    backend.initialize().await?;

    let ws = selected_workspace(cli, &*backend).await?;
    if let Some(name) = imported_workspace_name(&*backend, &ws).await {
        workspace.workspace_name = name;
    }
    if let Err(e) = refuse_agent_override() {
        return Err(record_refusal(&*backend, &ws.id, operation, None, e).await);
    }
    // `refresh` and `apply -refresh-only` are refused on any difference (design 0009, 5.2).
    let kind = match opts.refresh_only {
        true => RootCheck::Other,
        false => RootCheck::Apply { targeted: false },
    };
    let other_root = match refuse_other_root(cli, &*backend, &ws, kind, backend_config).await {
        Ok(pending) => pending,
        Err(e) => return Err(record_refusal(&*backend, &ws.id, operation, None, e).await),
    };
    // A mirror of Terraform state is written by `sync` only, until a human's `apply -take-over`.
    let mirror = match take_over(cli) && !opts.refresh_only {
        true => {
            async {
                agent::mode::refuse_in_agent_mode("-take-over")?;
                cmd::guard::refuse_take_over(&*backend, &ws).await?;
                refuse_sqlite_take_over(cli, &*backend, &ws).await?;
                let read = refuse_backend_changed_version(
                    cli,
                    &*backend,
                    &ws,
                    None,
                    force,
                    backend_config,
                );
                let (_, version) = read.await?;
                match &cutover {
                    Some(c) => refuse_other_version(&ws, c, version.as_ref()),
                    None => Ok(()),
                }
            }
            .await
        }
        false => refuse_mirror(cli, &*backend, &ws).await,
    };
    if let Err(e) = mirror {
        return Err(record_refusal(&*backend, &ws.id, operation, None, e).await);
    }
    // Before planning (provider calls): a cutover's take-over plans everything, with refresh.
    if cutover.is_some() {
        if let Err(e) = refuse_cutover_flags(&ws, opts, plan_file) {
            return Err(record_refusal(&*backend, &ws.id, operation, None, e).await);
        }
    }
    check_state_imported(cli, &workspace, &*backend, &ws).await?;
    detect_revision(cli, &workspace).await?;
    note_managed_states(&backend).await;
    if plan_file.is_none() && !opts.refresh_only {
        if let Err(e) = check_pin(&ws, true).await {
            return Err(record_refusal(&*backend, &ws.id, operation, None, e).await);
        }
    }
    // The keys this apply writes with, before planning: a new workspace's key is made now, and
    // a login that may not make it (a PostgreSQL writer) is refused before any provider call.
    if let Err(e) = state::keys::write_keys(&*backend, &ws.id).await {
        return Err(record_refusal(&*backend, &ws.id, operation, None, e).await);
    }

    let pm = Arc::new(provider_manager(&cli.working_dir));
    warn_dev_overrides(&pm, false)?;
    let engine = ResourceEngine::new(pm, cli.parallelism)
        .mask_unchanged(false)
        .working_dir(&cli.working_dir);

    // Plan first, or the saved plan
    let (plan, plan_opts, origin) = match (plan_file, here) {
        (Some(path), Some(here)) => {
            let mut origin = None;
            // Read once: the bytes checked below are the bytes applied.
            let data = match plan_file::read_plan_data(path) {
                Ok(d) => d,
                Err(e) => return Err(record_refusal(&*backend, &ws.id, operation, None, e).await),
            };
            // An encrypted workspace's plans are written sealed: a plain one was swapped in.
            let sealed = state::crypto::file_envelope(&data).is_some();
            if !sealed && state::keys::read_keys(&*backend, &ws.id).await?.is_some() {
                let e = state::error::Refused::error(
                    "plan_file_invalid",
                    format!(
                        "{path} is not encrypted, and workspace \"{}\" is: oxid writes its plans \
                         encrypted, so this file was not written by `oxid plan -out` here. Plan \
                         again.",
                        ws.name
                    ),
                );
                return Err(record_refusal(&*backend, &ws.id, operation, None, e).await);
            }
            let db = sqlite_database(&cli.working_dir);
            let key = state::commit_key::for_workspace(&*backend, &ws.id, db.as_deref());
            let key = match key.await {
                Ok(key) => key,
                Err(e) => return Err(record_refusal(&*backend, &ws.id, operation, None, e).await),
            };
            let saved = plan_file::saved_plan_for(
                path,
                data,
                here,
                key.as_ref(),
                &ws,
                &workspace,
                &mut origin,
            );
            match saved {
                Ok((plan, saved)) => (plan, saved, origin),
                Err(e) => {
                    return Err(
                        record_refusal(&*backend, &ws.id, operation, origin.as_ref(), e).await,
                    )
                }
            }
        }
        // A refusal of the plan (a lazy `unsupported`, design 0007 3, 6.6) is a refused run.
        _ => match engine.plan(&workspace, &*backend, &ws.id, opts).await {
            Ok(plan) => (plan, opts.clone(), None),
            Err(e) if refusal(&e).is_some() => {
                return Err(record_refusal(&*backend, &ws.id, operation, None, e).await)
            }
            Err(e) => return Err(e),
        },
    };
    // A saved plan's apply keeps what its plan recorded (`saved_plan_for`): its options here
    // are rebuilt, so they would not say whether that plan refreshed.
    if plan_file.is_none() {
        note_unread_remote(&plan, &workspace, &plan_opts);
    }
    if plan_opts.refresh_only {
        operation = state::models::operation::REFRESH;
    }
    // A cutover's take-over changes nothing but who owns the workspace (design 0010, 9.1 step
    // 6): its plan, with refresh, must have no change, resources or outputs, else it stops here,
    // before any provider applies anything.
    if cutover.is_some() {
        if let Err(e) = refuse_cutover_changes(&ws, &plan) {
            engine.shutdown().await?;
            return Err(record_refusal(&*backend, &ws.id, operation, origin.as_ref(), e).await);
        }
    }
    // Refused, and its warnings printed, before anything is shown or asked (design 0008, 21.5);
    // checked again under the locks (quietly, unless a saved plan was not checked here).
    // The guard's step 2 on the plan applied, a saved one's options included.
    let decided = match (&other_root, plan_opts.refresh_only) {
        (None, _) => Ok(()),
        (Some(pending), true) => decide_root(&ws, pending, RootCheck::Other, &plan, false),
        (Some(pending), false) => {
            let targeted = !plan_opts.targets.is_empty() || !plan_opts.excludes.is_empty();
            let kind = RootCheck::Apply { targeted };
            decide_root(&ws, pending, kind, &plan, take_over(cli))
        }
    };
    let checked = match (decided, plan_file) {
        (Err(e), _) => Err(e),
        (Ok(()), Some(_)) if plan_opts.refresh_only => Ok(()),
        (Ok(()), Some(_)) => check_pin(&ws, true).await,
        (Ok(()), None) => stale_guard(&*backend, &ws.id, &plan, false).await,
    };
    if let Err(e) = checked {
        engine.shutdown().await?;
        return Err(record_refusal(&*backend, &ws.id, operation, origin.as_ref(), e).await);
    }
    // A plan made stale by another run is made again with the same command.
    let replan = replan_advice(&plan_opts, plan_file, auto_approve);
    // Shown before the prompt; applied without one, once the locks are taken and the plan is
    // known not to be stale, so a refused apply prints only the refusal.
    let show_plan = || {
        match output::json_ui::enabled() {
            true => {
                output::json_ui::refresh_only_drift(&plan);
                output::json_ui::plan(&plan, plan_file.is_some());
                output::json_ui::check_results(&plan.checks);
            }
            false => {
                output::formatter::print_resource_plan(&plan, &[]);
                // Before a prompt, as OpenTofu; applied without one, the apply's own results
                // follow (the checks run again), unless nothing is applied.
                if !auto_approve || !plan.has_changes() {
                    output::formatter::print_check_results(&plan.checks);
                }
            }
        }
        warn_targeting(&workspace, &plan_opts, &plan);
        warn_deprecations(cli, &workspace, &plan);
    };
    // Resource versions the plan is based on (read with the states it planned from);
    // re-checked after locking so a concurrent apply between plan and lock cannot be
    // silently overwritten.
    // A moved instance's version is that of its row at the old address.
    let planned_versions: std::collections::HashMap<String, i64> = plan
        .changes
        .iter()
        .filter_map(|c| {
            let address = c.moved_from.as_ref().unwrap_or(&c.address);
            Some((address.clone(), c.prior_version?))
        })
        .collect();
    if !auto_approve {
        show_plan();
    }
    reap_dead_runs(&*backend, &ws.id).await?;
    if let Err(e) = check_pending(cli, &*backend, &ws.id, Some(&plan), true).await {
        engine.shutdown().await?;
        return Err(record_refusal(&*backend, &ws.id, operation, origin.as_ref(), e).await);
    }

    if !plan.has_changes() {
        if auto_approve {
            show_plan();
        }
        // Output changes alone are saved below (the plan listed them), once confirmed.
        if plan
            .outputs
            .iter()
            .all(|o| o.action == executor::engine::ResourceAction::NoOp)
        {
            println!("\n{}", "No changes. Infrastructure is up-to-date.".green());
        } else if !auto_approve && !confirm_apply(cli, &ws.name)? {
            engine.shutdown().await?;
            bail!("Apply cancelled.");
        }
        let types = engine.state_types(&workspace).await;
        engine.shutdown().await?;
        // Not in a cutover's take-over: its rows stay the state verified until it is recorded
        // (the next apply saves the upgraded forms).
        if cutover.is_none() {
            save_upgraded_states(&*backend, &ws.id, &plan, &planned_versions, None).await;
        }
        // A take-over is a run of its own even when nothing changes: oxid owns it from here.
        // The whole workspace changes hands, so under its lock: a login scoped to part of it
        // (a PostgreSQL module writer) is refused. So is a moved root's whole apply, which
        // records the root's new place, on a workspace oxid owns already: a run here would make
        // a copy or a never-written workspace oxid's, so there the first apply that changes
        // something records it.
        let record_move = root_move_unrecorded()
            && ownership(&stored_source(&*backend, &ws).await?.0) == Ownership::Owned;
        if (take_over(cli) || record_move) && !plan_opts.refresh_only {
            let run_id = cutover.as_ref().and_then(|c| c.run_id.as_deref());
            let taken = async {
                if take_over(cli) {
                    recheck_take_over(cli, &*backend, &ws, cutover.as_ref(), backend_config)
                        .await?;
                }
                let provenance = run_provenance(None);
                let run = begin_run_as(&*backend, &ws.id, run_id, "apply", 0, &provenance).await?;
                finish_run(&*backend, &run, "succeeded", 0, 0, None, None).await
            };
            if let Err(e) = with_workspace_lock(cli, &*backend, &ws.id, taken).await {
                return Err(record_refusal(&*backend, &ws.id, operation, None, e).await);
            }
        }
        if !plan_opts.refresh_only {
            clear_dirty_marks(&*backend, &ws.id, &plan, &planned_versions).await;
        }

        // Still evaluate and show the outputs when no resource changes
        {
            let data_states: Vec<(String, serde_json::Value)> = plan
                .changes
                .iter()
                .filter(|c| executor::engine::is_data_address(&c.address))
                .filter_map(|c| Some((c.address.clone(), c.planned_state.clone()?)))
                .collect();
            // As OpenTofu, also when nothing changed.
            let summary = "Apply complete! Resources: 0 added, 0 changed, 0 destroyed.";
            let unchanged = plan
                .outputs
                .iter()
                .all(|o| o.action == executor::engine::ResourceAction::NoOp);
            // Changed outputs are a state write: in a run, under the workspace lock (as every
            // write, design 0008, 22.5). A login that may not take it (a PostgreSQL module
            // writer) shows them unstored, once said.
            let all = [state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
            let locks = match unchanged {
                true => None,
                false => match acquire_run_locks(&*backend, &ws.id, &all, cli.lock_timeout).await {
                    Ok(locks) => Some(locks),
                    Err(e) if agent::codes::resolve(&e) == "write_not_permitted" => {
                        eprintln!(
                            "{} root outputs were not stored: {e:#}",
                            "warning:".yellow().bold()
                        );
                        None
                    }
                    Err(e) => {
                        return Err(record_refusal(
                            &*backend,
                            &ws.id,
                            operation,
                            origin.as_ref(),
                            e,
                        )
                        .await)
                    }
                },
            };
            if let Some(locks) = locks {
                let stored = hold_run_locks(&*backend, &locks, async {
                    let provenance = run_provenance(origin.as_ref());
                    let run = begin_run(&*backend, &ws.id, operation, 0, &provenance).await?;
                    let stored = store_outputs(
                        &workspace,
                        &backend,
                        &ws.id,
                        &data_states,
                        &plan,
                        Some(state::lock::process_holder()),
                        types,
                        Some(&summary),
                        None,
                        true,
                    )
                    .await;
                    let (status, code) = match &stored {
                        Ok(()) => ("succeeded", None),
                        Err(_) => ("failed", Some(failed_code())),
                    };
                    let done = finish_run(&*backend, &run, status, 0, 0, code, None).await;
                    stored?;
                    done
                })
                .await;
                release_run_locks(&*backend, &locks).await;
                stored?;
            } else {
                store_outputs(
                    &workspace,
                    &backend,
                    &ws.id,
                    &data_states,
                    &plan,
                    None,
                    types,
                    Some(&summary),
                    None,
                    false,
                )
                .await?;
            }
        }
        // Only once the outputs are stored: one that fails leaves the pin where it was.
        if !plan_opts.refresh_only {
            advance_pin_unchanged(cli, &*backend, &ws, &plan_opts).await?;
        }
        if plan_opts.refresh_only {
            emit_refreshed(&plan);
        }
        return Ok(());
    }

    if !auto_approve && !confirm_apply(cli, &ws.name)? {
        engine.shutdown().await?;
        bail!("Apply cancelled.");
    }

    // Lock only what this run changes (a move: both addresses), so applies on disjoint
    // resources can run concurrently against the same state.
    let mut changed: Vec<String> = plan
        .changes
        .iter()
        .filter(|c| {
            // A refreshed or imported object is a `NoOp` that writes its row.
            c.moved_from.is_some()
                || c.refreshed
                || c.importing.is_some()
                || !matches!(
                    c.action,
                    executor::engine::ResourceAction::NoOp | executor::engine::ResourceAction::Read
                )
        })
        .flat_map(|c| [Some(c.address.clone()), c.moved_from.clone()])
        .flatten()
        .collect();
    // Only check reads: they write nothing, but the outputs are stored under a lock. Only then,
    // so other applies do not wait on the checks' data sources.
    if changed.is_empty() {
        changed = (plan.changes.iter())
            .filter(|c| c.action_reason.as_deref() == Some("read_because_check_nested"))
            .map(|c| c.address.clone())
            .collect();
    }
    // A saved plan's providers are configured here, before the locks, as a fresh plan's
    // were: its run row then records their cloud identities (design 0006, 5.1).
    if plan_file.is_some() {
        if let Err(e) = engine.initialize_providers(&workspace).await {
            let _ = engine.shutdown().await;
            return Err(e);
        }
    }
    // A workspace whose pin advances applies one run at a time (design 0008, 21.6).
    let advancing = !plan_opts.refresh_only && ws.pin.as_ref().is_some_and(|p| p.advance);
    let mut lock_addresses = changed.clone();
    // The addresses of the deposed objects it destroys too.
    lock_addresses.extend(plan.deposed.iter().map(|d| d.address.clone()));
    // A take-over changes the whole workspace's owner: its lock too (see above).
    if advancing || (take_over(cli) && !plan_opts.refresh_only) {
        lock_addresses.push(state::models::WORKSPACE_LOCK_ADDRESS.to_string());
    }
    test_barrier();
    let locks = match acquire_run_locks(&*backend, &ws.id, &lock_addresses, cli.lock_timeout).await
    {
        Ok(locks) => locks,
        Err(e) => {
            return Err(record_refusal(&*backend, &ws.id, operation, origin.as_ref(), e).await)
        }
    };

    let applied = hold_run_locks(&*backend, &locks, async {
        // Again under the locks: a run that held them while we planned may have died since.
        if let Err(e) = check_pending(cli, &*backend, &ws.id, Some(&plan), false).await {
            return Err(record_refusal(&*backend, &ws.id, operation, origin.as_ref(), e).await);
        }
        // The pin as it is now, and the guard on the rows as they are now (design 0008, 21.5).
        let ws_now = backend.get_workspace(&ws.name).await?.unwrap_or(ws.clone());
        let pinned = match plan_opts.refresh_only {
            true => Ok(()),
            false if ws_now.pin.as_ref().is_some_and(|p| p.advance) && !advancing => {
                Err(state::error::Refused::error(
                    "lock_held",
                    format!(
                        "Workspace \"{}\" was set to advance its pin while this run planned, so \
                         applies to it now run one at a time: run the apply again.",
                        ws.name
                    ),
                ))
            }
            false => check_pin(&ws_now, true).await,
        };
        let guarded = match pinned {
            Ok(()) => stale_guard(&*backend, &ws.id, &plan, plan_file.is_none()).await,
            Err(e) => Err(e),
        };
        if let Err(e) = guarded {
            return Err(record_refusal(&*backend, &ws.id, operation, origin.as_ref(), e).await);
        }
        let current = backend.get_resource_versions(&ws.id, &changed).await?;
        if let Some(address) = changed
            .iter()
            .find(|a| planned_versions.get(*a) != current.get(*a))
        {
            let e = state::error::Refused::error(
                "plan_stale",
                format!(
                    "{address} changed in state after this plan was made (another run?). {replan}"
                ),
            );
            return Err(record_refusal(&*backend, &ws.id, operation, origin.as_ref(), e).await);
        }
        output::json_ui::set_applying(&plan);
        let mut provenance = run_provenance(origin.as_ref());
        // The pin this apply advances, if it succeeds (team-trust T5).
        if let (true, Some(pin), Some(to)) = (
            advancing && plan_opts.targets.is_empty() && plan_opts.excludes.is_empty(),
            ws_now.pin.as_ref(),
            revision::current().and_then(|c| c.revision.commit),
        ) {
            if pin.commit != to {
                let record = serde_json::json!({ "from": pin.commit, "to": to });
                provenance = with_pin_record(provenance, record);
            }
        }
        // A cutover's take-over reaches here only with reads to run (check blocks): its run is
        // the one the cutover chose, after the same checks as the no-change take-over's.
        if let Some(c) = &cutover {
            recheck_take_over(cli, &*backend, &ws, Some(c), backend_config).await?;
        }
        let run = begin_run_as(
            &*backend,
            &ws.id,
            cutover.as_ref().and_then(|c| c.run_id.as_deref()),
            operation,
            (plan.creates + plan.updates + plan.deletes + plan.replaces) as i32,
            &provenance,
        )
        .await?;
        let run_id = run.id.as_str();
        set_errored_sink(&cli.working_dir, &ws, run_id);

        let summary = match engine
            .apply(
                &workspace,
                Arc::clone(&backend),
                &ws.id,
                &plan,
                Some(run_id),
                // Without a prompt the plan is shown only once it is known not to be stale,
                // so a refused apply prints only the refusal.
                || {
                    if auto_approve {
                        show_plan()
                    }
                },
            )
            .await
        {
            Ok(summary) => summary,
            Err(e) => {
                // Refused by the engine's own staleness checks before it changed anything:
                // recorded with its message, as `record_refusal` records one.
                let (status, code, message, e) = match refusal(&e) {
                    Some(r) => {
                        // A read held by another run is not a stale plan: no advice to plan again.
                        let e = match r.code {
                            "lock_held" => state::error::Refused {
                                code: r.code,
                                message: r.message.clone(),
                                details: r.details.clone(),
                            }
                            .into(),
                            _ => state::error::Refused {
                                code: r.code,
                                message: format!("{} {replan}", r.message),
                                details: r.details.clone(),
                            }
                            .into(),
                        };
                        let message = Some(run_error_message(&format!("{e:#}")));
                        (state::models::run_status::REFUSED, r.code, message, e)
                    }
                    None => {
                        let message = run_error_message(&format!("{e:#}"));
                        ("failed", failed_code(), Some(message), e)
                    }
                };
                let _ = finish_run(
                    &*backend,
                    &run,
                    status,
                    0,
                    0,
                    Some(code),
                    message.as_deref(),
                )
                .await;
                return Err(e);
            }
        };
        if let Some(e) = state_write_failed(cli, &ws, run_id, &summary) {
            let failed = summary.failed as i32;
            let code = Some("state_write_failed");
            let _ = finish_run(&*backend, &run, "failed", 0, failed, code, None).await;
            return Err(e);
        }
        save_upgraded_states(&*backend, &ws.id, &plan, &planned_versions, Some(run_id)).await;

        // Skipped nodes (after a failure or an interrupt) mean the run did not finish.
        let status = if summary.failed == 0 && summary.skipped == 0 {
            "succeeded"
        } else {
            "failed"
        };
        let total_succeeded = summary
            .results
            .iter()
            .filter(|r| r.status == dag::walker::NodeStatus::Succeeded)
            .filter(|r| {
                plan.changes.iter().any(|c| {
                    c.address == r.address
                        && (c.refreshed
                            || c.importing.is_some()
                            || !matches!(
                                c.action,
                                executor::engine::ResourceAction::NoOp
                                    | executor::engine::ResourceAction::Read
                            ))
                })
            })
            .count() as i32;
        // Outputs (and dropping those no longer configured) still under the locks and in the
        // run, from the state this run saved: not once another run may hold them. Not after
        // a failure, an interrupt or lost locks (the run stopped). The summary follows the
        // outputs' evaluation, as in OpenTofu: an output that fails reports only its error.
        let after = async {
            if summary.failed == 0 && !state::lock::stop_requested() {
                let data_states: Vec<(String, serde_json::Value)> = summary
                    .results
                    .iter()
                    .filter(|r| executor::engine::is_data_address(&r.address))
                    .filter_map(|r| Some((r.address.clone(), r.outputs.clone()?)))
                    .collect();
                store_outputs(
                    &workspace,
                    &backend,
                    &ws.id,
                    &data_states,
                    &plan,
                    Some(state::lock::process_holder()),
                    engine.state_types(&workspace).await,
                    Some(&summary),
                    Some(&summary),
                    true,
                )
                .await?;
            } else {
                println!();
                println!("{}", summary);
            }
            if status == "succeeded" && !plan_opts.refresh_only {
                clear_dirty_marks(&*backend, &ws.id, &plan, &planned_versions).await;
            }
            // Still under the locks, after the outputs (design 0008, 21.6).
            if advancing && status == "succeeded" {
                advance_pin(&*backend, &ws_now, &plan_opts).await?;
            }
            anyhow::Ok(())
        }
        .await;
        // Every step's result: outputs not stored, or a pin not advanced, fail the run too.
        let (status, message) = match &after {
            Err(e) => ("failed", Some(run_error_message(&format!("{e:#}")))),
            Ok(()) => (status, failure_message(&summary.results)),
        };
        finish_run(
            &*backend,
            &run,
            status,
            total_succeeded,
            summary.failed as i32,
            (status == "failed").then_some(failed_code()),
            message.as_deref(),
        )
        .await?;
        after?;
        Ok(summary)
    })
    .await;
    release_run_locks(&*backend, &locks).await;
    if applied.is_err() {
        // Stop the providers on every path.
        let _ = engine.shutdown().await;
    }
    let summary = applied?;

    engine.shutdown().await?;

    if summary.failed > 0 {
        if output::json_ui::enabled() {
            output::json_ui::failures(&summary.results);
            return Err(output::json_ui::Reported.into());
        }
        anyhow::bail!("Apply failed: {} resource(s) failed", summary.failed);
    }
    if plan_opts.refresh_only {
        emit_refreshed(&plan);
    }
    Ok(())
}

/// `v` with every unknown part null.
fn null_unknowns(v: &mut serde_json::Value) {
    match v {
        serde_json::Value::Array(items) => items.iter_mut().for_each(null_unknowns),
        serde_json::Value::Object(map) => map.values_mut().for_each(null_unknowns),
        other if executor::unknown::is_unknown(other) => *other = serde_json::Value::Null,
        _ => {}
    }
}

/// A failed run's `runs.error_message`: the errors as shown, every secret this run noted
/// (sensitive and ephemeral values) masked once more.
fn run_error_message(text: &str) -> String {
    executor::eval::mask_run_secrets(text)
}

/// The `runs.error_message` of an apply or a destroy whose instances failed: each one's
/// error, masked (none failed: none).
fn failure_message(results: &[dag::walker::NodeResult]) -> Option<String> {
    let failures: Vec<String> = (results.iter())
        .filter_map(|r| match &r.status {
            dag::walker::NodeStatus::Failed(e) => Some(format!("{}: {e}", r.address)),
            _ => None,
        })
        .collect();
    (!failures.is_empty()).then(|| run_error_message(&failures.join("\n")))
}

/// `refresh --json`'s payload (only `refresh` enables it): every stored object the
/// refresh-only plan read again, kept or reported gone, as OpenTofu refreshes each one.
fn emit_refreshed(plan: &executor::engine::PlanSummary) {
    let (gone, refreshed): (Vec<_>, Vec<_>) = (plan.changes.iter())
        .filter(|c| {
            c.prior_state.is_some()
                && matches!(c.action, executor::engine::ResourceAction::NoOp)
                && !executor::engine::is_data_address(&c.address)
        })
        .partition(|c| c.refreshed_gone);
    let sorted = |cs: Vec<&executor::engine::PlannedChange>| {
        let mut a: Vec<String> = cs.iter().map(|c| c.address.clone()).collect();
        a.sort_by_cached_key(|a| output::formatter::tofu_order(a));
        a
    };
    cli_json::emit(cli_json::Refresh {
        refreshed: sorted(refreshed),
        removed: sorted(gone),
    });
}

/// ` in workspace "<name>"` for prompts, unless it is the default workspace (as in OpenTofu).
fn in_workspace(name: &str) -> String {
    match name {
        DEFAULT_WORKSPACE => String::new(),
        _ => format!(" in workspace \"{name}\""),
    }
}

/// The refusal in `e`'s chain, if it is one.
fn refusal(e: &anyhow::Error) -> Option<&state::error::Refused> {
    e.chain()
        .find_map(|c| c.downcast_ref::<state::error::Refused>())
}

/// A refusal `e` with `what` the refused command would have done first; any other error (a
/// database's) as it is.
fn refused_as(e: anyhow::Error, what: &str) -> anyhow::Error {
    match refusal(&e).is_some() {
        true => e.context(what.to_string()),
        false => e,
    }
}

/// `e`, after recording it as a `refused` run of `operation` when it was refused before
/// changing anything (a held lock, a busy database, a stale plan, journaled operations). Best
/// effort: a failed write is logged and never replaces the refusal.
async fn record_refusal(
    backend: &dyn StateBackend,
    workspace_id: &str,
    operation: &str,
    plan: Option<&PlanOrigin>,
    e: anyhow::Error,
) -> anyhow::Error {
    let code = match refusal(&e) {
        Some(r) => r.code,
        None if state::sqlite::is_busy(&e) => "state_busy",
        None => return e,
    };
    let provenance = run_provenance(plan);
    match backend
        .record_refused_run(
            workspace_id,
            operation,
            &provenance,
            code,
            &run_error_message(&format!("{e:#}")),
        )
        .await
    {
        Ok(run_id) => {
            record_on_root(&run_id, &provenance);
            telemetry::audit_run_started(&provenance, &run_id, operation);
        }
        // Housekeeping a read-only open may not do (design 0010, 16.1 item 10).
        Err(w) if read_only(backend) => {
            tracing::debug!(error = %format!("{w:#}"), "Failed to record the refused run")
        }
        Err(w) => tracing::warn!(error = %format!("{w:#}"), "Failed to record the refused run"),
    }
    e
}

/// Whether the backend may not be written: a database this oxid may only read (design 0010,
/// 4.2), or a login that may not write.
fn read_only(backend: &dyn StateBackend) -> bool {
    !backend.may_write()
        || matches!(
            backend.schema_access(),
            state::migration::SchemaAccess::ReadOnly { .. }
        )
}

/// With `-input=false` nothing may be asked: approval must come from `-auto-approve`.
fn require_input(cli: &Cli) -> Result<()> {
    if !cli.input {
        bail!(
            "No approval: oxid cannot ask for interactive approval when -input=false is set. \
             Enable the -auto-approve option to apply without approval."
        );
    }
    Ok(())
}

/// A prompt's answer, a line of stdin. An interrupt that came meanwhile wins over the EOF of a
/// stdin closed by the same cancel (a CI job): the run is interrupted (exit 130), not cancelled
/// (exit 1), and what is open is closed once, by the interrupt handler.
fn read_answer() -> Result<String> {
    let mut input = String::new();
    let read = std::io::stdin().read_line(&mut input);
    if state::lock::signalled() {
        if executor::ephemeral::exits_on_interrupt() {
            // That handler closes what is open and exits the process.
            loop {
                std::thread::park();
            }
        }
        return Err(state::lock::Interrupted.into());
    }
    read?;
    Ok(input)
}

/// Asks to apply the plan shown; only `yes` is accepted.
fn confirm_apply(cli: &Cli, workspace: &str) -> Result<bool> {
    require_input(cli)?;
    println!(
        "\nDo you want to perform these actions{}? Only '{}' will be accepted.",
        in_workspace(workspace),
        "yes".bold()
    );
    print!("  Enter a value: ");
    use std::io::Write;
    std::io::stdout().flush()?;
    let input = read_answer()?;
    // Anything else fails the command ("Apply cancelled."), exit 1 as in OpenTofu.
    Ok(input.trim() == "yes")
}

/// Report operations journaled by a run that died before saving their outcome (and errored
/// files not yet recovered). With `plan`, refuse any change at their addresses: one whose run
/// may still be in flight (`refuse_in_flight`), or quarantined (`recovery::quarantine`).
async fn check_pending(
    cli: &Cli,
    backend: &dyn StateBackend,
    workspace_id: &str,
    plan: Option<&executor::engine::PlanSummary>,
    // false: only refuse (already reported)
    report: bool,
) -> Result<()> {
    // Deposed objects are not unfinished operations: the plan destroys them.
    let pending: Vec<_> = backend
        .list_pending_ops(workspace_id, state::lock::process_holder())
        .await?
        .into_iter()
        .filter(|p| p.action != state::models::DEPOSED_ACTION)
        .collect();
    if report {
        report_pending(cli, &pending);
    }
    let Some(plan) = plan else {
        return Ok(());
    };
    let changing = changing_addresses(plan);
    refuse_in_flight(backend, workspace_id, &pending, &changing).await?;
    // Every row left at a changed address is refused by one of the two: a create's too.
    let dir = &cli.working_dir;
    recovery::quarantine::refuse(backend, dir, workspace_id, &pending, &changing).await
}

/// Refuse (`quarantined`) a plan that changes a quarantined address, as its apply (or destroy,
/// with `-destroy`) would be.
async fn refuse_quarantined(
    cli: &Cli,
    backend: &dyn StateBackend,
    workspace_id: &str,
    plan: &executor::engine::PlanSummary,
    opts: &PlanOptions,
) -> Result<()> {
    let pending = (backend.list_pending_ops(workspace_id, state::lock::process_holder())).await?;
    let mut changing = changing_addresses(plan);
    if opts.destroy {
        changing.extend(unfinished_creates(&pending, &opts.targets, &opts.excludes));
    }
    let dir = &cli.working_dir;
    recovery::quarantine::refuse(backend, dir, workspace_id, &pending, &changing).await
}

/// The unfinished creates of `pending` in a destroy's scope (`targets`, less `excludes`), which
/// have no row: destroying the rest would leave an object they may have made behind (design
/// 0010, 10.2).
fn unfinished_creates<'a>(
    pending: &'a [state::models::PendingOp],
    targets: &'a [String],
    excludes: &'a [String],
) -> impl Iterator<Item = &'a str> {
    let selects =
        |ts: &[String], a: &str| ts.iter().any(|t| executor::engine::target_selects(t, a));
    (pending.iter())
        .filter(|p| matches!(p.action.as_str(), "create" | "replace-create"))
        .filter(move |p| targets.is_empty() || selects(targets, &p.address))
        .filter(move |p| !selects(excludes, &p.address))
        .map(|p| p.address.as_str())
}

/// Every row the apply of `plan` writes, as it locks them: a move's both addresses, a refreshed
/// or imported no-op, and the deposed objects it destroys.
fn changing_addresses(plan: &executor::engine::PlanSummary) -> Vec<&str> {
    (plan.changes.iter())
        .filter(|c| {
            c.moved_from.is_some()
                || c.refreshed
                || c.importing.is_some()
                || !matches!(
                    c.action,
                    executor::engine::ResourceAction::NoOp | executor::engine::ResourceAction::Read
                )
        })
        .flat_map(|c| [Some(c.address.as_str()), c.moved_from.as_deref()])
        .flatten()
        .chain(plan.deposed.iter().map(|d| d.address.as_str()))
        .collect()
}

/// Whether run `r` may still have operations in flight: marked `running`, or crashed because its
/// locks expired (`lease_expired`: its process may only have been asleep or stopped).
fn possibly_in_flight(r: &state::models::RunRecord) -> bool {
    r.status == state::models::run_status::RUNNING
        || (r.status == state::models::run_status::CRASHED
            && r.error_code.as_deref() == Some("lease_expired"))
}

/// Refuse any change at `changing` (addresses) where `pending` (non-deposed rows, from
/// `list_pending_ops`) has an operation of a run that may still be in flight: one marked
/// `running`, or crashed because its locks expired (`lease_expired`: its process may be asleep
/// or stopped, with the provider call still going). `oxid state unlock --run` (the process is
/// gone) resolves it; then its rows are quarantined as any crashed run's, until `oxid state
/// pending reconcile`.
async fn refuse_in_flight(
    backend: &dyn StateBackend,
    workspace_id: &str,
    pending: &[state::models::PendingOp],
    changing: &[&str],
) -> Result<()> {
    let touched: Vec<&state::models::PendingOp> = (pending.iter())
        .filter(|p| p.run_id.is_some() && changing.contains(&p.address.as_str()))
        .collect();
    if touched.is_empty() {
        return Ok(());
    }
    let mut ids: Vec<String> = touched.iter().filter_map(|p| p.run_id.clone()).collect();
    ids.sort();
    ids.dedup();
    let blocking: Vec<state::models::RunRecord> = (backend.get_runs(workspace_id, &ids))
        .await?
        .into_iter()
        .filter(possibly_in_flight)
        .collect();
    let running: std::collections::HashSet<String> =
        blocking.iter().map(|r| r.id.clone()).collect();
    let in_flight: Vec<&state::models::PendingOp> = (touched.into_iter())
        .filter(|p| p.run_id.as_ref().is_some_and(|r| running.contains(r)))
        .collect();
    if in_flight.is_empty() {
        return Ok(());
    }
    let mut addresses: Vec<&str> = in_flight.iter().map(|p| p.address.as_str()).collect();
    addresses.sort();
    addresses.dedup();
    let ops: Vec<String> = (in_flight.iter())
        .map(|p| {
            let run = p.run_id.as_deref().unwrap_or("?");
            format!("{} ({}, run {run})", p.address, p.action)
        })
        .collect();
    let mut runs: Vec<&str> = in_flight
        .iter()
        .filter_map(|p| p.run_id.as_deref())
        .collect();
    runs.sort();
    runs.dedup();
    let unlock: Vec<String> = (runs.iter())
        .map(|r| format!("`oxid state unlock --run {r}`"))
        .collect();
    // What is known of each: whether it still renews a lock (it is alive somewhere).
    let live = backend.lock_holders(workspace_id).await?;
    let states: Vec<String> = (blocking.iter())
        .filter(|r| runs.contains(&r.id.as_str()))
        .map(|r| {
            let renewing = r.holder.as_ref().is_some_and(|h| live.contains(h));
            let state = match (r.status.as_str(), renewing) {
                (state::models::run_status::RUNNING, true) => "is running and renews its locks",
                (state::models::run_status::RUNNING, false) => {
                    "is still marked running, but holds no unexpired lock (its locks expired)"
                }
                (_, true) => "was marked crashed when its locks expired, yet renews a lock again",
                _ => "was marked crashed when its locks expired",
            };
            format!("run {} {state}", r.id)
        })
        .collect();
    let reconcile: Vec<String> = (addresses.iter())
        .map(|a| format!("`oxid state pending reconcile {a}`"))
        .collect();
    Err(state::error::Refused::with_details(
        "pending_operations",
        format!(
            "Refusing to change {}: another run's operation there is unfinished, and that run \
             may still be going (if its locks expired, it may be asleep or stopped, with the \
             provider call still in flight): {} ({}). Wait for it to finish. Once its process \
             is known to be gone, run {}, then {} to read each object back and record what \
             is true.",
            addresses.join(", "),
            ops.join(", "),
            states.join("; "),
            unlock.join(", "),
            reconcile.join(", ")
        ),
        serde_json::json!({ "pending": addresses, "runs": runs }),
    ))
}

fn report_pending(cli: &Cli, pending: &[state::models::PendingOp]) {
    let errored: Vec<String> = glob::glob(&format!(
        "{}/errored-*.json",
        glob::Pattern::escape(&cli.working_dir)
    ))
    .into_iter()
    .flatten()
    .flatten()
    .map(|p| p.display().to_string())
    .collect();
    for file in &errored {
        eprintln!(
            "{} {file} holds objects a failed run could not save to state; run `oxid state recover {file}` (then delete the file).",
            "warning:".yellow().bold()
        );
    }
    if pending.is_empty() {
        return;
    }
    eprintln!(
        "\n{} these operations were started but their outcome was never saved to state \
         (oxid was killed, crashed or interrupted, or could not write the state):",
        "warning:".yellow().bold()
    );
    for p in pending {
        let run = p.run_id.as_deref().unwrap_or("?");
        let old_id = p
            .planned_json
            .as_deref()
            .and_then(|j| serde_json::from_str::<serde_json::Value>(j).ok())
            .and_then(|v| v.get("id").and_then(|i| i.as_str()).map(str::to_string))
            .unwrap_or_else(|| "?".into());
        if p.action == "delete" {
            eprintln!(
                "  - {} (delete, run {run}, {}): it may already be destroyed while still in state; \
                 changes there are refused until `oxid state pending reconcile {}` reads it back.",
                p.address, p.created_at, p.address
            );
        } else if p.action == "update" {
            eprintln!(
                "  - {} (update, run {run}, {}): it may have been changed while state still holds \
                 its old attributes; changes there are refused until `oxid state pending reconcile \
                 {}` reads it back.",
                p.address, p.created_at, p.address
            );
        } else if p.action == "replace-destroy" {
            eprintln!(
                "  - {} (replace-destroy, run {run}, {}): the old object (id {old_id}) of a \
                 create_before_destroy replacement may still exist; the object in state is its \
                 replacement. `oxid state pending reconcile {}` reads it back.",
                p.address, p.created_at, p.address
            );
        } else if p.action == "replace-create" {
            eprintln!(
                "  - {} (replace-create, run {run}, {}): a replacement object may exist in reality \
                 but is not in state. If the address is still in state (create_before_destroy), \
                 remove the extra object by hand; otherwise `oxid import resource {} <id>` it (or \
                 `oxid state recover` the errored file that has it); if it does not exist, run \
                 `oxid state pending reconcile {} -absent`.",
                p.address, p.created_at, p.address, p.address
            );
        } else {
            eprintln!(
                "  - {} ({}, run {run}, {}): it may exist in reality but is not in state.\n      \
                 If it exists: `oxid import resource {} <id>` (or `oxid state recover` the errored \
                 file that has it). If not: `oxid state pending reconcile {} -absent`.",
                p.address, p.action, p.created_at, p.address, p.address
            );
        }
    }
    eprintln!();
}

/// The errored file of `run_id` sealed (as the workspace's keys say), or the sealing error.
fn sealed_errored_file(
    ws: &state::models::Workspace,
    run_id: &str,
    error: &str,
    unsaved: &[executor::journal::UnsavedObject],
) -> Result<Vec<u8>> {
    let file = executor::journal::ErroredFile {
        format_version: executor::journal::ERRORED_FORMAT_VERSION,
        oxid_version: env!("CARGO_PKG_VERSION").to_string(),
        run_id: Some(run_id.to_string()),
        workspace: ws.name.clone(),
        workspace_id: ws.id.clone(),
        error: error.to_string(),
        objects: unsaved.to_vec(),
    };
    let json = serde_json::to_vec_pretty(&file).unwrap_or_default();
    let keys = state::keys::loaded(&ws.id);
    state::crypto::seal_file(state::crypto::FileKind::Errored, keys.as_deref(), json)
}

/// Where the errored file of `run_id` goes: `<working dir>/errored-<run_id>.json`, else an
/// owner-only file in the temp directory (the working directory may be read-only).
fn errored_paths(working_dir: &str, run_id: &str) -> [std::path::PathBuf; 2] {
    // The temp directory is shared: a name no one can guess (so none can take it first), the
    // same for this process's writes.
    static SUFFIX: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    let suffix = SUFFIX.get_or_init(|| uuid::Uuid::new_v4().simple().to_string());
    [
        Path::new(working_dir).join(format!("errored-{run_id}.json")),
        std::env::temp_dir().join(format!("oxid-errored-{run_id}-{suffix}.json")),
    ]
}

/// From here until [`clear_errored_sink`], each object a state write of run `run_id` leaves
/// unsaved is written to its errored file at once (see `journal::set_errored_sink`): the file
/// exists even if the process is stopped (a second Ctrl-C) before the run ends.
fn set_errored_sink(working_dir: &str, ws: &state::models::Workspace, run_id: &str) {
    let (working_dir, ws, run_id) = (working_dir.to_string(), ws.clone(), run_id.to_string());
    executor::journal::set_errored_sink(Some(Box::new(move |failure| {
        let mut unsaved = failure.unsaved.clone();
        unsaved.sort_by_key(|o| o.redacted);
        let error = failure.error.as_deref().unwrap_or_default();
        if let Ok(sealed) = sealed_errored_file(&ws, &run_id, error, &unsaved) {
            // Best effort: the run's end writes it again, and says where.
            let _ = (errored_paths(&working_dir, &run_id).iter())
                .any(|p| write_private_file(p, &sealed).is_ok());
        }
    })));
}

fn clear_errored_sink() {
    executor::journal::set_errored_sink(None);
}

/// After a run whose state writes failed: its unsaved objects are written to
/// `<working dir>/errored-<run_id>.json` (owner-only, or to the temp directory if that fails),
/// and the error to return names the file.
fn state_write_failed(
    cli: &Cli,
    ws: &state::models::Workspace,
    run_id: &str,
    summary: &executor::engine::ApplySummary,
) -> Option<anyhow::Error> {
    clear_errored_sink();
    let error = summary.state_error.as_ref()?;
    if summary.unsaved.is_empty() {
        return Some(anyhow::anyhow!(
            "Failed to save state: {error}\nThe run stopped there; no object was left unsaved."
        ));
    }
    let n = summary.unsaved.len();
    let sealed = sealed_errored_file(ws, run_id, error, &summary.unsaved);
    let [path, temp] = errored_paths(&cli.working_dir, run_id);
    let saved = |path: &Path| {
        anyhow::anyhow!(
            "Failed to save state: {error}\n\nThe run stopped. {n} object(s) it changed are not in state; \
             they were written to {}. Fix the cause (e.g. free disk space), then run \
             `oxid state recover {}`.",
            path.display(),
            path.display()
        )
    };
    let written = (sealed.as_ref().map_err(|e| anyhow::anyhow!("{e:#}")))
        .and_then(|sealed| write_private_file(&path, sealed));
    let e = match written {
        Ok(()) => {
            // Written there by the sink too when the first write could not go to `path`.
            let _ = std::fs::remove_file(&temp);
            return Some(saved(&path));
        }
        Err(e) => e,
    };
    if let Ok(sealed) = &sealed {
        if write_private_file(&temp, sealed).is_ok() {
            eprintln!(
                "{} writing {} failed ({e:#}); the objects were written to {} instead.",
                "warning:".yellow().bold(),
                path.display(),
                temp.display()
            );
            return Some(saved(&temp));
        }
    }
    // Last resort, as OpenTofu prints the state it could not write: only sealed (an encrypted
    // workspace's, which opens with the key provider), never in plain text, which would put
    // secrets in a CI log. Unsealed, their journal rows stay, so plans report them.
    let shown = match (state::keys::loaded(&ws.id), &sealed) {
        (Some(_), Ok(sealed)) => {
            eprintln!("{}", String::from_utf8_lossy(sealed));
            "they are printed above: save them to a file and run `oxid state recover <file>`"
        }
        _ => {
            "they are not printed (they hold secrets in plain text); their unfinished \
             operations stay in the journal, which `oxid plan` reports with what to do"
        }
    };
    Some(anyhow::anyhow!(
        "Failed to save state: {error}\n\nThe run stopped. {n} object(s) it changed are not in \
         state, and writing them to {} and to {} failed too ({e:#}); {shown}.",
        path.display(),
        temp.display()
    ))
}

/// Best effort: a failed save only means the next run upgrades the state again.
async fn save_upgraded_states(
    backend: &dyn StateBackend,
    workspace_id: &str,
    plan: &executor::engine::PlanSummary,
    planned_versions: &std::collections::HashMap<String, i64>,
    run_id: Option<&str>,
) {
    if let Err(e) = executor::engine::save_upgraded_states(
        backend,
        workspace_id,
        plan,
        planned_versions,
        run_id,
    )
    .await
    {
        tracing::warn!(error = %format!("{e:#}"), "Failed to save upgraded resource states");
    }
}

/// Rows this apply left unchanged whose writer applied uncommitted changes from another
/// checkout, when this run's committed configuration is the same files (`config_hash`): they
/// take this commit, so the hotfix mark clears once the change is committed (workflows F-5).
/// Best effort, as `save_upgraded_states`: a row locked or changed meanwhile keeps its mark.
async fn clear_dirty_marks(
    backend: &dyn StateBackend,
    workspace_id: &str,
    plan: &executor::engine::PlanSummary,
    planned_versions: &std::collections::HashMap<String, i64>,
) {
    let Some(current) = revision::current() else {
        return;
    };
    let rev = &current.revision;
    if rev.commit.is_none() || rev.dirty != Some(false) || rev.config_hash.is_none() {
        return;
    }
    let Ok(rows) = backend
        .list_resources(workspace_id, &ResourceFilter::default())
        .await
    else {
        return;
    };
    let unchanged = |a: &str| {
        (plan.changes.iter())
            .any(|c| c.address == a && c.action == executor::engine::ResourceAction::NoOp)
    };
    for mut row in rows {
        let w = &row.revision;
        let marked =
            w.commit.is_some() && w.dirty != Some(false) && w.config_hash == rev.config_hash;
        let Some(&expected) = planned_versions.get(&row.address) else {
            continue;
        };
        if !marked || !unchanged(&row.address) || row.version != expected {
            continue;
        }
        let lock = backend
            .acquire_locks(
                workspace_id,
                std::slice::from_ref(&row.address),
                state::lock::process_holder(),
                run_lock_ttl_secs(),
            )
            .await;
        let Ok(lock) = lock else {
            continue;
        };
        // The run that applied the content stays its writer; the commit now holds it.
        row.revision = state::models::Revision {
            run_id: row.revision.run_id.take(),
            ..rev.clone()
        };
        let saved =
            backend.upsert_resource_checked(&row, Some(expected), state::lock::process_holder());
        if let Err(e) = saved.await {
            tracing::debug!(address = %row.address, error = %format!("{e:#}"), "Not clearing the uncommitted-writer mark");
        }
        let ids: Vec<String> = lock.iter().map(|l| l.lock_id.clone()).collect();
        let _ = backend.release_locks(&ids).await;
    }
}

use state::lock::run_lock_ttl_secs;

/// For read-only commands, what a crash left, writing nothing: operations journaled by a run
/// that died, errored-objects files, and runs still marked running whose process on this host
/// is gone (the next plan or apply marks them crashed and releases their locks).
async fn report_crashes(cli: &Cli, backend: &dyn StateBackend, workspace_id: &str) -> Result<()> {
    let mut pending = backend
        .list_pending_ops(workspace_id, state::lock::process_holder())
        .await?;
    for run in backend.list_runs(workspace_id, 50).await? {
        let Some(holder) = run.holder.as_deref() else {
            continue;
        };
        if run.status != state::models::run_status::RUNNING
            || !state::lock::holder_reapable(backend, workspace_id, holder).await?
        {
            continue;
        }
        eprintln!(
            "{} run {} ({}, started {}) is still marked running, but its process `{holder}` \
             is gone (killed or crashed); the next plan or apply marks it crashed and \
             releases its locks.",
            "warning:".yellow().bold(),
            run.id,
            run.operation,
            run.started_at
        );
        // Its locks, not yet released, still hide its journaled operations.
        for op in backend.list_pending_ops(workspace_id, holder).await? {
            if !pending.iter().any(|p| p.id == op.id) {
                pending.push(op);
            }
        }
    }
    report_pending(cli, &pending);
    Ok(())
}

/// Locks and `running` runs of oxid processes of this host that died (killed, crashed):
/// released and marked crashed, with a warning. Other hosts' locks wait for their TTL.
/// Returns the locks released.
async fn reap_dead_runs(backend: &dyn StateBackend, workspace_id: &str) -> Result<usize> {
    let mut holders = backend.lock_holders(workspace_id).await?;
    let runs = backend.list_runs(workspace_id, 50).await?;
    // Also a run marked crashed when its locks expired (`lease_expired`): if its process is
    // gone from this host, its operations are over (`release_holder` marks it `unlocked`).
    holders.extend(
        runs.into_iter()
            .filter(|r| {
                r.status == state::models::run_status::RUNNING
                    || (r.status == state::models::run_status::CRASHED
                        && r.error_code.as_deref() == Some("lease_expired"))
            })
            .filter_map(|r| r.holder),
    );
    holders.sort();
    holders.dedup();
    let mut total = 0;
    for holder in &holders {
        if !state::lock::holder_reapable(backend, workspace_id, holder).await? {
            continue;
        }
        // Test hook (debug builds): a login that may not release that holder's locks.
        let released = match executor::test_fault("reap-nothing", "run") {
            true => 0,
            false => backend.release_holder(workspace_id, holder).await?,
        };
        total += released;
        if released > 0 {
            eprintln!(
                "{} the oxid process `{holder}` is gone (killed or crashed): released its {released} state lock(s) and marked its run crashed.",
                "warning:".yellow().bold()
            );
            continue;
        }
        // Nothing released while it still holds a lock: not this login's (another scoped
        // PostgreSQL writer's run). Said once per holder, however often the lock wait reaps.
        static SAID: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
        let held = backend.lock_holders(workspace_id).await?.contains(holder);
        let mut said = SAID.lock().unwrap_or_else(|p| p.into_inner());
        if said.contains(holder) {
            continue;
        }
        said.push(holder.clone());
        match held {
            true => eprintln!(
                "{} the oxid process `{holder}` is gone (killed or crashed), but this login may \
                 not release its state locks or finish its run: the run's own database login, \
                 or an administrator, must run `oxid state unlock --run <id>` (`oxid history` \
                 lists runs).",
                "warning:".yellow().bold()
            ),
            false => eprintln!(
                "{} the oxid process `{holder}` is gone (killed or crashed): marked its run crashed.",
                "warning:".yellow().bold()
            ),
        }
    }
    Ok(total)
}

/// Take all-or-nothing locks on `addresses`, retrying with backoff (1s doubling to 16s, as
/// OpenTofu) for up to `timeout` while another run holds one; then an error naming the holder.
/// Ctrl-C, SIGTERM or SIGHUP while it waits returns [`state::lock::Interrupted`] (exit 130),
/// no lock taken.
async fn acquire_run_locks(
    backend: &dyn StateBackend,
    workspace_id: &str,
    addresses: &[String],
    timeout: std::time::Duration,
) -> Result<Vec<state::models::Lock>> {
    if addresses.is_empty() {
        return Ok(Vec::new());
    }
    stdout::run_started();
    // From here the pre-run interrupt handler stands aside (see `ephemeral::close_on_interrupt`).
    let mut interrupts = state::lock::Interrupts::new()?;
    reap_dead_runs(backend, workspace_id).await?;
    let started = std::time::Instant::now();
    let mut delay = std::time::Duration::from_secs(1);
    // Waits `d`, or returns at once on an interrupt. An attempt in progress is not cancelled
    // (it may have taken the locks): one that came meanwhile is seen by the next wait, or,
    // once the locks are taken, by `hold_locks` (see `state::lock::signalled`).
    macro_rules! wait {
        ($d:expr) => {
            // One that came during the attempt (unix notes it as it is delivered).
            if state::lock::signalled() {
                return Err(state::lock::Interrupted.into());
            }
            tokio::select! {
                _ = tokio::time::sleep($d) => {}
                _ = interrupts.next() => return Err(state::lock::Interrupted.into()),
            }
        };
    }
    loop {
        let e = match backend
            .acquire_locks(
                workspace_id,
                addresses,
                state::lock::process_holder(),
                run_lock_ttl_secs(),
            )
            .await
        {
            Ok(locks) => {
                LOCKS_TAKEN.store(true, std::sync::atomic::Ordering::SeqCst);
                tracing::debug!(
                    event = "lock.acquired",
                    locks = locks.len(),
                    wait_ms = started.elapsed().as_millis() as u64,
                    "State locks acquired"
                );
                return Ok(locks);
            }
            Err(e) => e,
        };
        let waited = started.elapsed();
        // SQLite busy with another process's (short) write: retried like a held lock, for at
        // least a few seconds whatever -lock-timeout says.
        if state::sqlite::is_busy(&e) {
            let limit = timeout.max(std::time::Duration::from_secs(5));
            if waited >= limit {
                return Err(e.context(
                    "Error acquiring the state lock: the state database stayed locked by another \
                     oxid process (retry with -lock-timeout=<duration>)",
                ));
            }
            wait!(delay.min(limit - waited));
            delay = (delay * 2).min(std::time::Duration::from_secs(16));
            continue;
        }
        let Some(
            held @ state::error::StateError::LockHeld {
                address, holder, ..
            },
        ) = e.downcast_ref::<state::error::StateError>()
        else {
            return Err(e);
        };
        // Again at once only if that freed something: a reap that released nothing (a login
        // that may not release those locks) waits like any held lock.
        if state::lock::holder_reapable(backend, workspace_id, holder).await?
            && reap_dead_runs(backend, workspace_id).await? > 0
        {
            continue;
        }
        if waited >= timeout {
            let after = match timeout.is_zero() {
                true => String::new(),
                false => format!(" (gave up after {:.0?})", waited),
            };
            return Err(state::error::Refused::error(
                "lock_held",
                format!(
                    "Error acquiring the state lock{after}: {held}. Wait for that run to finish \
                     (or retry with -lock-timeout=<duration>), or if it crashed run `oxid state unlock {address}`."
                ),
            ));
        }
        wait!(delay.min(timeout - waited));
        delay = (delay * 2).min(std::time::Duration::from_secs(16));
    }
}

/// Run `work` holding `locks`: renewed while it runs, Ctrl-C interrupts it (exit 130).
/// The caller releases the locks afterwards on every path.
async fn hold_run_locks<T>(
    backend: &dyn StateBackend,
    locks: &[state::models::Lock],
    work: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    let ids: Vec<String> = locks.iter().map(|l| l.lock_id.clone()).collect();
    state::lock::hold_locks(backend, &ids, run_lock_ttl_secs(), work).await
}

/// Run `work` holding the whole-workspace lock (as [`hold_run_locks`]): for commands that
/// write rows they did not plan (`sync`, `import tfstate`), so no run is changing any.
async fn with_workspace_lock<T>(
    cli: &Cli,
    backend: &dyn StateBackend,
    workspace_id: &str,
    work: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    let all = [state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
    let locks = acquire_run_locks(backend, workspace_id, &all, cli.lock_timeout).await?;
    let done = hold_run_locks(backend, &locks, work).await;
    release_run_locks(backend, &locks).await;
    done
}

/// Set once [`acquire_run_locks`] took locks: an interrupted command that took none does not say
/// it released them.
static LOCKS_TAKEN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Set when [`release_run_locks`] failed: an interrupted run then does not say its locks were
/// released.
static LOCKS_NOT_RELEASED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

async fn release_run_locks(backend: &dyn StateBackend, locks: &[state::models::Lock]) {
    if locks.is_empty() {
        return;
    }
    let ids: Vec<String> = locks.iter().map(|l| l.lock_id.clone()).collect();
    // Test hook (debug builds): the database refuses the release.
    let released = match executor::test_fault("fail-release", "run") {
        true => Err(anyhow::anyhow!("injected release failure")),
        false => bounded_call(backend.release_locks(&ids)).await,
    };
    if let Err(e) = released {
        LOCKS_NOT_RELEASED.store(true, std::sync::atomic::Ordering::SeqCst);
        eprintln!(
            "{} failed to release state locks: {e:#}. They expire after {} minutes (at once for the next run on this host), or run `oxid state unlock --run <id>`.",
            "warning:".yellow().bold(),
            run_lock_ttl_secs() / 60
        );
    }
}

#[allow(clippy::too_many_arguments)] // each is a part of the run it stores for
async fn store_outputs(
    workspace: &config::types::WorkspaceConfig,
    backend: &Arc<dyn StateBackend>,
    workspace_id: &str,
    // Data sources are not persisted; their states from this run
    data_states: &[(String, serde_json::Value)],
    // The plan: which outputs it covers (a targeted plan leaves out those depending on
    // something untargeted, as in OpenTofu)
    plan: &executor::engine::PlanSummary,
    // The lock holder outputs are fenced on (see `StateBackend::set_output`); none without locks
    fence: Option<&str>,
    // The states' types and schema marks, as plan read them (see `EvalScope::types`)
    types: std::collections::HashMap<String, executor::engine::StateType>,
    // The apply's summary, printed once every output evaluated, before they are shown
    summary: Option<&dyn std::fmt::Display>,
    // Its counts for the JSON UI (`None`: nothing changed)
    counts: Option<&executor::engine::ApplySummary>,
    // Store them (false: only evaluate and show them, unchanged)
    write: bool,
) -> Result<()> {
    /// Prints the apply's summary when dropped, unless taken first: an error storing outputs
    /// does not hide what was applied, an output that fails to evaluate does (as OpenTofu).
    struct Summary<'a>(
        Option<&'a dyn std::fmt::Display>,
        Option<&'a executor::engine::ApplySummary>,
    );
    impl Summary<'_> {
        fn print(&mut self) {
            if let Some(s) = self.0.take() {
                println!();
                println!("{s}");
                output::json_ui::apply_summary(self.1);
            }
        }
    }
    impl Drop for Summary<'_> {
        fn drop(&mut self) {
            self.print();
        }
    }
    let mut summary = Summary(summary, counts);
    if executor::test_fault("pause-before-outputs", "run") {
        // Until the file `OXID_TEST_PAUSE_FILE` names exists, when set; else 5 s.
        match std::env::var_os("OXID_TEST_PAUSE_FILE") {
            Some(file) => {
                while !Path::new(&file).exists() {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            }
            None => tokio::time::sleep(std::time::Duration::from_secs(5)).await,
        }
    }
    // Outputs removed from the configuration are removed from state.
    let configured: Vec<String> = workspace.outputs.iter().map(|o| o.name.clone()).collect();
    // A PostgreSQL writer login whose scopes do not cover the root outputs (a module's), or
    // that writes only inside a run (this one changed no resource), leaves them as they are,
    // once said (design 0008, 22.6).
    let retained = match fence {
        Some(fence) => (backend.retain_outputs(workspace_id, "", &configured, fence))
            .await
            .map(|()| write),
        // No lock, so nothing stored (unchanged outputs: none to remove either).
        None => Ok(false),
    };
    let store = match retained {
        // Unchanged outputs, and a login that may write only in a run: nothing to say.
        Err(e) if !write && agent::codes::resolve(&e) == "state_write_failed" => false,
        Err(e) if agent::codes::resolve(&e) == "write_not_permitted" => {
            eprintln!(
                "{} root outputs were not stored: {e:#}",
                "warning:".yellow().bold()
            );
            false
        }
        done => done.context("Failed to remove outputs no longer in the configuration")?,
    };
    let outputs: Vec<_> = workspace
        .outputs
        .iter()
        .filter(|o| plan.outputs.iter().any(|p| p.name == o.name))
        .collect();
    if outputs.is_empty() {
        summary.print();
        output::json_ui::outputs(&[]);
        return Ok(());
    }

    // From here an error is an output's own: the summary is not printed.
    let pending = summary.0.take();
    // Failures to store, reported together; and outputs shown but not stored (another run's
    // writes, or not this login's to write), which `-json` does not report as outputs.
    let mut unstored: Vec<String> = Vec::new();
    let mut not_stored = !store && write;
    let mut attempt = 0;
    let (mut values, json_outputs) = loop {
        // Before the rows are read: the values are stored only if no write comes in between.
        let serial = backend.workspace_serial(workspace_id).await?;
        // Typed with their schemas' types, and marked as stored and by the schemas.
        let types = executor::engine::EvalScope::default().with_types(types.clone());
        let resource_states: Arc<dashmap::DashMap<String, crate::cty::Value>> =
            Arc::new(dashmap::DashMap::new());
        let resources = backend
            .list_resources(
                workspace_id,
                &crate::state::models::ResourceFilter::default(),
            )
            .await?;
        for r in &resources {
            if let Ok(attrs) = serde_json::from_str::<serde_json::Value>(&r.attributes_json) {
                // A value `ignore_changes` keeps marked whole keeps its parts marked, as plan and
                // apply read it (see `kept_parts`).
                let module =
                    executor::engine::module_config(workspace, &config_path_of(&r.module_path));
                let ignore = (module.into_iter().flat_map(|m| &m.resources))
                    .find(|c| c.resource_type == r.resource_type && c.name == r.resource_name)
                    .filter(|_| r.resource_mode != "data")
                    .map(|c| c.lifecycle.ignore_changes.as_slice())
                    .unwrap_or_default();
                let mut marks = r.sensitive_attrs.clone();
                marks.extend(executor::engine::kept_parts(
                    &r.sensitive_attrs,
                    &attrs,
                    ignore,
                ));
                let state = types.state_value(&r.address, &attrs, &marks);
                resource_states.insert(r.address.clone(), state);
            }
        }
        for (address, state) in data_states {
            // With the marks the plan gave it (its configuration's too).
            let change = plan.changes.iter().find(|c| &c.address == address);
            let marks = change
                .map(|c| c.new_sensitive.as_slice())
                .unwrap_or_default();
            resource_states.insert(address.clone(), types.state_value(address, state, marks));
        }

        let var_defaults = executor::engine::build_variable_defaults(workspace)?;
        let provider_map = executor::engine::build_provider_map(workspace);
        // The instances the plan expanded, and its phase (`plantimestamp()` the plan's).
        let built =
            executor::engine::plan_graph(workspace, &provider_map, &var_defaults, plan, &types)?;
        let env = executor::functions::FnEnv::new(
            executor::functions::Phase::Apply,
            plan.plan_timestamp.unwrap_or_else(chrono::Utc::now),
        );
        let root = executor::engine::EvalScope::from_workspace(workspace)
            .with_graph(&built.graph)
            .with_secrets(executor::engine::row_secrets(&resources))
            .with_fn_env(env);
        let root = executor::engine::NodeScopes::new(root, &built.scopes);
        let scope = Arc::clone(root.root());
        // A fresh context each time: a context keeps the values of the locals it evaluated.
        let context = || {
            executor::engine::EvalContext::with_states(
                var_defaults.clone(),
                Arc::clone(&resource_states),
            )
            .with_scope(Arc::clone(&scope))
        };
        // A data source read at apply has the marks of the configuration it was read with, which
        // may be known only now (a function of a value unknown at plan): its configuration is
        // evaluated again, as apply did. Until no marks are added (one reads another).
        for _ in 0..data_states.len() {
            let mut added = false;
            for (address, state) in data_states {
                let Some(config) = workspace
                    .data_sources
                    .iter()
                    .find(|d| format!("data.{}.{}", d.resource_type, d.name) == *address)
                else {
                    continue;
                };
                let configured =
                    executor::eval::attributes_to_value(&config.attributes, &context())
                        .with_context(|| format!("{address}: invalid configuration"))?;
                let before = resource_states.get(address).map(|v| v.marked_paths());
                let mut marks: Vec<String> = (configured.marked_paths().iter())
                    .filter_map(|(p, _)| p.to_mark_text())
                    .collect();
                let change = plan.changes.iter().find(|c| &c.address == address);
                marks.extend(change.into_iter().flat_map(|c| c.new_sensitive.clone()));
                let value = types.state_value(address, state, &marks);
                added |= before.as_ref() != Some(&value.marked_paths());
                resource_states.insert(address.clone(), value);
            }
            if !added {
                break;
            }
        }
        let eval_ctx = context();

        // Every output is evaluated (and refused) before any is shown or stored.
        let mut values = Vec::new();
        let mut json_outputs = Vec::new();
        for &output in &outputs {
            // Preconditions first, as in OpenTofu: they guard the value.
            executor::engine::check_output_preconditions(output, &eval_ctx, true)?;
            let typed = executor::eval::eval(&output.value, &eval_ctx)
                .with_context(|| format!("output \"{}\"", output.name))?;
            // Again: a value unknown at plan (a data source read at apply, a function of an
            // unknown) may carry its marks only now.
            executor::engine::refuse_sensitive_output(output, &typed)?;
            let mut value = executor::eval::to_json(&typed)
                .with_context(|| format!("output \"{}\"", output.name))?;
            // An object found gone reads as unknown: stored null, as OpenTofu stores an output it
            // cannot know (`UnknownAsNull`).
            if plan.refresh_only {
                null_unknowns(&mut value);
            }
            if output::json_ui::enabled() {
                let mut plain = value.clone();
                crate::cty::json::strip_wrappers(&mut plain);
                json_outputs.push((output.name.clone(), plain, typed.ty().to_json()));
            }
            if executor::unknown::contains_unknown(&value) {
                bail!(
                    "output \"{}\" is still unknown after apply (it references something that was not created or read)",
                    output.name
                );
            }
            values.push((output, value, typed.ty().to_json().to_string()));
        }

        // Stored together; failures to store are reported together.
        let mut stored = Vec::new();
        for (output, value, output_type) in &values {
            if !store {
                break;
            }
            let planned = plan.outputs.iter().find(|p| p.name == output.name);
            let sensitive = output.sensitive || planned.is_some_and(|p| p.sensitive);
            let value_str = serde_json::to_string(value)?;
            match executor::journal::assert_no_ephemeral_bytes(&value_str) {
                Ok(()) => stored.push((
                    output.name.clone(),
                    value_str,
                    sensitive,
                    output_type.clone(),
                )),
                Err(e) => unstored.push(format!("output \"{}\": {e:#}", output.name)),
            }
        }
        if stored.is_empty() {
            break (values, json_outputs);
        }
        let raced = |kind| executor::test_fault(kind, "run");
        // Test hooks (debug builds): another run commits in between, once or every time.
        let set = match raced("outputs-raced") || (attempt == 0 && raced("outputs-raced-once")) {
            true => Ok(false),
            false => {
                let fence = fence.unwrap_or(state::lock::process_holder());
                (backend.set_outputs_if_serial(workspace_id, &stored, fence, serial)).await
            }
        };
        match set {
            Ok(true) => break (values, json_outputs),
            // Another run committed while they were evaluated: evaluated again from its rows,
            // once.
            Ok(false) if attempt == 0 => {
                attempt += 1;
                unstored.clear();
                continue;
            }
            // Values from rows another run keeps changing: the next apply stores them.
            Ok(false) => {
                eprintln!(
                    "{} root outputs were not stored: another run wrote this workspace's state \
                     while they were evaluated, twice, so they may not match it. The next apply \
                     stores them.",
                    "warning:".yellow().bold()
                );
                not_stored = true;
                break (values, json_outputs);
            }
            // Not this login's to write (design 0008, 22.6).
            Err(e) if agent::codes::resolve(&e) == "write_not_permitted" => {
                eprintln!(
                    "{} root outputs were not stored: {e:#}",
                    "warning:".yellow().bold()
                );
                not_stored = true;
                break (values, json_outputs);
            }
            Err(e) => {
                unstored.push(format!("{e:#}"));
                break (values, json_outputs);
            }
        }
    };
    Summary(pending, counts).print();
    // By name, as OpenTofu lists them.
    values.sort_by(|(a, ..), (b, ..)| a.name.cmp(&b.name));
    // Agent mode, a workspace whose values may come from another state's sensitive outputs:
    // every value masked (design 0009, 9.1).
    let mask_all = remote_values_refused(&**backend, workspace_id, Some(workspace))
        .await
        .unwrap_or(true);
    println!();
    println!("{}:", "Outputs".bold());
    println!();
    let name_width = values
        .iter()
        .map(|(o, ..)| o.name.len())
        .max()
        .unwrap_or(10);
    for (output, value, _) in values {
        // As the plan decided: declared sensitive, or stored sensitive (it stays so, masked and
        // encrypted). An undeclared reference to a secret was refused above.
        let planned = plan.outputs.iter().find(|p| p.name == output.name);
        let sensitive = output.sensitive || planned.is_some_and(|p| p.sensitive);
        if sensitive && !output.sensitive {
            eprintln!(
                "{} output \"{}\" stays sensitive because it is stored sensitive (earlier \
                 versions also marked outputs whose value showed a secret). Add \
                 `sensitive = true` to say so, or, to store it plain, remove the output, \
                 apply, and add it back.",
                "note:".bold(),
                output.name
            );
        }
        let display = if sensitive || mask_all {
            "<sensitive>".to_string()
        } else {
            output::formatter::format_output_value(&value, 0)
        };
        println!("{:<width$} = {}", output.name, display, width = name_width);
    }
    if output::json_ui::enabled() {
        // Sensitive as the plan decided (see above). Not stored (said above): not reported as
        // the workspace's outputs.
        let json_outputs = if not_stored { Vec::new() } else { json_outputs };
        let shown: Vec<(String, bool, serde_json::Value, serde_json::Value)> = json_outputs
            .into_iter()
            .map(|(name, value, ty)| {
                let planned = plan.outputs.iter().find(|p| p.name == name);
                let declared = workspace
                    .outputs
                    .iter()
                    .any(|o| o.name == name && o.sensitive);
                let sensitive = declared || planned.is_some_and(|p| p.sensitive) || mask_all;
                (name, sensitive, ty, value)
            })
            .collect();
        output::json_ui::outputs(&shown);
    }
    if !unstored.is_empty() {
        bail!("Failed to store outputs:\n  {}", unstored.join("\n  "));
    }
    Ok(())
}

async fn cmd_sync(cli: &Cli, state_file: Option<&str>, backend_config: &[String]) -> Result<()> {
    tracing::info!(event = "command.sync", state_file = ?state_file, "Starting state sync");
    let config_path = Path::new(&cli.config);
    if state_file.is_some() && !backend_config.is_empty() {
        bail!("-backend-config reads the configuration's backend: omit the file to use it");
    }
    // A file or standard input records a source with no settings hash, which would weaken
    // the cross-root guard's first check (design 0009, 4.7).
    if state_file.is_some() {
        agent::mode::refuse_in_agent_mode("`oxid sync` of a file or standard input")?;
    }
    if accept_source(cli) {
        agent::mode::refuse_in_agent_mode("-accept-source")?;
    }
    refuse_enforced(root_settings(cli)?.as_ref(), "state", "oxid sync")?;
    let dest = selected_workspace_name(cli)?;
    // Read before anything else: a pipe's writer may be waiting, and a failed read creates
    // nothing.
    let (source, state_json) = match state_file {
        Some("-") => {
            let json = read_stdin_tfstate()?;
            let json = state::remote::prepare_tfstate(json, Some(config_path))?;
            (stdin_source(&json, "standard input"), json)
        }
        Some(path) => {
            println!("  {} Reading state from: {}", "→".blue(), path);
            let json = std::fs::read_to_string(path)
                .context(format!("Failed to read state file: {}", path))?;
            let json = state::remote::prepare_tfstate(json, Some(config_path))?;
            (stdin_source(&json, path), json)
        }
        None => {
            let mut tf_ws = tf_workspace(&dest);
            let mut handing_back = false;
            // An existing workspace reads the Terraform workspace its source records.
            if state_database_exists(&cli.working_dir) {
                let backend = open_backend_as(&cli.working_dir, false, false).await?;
                backend.initialize().await?;
                if let Some(ws) = backend.get_workspace(&dest).await? {
                    handing_back = (backend.migration_record(&ws.id).await?)
                        .is_some_and(|r| r.state == "hand_back_pending");
                    let (_, stored) = stored_source(&*backend, &ws).await?;
                    tf_ws = guard_tf_workspace(&ws, stored.as_ref());
                    // Read with -backend-config at init: without the flags, what to read is not
                    // known.
                    if let Some(stored) = stored.filter(|s| s.partial && backend_config.is_empty())
                    {
                        let e = partial_mismatch(&ws, &stored, &tf_ws);
                        return Err(record_refusal(&*backend, &ws.id, "sync", None, e).await);
                    }
                }
            }
            // Before the read: a usage error, not a refused run (checked again under the lock).
            if accept_source(cli) && !handing_back {
                return Err(accept_source_unread(&dest));
            }
            let configured = configured_source(config_path, backend_config)?
                .unwrap_or(Configured::Local(Default::default()));
            let (mut source, json, _) = read_source(config_path, &configured, &tf_ws).await?;
            source.partial = !backend_config.is_empty();
            if json.is_none() && source.partial {
                return Err(state::error::Refused::error(
                    "state_mismatch",
                    format!(
                        "The -backend-config flags given name {}, which holds no Terraform state \
                         (Terraform workspace \"{tf_ws}\"): pass the -backend-config flags \
                         `oxid init` was given. Nothing was changed.",
                        source.label
                    ),
                ));
            }
            let json = json.with_context(|| {
                format!(
                    "No Terraform state at {}. Sync from tofu instead: `TF_WORKSPACE={tf_ws} tofu \
                     state pull | oxid sync -`",
                    source.label
                )
            })?;
            println!("  {} Syncing from {}", "→".blue(), source.label);
            (source, json)
        }
    };
    let backend = open_backend(&cli.working_dir).await?;
    backend.initialize().await?;
    // As `init`: a missing workspace is created, once nothing refuses it.
    let Some(ws) = backend.get_workspace(&dest).await? else {
        if let Some(lineage) = &source.lineage {
            refuse_lineage_elsewhere(&*backend, lineage, Some(&dest)).await?;
        }
        for name in [DEFAULT_WORKSPACE, dest.as_str()] {
            if backend.get_workspace(name).await?.is_none() {
                backend.create_workspace(name).await?;
            }
        }
        eprintln!("  {} Created workspace \"{dest}\"", "→".blue());
        let sync = Sync {
            pathless: state_file.is_none(),
            backend_config,
            rollback: None,
            run_id: None,
        };
        return cmd_sync_into(cli, &*backend, &dest, source, state_json, sync).await;
    };
    let (origin, stored) = stored_source(&*backend, &ws).await?;
    let class = ownership(&origin);
    if class == Ownership::Copy {
        if let Err(e) = agent::mode::refuse_in_agent_mode("`oxid sync` into a copy oxid may write")
        {
            return Err(record_refusal(&*backend, &ws.id, "sync", None, e).await);
        }
    }
    // The rollback (design 0009, 4.4): an owned workspace whose backend holds exactly oxid's
    // export (`oxid state export | tofu state push -`) becomes a mirror again. Compared before
    // the lock (the export takes it); the run id seen is checked again under it.
    let mut rollback = None;
    if class == Ownership::Owned && state_file.is_none() && !agent::mode::agent_mode() {
        let message = "the providers' schemas are not installed: run `oxid init` first";
        if let Err(e) = refuse_unready_schemas(cli, &*backend, &ws, message).await {
            return Err(record_refusal(&*backend, &ws.id, "sync", None, e).await);
        }
        // Only after an export since oxid's last write that reached the backend: an export is
        // one above the serial the backend held, so only a push raises it above the one oxid
        // last read. A take-over that changed nothing, or an export never pushed (a backup),
        // leaves the same state there, and a leftover sync job must not hand it back.
        let read = stored.as_ref().and_then(|s| s.serial);
        let pushed = matches!((source.serial, read), (Some(new), Some(old)) if new > old);
        if let Some((id, _)) = origin.last_write.filter(|_| pushed) {
            if backend.exported_after(&ws.id, &id).await? {
                let ours = String::from_utf8(export_tfstate(cli, &*backend, &ws).await?)?;
                let lineage = stored.and_then(|s| s.lineage);
                if lineage.is_some()
                    && source.lineage == lineage
                    && migration::fidelity::same_content(&ours, &state_json)
                {
                    rollback = Some(id);
                }
            }
        }
    }
    let sync = Sync {
        pathless: state_file.is_none(),
        backend_config,
        rollback,
        run_id: None,
    };
    cmd_sync_into(cli, &*backend, &ws.name, source, state_json, sync).await
}

/// How a `sync` reads: without a file (`pathless`, through the configuration's backend with
/// `backend_config`), and the `last_write` run of an owned workspace it may make a mirror again
/// (a rollback, design 0009, 4.4).
struct Sync<'a> {
    pathless: bool,
    backend_config: &'a [String],
    rollback: Option<String>,
    /// The sync run's id, chosen by the caller (a cutover's final sync, design 0010, 9.1 step
    /// 4); else a new one.
    run_id: Option<&'a str>,
}

/// Whether `sync` may write `source` into `ws`: refused when oxid wrote
/// the workspace since (unless the rollback matched), when the state is another one, or
/// older; and, without a file, when this root's backend names another state than the one the
/// workspace holds (design 0009, 4.3).
async fn sync_allowed(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    source: &state::source::Source,
    state_json: &str,
    sync: &Sync<'_>,
) -> Result<()> {
    let (origin, stored) = stored_source(backend, ws).await?;
    // Handed back (design 0010, 9.2): the source must be oxid's export as pushed, or Terraform's
    // write on top of it; that replaces the rule below for a workspace oxid owns.
    let record =
        (backend.migration_record(&ws.id).await?).filter(|r| r.state == "hand_back_pending");
    let handing_back = record.is_some();
    if let Some(record) = &record {
        // Read through the configured backend, where `tofu state push` writes (that it is the
        // one the workspace was imported from is checked below, when its settings were kept).
        let pathless = sync.pathless;
        let read = HandBackRead {
            source,
            state_json,
            pathless,
        };
        hand_back_allowed(cli, backend, ws, record, read).await?;
    } else if accept_source(cli) {
        return Err(accept_source_unread(&ws.name));
    }
    // A workspace oxid wrote (applied, edited, taken over) is never overwritten by a sync: a
    // leftover post-apply job after the cut-over would undo oxid's changes. An import only
    // copied Terraform's state, so syncing over it undoes nothing. Unless the backend holds
    // exactly oxid's export, and oxid wrote nothing since it was compared.
    let rolled_back = |id: &String| sync.rollback.as_ref() == Some(id);
    let owned = (origin.last_write.as_ref())
        .filter(|_| !handing_back && ownership(&origin) == Ownership::Owned);
    if let Some((run, op)) = owned.filter(|(id, _)| !rolled_back(id)) {
        // An export since oxid's last write raised the workspace serial to its own: a later
        // serial of its lineage in the backend is a Terraform write after it.
        let exported = sync.pathless && backend.exported_after(&ws.id, run).await?;
        let ours = exported && source.lineage.as_deref() == Some(ws.lineage.as_str());
        // The serial the export wrote (every oxid write raises the workspace's, on PostgreSQL
        // once per row), else the workspace's for an export 0.11.3 recorded.
        let export_serial = match exported {
            true => (last_export(backend, ws).await?)
                .and_then(|(_, e)| e["serial"].as_i64())
                .unwrap_or(ws.serial),
            false => ws.serial,
        };
        let why = match source.serial.filter(|_| ours) {
            Some(serial) if serial > export_serial.max(0) as u64 => format!(
                "{} holds serial {serial} of lineage {}, above oxid's export (serial {}): \
                 Terraform wrote it since. If oxid's state was pushed before that write, \
                 Terraform's state holds oxid's changes: import it (`tofu state pull | oxid \
                 import tfstate -force -`), push oxid's state again (`oxid state export | tofu \
                 state push -`), then sync. Otherwise compare the two (`tofu state pull`, `oxid \
                 state list`) first",
                source.label, ws.lineage, export_serial,
            ),
            _ if exported => format!(
                "{} does not hold exactly oxid's last export: push it (`oxid state export | \
                 tofu state push -`), or compare the two (`tofu state pull`, `oxid state list`), \
                 then sync",
                source.label
            ),
            _ => "To hand it back to Terraform, push oxid's state first (`oxid state export \
                  | tofu state push -`), then sync"
                .to_string(),
        };
        let e = state::error::Refused::error(
            "mirror_workspace",
            format!(
                "oxid owns workspace \"{}\" since run {run} ({op}); sync would overwrite it with \
                 Terraform's state. {why}. Nothing was changed.",
                ws.name
            ),
        );
        return Err(e);
    }
    // Only a stored source with a settings hash: a lineage change is `-adopt-lineage`'s.
    if let (true, Some(stored)) = (sync.pathless, stored.as_ref().filter(|s| s.hash.is_some())) {
        let tf_ws = guard_tf_workspace(ws, Some(stored));
        if stored.partial && sync.backend_config.is_empty() {
            return Err(partial_mismatch(ws, stored, &tf_ws));
        }
        let config_path = Path::new(&cli.config);
        let configured = configured_source(config_path, sync.backend_config)
            .ok()
            .flatten();
        let check = source_check(
            Some(stored),
            configured.as_ref(),
            config_path,
            &tf_ws,
            sync.backend_config,
        );
        match check.await? {
            SourceCheck::Mismatch(_) if stored.partial => {
                return Err(partial_mismatch(ws, stored, &tf_ws))
            }
            SourceCheck::Mismatch(why) => return Err(source_mismatch(ws, stored, &why)),
            SourceCheck::Matched | SourceCheck::NotCompared => {}
        }
    }
    let checked = check_lineage(cli, ws, stored.as_ref(), source).and_then(|()| {
        match (stored.as_ref().and_then(|s| s.serial), source.serial) {
            (Some(old), Some(new)) if new < old && !cli.adopt_lineage => {
                Err(state::error::Refused::error(
                    "state_mismatch",
                    format!(
                        "The state given ({}) has serial {new}, below the {old} workspace \"{}\" \
                     synced last: it is older. Nothing was changed.",
                        source.label, ws.name
                    ),
                ))
            }
            _ => Ok(()),
        }
    });
    checked?;
    if stored.is_none() {
        if let Some(lineage) = &source.lineage {
            refuse_lineage_elsewhere(backend, lineage, Some(&ws.name)).await?;
        }
    }
    Ok(())
}

/// `usage`: `-accept-source` outside a handback.
fn accept_source_unread(workspace: &str) -> anyhow::Error {
    state::error::Refused::error(
        "usage",
        format!(
            "-accept-source is read only while workspace \"{workspace}\" is handed back (`oxid \
             migration handback`). Nothing was changed."
        ),
    )
}

/// `sync -accept-source` was given.
fn accept_source(cli: &Cli) -> bool {
    matches!(
        cli.command,
        Commands::Sync {
            accept_source: true,
            ..
        }
    )
}

/// What a sync in `hand_back_pending` read: the source, its JSON, and whether it came from the
/// stored source's backend (no file or standard input).
struct HandBackRead<'a> {
    source: &'a state::source::Source,
    state_json: &'a str,
    pathless: bool,
}

/// The `hand_back_pending` rule of `sync` (design 0010, 9.2), under the workspace lock: only a
/// read of the stored source's backend, holding oxid's last export as pushed (its lineage and
/// serial, the same objects by the digest the export recorded), or a higher serial of that
/// lineage (Terraform wrote on top of the push). Then the addresses of oxid's state the source
/// lacks or holds otherwise are listed, and stop the sync unless `-accept-source`: Terraform's
/// view of them may be older than oxid's.
async fn hand_back_allowed(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    record: &state::models::MigrationRecordRow,
    read: HandBackRead<'_>,
) -> Result<()> {
    let HandBackRead {
        source,
        state_json,
        pathless,
    } = read;
    let details = |extra: serde_json::Value| {
        let mut d = serde_json::json!({
            "migration": record.id,
            "state": record.state,
            "since": record.state_changed_at,
        });
        if let (Some(d), Some(extra)) = (d.as_object_mut(), extra.as_object()) {
            d.extend(extra.clone());
        }
        d
    };
    let refused = |message: String| {
        state::error::Refused::with_details(
            "migration_in_progress",
            format!(
                "Workspace \"{}\" is handed back to Terraform (hand_back_pending): {message}. \
                 Nothing was changed.",
                ws.name
            ),
            details(serde_json::json!({})),
        )
    };
    // A file or standard input proves nothing was pushed where Terraform reads.
    if !pathless {
        return Err(refused(
            "only a sync from the backend it was imported from (no file or standard input) \
             ends a handback: push the export there (`tofu state push FILE`), then run `oxid \
             sync`"
                .to_string(),
        ));
    }
    let exports = handback_exports(backend, ws, record).await?;
    let Some((run, export)) = exports.first() else {
        return Err(refused(
            "no export of it is recorded since it was handed back: run `oxid migration \
             handback` again, push the file, then sync"
                .to_string(),
        ));
    };
    let serial = export["serial"].as_i64().unwrap_or(0).max(0) as u64;
    let lineage = export["lineage"].as_str().unwrap_or_default();
    let rewrite = |why: String| {
        refused(format!(
            "{} {why}, so it is not oxid's export (run {}) as pushed: Terraform wrote instead of \
             pushing, or another state was pushed. Run `oxid migration handback -force` to \
             export again, push that (`tofu state push FILE`), then sync",
            source.label, run.id
        ))
    };
    if source.lineage.as_deref() != Some(lineage) {
        let theirs = source.lineage.as_deref().unwrap_or("none");
        return Err(rewrite(format!(
            "holds lineage {theirs}, not the export's {lineage}"
        )));
    }
    // oxid's state now: an export is only what was pushed if oxid's state still is that.
    let ours = String::from_utf8(export_tfstate_as(cli, backend, ws, true).await?)?;
    let (theirs, now) = (export_digest(state_json), export_digest(&ours));
    // Any recorded export since the handback whose serial and objects the source holds.
    let pushed = exports.iter().find(|(_, e)| {
        e["serial"].as_i64().map(|s| s.max(0) as u64) == source.serial
            && e["sha256"].as_str().is_some()
            && e["sha256"].as_str().map(str::to_string) == theirs
    });
    match (source.serial, pushed) {
        // The push, and oxid's state is still what it exported.
        (Some(_), Some((_, e))) if e["sha256"].as_str().map(str::to_string) == now => return Ok(()),
        // An older export (a backup) pushed, or oxid's state moved since: compared below.
        (Some(_), Some(_)) => {}
        (Some(s), None) if s == serial => {
            return Err(rewrite(format!(
                "holds serial {s}, the export's, with other content"
            )))
        }
        (Some(s), None) if s > serial => {}
        (Some(s), None) => {
            return Err(refused(format!(
                "{} holds serial {s}, below the export's {serial} (run {}): push the export \
                 first (`tofu state push FILE`), then run `oxid sync`",
                source.label, run.id
            )))
        }
        (None, _) => return Err(rewrite("holds no serial".to_string())),
    }
    let (missing, differing) = hand_back_differences(&ours, state_json);
    if missing.is_empty() && differing.is_empty() {
        return Ok(());
    }
    let mut listed = Vec::new();
    if !missing.is_empty() {
        listed.push(format!(
            "oxid managed these; Terraform's state does not have them: {}",
            missing.join(", ")
        ));
    }
    if !differing.is_empty() {
        listed.push(format!(
            "Terraform's state holds these otherwise than oxid: {}",
            differing.join(", ")
        ));
    }
    let listed = listed.join(". ");
    let theirs = source.serial.unwrap_or_default();
    if accept_source(cli) {
        eprintln!(
            "{} {} (serial {theirs}) was written on top of oxid's export (serial {serial}). \
             {listed}. Mirroring it (-accept-source).",
            "warning:".yellow().bold(),
            source.label,
        );
        return Ok(());
    }
    Err(state::error::Refused::with_details(
        "migration_precondition",
        format!(
            "{} (serial {theirs}) was written on top of oxid's export of workspace \"{}\" \
             (serial {serial}). {listed}. Terraform's view of them may be older than oxid's (a \
             write from a stale checkout), and mirroring it would replace oxid's state: a person \
             compares the two (`tofu state pull`, `oxid state show`), then runs `oxid sync \
             -accept-source` to mirror Terraform's. Nothing was changed.",
            source.label, ws.name
        ),
        details(serde_json::json!({
            "precondition": "source_differs",
            "missing": missing,
            "differing": differing,
        })),
    ))
}

/// The instance addresses of `ours` (oxid's export) that `theirs` lacks, and those it holds
/// with other content, compared as [`migration::fidelity::same_content`] compares states.
fn hand_back_differences(ours: &str, theirs: &str) -> (Vec<String>, Vec<String>) {
    // Sensitive marks aside: the configuration decides them at each export.
    let (Some((ours, _)), Some((theirs, _))) = (
        migration::fidelity::content_of(ours),
        migration::fidelity::content_of(theirs),
    ) else {
        return (Vec::new(), Vec::new());
    };
    let (ours, theirs) = (without_marks(ours), without_marks(theirs));
    let (mut missing, mut differing) = (Vec::new(), Vec::new());
    let empty = serde_json::Map::new();
    for (key, r) in ours.as_object().unwrap_or(&empty) {
        let other = &theirs[key];
        let text = |k: &str| r[k].as_str().unwrap_or_default().to_string();
        let mut base =
            state::models::tfstate_address(&text("mode"), &text("type"), &text("name"), None);
        if !text("module").is_empty() {
            base = format!("{}.{base}", text("module"));
        }
        let fields = |r: &serde_json::Value| {
            let mut r = r.clone();
            if let Some(o) = r.as_object_mut() {
                o.remove("instances");
            }
            r
        };
        if !other.is_null() && fields(r) != fields(other) {
            differing.push(base.clone());
        }
        for (ikey, i) in r["instances"].as_object().unwrap_or(&empty) {
            let address = match &i["index_key"] {
                serde_json::Value::Null => base.clone(),
                k => format!("{base}[{k}]"),
            };
            let address = match i["deposed"].as_str() {
                Some(d) => format!("{address} (deposed {d})"),
                None => address,
            };
            match &other["instances"][ikey] {
                serde_json::Value::Null => missing.push(address),
                o if o != i => differing.push(address),
                _ => {}
            }
        }
    }
    // A resource without instance keys is listed once, by its fields or its instance.
    let mut seen = std::collections::HashSet::new();
    differing.retain(|a| seen.insert(a.clone()));
    (missing, differing)
}

/// `sync` into the existing workspace `name`.
async fn cmd_sync_into(
    cli: &Cli,
    backend: &dyn StateBackend,
    name: &str,
    source: state::source::Source,
    state_json: String,
    sync: Sync<'_>,
) -> Result<()> {
    let ws = backend
        .get_workspace(name)
        .await?
        .with_context(|| format!("Workspace \"{name}\" missing"))?;
    let mut provenance = with_state_source(run_provenance(None), Some(&source));
    if sync.rollback.is_some() {
        if let Some(d) = provenance.details.as_mut().and_then(|d| d.as_object_mut()) {
            d.insert("rollback".into(), true.into());
        }
    }

    refuse_unknown_fields(cli, &state_json)?;
    let named_before = note_not_kept(backend, &ws.id, &state_json, &mut provenance).await;
    // Under the workspace lock: sync overwrites and removes rows, so no run may be changing any,
    // and what it checks (who wrote last, the lineage) cannot change before it writes.
    let (result, run_id, fidelity) = with_workspace_lock(cli, backend, &ws.id, async {
        if let Err(e) = sync_allowed(cli, backend, &ws, &source, &state_json, &sync).await {
            return Err(record_refusal(backend, &ws.id, "sync", None, e).await);
        }
        // A run, as apply records, so the history rows of this sync share its id.
        let run = begin_run_as(backend, &ws.id, sync.run_id, "sync", 0, &provenance).await?;
        // Its deposed objects too, in the same transaction.
        let synced = backend
            .sync_tfstate(
                &ws.id,
                &state_json,
                Some(&run.id),
                state::lock::process_holder(),
            )
            .await;
        // The fidelity report before the run ends: under -strict-fidelity a difference ends
        // it `failed` (the rows are written), so it never counts as the sync that ends a
        // handback.
        let report = (synced.as_ref().ok())
            .map(|r| report_fidelity(cli, &state_json, &r.written, 0, named_before));
        let strict = report.as_ref().and_then(|r| r.as_ref().err());
        let (status, succeeded) = match (&synced, strict) {
            (Ok(r), None) => ("succeeded", (r.updated + r.removed) as i32),
            (Ok(r), Some(_)) => ("failed", (r.updated + r.removed) as i32),
            (Err(_), _) => ("failed", 0),
        };
        let failed = i32::from(synced.is_err());
        let (code, message) = match strict {
            Some(e) => (
                Some("unsupported"),
                Some(run_error_message(&format!("{e:#}"))),
            ),
            None => (None, None),
        };
        let completed = finish_run(
            backend,
            &run,
            status,
            succeeded,
            failed,
            code,
            message.as_deref(),
        )
        .await;
        let result = synced?;
        let fidelity = report.context("no fidelity report")??;
        completed?;
        Ok((result, run.id, fidelity))
    })
    .await?;
    cmd::guard::after_sync(backend, &ws, &run_id).await?;
    cli_json::emit(cli_json::Sync {
        workspace: ws.name.clone(),
        updated: result.updated,
        added: result.added,
        removed: result.removed,
        fidelity,
    });

    tracing::info!(
        event = "sync.complete",
        updated = result.updated,
        added = result.added,
        removed = result.removed,
        "State sync complete"
    );

    println!(
        "\n  {} Sync complete: {} resource(s) synced, {} removed",
        "✓".green().bold(),
        result.updated,
        result.removed,
    );

    Ok(())
}

async fn cmd_destroy(
    cli: &Cli,
    opts: &PlanOptions,
    auto_approve: bool,
    suppress_forget_errors: bool,
) -> Result<()> {
    let (targets, excludes, refresh) = (opts.targets.as_slice(), &opts.excludes, opts.refresh);
    // Neither -target nor -exclude: everything is destroyed.
    let whole = targets.is_empty() && excludes.is_empty();
    tracing::info!(
        event = "command.destroy",
        auto_approve = auto_approve,
        refresh = refresh,
        targets = ?targets,
        "Starting destroy"
    );
    if !whole {
        // Destroying a target destroys its dependents too: none is left out.
        print_targeting(&[], true, !excludes.is_empty());
    }
    if output::json_ui::enabled() && !auto_approve {
        bail!(
            "Plan file or auto-approve required\noxid cannot ask for interactive approval when -json is set. You can either apply a saved plan file, or enable the -auto-approve option."
        );
    }
    if !auto_approve {
        require_input(cli)?;
    }
    let workspace = load_selected_workspace(cli)?;
    refuse_enforced(
        workspace.terraform_settings.as_ref(),
        "state",
        "oxid destroy",
    )?;
    // After the configuration is checked: its errors come first.
    refuse_uninitialized(&cli.working_dir)?;
    let backend: Arc<dyn StateBackend> = Arc::from(open_backend(&cli.working_dir).await?);
    backend.initialize().await?;

    let ws = selected_workspace(cli, &*backend).await?;
    let refused = match refuse_other_root(cli, &*backend, &ws, RootCheck::Other, &[]).await {
        Ok(_) => refuse_mirror(cli, &*backend, &ws).await,
        Err(e) => Err(e),
    };
    if let Err(e) = refused {
        return Err(record_refusal(&*backend, &ws.id, "destroy", None, e).await);
    }
    note_managed_states(&backend).await;
    reap_dead_runs(&*backend, &ws.id).await?;
    if let Err(e) = check_pending(cli, &*backend, &ws.id, None, true).await {
        return Err(record_refusal(&*backend, &ws.id, "destroy", None, e).await);
    }

    // What this destroy removes, and the versions it is based on (re-checked under the locks)
    let mut rows = backend
        .list_resources(&ws.id, &ResourceFilter::default())
        .await?;
    // At the addresses plan gives them (`x` <-> `x[0]` when `count` was added or removed)
    let moves = executor::engine::implied_destroy_moves(&workspace, &mut rows)?;
    // What is selected, then what oxid cannot run (a destroy-time provisioner over WinRM):
    // refused before anything, and recorded. `removed` blocks without `destroy = true` and
    // `lifecycle { destroy = false }` are only removed from state (`forgotten`).
    let selected = executor::engine::destroy_addresses(&workspace, targets, excludes, &rows)
        .and_then(|to_destroy| {
            executor::engine::refuse_unsupported_destroy(&workspace, &to_destroy)?;
            let forgotten =
                executor::engine::forgotten_addresses(&workspace, targets, excludes, &rows)?;
            Ok((to_destroy, forgotten))
        });
    let (to_destroy, forgotten) = match selected {
        Ok(selected) => selected,
        Err(e) => return Err(record_refusal(&*backend, &ws.id, "destroy", None, e).await),
    };
    if to_destroy.is_empty() && forgotten.is_empty() {
        // As OpenTofu: an empty plan, and nothing destroyed.
        output::json_ui::destroy_plan(&[], &[], &[]);
        output::json_ui::destroy_nothing();
        if whole {
            let clear = async {
                let run = begin_run(&*backend, &ws.id, "destroy", 0, &run_provenance(None)).await?;
                let cleared = backend
                    .clear_outputs(&ws.id, "", state::lock::process_holder())
                    .await;
                let status = if cleared.is_ok() {
                    "succeeded"
                } else {
                    "failed"
                };
                let done = finish_run(&*backend, &run, status, 0, 0, None, None).await;
                cleared?;
                done
            };
            if let Err(e) = with_workspace_lock(cli, &*backend, &ws.id, clear).await {
                return Err(record_refusal(&*backend, &ws.id, "destroy", None, e).await);
            }
            println!("{}", "No resources in state. Nothing to destroy.".dimmed());
        } else {
            let message = if rows.is_empty() {
                "No resources in state. Nothing to destroy."
            } else if targets.is_empty() {
                "Every resource in state is excluded or is what an excluded one depends on. \
                 Nothing to destroy."
            } else {
                "No resources in state match the given -target addresses. Nothing to destroy."
            };
            println!("{}", message.dimmed());
        }
        return Ok(());
    }

    // Refreshed first, as in Terraform: the preview and the deletes use the objects as they
    // are now. Read-only, so before the locks like apply's plan (versions re-checked below).
    let pm = Arc::new(provider_manager(&cli.working_dir));
    warn_dev_overrides(&pm, false)?;
    let engine = ResourceEngine::new(pm, cli.parallelism);
    let refreshed = match refresh {
        true => Some(
            engine
                .refresh_for_destroy(&workspace, &rows, &to_destroy)
                .await?,
        ),
        false => None,
    };
    let is_gone =
        |a: &String| (refreshed.as_ref().and_then(|r| r.get(a))).is_some_and(|c| c.state.is_null());
    if output::json_ui::enabled() {
        let prior = |a: &String| match refreshed.as_ref().and_then(|r| r.get(a)) {
            Some(r) => Some(r.state.clone()),
            None => (rows.iter().find(|r| &r.address == a))
                .and_then(|r| serde_json::from_str(&r.attributes_json).ok()),
        };
        let deletes: Vec<(String, Option<serde_json::Value>)> = (to_destroy.iter())
            .filter(|a| !is_gone(a))
            .map(|a| (a.clone(), prior(a)))
            .collect();
        let outputs: Vec<(String, bool)> = match whole {
            true => (backend.list_outputs(&ws.id, Some("")).await?.into_iter())
                .map(|o| (o.output_name, o.sensitive))
                .collect(),
            false => Vec::new(),
        };
        output::json_ui::destroy_plan(&deletes, &forgotten, &outputs);
    }
    // What depends on the targets in the configuration, locked with them (see below).
    let dependents = match whole {
        true => Vec::new(),
        false => executor::engine::destroy_dependents(&workspace, targets, excludes, &rows)?,
    };
    let planned_versions: std::collections::HashMap<String, i64> =
        rows.into_iter().map(|r| (r.address, r.version)).collect();
    let gone: Vec<&String> = to_destroy.iter().filter(|a| is_gone(a)).collect();

    let deletes = to_destroy.len() - gone.len();
    if !forgotten.is_empty() {
        println!(
            "\nRemoved from state but not destroyed (`removed` blocks, lifecycle.destroy = false):"
        );
        for address in &forgotten {
            println!("    {}", address.dimmed());
        }
    }
    if deletes == 0 {
        // Nothing to delete: objects gone outside oxid need no approval, as in Terraform ("No
        // changes"); forgotten ones do (below), as in OpenTofu 1.12.
        if !gone.is_empty() {
            println!(
                "\nNothing left to delete: {} resource(s) already deleted outside oxid will only be removed from state.",
                gone.len()
            );
        }
    } else {
        println!("\nDestruction Plan");
        println!("{}", "─".repeat(60));
        for address in to_destroy.iter().filter(|a| !is_gone(a)) {
            println!("  {} {}", "-".red().bold(), address.red());
        }
        println!("{}", "─".repeat(60));
        if !gone.is_empty() {
            println!("\nAlready deleted outside oxid, only removed from state:");
            for address in &gone {
                println!("    {}", address.dimmed());
            }
        }
        println!(
            "\n{} This will destroy {} resource(s).",
            "⚠".yellow().bold(),
            deletes.to_string().red().bold()
        );
    }

    if !auto_approve && (deletes > 0 || !forgotten.is_empty()) {
        require_input(cli)?;
        println!(
            "\nDo you really want to destroy {}{}? Only '{}' will be accepted.",
            if whole {
                "all resources"
            } else {
                "these resources"
            },
            in_workspace(&ws.name),
            "yes".bold()
        );
        print!("  Enter a value: ");
        use std::io::Write;
        std::io::stdout().flush()?;
        let input = read_answer()?;
        // Anything else fails the command, exit 1 as in OpenTofu (and as apply does).
        if input.trim() != "yes" {
            bail!("Destroy cancelled.");
        }
    }

    // A full destroy touches everything: the whole-workspace lock. A targeted one locks the
    // addresses it destroys (a moved one: both addresses), like apply, and every configured
    // instance that depends on them, also one not in state yet: an apply creating one from a
    // target would otherwise record it depending on a destroyed object.
    let lock_addresses = if whole {
        vec![state::models::WORKSPACE_LOCK_ADDRESS.to_string()]
    } else {
        let stored = (to_destroy.iter().chain(&forgotten)).filter_map(|a| moves.get(a));
        (to_destroy.iter().chain(&forgotten))
            .chain(stored)
            .cloned()
            .chain(dependents)
            .collect()
    };
    // Without the refresh, no provider has been configured yet: configured here, before the
    // locks, so the run row records their cloud identities (design 0006, 5.1).
    if !refresh {
        if let Err(e) = engine.initialize_providers(&workspace).await {
            let _ = engine.shutdown().await;
            return Err(e);
        }
    }
    let locks = match acquire_run_locks(&*backend, &ws.id, &lock_addresses, cli.lock_timeout).await
    {
        Ok(locks) => locks,
        Err(e) => return Err(record_refusal(&*backend, &ws.id, "destroy", None, e).await),
    };
    let destroyed = hold_run_locks(&*backend, &locks, async {
        let mut rows = backend
            .list_resources(&ws.id, &ResourceFilter::default())
            .await?;
        executor::engine::implied_destroy_moves(&workspace, &mut rows)?;
        let now = executor::engine::destroy_addresses(&workspace, targets, excludes, &rows)?;
        let current: std::collections::HashMap<String, i64> =
            rows.into_iter().map(|r| (r.address, r.version)).collect();
        if now != to_destroy
            || to_destroy
                .iter()
                .any(|a| planned_versions.get(a) != current.get(a))
        {
            let e = state::error::Refused::error(
                "plan_stale",
                "State changed after this destroy plan was made (another run?). Re-run destroy.",
            );
            return Err(record_refusal(&*backend, &ws.id, "destroy", None, e).await);
        }
        // Under the locks: another run's operation still in flight at an address it destroys.
        let pending: Vec<_> = (backend.list_pending_ops(&ws.id, state::lock::process_holder()))
            .await?
            .into_iter()
            .filter(|p| p.action != state::models::DEPOSED_ACTION)
            .collect();
        // With the stored addresses of the moved ones, as it locks them.
        let listed = to_destroy.iter().chain(&forgotten);
        // And the unfinished creates in its scope.
        let changing: Vec<&str> = (listed.clone())
            .chain(listed.filter_map(|a| moves.get(a)))
            .map(String::as_str)
            .chain(unfinished_creates(&pending, targets, excludes))
            .collect();
        let refused = match refuse_in_flight(&*backend, &ws.id, &pending, &changing).await {
            Ok(()) => {
                let dir = &cli.working_dir;
                recovery::quarantine::refuse(&*backend, dir, &ws.id, &pending, &changing).await
            }
            refused => refused,
        };
        if let Err(e) = refused {
            return Err(record_refusal(&*backend, &ws.id, "destroy", None, e).await);
        }
        let run = begin_run(
            &*backend,
            &ws.id,
            "destroy",
            deletes as i32,
            &run_provenance(None),
        )
        .await?;
        let run_id = run.id.as_str();
        set_errored_sink(&cli.working_dir, &ws, run_id);
        let destroyed = engine
            .destroy_excluding(
                &workspace,
                Arc::clone(&backend),
                &ws.id,
                (targets, excludes),
                Some(run_id),
                refreshed.as_ref(),
            )
            .await;
        // An error of the destroy itself still finishes its run, as apply's does: a refusal
        // as `refused` with its code, anything else as `failed`.
        let summary = match destroyed {
            Ok(summary) => summary,
            Err(e) => {
                let message = run_error_message(&format!("{e:#}"));
                let (status, code) = match refusal(&e) {
                    Some(r) => (state::models::run_status::REFUSED, r.code),
                    None => ("failed", failed_code()),
                };
                let _ = finish_run(&*backend, &run, status, 0, 0, Some(code), Some(&message)).await;
                return Err(e);
            }
        };
        if let Some(e) = state_write_failed(cli, &ws, run_id, &summary) {
            let failed = summary.failed as i32;
            let code = Some("state_write_failed");
            let _ = finish_run(&*backend, &run, "failed", 0, failed, code, None).await;
            return Err(e);
        }
        let status = if summary.failed == 0 && summary.skipped == 0 {
            "succeeded"
        } else {
            "failed"
        };
        // As OpenTofu, a whole destroy leaves no root outputs in state (in the run).
        let cleared = match whole && status == "succeeded" {
            true => {
                backend
                    .clear_outputs(&ws.id, "", state::lock::process_holder())
                    .await
            }
            false => Ok(()),
        };
        finish_run(
            &*backend,
            &run,
            status,
            summary.destroyed as i32,
            summary.failed as i32,
            (status == "failed").then_some(failed_code()),
            failure_message(&summary.results).as_deref(),
        )
        .await?;
        cleared?;
        anyhow::Ok(summary)
    })
    .await;
    release_run_locks(&*backend, &locks).await;
    if destroyed.is_err() {
        // Stop the providers on every path.
        let _ = engine.shutdown().await;
    }
    let summary = destroyed?;

    engine.shutdown().await?;

    // Print summary
    println!();
    println!("{}", summary);

    if summary.failed > 0 {
        if output::json_ui::enabled() {
            output::json_ui::failures(&summary.results);
            return Err(output::json_ui::Reported.into());
        }
        anyhow::bail!("Destroy failed: {} resource(s) failed", summary.failed);
    }
    output::json_ui::apply_summary(Some(&summary));
    if summary.forgotten_by_lifecycle > 0 && !suppress_forget_errors {
        bail!(
            "Destroy was successful but left behind forgotten instances: As requested, oxid has \
             not deleted some remote objects that are no longer managed by this configuration \
             (lifecycle.destroy = false). Those objects continue to exist in their remote system \
             and so may continue to incur charges.\nTo suppress this error for the future \
             'destroy' runs, you can add the CLI flag \"-suppress-forget-errors\"."
        );
    }
    Ok(())
}

/// A row's provider instance; one configured in a child module (`module.x.provider["…"]`)
/// is the same provider, with the same schema.
fn row_provider_instance(provider_source: &str) -> String {
    let stored = provider_source.trim();
    let stored = match stored.find("provider[\"") {
        Some(at) if stored.starts_with("module.") => &stored[at..],
        _ => stored,
    };
    state::models::provider_instance(stored)
}

/// The marks `state show` and `history` mask `r` by: its stored ones and those its provider
/// schema gives (rows imported from Terraform 1.5 state have none until the next apply),
/// each ended at a set (see `set_safe_marks`). The schema comes from the locked, cached
/// provider only, never a download, as `state export` loads it; without it no schema marks
/// are added and marks end before any list position.
async fn shown_marks(cli: &Cli, r: &ResourceState) -> Vec<String> {
    let schemas = row_schemas(cli, r).await;
    marks_by_schemas(r, schemas.as_ref())
}

/// The locked, cached schema of `r`'s provider, as [`shown_marks`] loads it (none: no
/// provider, or not installed and locked).
async fn row_schemas(
    cli: &Cli,
    r: &ResourceState,
) -> Option<Arc<provider::protocol::ProviderSchema>> {
    let source = row_provider_source(r);
    let pm = provider_manager(&cli.working_dir).cache_only();
    match source.is_empty() {
        false => locked_schema(&pm, &source).await.ok(),
        true => None,
    }
}

/// The provider source (no alias) of `r`.
fn row_provider_source(r: &ResourceState) -> String {
    let instance = row_provider_instance(&r.provider_source);
    provider::manager::split_instance(&instance).0.to_string()
}

/// [`shown_marks`] with `r`'s provider schemas already loaded.
fn marks_by_schemas(
    r: &ResourceState,
    schemas: Option<&Arc<provider::protocol::ProviderSchema>>,
) -> Vec<String> {
    let schema = schemas.and_then(|s| match r.resource_mode.as_str() {
        "data" => s.data_source(&r.resource_type),
        _ => s.resource(&r.resource_type),
    });
    let mut marks = r.sensitive_attrs.clone();
    if let Some(ref schema) = schema {
        marks.extend(executor::engine::schema_sensitive_keys(schema));
    }
    let attributes = serde_json::from_str(&r.attributes_json).ok();
    state::models::set_safe_marks(&marks, schema.as_deref(), attributes.as_ref())
}

/// The schema of provider `source` from the version oxid installed and locked (cache only:
/// never a download that would change .terraform.lock.hcl, or a schema of another version);
/// the built-in provider's own.
async fn locked_schema(
    pm: &provider::manager::ProviderManager,
    source: &str,
) -> Result<Arc<provider::protocol::ProviderSchema>> {
    if executor::builtin_provider::is_builtin(source) {
        return Ok(executor::builtin_provider::schema());
    }
    match pm.locked_source(source)? {
        Some(locked) => pm.load_schema(&locked, ">= 0.0.0").await,
        None => Err(anyhow::anyhow!("not in .terraform.lock.hcl")),
    }
}

/// What each stored instance depends on, by address, as OpenTofu records it with the object
/// (state's `dependencies`, `show -json`'s `depends_on`): every resource and data source it
/// reaches through references and `depends_on` (also through locals, variables and module
/// inputs and outputs), by configuration address (`module.a.aws_vpc.main`), sorted. oxid
/// stores none, so they come from `workspace`'s graph; none when it cannot be built.
fn configured_dependencies(
    workspace: &config::types::WorkspaceConfig,
    rows: &[ResourceState],
) -> std::collections::HashMap<String, Vec<String>> {
    use dag::resource_graph::{edges_in, DagNode, DependencyEdge};
    let Ok(built) = executor::engine::state_graph(workspace, rows, false) else {
        return Default::default();
    };
    let graph = &built.graph;
    let config_address = |n: &DagNode| {
        let a = config::address::Address::parse(n.address()).ok()?;
        let base = match a.mode {
            config::address::Mode::Data => format!("data.{}.{}", a.type_, a.name),
            config::address::Mode::Managed => format!("{}.{}", a.type_, a.name),
        };
        Some(
            match executor::eval::config_path(&a.module_instance()).as_str() {
                "" => base,
                m => format!("{m}.{base}"),
            },
        )
    };
    let mut out = std::collections::HashMap::new();
    for r in rows {
        let Some(&start) = built.nodes.get(&r.address) else {
            continue;
        };
        let (mut stack, mut seen) = (vec![start], std::collections::HashSet::from([start]));
        let mut deps = std::collections::BTreeSet::new();
        while let Some(n) = stack.pop() {
            for (m, kind) in edges_in(graph, n) {
                // Ordering only, or the provider's configuration: not a dependency OpenTofu saves.
                if matches!(kind, DependencyEdge::Ordering | DependencyEdge::ProviderDep)
                    || !seen.insert(m)
                {
                    continue;
                }
                if matches!(
                    graph[m],
                    DagNode::Resource { .. } | DagNode::DataSource { .. }
                ) {
                    deps.extend(config_address(&graph[m]));
                }
                stack.push(m);
            }
        }
        deps.remove(&config_address(&graph[start]).unwrap_or_default());
        if !deps.is_empty() {
            out.insert(r.address.clone(), deps.into_iter().collect());
        }
    }
    out
}

/// The workspace's state as Terraform state JSON (`oxid state export`).
async fn export_tfstate(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
) -> Result<Vec<u8>> {
    export_tfstate_as(cli, backend, ws, false).await
}

/// [`export_tfstate`]; `held`: the caller holds the workspace lock already (handback, a sync's
/// check under its lock), so it is not taken again.
async fn export_tfstate_as(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    held: bool,
) -> Result<Vec<u8>> {
    // Read under the workspace lock: no apply writes in between, so rows, outputs and serial
    // are one snapshot.
    let snapshot = async {
        // Deposed objects are state (exported as deposed instances), not unfinished operations.
        let (deposed, pending): (Vec<_>, Vec<_>) = backend
            .list_pending_ops(&ws.id, state::lock::process_holder())
            .await?
            .into_iter()
            .partition(|p| p.action == state::models::DEPOSED_ACTION);
        if !pending.is_empty() {
            let ops: Vec<String> = pending
                .iter()
                .map(|op| format!("{} ({})", op.address, op.action))
                .collect();
            bail!(
                "Cannot export: operations were started but never saved, so the state may not \
                 match the real objects: {}. See them with `oxid state pending inspect`, record \
                 what is true with `oxid state pending reconcile <address>` (`oxid apply` refuses \
                 an address whose outcome is unknown), then export again. Nothing was written.",
                ops.join(", ")
            );
        }
        let ws = backend
            .get_workspace(&ws.name)
            .await?
            .context("the workspace was deleted")?;
        let mut resources = backend
            .list_resources(&ws.id, &ResourceFilter::default())
            .await?;
        // In OpenTofu's order: `x[2]` before `x[10]`, as Terraform writes its state.
        resources.sort_by_cached_key(|r| output::formatter::tofu_order(&r.address));
        let outputs = backend.list_outputs(&ws.id, Some("")).await?;
        Ok((ws, resources, outputs, deposed))
    };
    let (ws, mut resources, outputs, deposed) = match held {
        true => snapshot.await?,
        false => with_workspace_lock(cli, backend, &ws.id, snapshot).await?,
    };

    // Terraform saves only the marks the configuration gives, and (1.5 at least) plans an
    // update when the saved ones differ. They are worked out from the configuration as plan
    // does, which needs each provider's schema-sensitive attributes; without the
    // configuration, the stored marks less those the schema gives.
    let config = load_selected_workspace(cli).and_then(|w| {
        let vars = executor::engine::build_variable_defaults(&w)?;
        Ok((w, vars))
    });
    let warn = |what: String| {
        eprintln!(
            "{} {what}: Terraform may plan an in-place update that changes only which \
             attributes are sensitive",
            "warning:".yellow().bold()
        )
    };
    if let Err(ref e) = config {
        eprintln!(
            "{} the configuration in {} could not be loaded ({}); the export uses stored \
             sensitive marks only.\nThe engine that imports it may plan an in-place update that \
             changes only which attributes are sensitive; fix the configuration and export \
             again to avoid that.",
            "warning:".yellow().bold(),
            cli.config,
            config_error_line(e)
        );
    }
    // (base address, provider instance, type, data source) of what may be marked.
    // With its module path: a module's `x.y` is not the root's.
    let base = |module: &str, mode: &str, ty: &str, name: &str| {
        let b = state::models::tfstate_address(mode, ty, name, None);
        match module {
            "" => b,
            module => format!("{module}.{b}"),
        }
    };
    let mut wanted: Vec<(String, String, String, bool)> = resources
        .iter()
        .map(|r| {
            let b = base(
                &r.module_path,
                &r.resource_mode,
                &r.resource_type,
                &r.resource_name,
            );
            let instance = row_provider_instance(&r.provider_source);
            let data = r.resource_mode == "data";
            (b, instance, r.resource_type.clone(), data)
        })
        .collect();
    if let Ok((ref w, _)) = config {
        let provider_map = executor::engine::build_provider_map(w);
        let configured = w.resources.iter().map(|r| (r, false));
        for (r, data) in configured.chain(w.data_sources.iter().map(|d| (d, true))) {
            let mode = if data { "data" } else { "managed" };
            let source = dag::resource_graph::resolve_provider_source(r, &provider_map);
            let b = base("", mode, &r.resource_type, &r.name);
            wanted.push((b, source, r.resource_type.clone(), data));
        }
    }
    let pm = provider_manager(&cli.working_dir).cache_only();
    let mut schemas = std::collections::HashMap::new();
    // Resource schemas and their types, by base address.
    let mut resource_schemas = std::collections::HashMap::new();
    let mut resource_types = std::collections::HashMap::new();
    for (b, instance, ty, data) in wanted {
        let source = provider::manager::split_instance(&instance).0.to_string();
        if source.is_empty() || resource_schemas.contains_key(&b) {
            continue; // no provider: refused by the export
        }
        if !schemas.contains_key(&source) {
            let loaded = locked_schema(&pm, &source).await;
            if let Err(ref e) = loaded {
                warn(format!(
                    "cannot load the schema of provider {source} ({e:#}); its resources keep \
                     their stored marks"
                ));
            }
            schemas.insert(source.clone(), loaded.ok());
        }
        let schema = schemas[&source].as_ref().and_then(|s| match data {
            true => s.data_source(&ty),
            false => s.resource(&ty),
        });
        let ty = schemas[&source].as_ref().and_then(|s| match data {
            true => s.data_source_type(&ty).ok(),
            false => s.resource_type(&ty).ok(),
        });
        if let Some(ty) = ty {
            resource_types.insert(b.clone(), ty);
        }
        if let Some(schema) = schema {
            resource_schemas.insert(b, schema);
        }
    }
    // What each instance's configuration marks: its value's marks, evaluated as plan does. When
    // that fails (a variable the plan's -var-file gave, say), the stored marks, with a warning.
    let from_config = match &config {
        Ok((w, vars)) => {
            match executor::engine::configured_marks_of(w, vars, &resources, &resource_schemas) {
                Ok(m) => Some(m),
                Err(e) => {
                    warn(format!(
                        "cannot work out the marks the configuration gives ({e:#}; pass the \
                         plan's -var and -var-file to export them), so sensitive marks are the \
                         stored ones"
                    ));
                    None
                }
            }
        }
        Err(_) => None,
    };
    let mut paths = std::collections::HashMap::new();
    for r in &resources {
        let b = base(
            &r.module_path,
            &r.resource_mode,
            &r.resource_type,
            &r.resource_name,
        );
        let configured = from_config
            .as_ref()
            .and_then(|m| m.get(&r.address).cloned());
        let Some(schema) = resource_schemas.get(&b) else {
            continue; // the stored marks
        };
        let attributes = serde_json::from_str(&r.attributes_json).ok();
        let written =
            executor::engine::export_marks(schema, &attributes, configured, &r.sensitive_attrs);
        let mut cty: Vec<serde_json::Value> = Vec::new();
        for m in &written {
            // Set elements have no cty path step: several marks can shorten to one path.
            let p = state::models::mark_path(m, Some(schema), attributes.as_ref());
            if !cty.contains(&p) {
                cty.push(p);
            }
        }
        paths.insert(r.address.clone(), cty);
    }
    // Sensitive as the configuration declares (the stored flag was also set, by earlier
    // versions, for a value that showed a secret, which Terraform does not do).
    let sensitive_outputs = match config {
        Ok((ref w, _)) => w
            .outputs
            .iter()
            .map(|o| (o.name.clone(), o.sensitive))
            .collect(),
        Err(_) => Default::default(),
    };
    // Last (marks are worked out on oxid's JSON): dynamic values in cty's form (`{"value",
    // "type"}`), as Terraform state holds them, also those earlier versions stored without
    // their type (the JSON's type).
    for r in &mut resources {
        let b = base(
            &r.module_path,
            &r.resource_mode,
            &r.resource_type,
            &r.resource_name,
        );
        let Some(ty) = resource_types.get(&b).filter(|t| t.has_dynamic()) else {
            continue;
        };
        let Ok(mut attributes) = serde_json::from_str(&r.attributes_json) else {
            continue; // refused by the export
        };
        provider::protocol::dynamic_values_as_cty(&mut attributes, ty)
            .with_context(|| format!("{}: writing its dynamic values", r.address))?;
        r.attributes_json = attributes.to_string();
    }
    let dependencies = match &config {
        Ok((w, _)) => configured_dependencies(w, &resources),
        Err(_) => Default::default(),
    };
    // Deposed objects too: Terraform or OpenTofu then destroys them.
    let tfstate =
        state::models::TfState::export(&ws, &resources, &outputs, &paths, &sensitive_outputs)?
            .with_dependencies(&dependencies)
            .with_deposed(&deposed)?;
    report_pending(cli, &[]); // errored-objects files: objects missing from this state

    // shortcut: output types are not stored (see `cty_type`); store them to drop the warning.
    let structured: Vec<&str> = outputs
        .iter()
        .filter(|o| {
            // A type kept from the imported state is written as it was.
            if o.output_type.is_some() {
                return false;
            }
            let value = serde_json::from_str::<serde_json::Value>(&o.output_value);
            value.is_ok_and(|v| v.is_array() || v.is_object())
        })
        .map(|o| o.output_name.as_str())
        .collect();
    if !structured.is_empty() {
        eprintln!(
            "{} output(s) {} are written as a tuple or object type (oxid does not store output \
             types): if one is a list, set or map in the configuration, Terraform plans an \
             output change for it (applying it changes no infrastructure)",
            "warning:".yellow().bold(),
            structured.join(", ")
        );
    }
    let mut json = serde_json::to_vec_pretty(&tfstate)?;
    json.push(b'\n');
    Ok(json)
}

async fn cmd_state(cli: &Cli, command: &StateCommands) -> Result<()> {
    let writes = match command {
        StateCommands::Rm { .. } => Some("oxid state rm"),
        StateCommands::Mv { .. } => Some("oxid state mv"),
        StateCommands::Recover { .. } => Some("oxid state recover"),
        StateCommands::ReplaceProvider { .. } => Some("oxid state replace-provider"),
        _ => None,
    };
    if let Some(command) = writes {
        refuse_enforced(root_settings(cli)?.as_ref(), "state", command)?;
    }
    // Before `initialize`, which would apply the migrations it is to list or apply.
    if let StateCommands::Migrate { dry_run, .. } = command {
        return cmd_state_migrate(cli, *dry_run).await;
    }
    match command {
        StateCommands::Pending {
            command: PendingCommands::Inspect(args),
        } => return cmd::pending::inspect(cli, args).await,
        StateCommands::Pending {
            command: PendingCommands::Reconcile(args),
        } => return cmd::pending::reconcile(cli, args).await,
        _ => {}
    }
    if matches!(
        command,
        StateCommands::SetupRoles { .. }
            | StateCommands::GrantWriter { .. }
            | StateCommands::RevokeWriter { .. }
            | StateCommands::Writers { .. }
    ) {
        return cmd_state_roles(cli, command).await;
    }
    let read = matches!(
        command,
        StateCommands::List { .. } | StateCommands::Show { .. }
    );
    let backend = open_backend_as(&cli.working_dir, true, read).await?;
    match read {
        true => backend.initialize_read().await?,
        false => backend.initialize().await?,
    }

    let ws = selected_workspace(cli, &*backend).await?;
    if let Some(command) = writes {
        let refused = match refuse_other_root(cli, &*backend, &ws, RootCheck::Other, &[]).await {
            Ok(_) => refuse_mirror(cli, &*backend, &ws).await,
            Err(e) => Err(e),
        };
        if let Err(e) = refused {
            let operation = command.trim_start_matches("oxid ");
            return Err(record_refusal(&*backend, &ws.id, operation, None, e).await);
        }
    }

    match command {
        StateCommands::List {
            addresses, filter, ..
        } => {
            let resource_filter = if let Some(f) = filter {
                // "aws_vpc" (a type), or "type=aws_vpc,status=created"
                let mut rf = ResourceFilter::default();
                for part in f.split(',') {
                    let (key, value) = part.split_once('=').unwrap_or(("type", part));
                    let value = Some(value.trim().to_string());
                    match key.trim() {
                        "type" => rf.resource_type = value,
                        "module" => rf.module_path = value,
                        "status" => rf.status = value,
                        other => bail!(
                            "unknown filter `{other}` in --filter (use TYPE, type=TYPE, status=STATUS or module=PATH)"
                        ),
                    }
                }
                rf
            } else {
                ResourceFilter::default()
            };

            let mut resources = backend.list_resources(&ws.id, &resource_filter).await?;
            report_crashes(cli, &*backend, &ws.id).await?;
            // One address per line, in `tofu state list`'s order.
            resources.sort_by_cached_key(|r| output::formatter::tofu_order(&r.address));
            let within = |a: &str, prefix: &str| {
                a.strip_prefix(prefix)
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with(['.', '[']))
            };
            let mut listed = Vec::new();
            for r in &resources {
                if addresses.is_empty() || addresses.iter().any(|p| within(&r.address, p)) {
                    println!("{}", r.address);
                    listed.push(cli_json::StateListEntry {
                        address: r.address.clone(),
                        resource_type: r.resource_type.clone(),
                        status: r.status.clone(),
                        module_path: r.module_path.clone(),
                    });
                }
            }
            cli_json::emit(cli_json::StateList { resources: listed });
        }

        StateCommands::Show { address, .. } => {
            let mut resource = backend
                .get_resource(&ws.id, address)
                .await?
                .context(format!("Resource '{}' not found in state.", address))?;
            resource.sensitive_attrs = shown_marks(cli, &resource).await;
            report_crashes(cli, &*backend, &ws.id).await?;
            output::formatter::print_resource_detail(&resource);
            if cli_json::enabled() {
                cli_json::emit(state_show_payload(cli, &resource)?);
            }
        }

        StateCommands::Rm { address, .. } => {
            let planned = state_rows_at(&*backend, &ws.id, address).await?;
            if planned.is_empty() {
                return Err(not_found(&*backend, &ws.id, address).await);
            }
            let addresses: Vec<String> = planned.iter().map(|r| r.address.clone()).collect();
            const OPERATION: &str = "state rm";
            let locks = match acquire_run_locks(&*backend, &ws.id, &addresses, cli.lock_timeout)
                .await
            {
                Ok(locks) => locks,
                Err(e) => return Err(record_refusal(&*backend, &ws.id, OPERATION, None, e).await),
            };
            // Read again under the locks: a row added meanwhile would be left behind unlocked.
            let removed = async {
                let rows = state_rows_at(&*backend, &ws.id, address).await?;
                if rows.iter().map(|r| &r.address).ne(&addresses) {
                    bail!("{}", state_changed(address));
                }
                if let Err(e) = refuse_pending_at(&*backend, &ws.id, address, &addresses).await {
                    return Err(record_refusal(&*backend, &ws.id, OPERATION, None, e).await);
                }
                let n = rows.len() as i32;
                let run = begin_run(&*backend, &ws.id, OPERATION, n, &run_provenance(None)).await?;
                // One transaction, each delete checked against the version just read, with
                // its history row.
                let writes: Vec<state::models::BatchWrite> = rows
                    .iter()
                    .map(|r| {
                        state::models::BatchWrite::Change(state::models::ChangeCommit {
                            workspace_id: &ws.id,
                            address: &r.address,
                            run_id: Some(&run.id),
                            write: state::models::RowWrite::Delete(r.version),
                            history_action: "delete",
                            history_attributes: None,
                            clears: state::models::JournalClear::Nothing,
                            journal: None,
                        })
                    })
                    .collect();
                let committed = match executor::test_fault("fail-run-commit", OPERATION) {
                    true => Err(anyhow::anyhow!("injected commit failure")),
                    false => {
                        backend
                            .commit_batch(&writes, state::lock::process_holder())
                            .await
                    }
                };
                let finished = match &committed {
                    Ok(_) => finish_run(&*backend, &run, "succeeded", n, 0, None, None).await,
                    Err(_) => {
                        let code = Some("state_write_failed");
                        finish_run(&*backend, &run, "failed", 0, n, code, None).await
                    }
                };
                committed?;
                finished
            }
            .await;
            release_run_locks(&*backend, &locks).await;
            removed?;
            output::formatter::print_success(&format!(
                "Removed {} from state (infrastructure unchanged).",
                addresses.join(", ")
            ));
            cli_json::emit(cli_json::StateRm { removed: addresses });
        }

        StateCommands::Mv {
            source,
            destination,
            ..
        } => {
            let planned = state_moves(&*backend, &ws.id, source, destination).await?;
            let addresses: Vec<String> = planned
                .iter()
                .flat_map(|m| [m.from.clone(), m.to.clone()])
                .collect();
            let locks = acquire_run_locks(&*backend, &ws.id, &addresses, cli.lock_timeout).await?;
            // Read again under the locks; the writes are version-checked, all in one.
            let moved_result = async {
                let moves = state_moves(&*backend, &ws.id, source, destination).await?;
                let pairs = |m: &[state::models::Move]| -> Vec<(String, String)> {
                    m.iter().map(|m| (m.from.clone(), m.to.clone())).collect()
                };
                if pairs(&moves) != pairs(&planned) {
                    bail!("{}", state_changed(source));
                }
                let touched: Vec<String> = moves
                    .iter()
                    .flat_map(|m| [m.from.clone(), m.to.clone()])
                    .collect();
                refuse_pending_at(&*backend, &ws.id, source, &touched).await?;
                refuse_pending_at(&*backend, &ws.id, destination, &[]).await?;
                // In a run, as every state write (design 0008, 22.5); the moves' history rows
                // carry it.
                let n = moves.len() as i32;
                let run =
                    begin_run(&*backend, &ws.id, "state mv", n, &run_provenance(None)).await?;
                let moved = backend
                    .move_resources(&ws.id, &moves, state::lock::process_holder())
                    .await;
                let finished = match &moved {
                    Ok(_) => finish_run(&*backend, &run, "succeeded", n, 0, None, None).await,
                    Err(_) => {
                        let code = Some("state_write_failed");
                        finish_run(&*backend, &run, "failed", 0, n, code, None).await
                    }
                };
                let moved = moved?;
                finished.map(|()| moved)
            }
            .await;
            release_run_locks(&*backend, &locks).await;
            moved_result?;

            for m in &planned {
                output::formatter::print_success(&format!("Moved {} → {}", m.from, m.to));
            }
            cli_json::emit(cli_json::StateMv {
                moved: (planned.iter())
                    .map(|m| cli_json::Moved {
                        from: m.from.clone(),
                        to: m.to.clone(),
                    })
                    .collect(),
            });
        }

        StateCommands::Unlock { address, run, .. } => {
            let released = match (address, run) {
                (_, Some(run)) => {
                    let found = backend
                        .list_runs(&ws.id, 10_000)
                        .await?
                        .into_iter()
                        .find(|r| r.id == *run)
                        .with_context(|| format!("No run {run} in workspace {}.", ws.name))?;
                    let holder = found.holder.with_context(|| {
                    format!("Run {run} was recorded by an older oxid; release its locks by address.")
                })?;
                    // Test hook (debug builds): a login that may not release that run.
                    let released = match executor::test_fault("unlock-nothing", "run") {
                        true => 0,
                        false => backend.release_holder(&ws.id, &holder).await?,
                    };
                    // A run another login's (a scoped PostgreSQL writer's) is not this one's to
                    // release: it would stay as it was, still blocking its addresses.
                    let now = backend.get_runs(&ws.id, std::slice::from_ref(run)).await?;
                    if let Some(r) = now.iter().find(|r| possibly_in_flight(r)) {
                        bail!(
                            "Run {run} is still {}{}: this login may not release it (released \
                             {released} lock(s)). Its own database login, or an administrator, \
                             must run `oxid state unlock --run {run}`.",
                            r.status,
                            r.error_code
                                .as_deref()
                                .map(|c| format!(" ({c})"))
                                .unwrap_or_default()
                        );
                    }
                    output::formatter::print_success(&format!(
                        "Released {released} lock(s) of run {run}."
                    ));
                    released
                }
                (Some(address), None) => {
                    if backend.force_unlock(address, &ws.id).await? {
                        output::formatter::print_success(&format!("Released lock on {}", address));
                        1
                    } else {
                        println!("No lock on {}; nothing to release.", address);
                        0
                    }
                }
                (None, None) => unreachable!("clap requires an address or --run"),
            };
            cli_json::emit(cli_json::StateUnlock {
                address: address.clone(),
                run: run.clone(),
                released,
            });
        }

        StateCommands::Recover { file } => recover_unsaved(cli, &*backend, file).await?,

        StateCommands::Encryption { command } => {
            cmd_encryption(cli, &*backend, &ws, command).await?
        }

        StateCommands::Export {
            out_file,
            unencrypted,
            force,
            backend_config,
        } => {
            // Under the workspace lock, from the read to the serial's bump: no run writes in
            // between, so the serial raised is the export's.
            let all = [state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
            let locks = acquire_run_locks(&*backend, &ws.id, &all, cli.lock_timeout).await?;
            let options = ExportOptions {
                out_file: out_file.clone(),
                unencrypted: *unencrypted,
                force: *force,
                backend_config: backend_config.clone(),
            };
            let exported = hold_run_locks(
                &*backend,
                &locks,
                export_locked(cli, &*backend, &ws, &locks, &options),
            )
            .await;
            release_run_locks(&*backend, &locks).await;
            exported?;
        }

        StateCommands::Pending {
            command: PendingCommands::Clear { address, all },
        } => {
            // Under the address's lock: a live run's journal row is not ours to remove.
            let locks = acquire_run_locks(
                &*backend,
                &ws.id,
                std::slice::from_ref(address),
                cli.lock_timeout,
            )
            .await?;
            let cleared = async {
                let op = "state pending clear";
                let run = begin_run(&*backend, &ws.id, op, 1, &run_provenance(None)).await?;
                let cleared =
                    backend.clear_pending_ops(&ws.id, address, *all, state::lock::process_holder());
                let cleared = cleared.await;
                let status = if cleared.is_ok() {
                    "succeeded"
                } else {
                    "failed"
                };
                let done = finish_run(&*backend, &run, status, 0, 0, None, None).await;
                let cleared = cleared?;
                done.map(|()| cleared)
            }
            .await;
            release_run_locks(&*backend, &locks).await;
            let cleared = cleared?;
            let kept = (backend
                .list_pending_ops(&ws.id, state::lock::process_holder())
                .await?)
                .into_iter()
                .filter(|o| o.address == *address)
                .count();
            if cleared == 0 {
                println!("No pending operation for {address}; nothing to clear.");
            } else {
                output::formatter::print_success(&format!(
                    "Cleared {cleared} pending operation(s) for {address}."
                ));
            }
            if kept > 0 {
                println!(
                    "Kept {kept} object(s) journaled at {address} (a deposed or replaced old \
                     object, which still exists): the next apply destroys them. Pass -all to \
                     forget them too."
                );
            }
        }

        StateCommands::SetupQueryRole => match resolve_backend_config() {
            #[cfg(feature = "postgres")]
            StateBackendConfig::Postgres {
                connection_string,
                schema,
            } => {
                let backend = PostgresBackend::connect(&connection_string, &schema).await?;
                let password = std::env::var("OXID_QUERY_ROLE_PASSWORD").ok();
                backend.setup_query_role(password.as_deref()).await?;
                output::formatter::print_success(&format!(
                    "Role {} can now read the oxid tables in schema {}.",
                    backend.query_role(),
                    schema
                ));
                if password.is_some() {
                    println!(
                        "  Set OXID_QUERY_DATABASE_URL to a URL that logs in as {} so `oxid query` runs under that login.",
                        backend.query_role()
                    );
                } else {
                    println!(
                        "  `oxid query` switches to it with SET ROLE. For full isolation, re-run with OXID_QUERY_ROLE_PASSWORD set and use OXID_QUERY_DATABASE_URL."
                    );
                }
            }
            _ => bail!("setup-query-role is for the PostgreSQL backend (set OXID_DATABASE_URL)"),
        },

        StateCommands::ReplaceProvider {
            from,
            to,
            auto_approve,
            ..
        } => replace_provider(cli, &*backend, &ws, from, to, *auto_approve).await?,

        StateCommands::Migrate { .. }
        | StateCommands::SetupRoles { .. }
        | StateCommands::GrantWriter { .. }
        | StateCommands::RevokeWriter { .. }
        | StateCommands::Writers { .. }
        | StateCommands::Pending {
            command: PendingCommands::Inspect(_) | PendingCommands::Reconcile(_),
        } => {
            unreachable!("handled before the backend is initialized")
        }
    }

    Ok(())
}

/// `oxid taint ADDRESS` (`taint`) or `oxid untaint ADDRESS`: the row's status changed under
/// the address's lock, fenced and version-checked in one transaction with its history row,
/// recorded as a run (design 0007, 5.1). OpenTofu's messages.
async fn cmd_taint(cli: &Cli, address: &str, taint: bool, allow_missing: bool) -> Result<()> {
    use state::models::{action, operation, status};
    let (verb, operation, history_action) = match taint {
        true => ("taint", operation::TAINT, action::TAINT),
        false => ("untaint", operation::UNTAINT, action::UNTAINT),
    };
    refuse_enforced(
        root_settings(cli)?.as_ref(),
        "state",
        &format!("oxid {verb}"),
    )?;
    if executor::engine::is_data_address(address) {
        bail!("Resource instance {address} cannot be {verb}ed");
    }
    let backend = open_backend(&cli.working_dir).await?;
    backend.initialize().await?;
    let ws = selected_workspace(cli, &*backend).await?;
    let refused = match refuse_other_root(cli, &*backend, &ws, RootCheck::Other, &[]).await {
        Ok(_) => refuse_mirror(cli, &*backend, &ws).await,
        Err(e) => Err(e),
    };
    if let Err(e) = refused {
        return Err(record_refusal(&*backend, &ws.id, operation, None, e).await);
    }

    let Some(row) = backend.get_resource(&ws.id, address).await? else {
        if allow_missing {
            eprintln!(
                "\n{} No such resource instance\n\nResource instance {address} was not found, but \
                 this is not an error because -allow-missing was set.\n",
                "Warning:".yellow().bold()
            );
            emit_taint(address, None, false);
            return Ok(());
        }
        if backend.count_resources(&ws.id).await? == 0 {
            bail!(
                "No such resource instance\nThe state currently contains no resource instances \
                 whatsoever. This may occur if the configuration has never been applied or if it \
                 has recently been destroyed."
            );
        }
        bail!(
            "No such resource instance\nThere is no resource instance in the state with the \
             address {address}. If the resource configuration has just been added, you must run \
             \"oxid apply\" once to create the corresponding instance(s) before they can be \
             tainted."
        );
    };
    let tainted = row.status == status::TAINTED;
    if !taint && !tainted {
        bail!(
            "Resource instance is not tainted\nResource instance {address} is not currently \
             tainted, and so it cannot be untainted."
        );
    }
    let done = match taint {
        true => format!("Resource instance {address} has been marked as tainted."),
        false => format!("Resource instance {address} has been successfully untainted."),
    };
    // Already tainted: nothing to write, as nothing changes.
    if taint && tainted {
        println!("{done}");
        emit_taint(address, Some(true), false);
        return Ok(());
    }

    let addresses = [address.to_string()];
    let locks = match acquire_run_locks(&*backend, &ws.id, &addresses, cli.lock_timeout).await {
        Ok(locks) => locks,
        Err(e) => return Err(record_refusal(&*backend, &ws.id, operation, None, e).await),
    };
    let written = async {
        // Read again under the lock: written only if no run changed it since.
        let now = backend.get_resource(&ws.id, address).await?;
        if now.as_ref().map(|r| (r.version, &r.status)) != Some((row.version, &row.status)) {
            bail!("{}", state_changed(address));
        }
        // An operation a dead run left unfinished there: what the row holds is unknown.
        if let Err(e) = refuse_pending_at(&*backend, &ws.id, address, &addresses).await {
            return Err(record_refusal(&*backend, &ws.id, operation, None, e).await);
        }
        let mut new = row.clone();
        new.status = match taint {
            true => status::TAINTED,
            false => status::CREATED,
        }
        .to_string();
        new.updated_at = chrono::Utc::now().to_rfc3339();
        let attributes: serde_json::Value = serde_json::from_str(&row.attributes_json)?;
        let history = executor::engine::history_attributes(&attributes, &row.sensitive_attrs)?;
        // From here every outcome finishes the run.
        let run = begin_run(&*backend, &ws.id, operation, 1, &run_provenance(None)).await?;
        if executor::test_fault("unlock-before-commit", operation) {
            let _ = backend.force_unlock(address, &ws.id).await;
        }
        let committed = backend
            .commit_change(
                &state::models::ChangeCommit {
                    workspace_id: &ws.id,
                    address,
                    run_id: Some(&run.id),
                    write: state::models::RowWrite::Upsert(&new, Some(row.version)),
                    history_action,
                    history_attributes: Some(&history),
                    clears: state::models::JournalClear::Nothing,
                    journal: None,
                },
                state::lock::process_holder(),
            )
            .await;
        let finished = match &committed {
            Ok(_) => finish_run(&*backend, &run, "succeeded", 1, 0, None, None).await,
            Err(_) => {
                let code = Some("state_write_failed");
                finish_run(&*backend, &run, "failed", 0, 1, code, None).await
            }
        };
        committed?;
        finished
    }
    .await;
    release_run_locks(&*backend, &locks).await;
    written?;
    println!("{done}");
    emit_taint(address, Some(taint), true);
    Ok(())
}

/// `taint --json`'s and `untaint --json`'s payload.
fn emit_taint(address: &str, tainted: Option<bool>, changed: bool) {
    cli_json::emit(cli_json::Taint {
        address: address.to_string(),
        tainted,
        changed,
    });
}

/// `state show --json`'s payload: the row as state JSON writes it, its values masked by its
/// marks and wherever a sensitive variable's value shows, as `drift` and history mask them
/// (never the text output's internal marker). Without a configuration to evaluate, by the
/// marks alone.
fn state_show_payload(cli: &Cli, r: &ResourceState) -> Result<cli_json::StateShow> {
    let values: serde_json::Value = serde_json::from_str(&r.attributes_json)
        .with_context(|| format!("{}: stored attributes are not JSON", r.address))?;
    let mut resource = output::formatter::resource_object(
        &r.address,
        &row_provider_instance(&r.provider_source),
        instance_key(&r.address),
        r.schema_version.unwrap_or(0).into(),
        r.status == state::models::status::TAINTED,
        Some(&values),
        &r.sensitive_attrs,
    );
    let secrets = load_selected_workspace(cli)
        .and_then(|workspace| {
            let vars = executor::engine::build_variable_defaults(&workspace)?;
            Ok(executor::engine::sensitive_values(&workspace, &vars))
        })
        .unwrap_or_default();
    let secrets = executor::engine::Secrets::new(&secrets)?;
    let mut plain = values;
    crate::cty::json::strip_wrappers(&mut plain);
    let masked = executor::engine::history_masked(&plain, &r.sensitive_attrs, &secrets);
    resource.values = Some(masked).filter(|v| v.as_object().is_none_or(|m| !m.is_empty()));
    Ok(cli_json::StateShow {
        resource,
        status: r.status.clone(),
        created_at: r.created_at.clone(),
        updated_at: r.updated_at.clone(),
    })
}

/// `oxid state migrate [--dry-run]`: apply (or list) the pending schema migrations, under the
/// lock the migrator takes. Records no run. A dry run on SQLite with no database yet creates
/// none.
/// `oxid state encryption ...` (design 0008, 8.5; ).
async fn cmd_encryption(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    command: &EncryptionCommands,
) -> Result<()> {
    use state::keys;
    let human_only = matches!(
        command,
        EncryptionCommands::RotateKey
            | EncryptionCommands::Rekey { .. }
            | EncryptionCommands::Disable { .. }
    );
    if human_only && agent::mode::agent_mode() {
        return Err(state::error::Refused::error(
            "human_only_command",
            "rotate-key, rekey and disable change who can read this state: only a human runs them",
        ));
    }
    let confirm = |auto: bool, question: &str, answer: &str| -> Result<()> {
        if auto {
            return Ok(());
        }
        eprintln!("{question}");
        eprint!("  Type {answer:?} to continue: ");
        let input = read_answer()?;
        if input.trim() != answer {
            bail!("Cancelled; nothing was changed.");
        }
        Ok(())
    };
    match command {
        EncryptionCommands::Status { json } => {
            // A new, empty workspace is encrypted on first use: count it as such.
            let _ = keys::key_state(backend, &ws.id).await;
            let st = keys::status(backend, ws).await?;
            if *json || cli_json::enabled() {
                println!("{}", serde_json::to_string(&st)?);
            } else if !st.enabled {
                println!("Workspace \"{}\": not encrypted.", st.workspace);
            } else {
                println!(
                    "Workspace \"{}\": encrypted, mode {}, key provider {}, key {} (created {}{}).",
                    st.workspace,
                    st.mode.as_deref().unwrap_or("?"),
                    st.key_provider.as_deref().unwrap_or("?"),
                    st.kid.as_deref().unwrap_or("?"),
                    st.created_at.as_deref().unwrap_or("?"),
                    st.last_rotated_at
                        .as_deref()
                        .map(|t| format!(", key re-wrapped {t}"))
                        .unwrap_or_default()
                );
                match st.unmigrated_rows {
                    _ if st.enable_unfinished => println!(
                        "  An enable was interrupted before it removed the plain copies of the \
                         values it encrypted: run `oxid state encryption enable` again."
                    ),
                    _ if st.rekey_unfinished => println!(
                        "  A rekey was interrupted: run `oxid state encryption rekey` again to \
                         finish it."
                    ),
                    Some(0) => println!("  Every stored value is encrypted as the mode says."),
                    Some(n) => println!(
                        "  {n} row(s) not yet encrypted: run `oxid state encryption enable`."
                    ),
                    None if st.unreadable.is_some() => println!(
                        "  {}\n  Restore that value, or drop each value no key opens with `oxid \
                         state encryption rekey -drop-unreadable`.",
                        st.unreadable.as_deref().unwrap_or_default()
                    ),
                    None => println!("  (Configure the key to count rows not yet encrypted.)"),
                }
            }
            let copy = Path::new(&cli.working_dir).join("oxid.db.pre-0.11");
            if st.enabled && copy.exists() {
                eprintln!(
                    "  {} holds this state in plain text (the copy from before the 0.11 upgrade): \
                     delete it once you no longer need to go back to 0.10.",
                    copy.display()
                );
            }
            if st.pgcrypto_key_needed {
                eprintln!("  OXID_STATE_ENCRYPTION_KEY is still needed: sensitive outputs are under pgcrypto.");
            } else if st.enabled
                && (std::env::var("OXID_STATE_ENCRYPTION_KEY").is_ok()
                    || !matches!(resolve_backend_config(), StateBackendConfig::Sqlite { .. }))
            {
                // Said on PostgreSQL also without it set here: CI may still set it.
                eprintln!("  OXID_STATE_ENCRYPTION_KEY (0.10's pgcrypto key) is not needed while this workspace is encrypted: remove it from CI if it is still set.");
            }
        }
        EncryptionCommands::Enable {
            mode,
            accept_plain,
            auto_approve,
        } => {
            if *accept_plain {
                agent::mode::refuse_in_agent_mode("-accept-plain")?;
            }
            let mode = mode
                .as_deref()
                .map(state::crypto::Mode::parse)
                .transpose()?;
            confirm(
                *auto_approve,
                &format!(
                    "This encrypts workspace \"{}\"'s stored values in place and then compacts the \
                     database (PostgreSQL: VACUUM FULL, which locks the tables while it runs). \
                     Backups, snapshots, replicas and WAL archives taken before keep their plain \
                     text: rotate the secrets themselves if those may leak.",
                    ws.name
                ),
                "yes",
            )?;
            let report = keys::enable(backend, &ws.id, mode, *accept_plain).await;
            let kid = match report.is_ok() {
                true => keys::status(backend, ws).await.ok().and_then(|st| st.kid),
                false => None,
            };
            encryption_event(backend, &ws.id, "enable", kid, report.is_ok()).await;
            let report = report?;
            if *accept_plain {
                eprintln!(
                    "{} plain values written outside oxid were sealed as they are \
                     (-accept-plain, recorded in the workspace's key row).",
                    "note:".bold()
                );
            }
            let copy = Path::new(&cli.working_dir).join("oxid.db.pre-0.11");
            if copy.exists() {
                eprintln!(
                    "  note: {} is the copy of this database from before the 0.11 upgrade: it \
                     holds the state in plain text. Delete it once you no longer need to go back \
                     to 0.10.",
                    copy.display()
                );
            }
            output::formatter::print_success(&format!(
                "Workspace \"{}\" is encrypted ({} row(s) rewritten).",
                ws.name, report.rows
            ));
        }
        EncryptionCommands::RotateKey => {
            let kid = keys::rotate_key(backend, &ws.id).await;
            let done = kid.as_ref().ok().cloned();
            encryption_event(backend, &ws.id, "rotate-key", done, kid.is_ok()).await;
            let kid = kid?;
            output::formatter::print_success(&format!(
                "Re-wrapped the data key {kid} of workspace \"{}\" with the new key; the old key no longer opens it.",
                ws.name
            ));
        }
        EncryptionCommands::Rekey {
            drop_unreadable,
            auto_approve,
        } => {
            let drops = match drop_unreadable {
                true => " Each value no key opens is dropped.",
                false => "",
            };
            confirm(
                *auto_approve,
                &format!(
                    "This makes a new data key for workspace \"{}\" and encrypts every value again.{drops}",
                    ws.name
                ),
                "yes",
            )?;
            let rekeyed = keys::rekey(backend, &ws.id, *drop_unreadable).await;
            let kid = rekeyed.as_ref().ok().map(|(kid, _)| kid.clone());
            encryption_event(backend, &ws.id, "rekey", kid, rekeyed.is_ok()).await;
            let (kid, report) = rekeyed?;
            for address in &report.dropped {
                println!("  dropped: {address}");
            }
            output::formatter::print_success(&format!(
                "Workspace \"{}\" now uses data key {kid} ({} row(s) rewritten, {} with values dropped); the old data key is deleted.",
                ws.name, report.rows, report.dropped.len()
            ));
        }
        EncryptionCommands::Disable {
            lost_key,
            auto_approve,
        } => {
            let question = match lost_key {
                true => format!(
                    "This drops every value of workspace \"{}\" that no configured key opens (sensitive \
                     attributes, private data, sensitive outputs); a later apply re-creates what \
                     a provider cannot read back.",
                    ws.name
                ),
                false => format!("This decrypts every value of workspace \"{}\".", ws.name),
            };
            let answer = match lost_key {
                true => ws.name.as_str(),
                false => "yes",
            };
            confirm(*auto_approve, &question, answer)?;
            let operation = match lost_key {
                true => "encryption disable -lost-key",
                false => "encryption disable",
            };
            let run = begin_run(backend, &ws.id, operation, 0, &run_provenance(None)).await?;
            let result = keys::disable(backend, &ws.id, *lost_key).await;
            let (status, n) = match &result {
                Ok(r) => ("succeeded", r.rows as i32),
                Err(_) => ("failed", 0),
            };
            finish_run(backend, &run, status, n, 0, None, None).await?;
            let report = result?;
            for address in &report.dropped {
                println!("  dropped: {address}");
            }
            output::formatter::print_success(&format!(
                "Workspace \"{}\": {} row(s) rewritten, {} with values dropped.",
                ws.name,
                report.rows,
                report.dropped.len()
            ));
        }
    }
    Ok(())
}

/// The run recording an `enable`, `rotate-key` or `rekey` (design 0010, 12.1): operation
/// `plan` (every oxid version counts it as no state write), with
/// `provenance.details.encryption_event`, the evidence the downgrade refusal reads. Best
/// effort: the change is made; a failed record is warned of.
async fn encryption_event(
    backend: &dyn StateBackend,
    workspace_id: &str,
    kind: &str,
    kid: Option<String>,
    succeeded: bool,
) {
    let status = match succeeded {
        true => state::models::run_status::SUCCEEDED,
        false => state::models::run_status::FAILED,
    };
    let mut provenance = run_provenance(None);
    if let Some(d) = provenance.details.as_mut().and_then(|d| d.as_object_mut()) {
        d.insert(
            "encryption_event".into(),
            serde_json::json!({ "kind": kind, "kid": kid, "status": status }),
        );
    }
    let recorded = async {
        let run = begin_run(backend, workspace_id, "plan", 0, &provenance).await?;
        finish_run(backend, &run, status, 0, 0, None, None).await
    };
    if let Err(e) = recorded.await {
        eprintln!(
            "{} the {kind} was not recorded as a run ({e:#}): a later removal of the key rows \
             is then not refused as a downgrade until the next run that reads the key",
            "warning:".yellow().bold()
        );
    }
}

async fn cmd_state_migrate(cli: &Cli, dry_run: bool) -> Result<()> {
    let sqlite = match resolve_backend_config() {
        StateBackendConfig::Sqlite { path } => Some(format!("{}/{path}", cli.working_dir)),
        StateBackendConfig::Postgres { .. } => None,
    };
    let (versions, functions) = match &sqlite {
        // Every migration is pending for a database that does not exist.
        Some(path) if dry_run && !Path::new(path).exists() => {
            let all = state::migration::SQLITE_MIGRATIONS.iter().map(|(v, _)| *v);
            (all.collect(), None)
        }
        _ => {
            let backend = open_backend(&cli.working_dir).await?;
            // Before `migrate`, which installs them (PostgreSQL).
            let functions = backend.functions_update().await?;
            (backend.migrate(dry_run).await?, functions)
        }
    };
    cli_json::emit(cli_json::StateMigrate {
        dry_run,
        versions: versions.clone(),
        functions: functions.map(|(from, to)| cli_json::FunctionsUpdate { from, to }),
    });
    if let Some((from, to)) = functions {
        match dry_run {
            true => println!("  Would update the write functions {from} -> {to}"),
            false => println!("  Updated the write functions {from} -> {to}"),
        }
    }
    if versions.is_empty() {
        if functions.is_none() {
            println!("The state database is up to date: no migration to apply.");
        }
        return Ok(());
    }
    let verb = match dry_run {
        true => "Would apply",
        false => "Applied",
    };
    for v in &versions {
        println!("  {verb} migration {v}");
    }
    let summary = match dry_run {
        true => format!(
            "{} migration(s) pending; nothing was changed.",
            versions.len()
        ),
        false => format!("Applied {} migration(s).", versions.len()),
    };
    output::formatter::print_success(&summary);
    Ok(())
}

/// `oxid state setup-roles`, `grant-writer`, `revoke-writer` and `writers` (design 0008, 22.12):
/// PostgreSQL only. They write no run: they change roles and grants, not state.
async fn cmd_state_roles(cli: &Cli, command: &StateCommands) -> Result<()> {
    #[cfg(feature = "postgres")]
    if let StateBackendConfig::Postgres {
        connection_string,
        schema,
    } = resolve_backend_config()
    {
        let backend = PostgresBackend::connect(&connection_string, &schema).await?;
        backend.initialize().await?;
        return state_roles(cli, &backend, command).await;
    }
    let _ = cli;
    let name = match command {
        StateCommands::SetupRoles { .. } => "setup-roles",
        StateCommands::GrantWriter { .. } => "grant-writer",
        StateCommands::RevokeWriter { .. } => "revoke-writer",
        _ => "writers",
    };
    bail!(
        "{name} is for the PostgreSQL backend (set OXID_DATABASE_URL): a SQLite file has no \
         second party to refuse a write, so whoever can write the file can change any row"
    )
}

#[cfg(feature = "postgres")]
async fn state_roles(cli: &Cli, backend: &PostgresBackend, command: &StateCommands) -> Result<()> {
    let print_bypass = |logins: &[String]| {
        if !logins.is_empty() {
            println!(
                "  Logins that bypass enforcement (superusers, administrators, owners): {}",
                logins.join(", ")
            );
            println!(
                "  Keep this list short and out of CI; rotate the password of a shared login \
                 that is on it."
            );
        }
    };
    match command {
        StateCommands::SetupRoles { auto_approve, .. } => {
            if backend.public_can_create().await? && !auto_approve {
                require_input(cli)?;
                println!(
                    "setup-roles revokes CREATE on schema {} from PUBLIC (on PostgreSQL 14 and \
                     older this affects every application using that schema). Only 'yes' will \
                     be accepted.",
                    backend.schema()
                );
                print!("  Enter a value: ");
                use std::io::Write;
                std::io::stdout().flush()?;
                let input = read_answer()?;
                if input.trim() != "yes" {
                    bail!("setup-roles cancelled; nothing was changed.");
                }
            }
            let done = backend.setup_roles().await?;
            output::formatter::print_success(&format!(
                "Writes to schema {} are enforced: {} owns oxid's tables, and writer roles \
                 (members of {}) write only through its functions.",
                backend.schema(),
                done.owner_role,
                done.writers_role
            ));
            for r in &done.revoked {
                println!(
                    "  Revoked {} on {} from {}",
                    r.privilege, r.table, r.grantee
                );
            }
            for note in &done.notes {
                println!("  {} {note}", "note:".bold());
            }
            print_bypass(&done.bypass_logins);
            println!("  Next: `oxid state grant-writer <role> -login -workspace <glob> [-module <prefix>]` per pipeline.");
            cli_json::emit(done);
        }
        StateCommands::GrantWriter {
            role,
            workspace,
            module,
            type_glob,
            pin,
            plan_only,
            login,
            existing,
            ..
        } => {
            let password = match login {
                true => Some(
                    std::env::var("OXID_WRITER_PASSWORD")
                        .ok()
                        .filter(|p| !p.is_empty())
                        .context("-login needs the role's password in OXID_WRITER_PASSWORD")?,
                ),
                false => None,
            };
            let spec = state::postgres::roles::ScopeSpec {
                workspace: workspace.clone(),
                module: module.clone(),
                type_glob: type_glob.clone(),
                pin: *pin,
                plan_only: *plan_only,
            };
            let done = backend
                .grant_writer(role, &spec, password.as_deref(), *existing)
                .await?;
            let scope = &done.scope;
            output::formatter::print_success(&format!(
                "{} {} may {} workspaces `{}`{}{}{} (scope {}).",
                if done.created { "Created role" } else { "Role" },
                done.role,
                if scope.plan_only {
                    "plan (read, and record plan runs in)"
                } else {
                    "write"
                },
                scope.workspace,
                scope
                    .module
                    .as_ref()
                    .map(|m| format!(", module `{}`", if m.is_empty() { "<root>" } else { m }))
                    .unwrap_or_default(),
                scope
                    .type_glob
                    .as_ref()
                    .map(|t| format!(", types `{t}`"))
                    .unwrap_or_default(),
                if scope.pin {
                    ", with the pin right"
                } else {
                    ""
                },
                scope.id
            ));
            if !done.admins.is_empty() {
                println!(
                    "  Roles holding ADMIN on {} (they can grant it to themselves): {}",
                    done.role,
                    done.admins.join(", ")
                );
            }
            cli_json::emit(done);
        }
        StateCommands::RevokeWriter { role, scope, .. } => {
            let removed = backend.revoke_writer(role, *scope).await?;
            output::formatter::print_success(&format!("Removed {removed} scope(s) of {role}."));
            cli_json::emit(serde_json::json!({ "role": role, "removed": removed }));
        }
        StateCommands::Writers { .. } => {
            let w = backend.writers().await?;
            match (&w.owner_role, w.enforced) {
                (Some(owner), true) => println!(
                    "Writes are enforced: {owner} owns oxid's tables; writer roles write only \
                     within these scopes."
                ),
                _ => println!(
                    "Writes are not enforced (run `oxid state setup-roles`): every login that \
                     owns or may write oxid's tables writes anything."
                ),
            }
            for s in &w.scopes {
                println!(
                    "  {:>4}  {:<24} workspace `{}`  module `{}`  type `{}`{}{}{}",
                    s.id,
                    s.role,
                    s.workspace,
                    s.module
                        .as_deref()
                        .map_or("*", |m| if m.is_empty() { "<root>" } else { m }),
                    s.type_glob.as_deref().unwrap_or("*"),
                    if s.pin { "  pin" } else { "" },
                    if s.plan_only { "  plan-only" } else { "" },
                    if s.role_exists {
                        ""
                    } else {
                        "  (role dropped)"
                    }
                );
            }
            print_bypass(&w.bypass_logins);
            cli_json::emit(w);
        }
        _ => unreachable!("not a role command"),
    }
    Ok(())
}

/// `oxid state replace-provider FROM TO`: every row whose provider is FROM gets TO, under the
/// locks of the addresses it changes, after a confirmation (as `tofu state replace-provider`).
async fn replace_provider(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    from: &str,
    to: &str,
    auto_approve: bool,
) -> Result<()> {
    use state::models::{provider_pair, replaced_provider};
    const OPERATION: &str = state::models::operation::STATE_REPLACE_PROVIDER;
    let (from_fqn, to_fqn) = provider_pair(from, to)?;
    let rows = backend
        .list_resources(&ws.id, &ResourceFilter::default())
        .await?;
    let addresses: Vec<String> = (rows.iter())
        .filter(|r| replaced_provider(&r.provider_source, &from_fqn, &to_fqn).is_some())
        .map(|r| r.address.clone())
        .collect();
    let emit = |replaced: Vec<String>| {
        cli_json::emit(cli_json::StateReplaceProvider {
            from: from_fqn.clone(),
            to: to_fqn.clone(),
            replaced,
        })
    };
    if addresses.is_empty() {
        println!("No matching resources found.");
        emit(Vec::new());
        return Ok(());
    }
    println!(
        "oxid will perform the following actions:\n\n  {} Updating provider:\n    {} {from_fqn}\n    \
         {} {to_fqn}\n\nChanging {} resources:\n",
        "~".yellow(),
        "-".red(),
        "+".green(),
        addresses.len()
    );
    for a in &addresses {
        println!("  {a}");
    }
    if !auto_approve {
        require_input(cli)?;
        println!(
            "\nDo you want to make these changes?\nOnly '{}' will be accepted to continue.",
            "yes".bold()
        );
        print!("\n  Enter a value: ");
        use std::io::Write;
        std::io::stdout().flush()?;
        let input = read_answer()?;
        if input.trim() != "yes" {
            bail!("Cancelled replacing providers.");
        }
    }
    let locks = match acquire_run_locks(backend, &ws.id, &addresses, cli.lock_timeout).await {
        Ok(locks) => locks,
        Err(e) => return Err(record_refusal(backend, &ws.id, OPERATION, None, e).await),
    };
    let replaced = async {
        // An operation a dead run left unfinished at one of them: what the row holds is unknown.
        if let Err(e) = refuse_pending_at(backend, &ws.id, &addresses[0], &addresses).await {
            return Err(record_refusal(backend, &ws.id, OPERATION, None, e).await);
        }
        let n = addresses.len() as i32;
        let run = begin_run(backend, &ws.id, OPERATION, n, &run_provenance(None)).await?;
        if executor::test_fault("unlock-before-commit", OPERATION) {
            for a in &addresses {
                let _ = backend.force_unlock(a, &ws.id).await;
            }
        }
        // Fenced: a row another run added meanwhile is not covered by these locks, so nothing
        // is written, as nothing is when a lock was lost.
        let holder = state::lock::process_holder();
        let result = backend
            .replace_provider(&ws.id, &from_fqn, &to_fqn, Some(&run.id), holder)
            .await;
        let finished = match &result {
            Ok(changed) => {
                let n = changed.len() as i32;
                finish_run(backend, &run, "succeeded", n, 0, None, None).await
            }
            Err(_) => {
                let code = Some("state_write_failed");
                finish_run(backend, &run, "failed", 0, n, code, None).await
            }
        };
        let changed = result?;
        finished?;
        anyhow::Ok(changed)
    }
    .await;
    release_run_locks(backend, &locks).await;
    let changed = replaced?;
    output::formatter::print_success(&format!(
        "Successfully replaced provider for {} resources.",
        changed.len()
    ));
    println!(
        "  The configuration's required_providers must name {to_fqn} for these resources (oxid \
         changes neither it nor .terraform.lock.hcl): run `oxid init` after changing it."
    );
    emit(changed);
    Ok(())
}

/// `oxid state recover <file>`: save the objects of an errored-objects file (see
/// [`executor::journal::ErroredFile`]) into its workspace, under locks. An address already
/// holding the same object is left as it is; one holding another object is reported.
async fn recover_unsaved(cli: &Cli, backend: &dyn StateBackend, file: &str) -> Result<()> {
    use state::models::RowWrite;
    let bytes = std::fs::read(file).with_context(|| format!("Failed to read {file}"))?;
    let sealed = state::crypto::file_envelope(&bytes).is_some();
    let bytes = state::crypto::open_file(state::crypto::FileKind::Errored, bytes)?;
    let data: executor::journal::ErroredFile = serde_json::from_slice(&bytes).map_err(|e| {
        state::models::json_error(&format!("{file} is not an oxid errored-objects file"), &e)
    })?;
    if data.format_version != executor::journal::ERRORED_FORMAT_VERSION {
        bail!(
            "{file} has format version {}; this oxid reads version {}",
            data.format_version,
            executor::journal::ERRORED_FORMAT_VERSION
        );
    }
    let ws_id = &data.workspace_id;
    // Only into the selected workspace: the file (plain, of an unencrypted one) names its own.
    let selected = selected_workspace(cli, backend).await?;
    if selected.id != *ws_id {
        bail!(
            "{file} holds objects of workspace {:?}, not of the selected workspace {:?}: select \
             it first (`oxid workspace select {}`). Nothing was saved.",
            data.workspace,
            selected.name,
            data.workspace
        );
    }
    // Recover evaluates no configuration: the workspace's stored secrets are what an unmarked
    // copy is looked for. An encrypted workspace's errored files are sealed: a plain
    // one was not written by oxid here.
    if state::keys::read_keys(backend, ws_id).await?.is_some() {
        if !sealed {
            return Err(state::error::Refused::error(
                "encryption_value_invalid",
                format!(
                    "{file} is not encrypted, and its workspace is: oxid writes its errored files \
                     encrypted, so this one was not written by oxid. Nothing was saved."
                ),
            ));
        }
        executor::eval::note_run_secrets(&state::keys::stored_secrets(backend, ws_id).await?);
    }
    if !backend
        .list_workspaces()
        .await?
        .iter()
        .any(|w| w.id == *ws_id)
    {
        bail!(
            "The workspace {} the objects belong to is not in this state",
            data.workspace
        );
    }
    let addresses: Vec<String> = data.objects.iter().map(|o| o.address.clone()).collect();
    let locks = acquire_run_locks(backend, ws_id, &addresses, cli.lock_timeout).await?;
    let recovered = async {
        // In a run of its own (design 0008, 22.5): the rows, their history and journal carry it.
        let n = addresses.len() as i32;
        let run = begin_run(backend, ws_id, "state recover", n, &run_provenance(None)).await?;
        let run_id = Some(run.id.as_str());
        let rows = async {
            // An address with an object an ephemeral value was removed from: nothing written there
            // (no other object of it either, which would clear the journal row that keeps plans
            // reporting the object); the other addresses are still recovered. With whether the
            // address has a row, for the advice.
            let mut redacted: Vec<(String, bool)> = Vec::new();
            for o in data.objects.iter().filter(|o| o.redacted) {
                if !redacted.iter().any(|(a, _)| *a == o.address) {
                    let has_row = backend.get_resource(ws_id, &o.address).await?.is_some();
                    redacted.push((o.address.clone(), has_row));
                }
            }
            let (mut saved, mut conflicts) = (0, Vec::new());
            for o in &data.objects {
                if redacted.iter().any(|(a, _)| *a == o.address) {
                    continue;
                }
                let current = backend.get_resource(ws_id, &o.address).await?;
                // A replacement's old object, still to be destroyed: journaled with it, once
                // (a commit's clearing of the address keeps a row journaled already).
                let journaled = backend
                    .list_pending_ops(ws_id, state::lock::process_holder())
                    .await?
                    .iter()
                    .any(|p| p.address == o.address && p.action == "replace-destroy");
                let old_op = (o.old_object.as_ref().filter(|_| !journaled)).map(|old| {
                    state::models::PendingOp {
                        id: uuid::Uuid::new_v4().to_string(),
                        workspace_id: ws_id.clone(),
                        run_id: Some(run.id.clone()),
                        address: o.address.clone(),
                        action: "replace-destroy".into(),
                        planned_json: Some(old.to_string()),
                        created_at: chrono::Utc::now().to_rfc3339(),
                    }
                });
                let found = current.as_ref().map(|c| c.version);
                match (o.resource(ws_id)?, current) {
                    (Some(row), cur) => {
                        let attrs =
                            |json: &str| serde_json::from_str::<serde_json::Value>(json).ok();
                        // Already saved (recovered before, or imported): the same object, and the
                        // same status (an object recovered untainted over its tainted row is not).
                        if cur.is_some_and(|c| {
                            c.status == row.status
                                && attrs(&c.attributes_json) == attrs(&row.attributes_json)
                        }) {
                            continue;
                        }
                        // Only over the row the failed write was checked against (none: an empty
                        // address), as that write would have.
                        if found != o.expected_version {
                            conflicts.push(o.address.clone());
                            continue;
                        }
                        let state = serde_json::from_str(&row.attributes_json)?;
                        let attrs =
                            executor::engine::history_attributes(&state, &row.sensitive_attrs)?;
                        executor::journal::assert_no_ephemeral_bytes(&row.attributes_json)?;
                        executor::journal::assert_no_ephemeral_bytes(&attrs)?;
                        if let Some(op) = &old_op {
                            let planned = op.planned_json.as_deref().unwrap_or_default();
                            executor::journal::assert_no_ephemeral_bytes(planned)?;
                        }
                        backend
                            .commit_change(
                                &state::models::ChangeCommit {
                                    workspace_id: ws_id,
                                    address: &o.address,
                                    run_id,
                                    write: RowWrite::Upsert(&row, found),
                                    history_action: "recover",
                                    history_attributes: Some(&attrs),
                                    clears: state::models::JournalClear::Address,
                                    journal: old_op.as_ref(),
                                },
                                state::lock::process_holder(),
                            )
                            .await?;
                        saved += 1;
                    }
                    (None, Some(cur)) if o.write == "delete" => {
                        if Some(cur.version) != o.expected_version {
                            conflicts.push(o.address.clone());
                            continue;
                        }
                        backend
                            .commit_change(
                                &state::models::ChangeCommit {
                                    workspace_id: ws_id,
                                    address: &o.address,
                                    run_id,
                                    write: RowWrite::Delete(cur.version),
                                    history_action: "recover",
                                    history_attributes: None,
                                    clears: state::models::JournalClear::Address,
                                    journal: None,
                                },
                                state::lock::process_holder(),
                            )
                            .await?;
                        saved += 1;
                    }
                    (None, _) => match old_op {
                        // A replacement's old object that still exists: journaled (once), so the
                        // next plan lists it, never cleared.
                        Some(op) => {
                            let planned = op.planned_json.as_deref().unwrap_or_default();
                            executor::journal::assert_no_ephemeral_bytes(planned)?;
                            backend
                                .add_pending_op(&op, state::lock::process_holder())
                                .await?;
                        }
                        None if o.old_object.is_some() => {}
                        None => {
                            let cleared = backend.clear_pending_ops(
                                ws_id,
                                &o.address,
                                false,
                                state::lock::process_holder(),
                            );
                            cleared.await?;
                        }
                    },
                }
            }
            anyhow::Ok((saved, conflicts, redacted))
        }
        .await;
        let (status, code) = match &rows {
            Ok(_) => ("succeeded", None),
            Err(_) => ("failed", Some("state_write_failed")),
        };
        let saved = rows.as_ref().map_or(0, |r| r.0);
        let done = finish_run(backend, &run, status, saved, 0, code, None).await;
        let rows = rows?;
        done.map(|()| rows)
    }
    .await;
    release_run_locks(backend, &locks).await;
    let (saved, conflicts, redacted) = recovered?;
    output::formatter::print_success(&format!(
        "Recovered {saved} object change(s) from {file} into workspace \"{}\".",
        data.workspace
    ));
    let mut problems = Vec::new();
    if !conflicts.is_empty() {
        problems.push(format!(
            "These addresses now hold another object, left as it is: {}. To save the one from \
             {file} instead, `oxid state rm` the address and recover again.",
            conflicts.join(", ")
        ));
    }
    let names = |with_row: bool| -> Vec<&str> {
        (redacted.iter())
            .filter(|(_, r)| *r == with_row)
            .map(|(a, _)| a.as_str())
            .collect()
    };
    if !redacted.is_empty() {
        let mut advice = vec![format!(
            "Not recovered, as an ephemeral value was removed from them: {}. Their pending \
             operations stay, so plans keep reporting them, and recovering this file again \
             skips them.",
            redacted
                .iter()
                .map(|(a, _)| a.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )];
        if !names(false).is_empty() {
            advice.push(format!(
                "Import each object: `oxid import resource ADDRESS ID` ({}).",
                names(false).join(", ")
            ));
        }
        if !names(true).is_empty() {
            advice.push(format!(
                "These hold a row (an update, or a replacement whose old object may still \
                 exist): check the real object, then `oxid state pending clear ADDRESS`, `oxid \
                 state rm ADDRESS` and `oxid import resource ADDRESS ID` ({}).",
                names(true).join(", ")
            ));
        }
        problems.push(advice.join(" "));
    }
    if !problems.is_empty() {
        bail!("{}", problems.join("\n"));
    }
    println!("You can delete {file} now.");
    Ok(())
}

/// Whether `address` is `source` or inside module instance `source` (with or without a row).
fn is_under(source: &str, address: &str) -> bool {
    use config::address::{Address, ModuleInstance};
    let module = ModuleInstance::parse(source).ok().filter(|m| !m.is_root());
    address == source
        || module.is_some_and(|m| {
            Address::parse(address).is_ok_and(|a| a.module_instance().is_within(&m))
        })
}

/// Refuses when operations were started but never saved at `address` or under it, or at any
/// of `also`: the rows may not match the real objects, and moving or removing them would leave
/// the journal pointing elsewhere.
async fn refuse_pending_at(
    backend: &dyn StateBackend,
    workspace_id: &str,
    address: &str,
    also: &[String],
) -> Result<()> {
    let pending: Vec<String> = backend
        .list_pending_ops(workspace_id, state::lock::process_holder())
        .await?
        .into_iter()
        .filter(|op| is_under(address, &op.address) || also.contains(&op.address))
        .map(|op| format!("{} ({})", op.address, op.action))
        .collect();
    if !pending.is_empty() {
        return Err(state::error::Refused::error(
            "pending_operations",
            format!(
                "Operations were started but never saved at {}. See them with `oxid state \
                 pending inspect` and record what is true with `oxid state pending reconcile \
                 <address>` (`oxid apply` refuses an address whose outcome is unknown) first. \
                 Nothing was changed.",
                pending.join(", ")
            ),
        ));
    }
    Ok(())
}

fn state_changed(address: &str) -> String {
    format!("The state under {address} changed while oxid waited for its locks; nothing was changed. Run the command again.")
}

/// The rows `address` names in `oxid state rm`/`mv`: the object at that address, or every
/// object in a module instance (`module.a`, `module.a[0]`, with the modules it calls), sorted
/// by address.
async fn state_rows_at(
    backend: &dyn StateBackend,
    workspace_id: &str,
    address: &str,
) -> Result<Vec<ResourceState>> {
    use config::address::ModuleInstance;
    if let Some(row) = backend.get_resource(workspace_id, address).await? {
        return Ok(vec![row]);
    }
    let module = ModuleInstance::parse(address).ok().filter(|m| !m.is_root());
    let mut rows = match module {
        Some(module) => backend
            .list_resources(workspace_id, &ResourceFilter::default())
            .await?
            .into_iter()
            .filter(|r| ModuleInstance::parse(&r.module_path).is_ok_and(|m| m.is_within(&module)))
            .collect(),
        None => Vec::new(),
    };
    rows.sort_by(|a, b| a.address.cmp(&b.address));
    Ok(rows)
}

/// Nothing at `address`; for a module instance without rows, the keyed instances of that call
/// that have some (`module.c` names only the instance without a key, not `module.c[0]`).
async fn not_found(backend: &dyn StateBackend, workspace_id: &str, address: &str) -> anyhow::Error {
    let prefix = format!("{address}[");
    let mut instances: Vec<String> = match backend
        .list_resources(workspace_id, &ResourceFilter::default())
        .await
    {
        Ok(rows) => rows
            .into_iter()
            .filter(|r| r.module_path.starts_with(&prefix))
            .filter_map(|r| {
                let end = r.module_path[prefix.len()..].find(']')? + prefix.len() + 1;
                Some(r.module_path[..end].to_string())
            })
            .collect(),
        Err(e) => return e,
    };
    instances.sort();
    instances.dedup();
    match instances.is_empty() {
        true => anyhow::anyhow!("Resource '{address}' not found in state."),
        false => anyhow::anyhow!(
            "Nothing in state at {address}, which names only the instance without a key; name \
             each instance: {}",
            instances.join(", ")
        ),
    }
}

/// The row moves of `oxid state mv source destination`: one object to an address of the same
/// mode and type, or every object in module instance `source` to the same place under module
/// instance `destination`. Every destination must be free.
async fn state_moves(
    backend: &dyn StateBackend,
    workspace_id: &str,
    source: &str,
    destination: &str,
) -> Result<Vec<state::models::Move>> {
    use config::address::{Address, ModuleInstance};
    let rows = state_rows_at(backend, workspace_id, source).await?;
    if rows.is_empty() {
        return Err(not_found(backend, workspace_id, source).await);
    }
    // A module instance: (source, destination) module instances.
    let modules = match ModuleInstance::parse(source).ok().filter(|m| !m.is_root()) {
        Some(from) => {
            let into = ModuleInstance::parse(destination)
                .ok()
                .filter(|m| !m.is_root())
                .with_context(|| {
                    format!(
                        "Cannot move {source} to {destination}: a module instance moves to a \
                         module instance (module.NAME, module.NAME[KEY])"
                    )
                })?;
            if into.is_within(&from) {
                bail!("Cannot move {source} to {destination}: it is inside {source}");
            }
            // As Terraform: only to a module instance that has nothing in state yet.
            if !state_rows_at(backend, workspace_id, destination)
                .await?
                .is_empty()
            {
                bail!(
                    "Cannot move {source} to {destination}: {destination} already exists in state"
                );
            }
            Some((from, into))
        }
        None => None,
    };
    let mut moves = Vec::new();
    for row in rows {
        let to = match &modules {
            // The same path below the destination's.
            Some((from, into)) => {
                let mut a = Address::parse(&row.address)?;
                if a.module != row.module_path {
                    bail!(
                        "Cannot move {}: its address and module path ({}) disagree",
                        row.address,
                        row.module_path
                    );
                }
                let mut module = a.module_instance();
                module.0.splice(..from.0.len(), into.0.iter().cloned());
                a.module = module.to_string();
                a.to_string()
            }
            None => {
                let to = Address::parse(destination)?;
                if to.type_ != row.resource_type || to.mode.as_str() != row.resource_mode {
                    bail!("Cannot move {source} to {destination}: the resource types differ");
                }
                to.to_string()
            }
        };
        if backend.get_resource(workspace_id, &to).await?.is_some() {
            bail!("Destination resource '{}' already exists in state.", to);
        }
        moves.push(state::models::Move {
            from: row.address,
            to,
            expected_version: row.version,
            // `state mv` keeps the row's writer.
            revision: None,
        });
    }
    Ok(moves)
}

/// `oxid import tfstate -`: the state on standard input, whole.
fn read_stdin_tfstate() -> Result<String> {
    use std::io::{IsTerminal, Read};
    let how = "pipe it in, e.g. `tofu state pull | oxid import tfstate -`";
    if std::io::stdin().is_terminal() {
        bail!("`oxid import tfstate -` reads the state from standard input: {how}");
    }
    let mut json = String::new();
    std::io::stdin()
        .read_to_string(&mut json)
        .context("Failed to read the state from standard input")?;
    if json.trim().is_empty() {
        bail!("No state was given on standard input: {how}");
    }
    Ok(json)
}

async fn cmd_import(cli: &Cli, command: &ImportCommands) -> Result<()> {
    refuse_enforced(root_settings(cli)?.as_ref(), "state", "oxid import")?;
    // Read before anything else: a pipe's writer may be waiting.
    let stdin_state = match command {
        ImportCommands::Tfstate { path: Some(p), .. } if p == "-" => Some(read_stdin_tfstate()?),
        _ => None,
    };
    // The Terraform state, read before the database is opened (a failed read creates nothing).
    let read = match command {
        ImportCommands::Tfstate {
            path,
            backend_config,
            ..
        } => {
            let config_path = Path::new(&cli.config);
            if path.is_some() && !backend_config.is_empty() {
                bail!("-backend-config reads the configuration's backend: omit the path to use it");
            }
            Some(match (path, stdin_state) {
                (_, Some(json)) => {
                    let json = state::remote::prepare_tfstate(json, Some(config_path))?;
                    (stdin_source(&json, "standard input"), json)
                }
                (Some(file_path), None) => {
                    let json = std::fs::read_to_string(file_path)
                        .context(format!("Failed to read tfstate file: {}", file_path))?;
                    let json = state::remote::prepare_tfstate(json, Some(config_path))?;
                    (stdin_source(&json, file_path), json)
                }
                // The Terraform workspace of the workspace rule, never silently `default`; for
                // an existing workspace the one it was imported from, as `sync` reads.
                (None, None) => {
                    let dest = selected_workspace_name(cli)?;
                    let mut tf_ws = tf_workspace(&dest);
                    if state_database_exists(&cli.working_dir) {
                        let backend = open_backend_as(&cli.working_dir, false, false).await?;
                        backend.initialize().await?;
                        if let Some(ws) = backend.get_workspace(&dest).await? {
                            let (_, stored) = stored_source(&*backend, &ws).await?;
                            tf_ws = guard_tf_workspace(&ws, stored.as_ref());
                        }
                    }
                    let configured = configured_source(config_path, backend_config)?
                        .unwrap_or(Configured::Local(Default::default()));
                    let (mut source, json, _) =
                        read_source(config_path, &configured, &tf_ws).await?;
                    source.partial = !backend_config.is_empty();
                    let json = json.with_context(|| {
                        format!(
                            "No Terraform state at {} (Terraform workspace \"{tf_ws}\"). Name a \
                             file, `oxid import tfstate <path>`, or pipe it: `TF_WORKSPACE={tf_ws} \
                             tofu state pull | oxid import tfstate -`",
                            source.label
                        )
                    })?;
                    (source, json)
                }
            })
        }
        ImportCommands::Resource { .. } => None,
    };
    let backend = open_backend(&cli.working_dir).await?;
    backend.initialize().await?;
    // As `sync`: importing a state needs no `init` first; a new workspace is
    // created once its state is known not to be another workspace's.
    if let Some((source, json)) = &read {
        let dest = selected_workspace_name(cli)?;
        if backend.get_workspace(&dest).await?.is_none() {
            if let Some(lineage) = &source.lineage {
                refuse_lineage_elsewhere(&*backend, lineage, Some(&dest)).await?;
            }
            refuse_shared_objects(cli, &*backend, json, Some(&dest)).await?;
            for name in [DEFAULT_WORKSPACE, dest.as_str()] {
                if backend.get_workspace(name).await?.is_none() {
                    backend.create_workspace(name).await?;
                }
            }
        }
    }

    let ws = selected_workspace(cli, &*backend).await?;
    let operation = match command {
        ImportCommands::Tfstate { .. } => "import",
        ImportCommands::Resource { .. } => "import resource",
    };
    // `import ADDRESS ID` writes a row: the cross-root guard (`import tfstate` has its own).
    let refused = match command {
        ImportCommands::Resource { .. } => {
            refuse_other_root(cli, &*backend, &ws, RootCheck::Other, &[]).await
        }
        ImportCommands::Tfstate { .. } => Ok(None),
    };
    let refused = match refused {
        Ok(_) => refuse_mirror(cli, &*backend, &ws).await,
        Err(e) => Err(e),
    };
    if let Err(e) = refused {
        return Err(record_refusal(&*backend, &ws.id, operation, None, e).await);
    }

    match command {
        ImportCommands::Tfstate { force, .. } => {
            let (source, state_json) = read.expect("read above");
            let (_, stored) = stored_source(&*backend, &ws).await?;
            let mut checked = check_lineage(cli, &ws, stored.as_ref(), &source);
            if let (Ok(()), None, Some(lineage)) = (&checked, &stored, &source.lineage) {
                checked = refuse_lineage_elsewhere(&*backend, lineage, Some(&ws.name)).await;
            }
            if let (Ok(()), None) = (&checked, &stored) {
                checked = refuse_shared_objects(cli, &*backend, &state_json, Some(&ws.name)).await;
            }
            // The same state again: an older copy is refused, a newer one only adds.
            let stored_serial = stored.as_ref().and_then(|s| s.serial);
            if let (Ok(()), Some(old), Some(new)) = (&checked, stored_serial, source.serial) {
                if new < old && !cli.adopt_lineage {
                    checked = Err(state_mismatch(
                        &ws.name,
                        stored.as_ref(),
                        &tf_workspace(&ws.name),
                        format!(
                            "the state given ({}) has serial {new}, older than serial {old} \
                             imported before: it is an old copy",
                            source.label
                        ),
                    ));
                }
            }
            if let Err(e) = checked {
                return Err(record_refusal(&*backend, &ws.id, "import", None, e).await);
            }
            println!("  {} Importing from {}", "→".blue(), source.label);
            let remote = remote_configured(Path::new(&cli.config));
            // Who wrote last is read under the workspace lock, as sync does: no run can write
            // between the check and the import.
            let import = async {
                if let Err(e) = refuse_reimport(&*backend, &ws, *force, remote).await {
                    return Err(record_refusal(&*backend, &ws.id, "import", None, e).await);
                }
                let (origin, _) = stored_source(&*backend, &ws).await?;
                let operation = import_operation(ownership(&origin), &source, remote);
                let result = import_in_run(
                    cli,
                    &*backend,
                    &ws.id,
                    &state_json,
                    Some(&source),
                    operation,
                );
                Ok((result.await?, operation))
            };
            let ((result, fidelity), operation) =
                with_workspace_lock(cli, &*backend, &ws.id, import).await?;

            println!();
            println!("{}", "Import Results".bold().cyan());
            println!("{}", "─".repeat(40));
            println!(
                "  {} {}",
                "Imported:".bold(),
                result.imported.to_string().green()
            );
            println!(
                "  {} {}",
                "Skipped:".bold(),
                result.skipped.to_string().yellow()
            );
            if !result.warnings.is_empty() {
                println!("  {}:", "Warnings".bold().yellow());
                for w in &result.warnings {
                    println!("    {} {}", "!".yellow(), w);
                }
            }
            if operation == "sync" {
                println!(
                    "  {} Terraform still owns workspace \"{}\" (a read-only mirror, as `oxid \
                     sync` makes): to move it to oxid, a person stops Terraform writers and runs \
                     `oxid apply -take-over`.",
                    "→".blue(),
                    ws.name
                );
            }
            if let (Some(old), Some(new)) = (stored_serial, source.serial) {
                if new > old && result.skipped > 0 {
                    println!(
                        "  {} This state is newer (serial {new}, imported before: {old}): the {} \
                         rows already in the workspace were kept, not updated from it. `oxid \
                         refresh` brings them up to date from the providers.",
                        "!".yellow(),
                        result.skipped
                    );
                }
            }
            println!();
            cli_json::emit(cli_json::ImportTfstate {
                imported: result.imported,
                skipped: result.skipped,
                fidelity,
                warnings: result.warnings,
            });
        }

        ImportCommands::Resource { address, id, .. } => {
            let workspace = load_selected_workspace(cli)?;
            let rows = backend
                .list_resources(&ws.id, &ResourceFilter::default())
                .await?;
            let graph = executor::engine::state_graph(&workspace, &rows, false)?.graph;
            let Some((resource_type, provider_source, config, index)) =
                graph.node_weights().find_map(|n| match n {
                    dag::resource_graph::DagNode::Resource {
                        address: a,
                        resource_type,
                        provider_source,
                        config,
                        index,
                        ..
                    } if a == address => Some((resource_type, provider_source, config, index)),
                    _ => None,
                })
            else {
                bail!(
                    "{} is not in the configuration; add a resource block for it before importing",
                    address
                );
            };
            if backend.get_resource(&ws.id, address).await?.is_some() {
                bail!("{} is already in state", address);
            }
            detect_revision(cli, &workspace).await?;

            let pm = Arc::new(provider_manager(&cli.working_dir));
            let engine = ResourceEngine::new(Arc::clone(&pm), cli.parallelism);
            let imported = async {
                engine.initialize_providers(&workspace).await?;
                // ImportResourceState, then ReadResource for the full object (as Terraform does)
                let object = pm
                    .import_resource(provider_source, resource_type, id)
                    .await?
                    .into_iter()
                    .find(|r| r.type_name == *resource_type)
                    .with_context(|| {
                        format!("provider imported no {} for id {}", resource_type, id)
                    })?;
                let schema = pm
                    .get_resource_schema(provider_source, resource_type)
                    .await?;
                let state = match schema {
                    Some(ref s) => executor::engine::build_full_resource_config(&object.state, s),
                    None => object.state,
                };
                let read = pm
                    .read_resource(provider_source, resource_type, &state, &object.private_data)
                    .await?;
                let state = read
                    .new_state
                    .with_context(|| format!("no {} with id {} exists", resource_type, id))?;
                anyhow::Ok((state, read.private, schema))
            }
            .await;
            engine.shutdown().await?;
            let (state, private, schema) =
                imported.with_context(|| format!("{}: import failed", address))?;
            // Nothing exists in state yet: an object holding an ephemeral input is refused, not
            // stored (#87), as a plan's objects are.
            ResourceEngine::scan_ephemeral_inputs(&workspace)?;
            executor::journal::assert_no_ephemeral_json(&state)
                .and_then(|()| {
                    executor::journal::assert_no_ephemeral_bytes(&String::from_utf8_lossy(&private))
                })
                .with_context(|| format!("{address}: import refused"))?;

            let mut resource = ResourceState::new(&ws.id, resource_type, &config.name, address);
            resource.provider_source = provider_source.clone();
            resource.status = "created".to_string();
            resource.attributes_json = serde_json::to_string(&state)?;
            resource.private = private;
            resource.schema_version = schema
                .as_deref()
                .and_then(executor::engine::schema_version_of);
            // Marked as the schema marks it, so `oxid query` and history never show its secrets.
            // Without a schema, everything but `id` (as `stored_marks` does for unknown marks).
            resource.sensitive_attrs = match schema.as_deref() {
                Some(s) => executor::engine::schema_sensitive_keys(s),
                None => crate::state::models::stored_marks(&serde_json::Value::Bool(true), &state),
            };
            let history = executor::engine::history_attributes(&state, &resource.sensitive_attrs)?;
            resource.index_key = match index {
                Some(config::types::ResourceIndex::Count(i)) => Some(i.to_string()),
                Some(config::types::ResourceIndex::ForEach(k, _)) => Some(k.clone()),
                None => None,
            };
            // Under the address's lock: a live run's journal row there is not ours to clear.
            // Fails if another run stored the address meanwhile; clears its pending operations.
            const OPERATION: &str = "import resource";
            let addresses = std::slice::from_ref(address);
            let locks = match acquire_run_locks(&*backend, &ws.id, addresses, cli.lock_timeout)
                .await
            {
                Ok(locks) => locks,
                Err(e) => return Err(record_refusal(&*backend, &ws.id, OPERATION, None, e).await),
            };
            let saved = async {
                let run = begin_run(&*backend, &ws.id, OPERATION, 1, &run_provenance(None)).await?;
                resource.revision = revision::stamp(address, Some(&run.id));
                let saved = match executor::test_fault("fail-run-commit", OPERATION) {
                    true => Err(anyhow::anyhow!("injected commit failure")),
                    false => {
                        let change = state::models::ChangeCommit {
                            workspace_id: &ws.id,
                            address,
                            run_id: Some(&run.id),
                            write: state::models::RowWrite::Upsert(&resource, None),
                            history_action: "import",
                            history_attributes: Some(&history),
                            clears: state::models::JournalClear::Address,
                            journal: None,
                        };
                        backend
                            .commit_change(&change, state::lock::process_holder())
                            .await
                    }
                };
                let finished = match &saved {
                    Ok(_) => finish_run(&*backend, &run, "succeeded", 1, 0, None, None).await,
                    Err(_) => {
                        let code = Some("state_write_failed");
                        finish_run(&*backend, &run, "failed", 0, 1, code, None).await
                    }
                };
                saved?;
                finished
            }
            .await;
            release_run_locks(&*backend, &locks).await;
            saved?;

            output::formatter::print_success(&format!("Imported {} (id: {}).", address, id));
            cli_json::emit(cli_json::ImportResource {
                address: address.clone(),
                id: id.clone(),
            });
        }
    }

    Ok(())
}

async fn cmd_query(cli: &Cli, sql: &str, format: &str) -> Result<()> {
    // Only the query role's login: no privileged connection at all.
    #[cfg(feature = "postgres")]
    if let (Err(_), Ok(url)) = (
        std::env::var("OXID_DATABASE_URL"),
        std::env::var("OXID_QUERY_DATABASE_URL"),
    ) {
        state::query::check_select(sql)?;
        let schema = std::env::var("OXID_DATABASE_SCHEMA").unwrap_or_else(|_| "public".into());
        let (columns, rows) = state::postgres::query_alone(&url, &schema, sql).await?;
        let fmt = QueryFormat::parse(format);
        println!("{}", state::query::format_rows(&columns, &rows, fmt)?);
        return Ok(());
    }
    let backend = open_backend_read(&cli.working_dir).await?;
    backend.initialize_read().await?;

    let fmt = QueryFormat::parse(format);
    let result = execute_query(&*backend, sql, fmt).await?;
    // The selected workspace's crashes, if it exists (the query itself reads every workspace).
    if let Ok(name) = selected_workspace_name(cli) {
        if let Some(ws) = backend.get_workspace(&name).await? {
            report_crashes(cli, &*backend, &ws.id).await?;
        }
    }
    println!("{}", result);
    Ok(())
}

async fn cmd_query_schema(cli: &Cli, format: &str) -> Result<()> {
    let backend = open_backend_read(&cli.working_dir).await?;
    backend.initialize_read().await?;
    let json = matches!(QueryFormat::parse(format), QueryFormat::Json);
    println!("{}", state::query::format_schema(&*backend, json).await?);
    Ok(())
}

async fn cmd_workspace(cli: &Cli, command: &WorkspaceCommands) -> Result<()> {
    if let WorkspaceCommands::Show { .. } = command {
        let workspace = selected_workspace_name(cli)?;
        println!("{workspace}");
        // The pin, from state that exists (stdout stays the name, which wrappers read).
        let exists = match resolve_backend_config() {
            StateBackendConfig::Sqlite { path } => {
                Path::new(&format!("{}/{}", cli.working_dir, path)).is_file()
            }
            #[allow(unreachable_patterns)] // without the postgres feature
            _ => true,
        };
        // Read only: never migrates (a 0.10 database stays 0.10's), and any error is no pin.
        let mut pin = None;
        if exists {
            let read = async {
                let backend = open_backend_as(&cli.working_dir, false, true).await?;
                match backend.migrate(true).await?.is_empty() {
                    true => Ok(backend.get_workspace(&workspace).await?.and_then(|w| w.pin)),
                    false => anyhow::Ok(None),
                }
            };
            pin = read.await.unwrap_or_else(|e| {
                tracing::debug!(error = %format!("{e:#}"), "Reading the workspace pin failed");
                None
            });
        }
        if let Some(p) = &pin {
            eprintln!(
                "pinned to {}{}",
                p.commit,
                if p.advance {
                    " (advances on apply)"
                } else {
                    ""
                }
            );
        }
        cli_json::emit(cli_json::WorkspaceShow {
            workspace,
            pin: pin.map(|p| cli_json::WorkspacePin {
                commit: p.commit,
                advance: p.advance,
            }),
        });
        return Ok(());
    }
    let changed = |workspace: &str, created: bool, selected: bool, deleted: bool| {
        cli_json::emit(cli_json::WorkspaceChange {
            workspace: workspace.to_string(),
            created,
            selected,
            deleted,
        })
    };
    let read = matches!(command, WorkspaceCommands::List { .. });
    let backend = open_backend_as(&cli.working_dir, true, read).await?;
    match read {
        true => backend.initialize_read().await?,
        false => backend.initialize().await?,
    }

    match command {
        WorkspaceCommands::List { .. } => {
            let selected = selected_workspace_name(cli)?;
            let overridden = workspace_override()?;
            let workspaces = backend.list_workspaces().await?;
            cli_json::emit(cli_json::WorkspaceList {
                workspaces: workspaces.iter().map(|w| w.name.clone()).collect(),
                selected: selected.clone(),
                overridden_by: overridden.as_ref().map(|(var, _)| var.to_string()),
            });
            if workspaces.is_empty() {
                println!("{}", "No workspaces.".dimmed());
                return Ok(());
            }
            println!();
            println!("{}", "Workspaces".bold().cyan());
            println!("{}", "─".repeat(40));
            for ws in &workspaces {
                let marker = if ws.name == selected {
                    "*".green().to_string()
                } else {
                    " ".to_string()
                };
                println!(" {} {}", marker, ws.name.bold());
            }
            println!();
            if let Some((var, _)) = overridden {
                println!("The active workspace is being overridden using the {var} environment variable.\n");
            }
        }

        WorkspaceCommands::New { name, .. } => {
            check_new_workspace_name(name)?;
            if let Some((var, current)) = workspace_override()? {
                if current != *name {
                    bail!(
                        "The workspace is currently overridden using the {var} environment variable. \
                         You cannot create a new workspace when using this setting.\n\n\
                         To create a new workspace, either unset this environment variable or update it \
                         to match the workspace name you are trying to create, and then run this command again."
                    );
                }
            }
            if backend.get_workspace(name).await?.is_some() {
                bail!("Workspace '{}' already exists.", name);
            }
            backend.create_workspace(name).await?;
            write_selected_workspace(cli, name)?;
            output::formatter::print_success(&format!(
                "Created and switched to workspace \"{name}\"!"
            ));
            // Its Terraform workspace's state, if any, is imported by init (plan refuses
            // until then). Best effort: a backend that cannot be read is checked by plan.
            let tf_ws = tf_workspace(name);
            if let Ok(Some(source)) = named_tf_state(Path::new(&cli.config), &tf_ws).await {
                eprintln!(
                    "  {} Terraform workspace \"{tf_ws}\" has state ({source}): import it with \
                     `OXID_WORKSPACE={name} oxid init` before planning",
                    "!".yellow()
                );
            }
            changed(name, true, true, false);
        }

        WorkspaceCommands::Select {
            name, or_create, ..
        } => {
            check_workspace_name(name)?;
            if let Some((var, _)) = workspace_override()? {
                bail!(
                    "The selected workspace is currently overridden using the {var} environment variable.\n\n\
                     To select a new workspace, either update this environment variable or unset it \
                     and then run this command again."
                );
            }
            let created = match backend.get_workspace(name).await? {
                Some(_) => false,
                None if *or_create => {
                    check_new_workspace_name(name)?;
                    backend.create_workspace(name).await?;
                    true
                }
                None => bail!("Workspace '{name}' not found."),
            };
            write_selected_workspace(cli, name)?;
            output::formatter::print_success(&match created {
                true => format!("Created and switched to workspace \"{name}\"!"),
                false => format!("Switched to workspace '{name}'."),
            });
            changed(name, created, true, false);
        }
        WorkspaceCommands::Show { .. } => unreachable!("handled above"),

        WorkspaceCommands::Pin {
            reference, advance, ..
        } => {
            let ws = selected_workspace(cli, &*backend).await?;
            let refused = match agent::mode::refuse_in_agent_mode("`oxid workspace pin`") {
                Ok(()) => cmd::guard::refuse_write(cli, &*backend, &ws).await,
                refused => refused,
            };
            if let Err(e) = refused {
                return Err(record_refusal(&*backend, &ws.id, "workspace pin", None, e).await);
            }
            let config = Path::new(&cli.config);
            let dir = match config.is_file() {
                true => config.parent().filter(|p| !p.as_os_str().is_empty()),
                false => Some(config),
            };
            let (commit, tree) =
                revision::resolve(dir.unwrap_or(Path::new(".")), reference).await?;
            let pin = state::models::Pin {
                commit: commit.clone(),
                tree: Some(tree),
                advance: *advance,
            };
            let pinned = set_pin(&*backend, &ws, Some(&pin), "workspace pin");
            with_workspace_lock(cli, &*backend, &ws.id, pinned).await?;
            output::formatter::print_success(&format!(
                "Pinned workspace \"{}\" to {commit}{}.",
                ws.name,
                if *advance { " (advances on apply)" } else { "" }
            ));
            cli_json::emit(cli_json::WorkspaceShow {
                workspace: ws.name.clone(),
                pin: Some(cli_json::WorkspacePin {
                    commit,
                    advance: *advance,
                }),
            });
        }

        WorkspaceCommands::Unpin { .. } => {
            let ws = selected_workspace(cli, &*backend).await?;
            let refused = match agent::mode::refuse_in_agent_mode("`oxid workspace unpin`") {
                Ok(()) => cmd::guard::refuse_write(cli, &*backend, &ws).await,
                refused => refused,
            };
            if let Err(e) = refused {
                return Err(record_refusal(&*backend, &ws.id, "workspace unpin", None, e).await);
            }
            let unpinned = set_pin(&*backend, &ws, None, "workspace unpin");
            with_workspace_lock(cli, &*backend, &ws.id, unpinned).await?;
            output::formatter::print_success(&format!("Workspace \"{}\" is not pinned.", ws.name));
            cli_json::emit(cli_json::WorkspaceShow {
                workspace: ws.name.clone(),
                pin: None,
            });
        }

        WorkspaceCommands::Delete { name, force, .. } => {
            if name == DEFAULT_WORKSPACE {
                bail!("Cannot delete the default workspace.");
            }
            let ws = backend.get_workspace(name).await?;
            // One an earlier version created can still be deleted.
            if ws.is_none() {
                check_workspace_name(name)?;
            }
            if *name == selected_workspace_name(cli)? {
                bail!(
                    "Workspace '{}' is your active workspace. Select another workspace first.",
                    name
                );
            }
            let ws = ws.context(format!("Workspace '{}' not found.", name))?;
            let what = format!(
                "`oxid workspace delete` would remove workspace \"{name}\" with its migration \
                 record"
            );
            (cmd::guard::refuse_lineage_or_delete(&*backend, &ws).await)
                .map_err(|e| refused_as(e, &what))?;
            // Never under a live run, even with -force: the deletion would remove its locks
            // and journal while it creates objects. Its whole-workspace lock keeps new runs
            // out until the workspace (and the lock with it) is gone; dead runs' locks are
            // reclaimed by taking it.
            let all = [state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
            let locks = acquire_run_locks(&*backend, &ws.id, &all, cli.lock_timeout)
                .await
                .with_context(|| {
                    format!("Workspace \"{name}\" is in use by a running oxid command; it cannot be deleted (even with -force) until that ends")
                })?;
            let deleted = delete_workspace(&*backend, &ws, *force).await;
            release_run_locks(&*backend, &locks).await;
            deleted?;
            output::formatter::print_success(&format!("Deleted workspace '{}'.", name));
            changed(name, false, false, true);
        }
    }

    Ok(())
}

/// `workspace pin` and `unpin`, under the workspace lock: the pin written, and a run recording
/// who did it.
async fn set_pin(
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    pin: Option<&state::models::Pin>,
    operation: &'static str,
) -> Result<()> {
    // The pin set, or the one removed, kept with the run (team-trust T5: pin history).
    let record = match pin {
        Some(p) => serde_json::json!({ "commit": p.commit, "tree": p.tree, "advance": p.advance }),
        None => serde_json::json!({ "removed": ws.pin.as_ref().map(|p| serde_json::json!({
            "commit": p.commit, "tree": p.tree, "advance": p.advance
        })) }),
    };
    let provenance = with_pin_record(run_provenance(None), record);
    let run = begin_run(backend, &ws.id, operation, 0, &provenance).await?;
    match (backend.set_workspace_pin(&ws.id, pin, None, state::lock::process_holder())).await {
        Ok(_) => finish_run(backend, &run, "succeeded", 0, 0, None, None).await,
        Err(e) => {
            let message = format!("{e:#}");
            let _ = finish_run(
                backend,
                &run,
                "failed",
                0,
                0,
                Some("internal"),
                Some(&message),
            )
            .await;
            Err(e)
        }
    }
}

/// Agent mode's policy table (#104): commands and flags for a human to run, refused with
/// `approval_required` before the command starts. Those refused where they are used: `-force`
/// of a backend change, `-allow-stale*`, `-take-over`, pin and unpin, the key commands,
/// `OXID_INSECURE_SKIP_PROVIDER_SIGNATURE`, `dev_overrides` and filesystem mirror installs of
/// providers not in the lock file. Not a security boundary (see `agent::mode`).
fn refuse_human_only(cli: &Cli) -> Result<()> {
    use cmd::migration::MigrationCommands as M;
    use ImportCommands as I;
    use StateCommands as S;
    let state = |f: fn(&StateCommands) -> bool| match &cli.command {
        Commands::State { command } => f(command),
        _ => false,
    };
    // `oxid sync` refuses its own cases (a file, a copy), design 0009, 4.7.
    let migration = |f: fn(&cmd::migration::MigrationCommands) -> bool| match &cli.command {
        Commands::Migration { command } => f(command),
        _ => false,
    };
    let table: [(&str, bool); 24] = [
        ("-adopt-lineage", cli.adopt_lineage),
        ("-allow-empty-state", cli.allow_empty_state),
        ("-allow-shared-objects", cli.allow_shared_objects),
        (
            "`oxid import tfstate`",
            matches!(
                cli.command,
                Commands::Import {
                    command: Some(I::Tfstate { .. }),
                    ..
                }
            ),
        ),
        (
            "`oxid workspace delete -force`",
            matches!(
                cli.command,
                Commands::Workspace {
                    command: WorkspaceCommands::Delete { force: true, .. }
                }
            ),
        ),
        ("`oxid state rm`", state(|c| matches!(c, S::Rm { .. }))),
        ("`oxid state mv`", state(|c| matches!(c, S::Mv { .. }))),
        (
            "`oxid state unlock -run`",
            state(|c| matches!(c, S::Unlock { run: Some(_), .. })),
        ),
        (
            "`oxid state pending clear`",
            state(|c| {
                matches!(
                    c,
                    S::Pending {
                        command: PendingCommands::Clear { .. }
                    }
                )
            }),
        ),
        (
            "`oxid state pending reconcile`",
            state(|c| {
                matches!(
                    c,
                    S::Pending {
                        command: PendingCommands::Reconcile(_)
                    }
                )
            }),
        ),
        (
            "`oxid state export` (state with its secrets)",
            state(|c| matches!(c, S::Export { .. })),
        ),
        (
            "`oxid state recover`",
            state(|c| matches!(c, S::Recover { .. })),
        ),
        (
            "`oxid state replace-provider`",
            state(|c| matches!(c, S::ReplaceProvider { .. })),
        ),
        (
            "`oxid state setup-roles`",
            state(|c| matches!(c, S::SetupRoles { .. })),
        ),
        (
            "`oxid state setup-query-role`",
            state(|c| matches!(c, S::SetupQueryRole)),
        ),
        (
            "`oxid state grant-writer`",
            state(|c| matches!(c, S::GrantWriter { .. })),
        ),
        (
            "`oxid state revoke-writer`",
            state(|c| matches!(c, S::RevokeWriter { .. })),
        ),
        (
            "`oxid migration freeze`",
            migration(|c| matches!(c, M::Freeze { .. })),
        ),
        (
            "`oxid migration cutover`",
            migration(|c| matches!(c, M::Cutover { .. })),
        ),
        (
            "`oxid migration handback`",
            migration(|c| matches!(c, M::Handback { .. })),
        ),
        (
            "`oxid migration reconfirm`",
            migration(|c| matches!(c, M::Reconfirm { .. })),
        ),
        (
            "`oxid migration retire`",
            migration(|c| matches!(c, M::Retire { .. })),
        ),
        (
            "`oxid migration abort`",
            migration(|c| matches!(c, M::Abort { .. })),
        ),
        (
            "`oxid migration bulk cutover`",
            migration(|c| {
                matches!(
                    c,
                    M::Bulk {
                        command: cmd::bulk::BulkCommands::Cutover(_)
                    }
                )
            }),
        ),
    ];
    for (what, used) in table {
        if used {
            agent::mode::refuse_in_agent_mode(what)?;
        }
    }
    Ok(())
}

/// Select workspace `name` (`<working dir>/.workspace`), creating the working directory, which a
/// PostgreSQL state never needed (workflows F-11).
fn write_selected_workspace(cli: &Cli, name: &str) -> Result<()> {
    let dir = Path::new(&cli.working_dir);
    // Replaced whole: a process stopped midway leaves the old selection, not an empty one.
    (private_fs::create_dir(dir).map_err(anyhow::Error::from))
        .and_then(|()| write_private_file(&dir.join(".workspace"), name.as_bytes()))
        .with_context(|| format!("Failed to select workspace \"{name}\" in {}", dir.display()))?;
    // Read again (an override still wins).
    *SELECTED_WORKSPACE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    Ok(())
}

/// `p` with `record` as its `provenance_json.pin`.
fn with_pin_record(
    mut p: state::models::RunProvenance,
    record: serde_json::Value,
) -> state::models::RunProvenance {
    let details = p
        .details
        .get_or_insert_with(|| serde_json::json!({ "v": 1 }));
    if let Some(d) = details.as_object_mut() {
        d.insert("pin".into(), record);
    }
    p
}

/// `workspace delete` of `ws`, its lock held.
async fn delete_workspace(
    backend: &dyn StateBackend,
    ws: &state::models::Workspace,
    force: bool,
) -> Result<()> {
    let name = &ws.name;
    // As in OpenTofu: deleting would forget these objects, leaving them unmanaged.
    let rows = backend
        .list_resources(&ws.id, &ResourceFilter::default())
        .await?;
    let pending = backend
        .list_pending_ops(&ws.id, state::lock::process_holder())
        .await?;
    if (!rows.is_empty() || !pending.is_empty()) && !force {
        let listed: Vec<String> = rows
            .iter()
            .map(|r| format!("  - {}", r.address))
            .chain(
                pending
                    .iter()
                    .map(|p| format!("  - {} (pending {}: may exist)", p.address, p.action)),
            )
            .collect();
        bail!(
            "Workspace is not empty\n\n\
             Workspace \"{name}\" is currently tracking the following resource instances:\n{}\n\n\
             Deleting this workspace would make oxid lose track of these objects, which \
             would then have to be deleted manually. Destroy them with oxid first, or use \
             -force to delete the workspace anyway and forget them.",
            listed.join("\n")
        );
    }
    backend.delete_workspace(name).await
}

async fn cmd_graph(cli: &Cli, graph_type: &str) -> Result<()> {
    let workspace = load_selected_workspace(cli)?;

    match graph_type {
        "resource" => {
            let rows = rows_for_graph(cli).await?;
            let graph = executor::engine::state_graph(&workspace, &rows, false)?.graph;
            let dot = dag::resource_graph::to_dot(&graph);
            println!("{}", dot);
        }
        "module" => {
            // Fall back to the legacy module-level DAG for YAML configs
            let cfg = config::parser::load_config(&cli.config)?;
            let graph = dag::builder::build_dag(&cfg)?;
            let dot = dag::visualizer::to_dot(&graph);
            println!("{}", dot);
        }
        _ => bail!(
            "Unknown graph type '{}'. Use 'resource' or 'module'.",
            graph_type
        ),
    }

    Ok(())
}

async fn cmd_watch() -> Result<()> {
    use std::io::BufRead;

    tracing::info!(
        event = "command.watch",
        "Watching Terraform/OpenTofu JSON output from stdin"
    );

    let stdin = std::io::stdin();
    let reader = stdin.lock();
    // Each address once: a resource is planned, then applied.
    let mut resources: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut errors = 0usize;
    let mut detected_source = "terraform"; // default, auto-detected from @module
    let start = std::time::Instant::now();

    for line in reader.lines() {
        let line = match line {
            Ok(l) => l,
            Err(_) => break,
        };

        if line.trim().is_empty() {
            continue;
        }

        // Parse the Terraform JSON line
        let event: serde_json::Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(_) => {
                // Not JSON - pass through as-is (terraform sometimes outputs non-JSON)
                eprintln!("{}", line);
                continue;
            }
        };

        let event_type = event.get("type").and_then(|v| v.as_str()).unwrap_or("");
        let message = event.get("@message").and_then(|v| v.as_str()).unwrap_or("");
        let level = event
            .get("@level")
            .and_then(|v| v.as_str())
            .unwrap_or("info");

        // Auto-detect source from @module field (terraform.ui vs tofu.ui)
        if let Some(module) = event.get("@module").and_then(|v| v.as_str()) {
            if module.starts_with("tofu") || module.starts_with("opentofu") {
                detected_source = "opentofu";
            }
        }

        // Extract resource info from the hook field (apply events)
        let hook = event.get("hook").cloned().unwrap_or(serde_json::json!({}));
        let resource = hook
            .get("resource")
            .cloned()
            .unwrap_or(serde_json::json!({}));
        let address = resource.get("addr").and_then(|v| v.as_str()).unwrap_or("");
        let resource_type = resource
            .get("resource_type")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        // Terraform uses "implied_provider" (e.g. "aws") or "provider" with full path
        let provider = resource
            .get("implied_provider")
            .and_then(|v| v.as_str())
            .or_else(|| resource.get("provider").and_then(|v| v.as_str()))
            .unwrap_or("");
        let action = hook.get("action").and_then(|v| v.as_str()).unwrap_or("");
        let id_value = hook.get("id_value").and_then(|v| v.as_str()).unwrap_or("");
        let id_key = hook.get("id_key").and_then(|v| v.as_str()).unwrap_or("id");
        let elapsed = hook
            .get("elapsed_seconds")
            .and_then(|v| v.as_f64())
            .unwrap_or(0.0);

        match event_type {
            "planned_change" => {
                let change = event
                    .get("change")
                    .cloned()
                    .unwrap_or(serde_json::json!({}));
                let change_resource = change
                    .get("resource")
                    .cloned()
                    .unwrap_or(serde_json::json!({}));
                let change_addr = change_resource
                    .get("addr")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                resources.insert(change_addr.to_string());
                let change_type = change_resource
                    .get("resource_type")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let change_action = change.get("action").and_then(|v| v.as_str()).unwrap_or("");
                let change_provider = change_resource
                    .get("implied_provider")
                    .and_then(|v| v.as_str())
                    .or_else(|| change_resource.get("provider").and_then(|v| v.as_str()))
                    .unwrap_or("");

                tracing::info!(
                    event = "tf.resource.plan",
                    source = %detected_source,
                    address = %change_addr,
                    resource_type = %change_type,
                    action = %change_action,
                    provider = %change_provider,
                    "Resource planned"
                );

                // Console output
                let action_symbol = match change_action {
                    "create" => "+".green(),
                    "update" => "~".yellow(),
                    "delete" => "-".red(),
                    "replace" => "-/+".magenta(),
                    _ => change_action.normal(),
                };
                println!(
                    "  {} {} {} ({})",
                    action_symbol,
                    change_addr,
                    change_action.dimmed(),
                    change_provider.dimmed()
                );
            }
            "change_summary" => {
                let changes = event
                    .get("changes")
                    .cloned()
                    .unwrap_or(serde_json::json!({}));
                let add = changes.get("add").and_then(|v| v.as_u64()).unwrap_or(0);
                let change = changes.get("change").and_then(|v| v.as_u64()).unwrap_or(0);
                let remove = changes.get("remove").and_then(|v| v.as_u64()).unwrap_or(0);
                let import = changes.get("import").and_then(|v| v.as_u64()).unwrap_or(0);

                tracing::info!(
                    event = "tf.plan.summary",
                    source = %detected_source,
                    creates = add,
                    updates = change,
                    deletes = remove,
                    imports = import,
                    "Plan summary"
                );

                println!(
                    "\n  {} Plan: {} to add, {} to change, {} to destroy",
                    ">>".bold(),
                    add.to_string().green(),
                    change.to_string().yellow(),
                    remove.to_string().red()
                );
            }
            "apply_start" => {
                resources.insert(address.to_string());
                tracing::info!(
                    event = "tf.resource.apply.start",
                    source = %detected_source,
                    address = %address,
                    resource_type = %resource_type,
                    action = %action,
                    provider = %provider,
                    "Resource apply started"
                );
                println!("  {}: {}...", address, "Applying".cyan());
            }
            "apply_complete" => {
                tracing::info!(
                    event = "tf.resource.apply.complete",
                    source = %detected_source,
                    address = %address,
                    resource_type = %resource_type,
                    resource_id = %id_value,
                    id_key = %id_key,
                    action = %action,
                    provider = %provider,
                    elapsed_secs = elapsed,
                    "Resource applied"
                );
                let id_display = if !id_value.is_empty() {
                    format!(" [{}={}]", id_key, id_value)
                } else {
                    String::new()
                };
                println!(
                    "  {}: {} after {:.1}s{}",
                    address,
                    "Complete".green().bold(),
                    elapsed,
                    id_display.dimmed()
                );
            }
            "apply_errored" => {
                errors += 1;
                tracing::error!(
                    event = "tf.resource.apply.failed",
                    source = %detected_source,
                    address = %address,
                    resource_type = %resource_type,
                    action = %action,
                    provider = %provider,
                    elapsed_secs = elapsed,
                    "Resource apply failed"
                );
                println!(
                    "  {}: {} after {:.1}s",
                    address,
                    "FAILED".red().bold(),
                    elapsed
                );
            }
            "refresh_start" => {
                tracing::debug!(
                    event = "tf.resource.refresh",
                    source = %detected_source,
                    address = %address,
                    resource_type = %resource_type,
                    "Refreshing state"
                );
            }
            "refresh_complete" => {
                tracing::info!(
                    event = "tf.resource.refresh.complete",
                    source = %detected_source,
                    address = %address,
                    resource_type = %resource_type,
                    resource_id = %id_value,
                    "State refreshed"
                );
            }
            "diagnostic" => {
                let severity = event
                    .get("diagnostic")
                    .and_then(|d| d.get("severity"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("error");
                let summary = event
                    .get("diagnostic")
                    .and_then(|d| d.get("summary"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let detail = event
                    .get("diagnostic")
                    .and_then(|d| d.get("detail"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("");

                if severity == "error" {
                    errors += 1;
                    tracing::error!(
                        event = "tf.diagnostic",
                        source = %detected_source,
                        severity = %severity,
                        summary = %summary,
                        detail = %detail,
                        "Terraform diagnostic"
                    );
                    println!("  {} {}: {}", "Error:".red().bold(), summary, detail);
                } else {
                    tracing::warn!(
                        event = "tf.diagnostic",
                        source = %detected_source,
                        severity = %severity,
                        summary = %summary,
                        "Terraform diagnostic"
                    );
                }
            }
            "version" | "log" => {
                // Version info or generic log - just log it
                if level == "error" {
                    tracing::error!(
                        event = "tf.log",
                        source = %detected_source,
                        message = %message,
                        "Terraform error"
                    );
                }
            }
            _ => {
                // Unknown event type, at debug. Its message is Terraform's own text and may hold
                // values, so it goes through the target that relays a terraform child's output:
                // shown with TF_LOG_PROVIDER or --verbose, not with TF_LOG alone.
                tracing::debug!(
                    target: "oxid::executor::terraform",
                    event = "tf.unknown",
                    source = %detected_source,
                    event_type = %event_type,
                    message = %message,
                    "Unknown Terraform event"
                );
            }
        }
    }

    let elapsed = start.elapsed().as_secs();
    let resource_count = resources.len();
    tracing::info!(
        event = "tf.watch.complete",
        source = %detected_source,
        resources_processed = resource_count,
        errors = errors,
        elapsed_secs = elapsed,
        "Watch complete"
    );

    println!();
    if errors > 0 {
        println!(
            "  {} Watched {} resource(s), {} error(s) in {}s",
            "!".red().bold(),
            resource_count,
            errors,
            elapsed
        );
    } else {
        println!(
            "  {} Watched {} resource(s) in {}s",
            "ok".green().bold(),
            resource_count,
            elapsed
        );
    }

    Ok(())
}

async fn cmd_history(cli: &Cli, address: &str, limit: usize, json: bool) -> Result<()> {
    let backend = open_backend_read(&cli.working_dir).await?;
    backend.initialize_read().await?;

    let ws = selected_workspace(cli, &*backend).await?;
    report_crashes(cli, &*backend, &ws.id).await?;

    // One row past the limit tells whether there are more.
    let mut entries = backend
        .get_resource_history(&ws.id, address, limit.saturating_add(1))
        .await?;
    let more = entries.len() > limit;
    entries.truncate(limit);

    // Sensitive values are masked as `state show` masks them: by the resource's marks. Rows
    // written from 0.5.0 on are stored masked; for older rows of a resource no longer in
    // state (no marks left) a value of any resource's sensitive attribute is masked where it
    // shows, as a safety net that only hides text.
    let (marks, secrets) = match backend.get_resource(&ws.id, address).await? {
        // The schema's marks too: a row imported from Terraform 1.5 state has none yet.
        Some(r) => (
            shown_marks(cli, &r).await,
            executor::engine::Secrets::new(&[])?,
        ),
        None => (Vec::new(), state_secrets(&*backend, &ws.id).await?),
    };
    for entry in &mut entries {
        if let Some(attrs) = entry
            .attributes_json
            .as_deref()
            .and_then(|s| serde_json::from_str(s).ok())
        {
            let shown = executor::engine::history_masked(&attrs, &marks, &secrets);
            entry.attributes_json = Some(serde_json::to_string(&shown)?);
        }
    }

    if entries.is_empty() {
        println!("\nNo history found for {}.", address.bold());
        println!(
            "History is recorded when resources are created, updated, or destroyed via {}.",
            "oxid apply".cyan()
        );
        println!();
        return Ok(());
    }

    if json {
        let json_val = serde_json::to_string_pretty(&entries)?;
        println!("{}", json_val);
        return Ok(());
    }

    println!();
    println!(
        "{}  Change history for {}",
        "📋".bold(),
        address.bold().cyan()
    );
    println!();

    // Parse all entries' attributes upfront for diffing. A `replace-provider` row holds the
    // provider before and after, not the object: shown as such, and not diffed.
    let replaced =
        |e: &state::models::ResourceHistory| e.action == state::models::action::REPLACE_PROVIDER;
    let parsed_entries: Vec<Option<serde_json::Value>> = entries
        .iter()
        .map(|e| {
            e.attributes_json
                .as_ref()
                .filter(|_| !replaced(e))
                .and_then(|s| serde_json::from_str(s).ok())
        })
        .collect();

    for (i, entry) in entries.iter().enumerate() {
        let action_display = match entry.action.as_str() {
            "create" => "+  create".green(),
            "update" => "~  update".yellow(),
            "delete" => "-  delete".red(),
            "replace-destroy" => "-/+ replace".magenta(),
            "replace-create" => "+  replace".magenta(),
            "taint" => "!  taint".yellow(),
            "untaint" => "!  untaint".yellow(),
            other => other.normal(),
        };

        // Relative time
        let relative = if let Ok(ts) = chrono::DateTime::parse_from_rfc3339(&entry.captured_at) {
            let ago = chrono::Utc::now().signed_duration_since(ts);
            if ago.num_days() > 0 {
                format!("{}d ago", ago.num_days())
            } else if ago.num_hours() > 0 {
                format!("{}h ago", ago.num_hours())
            } else if ago.num_minutes() > 0 {
                format!("{}m ago", ago.num_minutes())
            } else {
                "just now".to_string()
            }
        } else {
            String::new()
        };

        // Resource ID from attributes
        let resource_id = parsed_entries[i]
            .as_ref()
            .and_then(|a| a.get("id"))
            .and_then(|v| v.as_str())
            .unwrap_or("");

        println!(
            "  {} {} {}",
            entry.captured_at.dimmed(),
            action_display,
            format!("({})", relative).dimmed()
        );

        if !resource_id.is_empty() {
            println!("    id: {}", resource_id.dimmed());
        }
        if replaced(entry) {
            let change: serde_json::Value = (entry.attributes_json.as_deref())
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_default();
            let side = |k: &str| change[k].as_str().unwrap_or("?").to_string();
            println!("    provider: {} → {}", side("from"), side("to").dimmed());
        }

        if let Some(ref attrs) = parsed_entries[i] {
            // Show key attributes based on what's present
            for key in &[
                "instance_type",
                "cidr_block",
                "desired_size",
                "max_size",
                "min_size",
                "size",
                "disk_size",
                "engine",
                "engine_version",
            ] {
                if let Some(val) = attrs.get(*key) {
                    if !val.is_null() {
                        let val_str = match val {
                            serde_json::Value::String(s) => s.clone(),
                            other => other.to_string(),
                        };
                        println!("    {}: {}", key, val_str.dimmed());
                    }
                }
            }

            // Show tags
            if let Some(tags) = attrs.get("tags") {
                if !tags.is_null() && tags != &serde_json::json!({}) {
                    println!(
                        "    tags: {}",
                        serde_json::to_string(tags).unwrap_or_default().dimmed()
                    );
                }
            }

            // Diff against previous entry (next in array since sorted DESC)
            let previous = (entries.iter().zip(&parsed_entries).skip(i + 1))
                .find(|(e, _)| !replaced(e))
                .and_then(|(_, p)| p.as_ref());
            if let Some(prev_attrs) = previous {
                let mut changes: Vec<String> = Vec::new();

                // Diff tags specifically
                let curr_tags = attrs.get("tags").cloned().unwrap_or(serde_json::json!({}));
                let prev_tags = prev_attrs
                    .get("tags")
                    .cloned()
                    .unwrap_or(serde_json::json!({}));
                if let (Some(curr_map), Some(prev_map)) =
                    (curr_tags.as_object(), prev_tags.as_object())
                {
                    for (k, v) in curr_map {
                        match prev_map.get(k) {
                            None => changes.push(format!(
                                "{}",
                                format!("+ tag \"{}\" = \"{}\"", k, v.as_str().unwrap_or(""))
                                    .green()
                            )),
                            Some(prev_v) if prev_v != v => changes.push(format!(
                                "{}",
                                format!(
                                    "~ tag \"{}\" = \"{}\" → \"{}\"",
                                    k,
                                    prev_v.as_str().unwrap_or(""),
                                    v.as_str().unwrap_or("")
                                )
                                .yellow()
                            )),
                            _ => {}
                        }
                    }
                    for k in prev_map.keys() {
                        if !curr_map.contains_key(k) {
                            changes.push(format!(
                                "{}",
                                format!(
                                    "- tag \"{}\" = \"{}\"",
                                    k,
                                    prev_map[k].as_str().unwrap_or("")
                                )
                                .red()
                            ));
                        }
                    }
                }

                // Diff key scalar attributes
                for key in &[
                    "instance_type",
                    "cidr_block",
                    "desired_size",
                    "max_size",
                    "min_size",
                    "size",
                    "disk_size",
                ] {
                    let curr_val = attrs.get(*key);
                    let prev_val = prev_attrs.get(*key);
                    if curr_val != prev_val {
                        if let (Some(c), Some(p)) = (curr_val, prev_val) {
                            if !c.is_null() || !p.is_null() {
                                changes.push(format!(
                                    "{}",
                                    format!("~ {} = {} → {}", key, p, c).yellow()
                                ));
                            }
                        }
                    }
                }

                if !changes.is_empty() {
                    println!("    {}", "changes:".dimmed());
                    for change in &changes {
                        println!("      {}", change);
                    }
                }
            }
        }
        println!();
    }

    println!();
    if more {
        println!(
            "  {} entries shown (use {} for more)",
            entries.len(),
            format!("-n {}", limit.max(25).saturating_mul(2)).cyan()
        );
    } else {
        println!("  {} entries shown", entries.len());
    }
    println!();

    Ok(())
}

async fn cmd_blast_radius(
    cli: &Cli,
    resource: Option<&str>,
    plan_mode: bool,
    state_filter: bool,
    reverse: bool,
) -> Result<()> {
    if !plan_mode && resource.is_none() {
        bail!("Either provide a resource address or use --plan to auto-detect changed resources.");
    }

    let workspace = load_selected_workspace(cli)?;
    let rows = rows_for_graph(cli).await?;
    let built = executor::engine::state_graph(&workspace, &rows, false)?;
    let (graph, node_map) = (built.graph, built.nodes);

    // Build both directions: dependents (downstream) and dependencies (upstream)
    let mut dependents: std::collections::HashMap<
        petgraph::graph::NodeIndex,
        Vec<petgraph::graph::NodeIndex>,
    > = std::collections::HashMap::new();
    let mut dependencies: std::collections::HashMap<
        petgraph::graph::NodeIndex,
        Vec<petgraph::graph::NodeIndex>,
    > = std::collections::HashMap::new();
    for edge in graph.edge_indices() {
        if let Some((from, to)) = graph.edge_endpoints(edge) {
            dependents.entry(from).or_default().push(to);
            dependencies.entry(to).or_default().push(from);
        }
    }

    // Choose traversal direction
    let adjacency = if reverse { &dependencies } else { &dependents };

    // Open backend once if needed for --state or --plan
    let backend: Option<Box<dyn StateBackend>> = if state_filter || plan_mode {
        let b = open_backend_read(&cli.working_dir).await?;
        b.initialize_read().await?;
        Some(b)
    } else {
        None
    };

    // Collect deployed addresses for --state filtering
    let deployed_addresses: Option<std::collections::HashSet<String>> = if state_filter {
        let b = backend.as_ref().unwrap();
        let ws = selected_workspace(cli, &**b).await?;
        let resources = b
            .list_resources(&ws.id, &crate::state::models::ResourceFilter::default())
            .await?;
        Some(resources.iter().map(|r| r.address.clone()).collect())
    } else {
        None
    };

    // Determine target resources
    let target_addresses: Vec<String> = if plan_mode {
        let b = backend.as_ref().unwrap();
        let ws = selected_workspace(cli, &**b).await?;
        let pm = Arc::new(provider_manager(&cli.working_dir));
        let engine = ResourceEngine::new(pm, cli.parallelism).working_dir(&cli.working_dir);
        let plan = engine
            .plan(&workspace, &**b, &ws.id, &PlanOptions::default())
            .await?;
        engine.shutdown().await?;

        if plan.creates == 0 && plan.updates == 0 && plan.deletes == 0 && plan.replaces == 0 {
            println!(
                "\n{}",
                "No changes detected. Infrastructure is up-to-date.".green()
            );
            return Ok(());
        }

        output::formatter::print_resource_plan(&plan, &[]);
        println!();

        plan.changes
            .iter()
            .filter(|c| c.action != executor::engine::ResourceAction::NoOp)
            .map(|c| c.address.clone())
            .collect()
    } else {
        vec![resource.unwrap().to_string()]
    };

    // Process each target resource
    let mut grand_total = 0usize;
    for target in &target_addresses {
        let start_indices: Vec<petgraph::graph::NodeIndex> =
            if let Some(&idx) = node_map.get(target.as_str()) {
                // Exact match (e.g. "aws_vpc.main" or "aws_subnet.public[0]")
                vec![idx]
            } else {
                // Try base address match (e.g. "aws_subnet.public" matches "aws_subnet.public[0]")
                let by_base: Vec<_> = node_map
                    .iter()
                    .filter(|(addr, _)| {
                        let node = &graph[*node_map.get(addr.as_str()).unwrap()];
                        node.base_address() == target.as_str()
                    })
                    .map(|(_, &idx)| idx)
                    .collect();
                if !by_base.is_empty() {
                    by_base
                } else {
                    // Try resource type match (e.g. "aws_subnet" matches all aws_subnet.*)
                    node_map
                        .values()
                        .filter(|&&idx| match &graph[idx] {
                            dag::resource_graph::DagNode::Resource { resource_type, .. } => {
                                resource_type == target.as_str()
                            }
                            dag::resource_graph::DagNode::DataSource { resource_type, .. } => {
                                resource_type == target.as_str()
                            }
                            _ => false,
                        })
                        .copied()
                        .collect()
                }
            };

        if start_indices.is_empty() {
            if !plan_mode {
                bail!(
                    "Resource '{}' not found in the dependency graph.\nRun 'oxid graph' to see all resources.",
                    target
                );
            }
            continue;
        }

        // BFS with depth tracking
        let mut depth_map: std::collections::HashMap<petgraph::graph::NodeIndex, usize> =
            std::collections::HashMap::new();
        let mut queue: std::collections::VecDeque<(petgraph::graph::NodeIndex, usize)> =
            std::collections::VecDeque::new();
        for &start_idx in &start_indices {
            queue.push_back((start_idx, 0));
        }
        while let Some((node, depth)) = queue.pop_front() {
            if let Some(neighbors) = adjacency.get(&node) {
                for &neighbor in neighbors {
                    if !depth_map.contains_key(&neighbor) && !start_indices.contains(&neighbor) {
                        // A barrier only orders: what comes after it is one step away.
                        let next = depth + usize::from(!graph[neighbor].is_barrier());
                        depth_map.insert(neighbor, next);
                        // A barrier first, at its depth: each depth is then the fewest steps.
                        match next == depth {
                            true => queue.push_front((neighbor, next)),
                            false => queue.push_back((neighbor, next)),
                        }
                    }
                }
            }
        }
        depth_map.retain(|&idx, _| !graph[idx].is_barrier());

        // Apply --state filter
        if let Some(ref deployed) = deployed_addresses {
            depth_map.retain(|&idx, _| {
                let node = &graph[idx];
                match node {
                    dag::resource_graph::DagNode::Output { .. } => true,
                    _ => deployed.contains(node.address()),
                }
            });
        }

        let target_label = if start_indices.len() == 1 {
            graph[start_indices[0]].address().to_string()
        } else {
            target.clone()
        };

        let direction_label = if reverse {
            "Dependencies of"
        } else {
            "Blast radius for"
        };

        println!();
        println!(
            "{}  {} {}",
            if reverse { "🔍" } else { "💥" }.bold(),
            direction_label,
            target_label.bold().cyan()
        );
        println!();

        if depth_map.is_empty() {
            if reverse {
                println!(
                    "  {} No upstream dependencies — this is a root resource.",
                    "✓".green()
                );
            } else {
                println!(
                    "  {} No other resources depend on this resource.",
                    "✓".green()
                );
                println!(
                    "  Changes to {} are isolated — safe to modify.",
                    target_label
                );
            }
            println!();
            continue;
        }

        let total = depth_map.len();
        grand_total += total;
        let max_depth = depth_map.values().copied().max().unwrap_or(0);

        if !reverse {
            let severity = if total >= 10 {
                "HIGH".red().bold()
            } else if total >= 5 {
                "MEDIUM".yellow().bold()
            } else {
                "LOW".green().bold()
            };
            println!(
                "  Severity: {}  ({} resources, {} levels deep)",
                severity, total, max_depth
            );
        } else {
            println!(
                "  {} upstream dependencies, {} levels deep",
                total.to_string().bold(),
                max_depth
            );
        }
        println!();

        // Type summary
        let mut type_counts: std::collections::BTreeMap<String, usize> =
            std::collections::BTreeMap::new();
        for &idx in depth_map.keys() {
            let node = &graph[idx];
            let type_name = match node {
                dag::resource_graph::DagNode::Resource { resource_type, .. } => {
                    resource_type.clone()
                }
                dag::resource_graph::DagNode::DataSource { resource_type, .. } => {
                    format!("data.{}", resource_type)
                }
                dag::resource_graph::DagNode::Ephemeral { resource_type, .. } => {
                    format!("ephemeral.{resource_type}")
                }
                dag::resource_graph::DagNode::Output { .. }
                | dag::resource_graph::DagNode::Barrier { .. }
                | dag::resource_graph::DagNode::Check { .. } => "output".to_string(),
            };
            *type_counts.entry(type_name).or_insert(0) += 1;
        }
        print!("  Types: ");
        let type_strs: Vec<String> = type_counts
            .iter()
            .map(|(t, c)| format!("{} {}", c, t))
            .collect();
        println!("{}", type_strs.join(", "));
        println!();

        // Group by depth level
        let mut by_depth: std::collections::BTreeMap<
            usize,
            Vec<(petgraph::graph::NodeIndex, &str)>,
        > = std::collections::BTreeMap::new();
        for (&idx, &depth) in &depth_map {
            by_depth
                .entry(depth)
                .or_default()
                .push((idx, graph[idx].address()));
        }

        for (depth, mut entries) in by_depth {
            entries.sort_by_key(|(_, addr)| *addr);
            let level_label = if reverse {
                if depth == 1 {
                    "direct dependency"
                } else {
                    "transitive dependency"
                }
            } else if depth == 1 {
                "direct dependent"
            } else {
                "transitive dependent"
            };
            println!(
                "  {} Depth {} — {} ({} resources):",
                "▸".yellow(),
                depth,
                level_label.dimmed(),
                entries.len()
            );
            for (idx, addr) in &entries {
                let symbol = match &graph[*idx] {
                    dag::resource_graph::DagNode::Resource { .. } => "~".yellow(),
                    dag::resource_graph::DagNode::DataSource { .. } => "~".blue(),
                    dag::resource_graph::DagNode::Output { .. }
                    | dag::resource_graph::DagNode::Barrier { .. }
                    | dag::resource_graph::DagNode::Check { .. }
                    | dag::resource_graph::DagNode::Ephemeral { .. } => "~".dimmed(),
                };
                let kind = match &graph[*idx] {
                    dag::resource_graph::DagNode::Output { .. } => " (output)".dimmed(),
                    dag::resource_graph::DagNode::DataSource { .. } => " (data)".dimmed(),
                    _ => "".normal(),
                };
                println!("    {} {}{}", symbol, addr, kind);
            }
            println!();
        }

        if reverse {
            println!(
                "  {} {} depends on {} upstream resource(s).",
                "ℹ".blue(),
                target_label.bold(),
                total
            );
        } else {
            println!(
                "  {} Changing {} may affect {} other resource(s) across {} level(s).",
                "⚠".yellow(),
                target_label.bold(),
                total,
                max_depth
            );
        }
    }

    if plan_mode && target_addresses.len() > 1 {
        println!();
        let overall_severity = if grand_total >= 20 {
            "HIGH".red().bold()
        } else if grand_total >= 10 {
            "MEDIUM".yellow().bold()
        } else {
            "LOW".green().bold()
        };
        println!(
            "  {} Overall blast radius: {} — {} changed resource(s), {} total dependent(s)",
            "📊".bold(),
            overall_severity,
            target_addresses.len(),
            grand_total
        );
    }
    println!();

    Ok(())
}

/// `oxid version [-json]`, as `tofu version`: the providers are those in the lock file.
fn cmd_version(json: bool) -> Result<()> {
    // An unreadable lock file lists no providers, as in OpenTofu.
    let lock = provider::lockfile::LockFile::load(Path::new(provider::lockfile::LOCK_FILE_NAME))
        .unwrap_or_default();
    let (os, arch) = provider::registry::detect_platform();
    let platform = format!("{os}_{arch}");
    let version = env!("CARGO_PKG_VERSION");
    if json {
        // A struct keeps OpenTofu's field order.
        #[derive(serde::Serialize)]
        struct Version<'a> {
            /// The OpenTofu language version oxid follows: what wrappers checking a minimum
            /// Terraform version compare.
            terraform_version: &'a str,
            oxid_version: &'a str,
            platform: &'a str,
            provider_selections: std::collections::BTreeMap<&'a str, &'a str>,
        }
        let out = Version {
            terraform_version: config::loader::OPENTOFU_LANGUAGE_VERSION,
            oxid_version: version,
            platform: &platform,
            provider_selections: (lock.providers.iter())
                .map(|(address, p)| (address.as_str(), p.version.as_str()))
                .collect(),
        };
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }
    println!(
        "oxid v{version}\ncompatible with OpenTofu v{}\non {platform}",
        config::loader::OPENTOFU_LANGUAGE_VERSION
    );
    for (address, p) in &lock.providers {
        println!("+ provider {address} v{}", p.version);
    }
    Ok(())
}

async fn cmd_providers(cli: &Cli) -> Result<()> {
    let workspace = load_selected_workspace(cli)?;
    let providers = configured_providers(&workspace);
    if providers.is_empty() {
        println!("{}", "No providers required by the configuration.".dimmed());
        cli_json::emit(cli_json::Providers { providers: vec![] });
        return Ok(());
    }
    let pm = provider_manager(&cli.working_dir);
    let lock = provider::lockfile::LockFile::load(Path::new(provider::lockfile::LOCK_FILE_NAME))?;
    println!();
    println!("{}", "Providers required by configuration".bold().cyan());
    println!("{}", "─".repeat(50));
    let mut unlocked = false;
    let mut entries = Vec::new();
    for (source, constraint) in providers.values() {
        let address = pm.instance_key(source)?;
        entries.push(cli_json::ProviderEntry {
            address: address.clone(),
            constraint: constraint.clone(),
            locked_version: lock.providers.get(&address).map(|l| l.version.to_string()),
        });
        let constraint = constraint.as_deref().unwrap_or("any version");
        match lock.providers.get(&address) {
            Some(locked) => println!(
                "  {} {} {} locked {}",
                "✓".green(),
                address.bold(),
                format!("({constraint})").dimmed(),
                locked.version
            ),
            None => {
                unlocked = true;
                println!(
                    "  {} {} {} not installed",
                    "-".yellow(),
                    address.bold(),
                    format!("({constraint})").dimmed()
                );
            }
        }
    }
    println!();
    if unlocked {
        println!(
            "{}",
            "Run 'oxid init' to install the missing providers.".dimmed()
        );
    }
    cli_json::emit(cli_json::Providers { providers: entries });
    Ok(())
}

/// The managed resources of the workspace: drift, as plan, reads data sources again rather
/// than comparing the rows a Terraform state imported for them.
async fn managed_rows(backend: &dyn StateBackend, ws_id: &str) -> Result<Vec<ResourceState>> {
    let rows = backend
        .list_resources(ws_id, &ResourceFilter::default())
        .await?;
    Ok((rows.into_iter())
        .filter(|r| r.resource_mode != "data" && !executor::engine::is_data_address(&r.address))
        .collect())
}

async fn cmd_drift(cli: &Cli, refresh: bool) -> Result<()> {
    let workspace = load_selected_workspace(cli)?;
    let backend = open_backend_read(&cli.working_dir).await?;
    backend.initialize_read().await?;

    let ws = selected_workspace(cli, &*backend).await?;
    cmd::guard::watch(cli, &*backend, &ws).await?;

    // Collect attribute-level drift: (address, vec of (attr_name, stored_val, cloud_val))
    let mut attribute_drifts: Vec<(String, Vec<AttrDrift>)> = Vec::new();
    let mut deleted_resources: Vec<String> = Vec::new();
    let mut refresh_failed: Vec<String> = Vec::new();

    // Refresh from cloud to detect attribute-level drift
    if refresh {
        println!("{}", "Refreshing state from providers...".dimmed());
        let pm = Arc::new(provider_manager(&cli.working_dir));
        let engine = ResourceEngine::new(pm, cli.parallelism);

        // Initialize and configure providers (connect, get schema, configure with region/creds)
        engine.initialize_providers(&workspace).await?;

        // Read each resource from the provider, compare, and update state
        let resources = managed_rows(&*backend, &ws.id).await?;
        // The provider instance comes from the config where the resource is still in it:
        // rows written before aliases were supported store the source without its alias.
        // A config the DAG cannot be built from still gets drift from state alone.
        let config_sources: std::collections::HashMap<String, String> =
            match executor::engine::state_graph(&workspace, &resources, false)
                .map(|b| (b.graph, b.nodes))
            {
                Err(e) => {
                    tracing::warn!(error = %format!("{e:#}"), "Cannot map resources to provider configurations; using the providers stored in state");
                    Default::default()
                }
                Ok((graph, _)) => graph
                    .node_weights()
                    .filter_map(|n| match n {
                        dag::resource_graph::DagNode::Resource {
                            address,
                            provider_source,
                            ..
                        } => Some((address.clone(), provider_source.clone())),
                        _ => None,
                    })
                    .collect(),
            };

        // Read resources concurrently (at most --parallelism at once), in state order.
        use futures::StreamExt;
        let pm = engine.provider_manager();
        let reads: Vec<_> = futures::stream::iter(resources.iter().filter_map(|r| {
            let source = config_sources
                .get(&r.address)
                .cloned()
                .unwrap_or_else(|| state::models::provider_instance(&r.provider_source));
            (!source.is_empty()).then_some((r, source))
        }))
        .map(|(resource, source)| async move {
            let source = &source;
            let read = async {
                let stored = executor::engine::StoredInstance::from_row(resource)?;
                let schema = pm
                    .get_resource_schema(source, &resource.resource_type)
                    .await
                    .ok()
                    .flatten();
                // In the provider's current schema, so upgraded attributes are not drift
                let (stored_state, _) = executor::engine::upgrade_stored(
                    pm,
                    source,
                    &resource.resource_type,
                    &stored,
                    schema.as_deref(),
                )
                .await?;
                // Pad with schema so ReadResource gets all required attributes
                let padded_state = match schema {
                    Some(ref schema) => {
                        executor::engine::build_full_resource_config(&stored_state, schema)
                    }
                    None => stored_state.clone(),
                };
                let read = pm
                    .read_resource(
                        source,
                        &resource.resource_type,
                        &padded_state,
                        &stored.private,
                    )
                    .await?;
                // Masked as the schema marks them too (rows imported without marks), each
                // mark ended at a set (see `set_safe_marks`).
                let mut marks = resource.sensitive_attrs.clone();
                marks.extend(
                    schema
                        .as_deref()
                        .map(executor::engine::schema_sensitive_keys)
                        .unwrap_or_default(),
                );
                let marks =
                    state::models::set_safe_marks(&marks, schema.as_deref(), Some(&stored_state));
                anyhow::Ok((stored_state, read.new_state, marks))
            }
            .await;
            (resource, read)
        })
        .buffered(cli.parallelism.max(1))
        .collect()
        .await;

        let mut refreshed = 0;
        // Masked by marks, and, as in plans, wherever a sensitive variable's value shows.
        // (When the variables cannot be evaluated, as warned above, marks alone mask.)
        let secrets = executor::engine::build_variable_defaults(&workspace)
            .map(|vars| executor::engine::sensitive_values(&workspace, &vars))
            .unwrap_or_default();
        let secrets = executor::engine::Secrets::new(&secrets)?;
        for (resource, read) in reads {
            match read {
                Ok((stored_state, Some(cloud_state), marks)) => {
                    // Compare stored state vs cloud state — read-only, don't update DB
                    // Dynamic values by their values (rows of earlier versions hold them
                    // plain), as `state show` shows them.
                    let (mut stored_state, mut cloud_state) = (stored_state, cloud_state);
                    crate::cty::json::strip_wrappers(&mut stored_state);
                    crate::cty::json::strip_wrappers(&mut cloud_state);
                    let mut changed_attrs = diff_attributes(&stored_state, &cloud_state);
                    // Sensitive values are shown masked, as in `state show`.
                    let marks = &marks;
                    for (attr, stored_val, cloud_val) in &mut changed_attrs {
                        let masked = |state| {
                            executor::engine::masked_at(state, attr, marks, &secrets)
                                .map(|v| format_drift_value(&v))
                        };
                        if let Some(shown) = masked(&stored_state) {
                            *stored_val = shown;
                        }
                        if let Some(shown) = masked(&cloud_state) {
                            *cloud_val = shown;
                        }
                    }
                    if !changed_attrs.is_empty() {
                        attribute_drifts.push((resource.address.clone(), changed_attrs));
                    }
                    refreshed += 1;
                }
                Ok((_, None, _)) => {
                    // Resource deleted outside of oxid
                    deleted_resources.push(resource.address.clone());
                }
                Err(e) => {
                    tracing::warn!(
                        address = %resource.address,
                        error = %e,
                        "Failed to refresh resource"
                    );
                    refresh_failed.push(resource.address.clone());
                }
            }
        }

        engine.shutdown().await?;
        if refreshed > 0 {
            println!("  {} Refreshed {} resource(s).\n", "✓".green(), refreshed);
        }
    }

    // Compare config vs state for address-level drift
    let resources = managed_rows(&*backend, &ws.id).await?;

    // Resources in config: every instance, in every module instance, as plan expands them
    // (a `count` / `for_each` waiting for a data source: the instances state holds). What
    // plan refuses (a sensitive or unknown `for_each`) drift refuses too.
    let config_addresses: std::collections::HashSet<String> =
        executor::engine::state_graph(&workspace, &resources, false)?
            .graph
            .node_weights()
            .filter(|n| matches!(n, dag::resource_graph::DagNode::Resource { .. }))
            .map(|n| n.address().to_string())
            .filter(|a| !executor::engine::is_data_address(a))
            .collect();

    // Resources in state
    let state_addresses: std::collections::HashSet<String> =
        resources.iter().map(|r| r.address.clone()).collect();

    let mut drifts: Vec<(String, String, String)> = Vec::new();

    // New in config, not in state
    for addr in config_addresses.difference(&state_addresses) {
        drifts.push((
            "+".to_string(),
            addr.clone(),
            "new resource in config".to_string(),
        ));
    }

    // In state, not in config (resources deleted from cloud are listed below, once)
    for addr in state_addresses.difference(&config_addresses) {
        if deleted_resources.contains(addr) {
            continue;
        }
        drifts.push((
            "-".to_string(),
            addr.clone(),
            "in state but not in config".to_string(),
        ));
    }

    let has_drift =
        !drifts.is_empty() || !attribute_drifts.is_empty() || !deleted_resources.is_empty();
    emit_drift(
        &resources,
        &drifts,
        &deleted_resources,
        &attribute_drifts,
        refresh_failed,
    );

    if !has_drift {
        output::formatter::print_success("No drift detected. Infrastructure is in sync.");
    } else {
        let total = drifts.len() + attribute_drifts.len() + deleted_resources.len();
        println!();
        println!(
            "{}",
            format!(
                "Drift Detected ({} issue{})",
                total,
                if total == 1 { "" } else { "s" }
            )
            .bold()
            .yellow()
        );
        println!("{}", "─".repeat(70));

        // Address-level drift (new in config / missing from config)
        for (icon, addr, detail) in &drifts {
            let colored_icon = match icon.as_str() {
                "+" => "+".green().to_string(),
                "-" => "-".red().to_string(),
                _ => icon.to_string(),
            };
            println!("  {} {} {}", colored_icon, addr.bold(), detail.dimmed());
        }

        // Resources deleted from cloud
        for addr in &deleted_resources {
            println!(
                "  {} {} {}",
                "-".red(),
                addr.bold(),
                "deleted outside of oxid".red()
            );
        }

        // Attribute-level drift with values
        for (addr, changes) in &attribute_drifts {
            println!("  {} {}", "~".yellow(), addr.bold());
            for (attr, stored_val, cloud_val) in changes {
                println!(
                    "      {} {}: {} {} {}",
                    "~".yellow(),
                    attr.cyan(),
                    stored_val.red(),
                    "→".dimmed(),
                    cloud_val.green(),
                );
            }
        }

        println!("{}", "─".repeat(70));
        println!();
        // Exit status 2 means drift, as `plan -detailed-exitcode` signals changes.
        use std::io::Write;
        std::io::stdout().flush()?;
        return Err(ExitStatus(2).into());
    }

    Ok(())
}

/// A drifted attribute as `drift` shows it: (path, stored value, cloud value), masked.
type AttrDrift = (String, String, String);

/// `drift --json`'s payload, in OpenTofu's order of instances: the text output's findings,
/// its attribute values as it shows them (already masked).
fn emit_drift(
    rows: &[ResourceState],
    drifts: &[(String, String, String)],
    deleted: &[String],
    attributes: &[(String, Vec<AttrDrift>)],
    mut refresh_failed: Vec<String>,
) {
    let entry = |address: &str, action, reason, attributes| {
        let (mode, resource_type, name) = match config::address::Address::parse(address) {
            Ok(a) => (a.mode, a.type_, a.name),
            Err(_) => (
                config::address::Mode::Managed,
                address.to_string(),
                String::new(),
            ),
        };
        let provider_name = (rows.iter().find(|r| r.address == address)).map(|r| {
            let instance = row_provider_instance(&r.provider_source);
            executor::engine::provider_fqn(provider::manager::split_instance(&instance).0)
        });
        cli_json::DriftEntry {
            address: address.to_string(),
            mode: match mode {
                config::address::Mode::Data => "data",
                config::address::Mode::Managed => "managed",
            }
            .to_string(),
            resource_type,
            name,
            index: instance_key(address),
            provider_name,
            change: cli_json::DriftChange {
                actions: vec![action],
            },
            reason,
            attributes,
        }
    };
    let mut entries: Vec<cli_json::DriftEntry> = Vec::new();
    for (icon, address, _) in drifts {
        entries.push(match icon.as_str() {
            "+" => entry(address, "create", "not_in_state", vec![]),
            _ => entry(address, "delete", "not_in_configuration", vec![]),
        });
    }
    for address in deleted {
        entries.push(entry(address, "delete", "deleted_outside", vec![]));
    }
    for (address, changes) in attributes {
        let changed = (changes.iter())
            .map(|(path, before, after)| cli_json::DriftAttribute {
                path: path.clone(),
                before: before.clone(),
                after: after.clone(),
            })
            .collect();
        entries.push(entry(address, "update", "changed_outside", changed));
    }
    entries.sort_by_cached_key(|e| output::formatter::tofu_order(&e.address));
    refresh_failed.sort_by_cached_key(|a| output::formatter::tofu_order(a));
    cli_json::emit(cli_json::Drift {
        has_drift: !entries.is_empty(),
        resource_drift: entries,
        refresh_failed,
    });
}

/// Compare two JSON objects and return a list of (attr_name, stored_display, cloud_display) for diffs.
/// Ignores computed/read-only attributes and treats null/[]/{}/"" as equivalent empty values.
fn diff_attributes(
    stored: &serde_json::Value,
    cloud: &serde_json::Value,
) -> Vec<(String, String, String)> {
    let mut changed = Vec::new();

    let stored_obj = match stored.as_object() {
        Some(o) => o,
        None => return changed,
    };
    let cloud_obj = match cloud.as_object() {
        Some(o) => o,
        None => return changed,
    };

    // Check attributes that exist in stored state
    for (key, stored_val) in stored_obj {
        // Skip computed/read-only metadata fields that providers populate
        if key == "id"
            || key == "arn"
            || key.ends_with("_at")
            || key.ends_with("_id")
            || key.ends_with("_arn")
            || key.ends_with("_arns")
            || key == "owner_id"
            || key == "arn_suffix"
            || key == "dns_name"
            || key == "zone_id"
            || key.starts_with("private_")
            || key.starts_with("public_")
            || key == "association_id"
            || key == "network_interface"
            || key == "hosted_zone_id"
            || key == "domain_name"
            || key == "main_route_table_id"
            || key == "default_route_table_id"
            || key == "default_network_acl_id"
            || key == "default_security_group_id"
            || key == "ipv6_association_id"
            || key == "ipv6_cidr_block_network_border_group"
            || key == "instance_state"
            || key == "primary_network_interface_id"
            || key.ends_with("_status")
            || key.ends_with("_state")
        {
            continue;
        }
        if let Some(cloud_val) = cloud_obj.get(key) {
            if !json_values_equal(stored_val, cloud_val) {
                // For nested objects (like tags), drill in and show only changed sub-keys
                if let (Some(stored_map), Some(cloud_map)) =
                    (stored_val.as_object(), cloud_val.as_object())
                {
                    for (sub_key, sub_stored) in stored_map {
                        let sub_cloud = cloud_map.get(sub_key).unwrap_or(&serde_json::Value::Null);
                        if !json_values_equal(sub_stored, sub_cloud) {
                            changed.push((
                                format!("{}.{}", key, sub_key),
                                format_drift_value(sub_stored),
                                format_drift_value(sub_cloud),
                            ));
                        }
                    }
                    // Keys added in cloud but not in stored
                    for (sub_key, sub_cloud) in cloud_map {
                        if !stored_map.contains_key(sub_key) {
                            changed.push((
                                format!("{}.{}", key, sub_key),
                                "(absent)".to_string(),
                                format_drift_value(sub_cloud),
                            ));
                        }
                    }
                } else {
                    changed.push((
                        key.clone(),
                        format_drift_value(stored_val),
                        format_drift_value(cloud_val),
                    ));
                }
            }
        }
    }

    changed
}

/// Format a JSON value for compact drift display.
fn format_drift_value(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::Null => "(null)".to_string(),
        serde_json::Value::String(s) => {
            if s.is_empty() {
                "(empty)".to_string()
            } else if let Some((cut, _)) = s.char_indices().nth(77).filter(|_| s.len() > 80) {
                // On a character boundary: a byte index can split a multibyte character.
                format!("\"{}...\"", &s[..cut])
            } else {
                format!("\"{}\"", s)
            }
        }
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::Array(a) => {
            if a.is_empty() {
                "[]".to_string()
            } else {
                let compact = serde_json::to_string(v).unwrap_or_default();
                if compact.len() > 80 {
                    format!("[{} items]", a.len())
                } else {
                    compact
                }
            }
        }
        serde_json::Value::Object(o) => {
            if o.is_empty() {
                "{}".to_string()
            } else {
                let compact = serde_json::to_string(v).unwrap_or_default();
                if compact.len() > 120 {
                    format!("{{{} keys}}", o.len())
                } else {
                    compact
                }
            }
        }
    }
}

/// Check if a JSON value is "empty" (null, empty string, empty array, empty object).
fn is_empty_value(v: &serde_json::Value) -> bool {
    match v {
        serde_json::Value::Null => true,
        serde_json::Value::String(s) => s.is_empty(),
        serde_json::Value::Array(a) => a.is_empty(),
        serde_json::Value::Object(o) => o.is_empty(),
        _ => false,
    }
}

// ─── Agent mode: secret output (design 0009, 9.1) ───

/// Refused in agent mode (`sensitive_output`): `what` would print a sensitive value in plain
/// text. Not a security boundary (see `agent::mode`); encrypting the state and withholding the
/// key is.
fn refuse_secret_output(what: &str) -> Result<()> {
    if !agent::mode::agent_mode() {
        return Ok(());
    }
    Err(state::error::Refused::error(
        "sensitive_output",
        format!(
            "{what} would print a sensitive value in plain text, and oxid is in agent mode \
             (OXID_AGENT_ID or an agent runtime was detected): a human must read this sensitive \
             output. `oxid output` without a name shows it as <sensitive>."
        ),
    ))
}

/// Whether the plan JSON document `v` (`plan_json`) holds a sensitive value: a true leaf under
/// a `before_sensitive`, `after_sensitive` or `sensitive_values` anywhere (prior state, planned
/// values, changes, drift, data sources), or an output or variable with `sensitive: true`. A
/// remote state's sensitive output, which the document does not mark, is
/// [`refuse_remote_sensitive`]'s.
fn plan_json_has_sensitive(v: &serde_json::Value) -> bool {
    marked_sensitive(v)
}

/// `s` as a JSON string writes it, without the quotes.
fn json_escaped(s: &str) -> String {
    let j = serde_json::to_string(s).unwrap_or_default();
    j.get(1..j.len().saturating_sub(1))
        .unwrap_or_default()
        .to_string()
}

/// [`plan_json_has_sensitive`]'s marks and flags.
fn marked_sensitive(v: &serde_json::Value) -> bool {
    use serde_json::Value;
    fn true_leaf(v: &Value) -> bool {
        match v {
            Value::Bool(b) => *b,
            Value::Array(a) => a.iter().any(true_leaf),
            Value::Object(o) => o.values().any(true_leaf),
            _ => false,
        }
    }
    match v {
        Value::Object(o) => o.iter().any(|(k, v)| match k.as_str() {
            "before_sensitive" | "after_sensitive" | "sensitive_values" => true_leaf(v),
            // An output's or a variable's flag (a resource attribute so named only refuses
            // more).
            "sensitive" => *v == Value::Bool(true),
            _ => marked_sensitive(v),
        }),
        Value::Array(a) => a.iter().any(marked_sensitive),
        _ => false,
    }
}

/// Compare two JSON values for drift.
/// Treats null, "", [], {} as equivalent empty values (AWS provider inconsistency).
fn json_values_equal(a: &serde_json::Value, b: &serde_json::Value) -> bool {
    use serde_json::Value;

    // Both empty → equal (handles null vs [] vs {} vs "")
    if is_empty_value(a) && is_empty_value(b) {
        return true;
    }

    match (a, b) {
        (Value::Null, _) | (_, Value::Null) => false,
        (Value::Bool(a), Value::Bool(b)) => a == b,
        (Value::Number(a), Value::Number(b)) => a.as_f64() == b.as_f64(),
        (Value::String(a), Value::String(b)) => a == b,
        (Value::Array(a), Value::Array(b)) => {
            if a.len() != b.len() {
                return false;
            }
            a.iter().zip(b.iter()).all(|(x, y)| json_values_equal(x, y))
        }
        (Value::Object(a), Value::Object(b)) => {
            // Compare all keys from both sides
            let all_keys: std::collections::HashSet<&String> = a.keys().chain(b.keys()).collect();
            for key in all_keys {
                let val_a = a.get(key).unwrap_or(&Value::Null);
                let val_b = b.get(key).unwrap_or(&Value::Null);
                if !json_values_equal(val_a, val_b) {
                    return false;
                }
            }
            true
        }
        _ => false,
    }
}

async fn cmd_output(cli: &Cli, name: Option<&str>, json: bool, raw: bool) -> Result<()> {
    let backend = open_backend_read(&cli.working_dir).await?;
    backend.initialize_read().await?;

    let ws = selected_workspace(cli, &*backend).await?;

    let outputs = backend.list_outputs(&ws.id, None).await?;
    // A sensitive value that cannot be decrypted (wrong key) fails only where it would be
    // shown in plain form (`--json`); elsewhere it shows as <sensitive>, with a warning.
    for o in outputs
        .iter()
        .filter(|o| name.is_none_or(|n| n == o.output_name))
    {
        if let Some(ref e) = o.decrypt_error {
            if json || raw {
                bail!("{e}");
            }
            eprintln!("{} {e}", "warning:".yellow().bold());
        }
    }

    // Agent mode: no sensitive value in plain text (design 0009, 9.1), also none an output not
    // marked sensitive copies from a marked attribute or a sensitive output.
    let shown = |o: &&state::models::OutputValue| name.is_none_or(|n| n == o.output_name);
    if agent::mode::agent_mode() {
        let secrets = workspace_secrets(&*backend, &ws.id, &outputs).await?;
        let value = |o: &state::models::OutputValue| {
            serde_json::from_str(&o.output_value)
                .unwrap_or_else(|_| serde_json::Value::String(o.output_value.clone()))
        };
        let copied = (outputs.iter().filter(shown))
            .filter(|o| !o.sensitive)
            .find(|o| executor::engine::reveals(&value(o), &secrets));
        if let Some(o) = copied {
            refuse_secret_output(&format!(
                "`oxid output` of \"{}\" (it shows a sensitive value)",
                o.output_name
            ))?;
        }
        // Any value it prints may have come from a remote state's sensitive output.
        let prints = (outputs.iter().filter(shown))
            .any(|o| (!o.sensitive || name.is_some() || json) && !value(o).is_null());
        if prints {
            let what = match (name, json, raw) {
                (Some(n), true, _) => format!("`oxid output -json {n}`"),
                (Some(n), _, true) => format!("`oxid output -raw {n}`"),
                (Some(n), _, _) => format!("`oxid output {n}`"),
                (None, true, _) => "`oxid output -json`".to_string(),
                (None, _, _) => "`oxid output`".to_string(),
            };
            let config = load_selected_workspace(cli).ok();
            refuse_remote_sensitive(&*backend, &ws.id, config.as_ref(), &what).await?;
        }
    }
    if (name.is_some() || json) && outputs.iter().filter(shown).any(|o| o.sensitive) {
        let what = match (name, json, raw) {
            (Some(n), true, _) => format!("`oxid output -json {n}`"),
            (Some(n), _, true) => format!("`oxid output -raw {n}`"),
            (Some(n), _, _) => format!("`oxid output {n}`"),
            (None, _, _) => "`oxid output -json`".to_string(),
        };
        refuse_secret_output(&what)?;
    }

    // If a specific output name is requested
    if let Some(output_name) = name {
        let output = outputs.iter().find(|o| o.output_name == output_name);

        match output {
            Some(o) => {
                if json {
                    // As `terraform output -json NAME`: the value alone.
                    let value: serde_json::Value = serde_json::from_str(&o.output_value)
                        .unwrap_or_else(|_| serde_json::Value::String(o.output_value.clone()));
                    println!("{}", serde_json::to_string_pretty(&value)?);
                } else if raw {
                    // As `tofu output -raw`: sensitive values too, no newline after.
                    let value: serde_json::Value = serde_json::from_str(&o.output_value)
                        .unwrap_or_else(|_| serde_json::Value::String(o.output_value.clone()));
                    match value {
                        serde_json::Value::String(s) => print!("{s}"),
                        serde_json::Value::Number(n) => {
                            print!("{}", executor::eval::number_string(&n))
                        }
                        serde_json::Value::Bool(b) => print!("{b}"),
                        _ => bail!(
                            "Unsupported value for raw output: output \"{}\" is not a string, \
                             number or bool (use --json)",
                            o.output_name
                        ),
                    }
                } else if o.sensitive && o.decrypt_error.is_some() {
                    println!("{} = <sensitive>", o.output_name);
                } else {
                    // Try to parse as JSON for pretty display, else raw string
                    let value: serde_json::Value = serde_json::from_str(&o.output_value)
                        .unwrap_or_else(|_| serde_json::Value::String(o.output_value.clone()));
                    println!("{}", output::formatter::format_output_value(&value, 0));
                }
            }
            None => bail!("Output \"{}\" not found.", output_name),
        }
        return Ok(());
    }

    // List all outputs
    if outputs.is_empty() {
        if !json {
            println!("{}", "No outputs found.".dimmed());
        } else {
            println!("{{}}");
        }
        return Ok(());
    }

    if json {
        // Terraform-compatible JSON format: { "name": { "sensitive": bool, "type": ..., "value": ... } }
        let mut map = serde_json::Map::new();
        for o in &outputs {
            let value: serde_json::Value = serde_json::from_str(&o.output_value)
                .unwrap_or_else(|_| serde_json::Value::String(o.output_value.clone()));
            map.insert(
                o.output_name.clone(),
                serde_json::json!({
                    "sensitive": o.sensitive,
                    "type": state::models::cty_type(&value),
                    "value": value,
                }),
            );
        }
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::Value::Object(map))?
        );
    } else {
        for o in &outputs {
            if o.sensitive {
                println!("{} = <sensitive>", o.output_name);
            } else {
                let value: serde_json::Value = serde_json::from_str(&o.output_value)
                    .unwrap_or_else(|_| serde_json::Value::String(o.output_value.clone()));
                println!(
                    "{} = {}",
                    o.output_name,
                    output::formatter::format_output_value(&value, 0)
                );
            }
        }
    }

    Ok(())
}

/// `validate`; with `json`, the result in the format of `tofu validate -json` (exit status 1
/// when invalid).
fn cmd_validate(cli: &Cli, json: bool) -> Result<()> {
    if !json {
        let (errors, refusals) = validate_config(cli, false)?;
        for r in &refusals {
            eprintln!(
                "{} {}: {} (refused at {})",
                "Warning:".yellow().bold(),
                r.address,
                r.summary,
                r.when
            );
        }
        if !errors.is_empty() {
            dag::validation::print_validation_errors(&errors);
            bail!("Validation failed.");
        }
        output::formatter::print_success("Configuration is valid.");
        return Ok(());
    }
    // Structs: OpenTofu's key order.
    #[derive(serde::Serialize)]
    struct Diagnostic {
        severity: &'static str,
        summary: String,
        detail: String,
    }
    #[derive(serde::Serialize)]
    struct Validated {
        format_version: &'static str,
        valid: bool,
        error_count: usize,
        warning_count: usize,
        diagnostics: Vec<Diagnostic>,
    }
    let error = |(summary, detail)| Diagnostic {
        severity: "error",
        summary,
        detail,
    };
    let (mut diagnostics, warnings): (Vec<Diagnostic>, Vec<Diagnostic>) =
        match validate_config(cli, true) {
            Ok((errors, refusals)) => (
                (errors.iter())
                    .map(|e| {
                        error((
                            "Missing resource instance key".to_string(),
                            format!(
                                "Because {} has \"count\" or \"for_each\" set, its attributes \
                                 must be accessed on specific instances (in {}).",
                                e.ref_address, e.source
                            ),
                        ))
                    })
                    .collect(),
                (refusals.into_iter())
                    .map(|r| Diagnostic {
                        severity: "warning",
                        summary: r.summary,
                        detail: format!("{}: {} (refused at {})", r.address, r.detail, r.when),
                    })
                    .collect(),
            ),
            // The cause as the summary, with where it was found (the contexts) in the detail.
            Err(e) => (
                vec![error((e.root_cause().to_string(), format!("{e:#}")))],
                Vec::new(),
            ),
        };
    let (error_count, warning_count) = (diagnostics.len(), warnings.len());
    let valid = error_count == 0;
    diagnostics.extend(warnings);
    let doc = Validated {
        format_version: "1.0",
        valid,
        error_count,
        warning_count,
        diagnostics,
    };
    println!("{}", serde_json::to_string_pretty(&doc)?);
    if !valid {
        return Err(ExitStatus(1).into());
    }
    Ok(())
}

/// The checks of `validate`: the count/for_each reference errors found, or the first other
/// error; and what a later plan or apply would refuse (design 0009, 8). `quiet`: no progress
/// lines on stdout.
fn validate_config(
    cli: &Cli,
    quiet: bool,
) -> Result<(
    Vec<dag::validation::ValidationError>,
    Vec<executor::preflight::LazyRefusal>,
)> {
    let config_path = Path::new(&cli.config);
    let mode = loader::detect_mode(config_path);

    if !quiet {
        println!("  {} Config format: {:?}", "→".blue(), mode);
    }

    let workspace = loader::load_workspace(config_path)?;
    warn_dev_overrides(&provider_manager(&cli.working_dir), false)?;

    // Providers, resources, data sources and module calls of the whole tree; the root's variables
    // and outputs.
    let tree = executor::engine::config_tree(&workspace);
    let total = |n: fn(&config::types::WorkspaceConfig) -> usize| -> usize {
        tree.iter().map(|(_, ws)| n(ws)).sum()
    };
    if !quiet {
        println!(
            "  {} {} provider(s), {} resource(s), {} data source(s), {} module call(s), {} variable(s), {} output(s)",
            "→".blue(),
            // Every provider the configuration needs: `required_providers` alone counts.
            configured_providers(&workspace).len(),
            total(|ws| ws.resources.len()),
            total(|ws| ws.data_sources.len()),
            total(|ws| ws.modules.len()),
            workspace.variables.len(),
            workspace.outputs.len(),
        );
    }

    executor::eval::check_workspace_static(&workspace)?;

    // As plan refuses them, so a configuration that validates also plans.
    executor::engine::refuse_builtin_unsupported(&workspace)?;

    // Validate provider sources
    for provider in &workspace.providers {
        if provider.source.is_empty() {
            bail!("Provider '{}' has empty source.", provider.name);
        }
    }

    // Validate resource types
    for resource in &workspace.resources {
        if resource.resource_type.is_empty() {
            bail!("Resource '{}' has empty type.", resource.name);
        }
    }

    // Validate depends_on references
    let all_addresses: std::collections::HashSet<String> = workspace
        .resources
        .iter()
        .map(|r| format!("{}.{}", r.resource_type, r.name))
        .collect();

    for resource in &workspace.resources {
        // Data sources, instances, modules, variables and locals are checked when the graph is
        // built.
        let managed = resource.depends_on.iter().filter(|d| {
            !["module.", "data.", "var.", "local."]
                .iter()
                .any(|p| d.starts_with(p))
                && !d.contains('[')
        });
        for dep in managed {
            if !all_addresses.contains(dep) {
                tracing::warn!(
                    resource = format!("{}.{}", resource.resource_type, resource.name),
                    depends_on = %dep,
                    "depends_on references unknown resource"
                );
            }
        }
    }

    // Validate count/for_each references
    Ok((
        dag::validation::validate_count_references(&workspace),
        executor::preflight::lazy_refusals(&workspace),
    ))
}
