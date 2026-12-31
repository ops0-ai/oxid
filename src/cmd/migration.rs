//! `oxid migration`: move a workspace from Terraform or OpenTofu to oxid, and back (design
//! 0010, 14). A workspace migration; a schema migration of oxid's database is `oxid state
//! migrate`. Here: the command line, `freeze`, `abort`, `retire`, `reconfirm`, and the record a
//! `verify` leaves; `cutover`, `handback`, `status` and `bulk` have files of their own.

use anyhow::{Context, Result};
use clap::Subcommand;
use colored::Colorize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::guard::{self, Watched};
use super::verify::{StateCopy, VerifyOptions};
use super::{assess, bulk, cutover, handback, status, verify};
use crate::migration::record::{step, Attestation, MigrationState, Record};
use crate::migration::verify::report::VerifyReport;
use crate::state::backend::StateBackend;
use crate::state::models::Workspace;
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
        /// With -cancel: cancel even though the source holds no state (Terraform may be writing
        /// to another backend; for a human only)
        #[arg(long)]
        source_gone_ok: bool,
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
        #[arg(long = "backend-config", value_name = "PATH_OR_KEY=VALUE")]
        backend_config: Vec<String>,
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
        /// With -adopt-source: take it although it lacks or changes resources oxid holds
        #[arg(long)]
        accept_source: bool,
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
        MigrationCommands::Verify(args) => verify_recorded(cli, args).await,
        // Boxed: their futures hold apply's, sync's and verify's, too large for the main stack in
        // debug builds.
        MigrationCommands::Cutover { .. } => Box::pin(cutover::run(cli, command)).await,
        MigrationCommands::Handback { .. } => Box::pin(handback::run(cli, command)).await,
        MigrationCommands::Status { .. } => status::run(cli, command).await,
        MigrationCommands::Bulk { command } => bulk::run(cli, command).await,
        MigrationCommands::Freeze {
            paused,
            by,
            backend_config,
            ..
        } => freeze(cli, paused, by.as_deref(), backend_config).await,
        MigrationCommands::Retire {
            attest,
            backend_config,
            ..
        } => retire(cli, attest, backend_config).await,
        MigrationCommands::Reconfirm {
            adopt_source,
            accept_source,
            reference,
            backend_config,
            ..
        } => {
            // Before anything is written: reconfirm's verify needs its reference.
            verify::require_reference(reference)?;
            let options = VerifyOptions {
                reference: reference.clone(),
                keep: false,
                backend_config: backend_config.clone(),
            };
            reconfirm(cli, *adopt_source, *accept_source, &options).await
        }
        MigrationCommands::Abort { .. } => abort(cli).await,
    }
}

// ─── Shared by the commands ─────────────────────────────────────────────────

/// oxid's database, to write, and the selected workspace.
pub(crate) async fn open(cli: &Cli) -> Result<(Box<dyn StateBackend>, Workspace)> {
    crate::refuse_uninitialized(&cli.working_dir)?;
    let backend = crate::open_backend(&cli.working_dir).await?;
    backend.initialize().await?;
    let ws = crate::selected_workspace(cli, &*backend).await?;
    Ok((backend, ws))
}

/// Print the record and keep it as the command's JSON document.
pub(crate) fn show(rec: &Record, invalidated: bool, said: &str, extra: Value) {
    show_to(rec, invalidated, said, extra, false)
}

/// [`show`], its line on standard error when `stderr` (standard output holds a state).
pub(crate) fn show_to(rec: &Record, invalidated: bool, said: &str, extra: Value, stderr: bool) {
    let line = format!(
        "\n  {} {said}: workspace migration {} is {}.",
        "✓".green().bold(),
        rec.row.id,
        rec.state
    );
    match stderr {
        true => eprintln!("{line}"),
        false => println!("{line}"),
    }
    let mut doc = json!({ "migration": rec.view(invalidated) });
    if let (Some(d), Value::Object(extra)) = (doc.as_object_mut(), extra) {
        d.extend(extra);
    }
    crate::cli_json::emit(doc);
}

/// The actor of this run, as provenance records it (`-by`'s default).
fn actor() -> String {
    crate::provenance::current()
        .provenance
        .actor
        .clone()
        .or_else(|| crate::provenance::current().provenance.os_user.clone())
        .unwrap_or_else(|| "unknown".into())
}

/// The digest of a verify report, as the record keeps it.
pub(crate) fn report_sha256(report: &VerifyReport) -> String {
    hex::encode(Sha256::digest(
        serde_json::to_vec(report).unwrap_or_default(),
    ))
}

/// `rec` with the last verify set from `report` (its run, when one was recorded).
pub(crate) fn with_verify(mut rec: Record, report: &VerifyReport, run: Option<String>) -> Record {
    rec.verify.run_id = run;
    rec.verify.at = Some(chrono::Utc::now().to_rfc3339());
    rec.verify.serial = Some(report.serial);
    rec.verify.result = Some(report.result.clone());
    rec.verify.report_sha256 = Some(report_sha256(report));
    rec
}

/// Whether oxid's plan of the workspace, with refresh, has no changes: `oxid plan
/// -detailed-exitcode` in a child process with this run's configuration and variables.
pub(crate) async fn plan_is_noop(cli: &Cli) -> Result<bool> {
    let exe = std::env::current_exe().context("Could not find the oxid binary")?;
    let mut cmd = tokio::process::Command::new(exe);
    cmd.arg("-c")
        .arg(&cli.config)
        .arg("-w")
        .arg(&cli.working_dir);
    for v in &cli.var {
        cmd.arg("-var").arg(v);
    }
    for f in &cli.var_file {
        cmd.arg("-var-file").arg(f);
    }
    cmd.args(["plan", "-detailed-exitcode", "-input=false"]);
    let status = cmd.status().await.context("Could not run `oxid plan`")?;
    match status.code() {
        Some(0) => Ok(true),
        Some(2) => Ok(false),
        _ => anyhow::bail!("`oxid plan -detailed-exitcode` failed ({status}): see its output"),
    }
}

/// `migration_precondition` `noop_plan`.
pub(crate) fn not_noop(ws: &Workspace, what: &str, details: serde_json::Value) -> anyhow::Error {
    guard::precondition(
        "noop_plan",
        format!(
            "oxid's plan of workspace \"{}\" with refresh has changes: {what}. Nothing was \
             changed.",
            ws.name
        ),
        details,
    )
}

/// `migration_precondition` `verify`.
pub(crate) fn not_verified(ws: &Workspace, report: &VerifyReport) -> anyhow::Error {
    guard::precondition(
        "verify",
        format!(
            "OpenTofu's and oxid's plans of workspace \"{}\" at serial {} are {}, not equal or \
             accepted (see the report above; `-accepted FILE` lists accepted differences).",
            ws.name, report.serial, report.result
        ),
        json!({ "result": report.result, "serial": report.serial }),
    )
}

// ─── verify (5.2) ───────────────────────────────────────────────────────────

/// `oxid migration verify`, then the result recorded: a `plan` run holding `migration_verify`,
/// and the record's edges (`assessed -> snapshotted -> shadow_verified`; a failing verify
/// after the freeze `-> shadow_verified`, the attestation dropped).
async fn verify_recorded(cli: &Cli, args: &verify::VerifyArgs) -> Result<()> {
    let name = crate::selected_workspace_name(cli)?;
    let held = async {
        let backend = crate::open_backend_as(&cli.working_dir, false, true).await?;
        backend.initialize_read().await?;
        let ws = backend.get_workspace(&name).await?;
        let rec = match &ws {
            Some(ws) => guard::active(&*backend, ws).await?,
            None => None,
        };
        anyhow::Ok((ws, rec))
    };
    // No workspace (or no database): verify says so.
    let (Some(ws), before) = held.await.unwrap_or((None, None)) else {
        return verify::run(cli, args).await;
    };
    let options = VerifyOptions {
        reference: args.reference.clone(),
        keep: args.keep,
        backend_config: args.backend_config.clone(),
    };
    let started = chrono::Utc::now();
    let report = Box::pin(verify::verify(cli, &options, &ws, StateCopy::Export)).await?;
    print!("{}", report.text());
    let recorded = record_verify(cli, &ws, before, &report, &args.backend_config, started);
    if let Err(e) = recorded.await {
        eprintln!(
            "{} the verify was not recorded in the migration record: {e:#}",
            "warning:".yellow().bold()
        );
    }
    crate::cli_json::emit(&report);
    match report.exit_code() {
        0 => Ok(()),
        code => Err(crate::ExitStatus(code).into()),
    }
}

/// The `migration_verify` run of `report`, then the record's edge.
async fn record_verify(
    cli: &Cli,
    ws: &Workspace,
    before: Option<Record>,
    report: &VerifyReport,
    backend_config: &[String],
    started: chrono::DateTime<chrono::Utc>,
) -> Result<()> {
    // Shadow mode needs no record, and a verify without one changes nothing in oxid's database.
    let Some(rec) = before else {
        return Ok(());
    };
    let backend = crate::open_backend_as(&cli.working_dir, false, false).await?;
    backend.initialize().await?;
    // What was verified must still be the workspace: a sync or apply that committed during
    // the verify is not covered by it, and must not be stamped current.
    let now = backend
        .get_workspace(&ws.name)
        .await?
        .context("the workspace is gone")?;
    let written = guard::last_write(&*backend, ws).await?.is_some_and(|r| {
        let at = r.completed_at.as_deref().unwrap_or(&r.started_at);
        crate::migration::record::parse_time(at).is_none_or(|t| t >= started)
    });
    // `ws` was read before the verify began (its export is written one serial above).
    if written || now.serial != ws.serial {
        anyhow::bail!(
            "workspace \"{}\" was written during this verify (serial {} when it began, {} \
             now): run `oxid migration verify` again",
            ws.name,
            ws.serial,
            now.serial
        );
    }
    let passed = report.exit_code() == 0;
    let entry = json!({
        "migration": rec.row.id,
        "result": report.result,
        "serial": report.serial,
        "report_sha256": report_sha256(report),
        "summary": report.summary,
    });
    let run = verify_run(&*backend, ws, entry).await?;
    let rec = with_verify(rec, report, Some(run));
    let from = rec.state;
    let moved = match (from, passed) {
        (MigrationState::Assessed, _) => {
            let mut snap = rec;
            if let Some(fp) = snapshot(cli, backend_config, &*backend, ws).await {
                snap.fingerprints.insert(step::SNAPSHOTTED.into(), fp);
            }
            let snap =
                guard::put(&*backend, ws, &snap, MigrationState::Snapshotted, json!({})).await;
            match (snap, passed) {
                (Ok(s), true) => verified(&*backend, ws, s, report).await,
                (s, _) => s,
            }
        }
        (MigrationState::Snapshotted | MigrationState::ShadowVerified, true)
        | (MigrationState::SourceFrozen, true) => {
            let to = match from {
                MigrationState::SourceFrozen => from,
                _ => MigrationState::ShadowVerified,
            };
            guard::put(&*backend, ws, &rec, to, verify_event(report)).await
        }
        (MigrationState::SourceFrozen, false) => {
            let mut dropped = rec;
            dropped.attestation = None;
            let event = verify_event(report);
            let put = guard::put(
                &*backend,
                ws,
                &dropped,
                MigrationState::ShadowVerified,
                event,
            );
            let put = put.await;
            if put.is_ok() {
                eprintln!(
                    "{} the verify after the freeze did not pass: the freeze is dropped \
                     (shadow_verified); fix the differences, verify again, then `oxid migration \
                     freeze` again.",
                    "warning:".yellow().bold()
                );
            }
            put
        }
        // Before the freeze a verify that does not pass records no edge; after it, cutover
        // records its own.
        _ => return Ok(()),
    };
    match moved {
        Ok(r) if r.state != from => {
            println!(
                "  {} Workspace migration {}: {from} -> {}.",
                "✓".green().bold(),
                r.row.id,
                r.state
            );
            Ok(())
        }
        Ok(_) => Ok(()),
        Err(e) if crate::refusal(&e).is_some_and(|r| r.code == "record_changed") => {
            let now = guard::active(&*backend, ws).await?;
            eprintln!(
                "{} the migration moved to {} during this verify: this verify records nothing \
                 in it.",
                "warning:".yellow().bold(),
                now.map_or("an end".to_string(), |r| r.state.to_string())
            );
            Ok(())
        }
        Err(e) => Err(e),
    }
}

async fn verified(
    backend: &dyn StateBackend,
    ws: &Workspace,
    rec: Record,
    report: &VerifyReport,
) -> Result<Record> {
    let event = verify_event(report);
    guard::put(backend, ws, &rec, MigrationState::ShadowVerified, event).await
}

fn verify_event(report: &VerifyReport) -> Value {
    json!({ "verify": {
        "result": report.result,
        "serial": report.serial,
        "report_sha256": report_sha256(report),
    }})
}

/// A `plan` run holding `migration_verify` (what `status` lists). Returns its id.
pub(crate) async fn verify_run(
    backend: &dyn StateBackend,
    ws: &Workspace,
    entry: Value,
) -> Result<String> {
    let id = uuid::Uuid::new_v4().to_string();
    verify_run_as(backend, ws, &id, entry, None).await?;
    Ok(id)
}

/// [`verify_run`] with the id `id`, and `source` when the verify accepted a new state there
/// (the source an export checks against).
async fn verify_run_as(
    backend: &dyn StateBackend,
    ws: &Workspace,
    id: &str,
    entry: Value,
    source: Option<&crate::state::source::Source>,
) -> Result<()> {
    let mut provenance = crate::with_state_source(crate::run_provenance(None), source);
    let details = provenance.details.get_or_insert_with(|| json!({ "v": 1 }));
    if let Some(d) = details.as_object_mut() {
        d.remove("take_over");
        d.insert("migration_verify".into(), entry);
    }
    let op = crate::state::models::PLAN_OPERATION;
    backend
        .start_run_with_id(&ws.id, id, op, 0, &provenance)
        .await?;
    backend
        .complete_run(id, "succeeded", 0, 0, None, None)
        .await
}

/// The snapshot's fingerprint: the source's version from its metadata (best effort; a
/// workspace without a recorded source has none).
async fn snapshot(
    cli: &Cli,
    backend_config: &[String],
    backend: &dyn StateBackend,
    ws: &Workspace,
) -> Option<crate::migration::record::Fingerprint> {
    let stored = guard::stored_source(backend, ws).await.ok()?;
    let located = guard::locate(cli, backend_config, ws, &stored, None).ok()?;
    let version = located.version().await.ok().flatten()?;
    let read = crate::state::backends::Read {
        source: stored.label.clone(),
        version: Some(version),
        ..Default::default()
    };
    Some(located.fingerprint(&read, &stored))
}

// ─── freeze, abort, retire ──────────────────────────────────────────────────

/// `oxid migration freeze`: `shadow_verified -> source_frozen` with a person's attestation and
/// the source's fingerprint (full read).
async fn freeze(
    cli: &Cli,
    paused: &str,
    by: Option<&str>,
    backend_config: &[String],
) -> Result<()> {
    let paused = guard::attested_text("-paused", paused)?;
    let by = match by {
        Some(by) => guard::attested_text("-by", by)?,
        None => actor(),
    };
    let (backend, ws) = open(cli).await?;
    let backend = &*backend;
    let rec = guard::active(backend, &ws).await?;
    let Some(mut rec) = rec.filter(|r| r.state == MigrationState::ShadowVerified) else {
        return Err(guard::wrong_state(
            &ws,
            guard::active(backend, &ws).await?.as_ref(),
            "shadow_verified (run `oxid migration verify` first)",
            "`oxid migration freeze`",
        ));
    };
    if guard::invalidated(backend, &ws, &rec).await? {
        return Err(guard::precondition(
            "record_current",
            format!(
                "Workspace \"{}\" was written (a sync) after the migration's last verify: run \
                 `oxid migration verify` again, then freeze. Nothing was changed.",
                ws.name
            ),
            json!({}),
        ));
    }
    guard::refuse_old_runner(backend, &ws).await?;
    let stored = guard::stored_source(backend, &ws).await?;
    let kept = rec.watched_fingerprint().and_then(|f| f.partial.clone());
    let located = guard::locate(cli, backend_config, &ws, &stored, kept.as_ref())
        .map_err(|e| fingerprint_error(&ws, &stored.label, e))?;
    let read = located
        .read()
        .await
        .map_err(|e| fingerprint_error(&ws, &stored.label, e))?;
    if read.state.is_none() {
        return Err(fingerprint_error(
            &ws,
            &stored.label,
            anyhow::anyhow!("it holds no state"),
        ));
    }
    let fp = located.fingerprint(&read, &stored);
    let attestation = Attestation {
        by,
        at: chrono::Utc::now().to_rfc3339(),
        paused: Some(paused),
        retired: None,
    };
    rec.attestation = Some(attestation.clone());
    rec.fingerprints
        .insert(step::SOURCE_FROZEN.into(), fp.clone());
    let event = json!({ "attestation": attestation, "fingerprint": fp });
    let rec = guard::put(backend, &ws, &rec, MigrationState::SourceFrozen, event).await?;
    eprintln!(
        "  {} A later `oxid sync` needs `oxid migration verify` again before `oxid migration \
         cutover`.",
        "note:".bold()
    );
    show(&rec, false, "Frozen", json!({}));
    Ok(())
}

/// `migration_precondition` `fingerprint`: the source could not be fingerprinted.
pub(crate) fn fingerprint_error(ws: &Workspace, label: &str, e: anyhow::Error) -> anyhow::Error {
    guard::precondition(
        "fingerprint",
        format!(
            "The source of workspace \"{}\" ({label}) could not be read: {e:#}. Nothing was \
             changed.",
            ws.name
        ),
        json!({}),
    )
}

/// `oxid migration abort`: any state before `oxid_owned` `-> aborted`; from `final_sync` or
/// `cutover_verified`, a take-over that already committed records `oxid_owned` instead.
async fn abort(cli: &Cli) -> Result<()> {
    let (backend, ws) = open(cli).await?;
    let backend = &*backend;
    let Some(rec) = guard::active(backend, &ws)
        .await?
        .filter(|r| r.state.before_owned())
    else {
        return Err(guard::wrong_state(
            &ws,
            guard::active(backend, &ws).await?.as_ref(),
            "a state before oxid_owned (after the cut-over, `oxid migration handback` or \
             `retire`)",
            "`oxid migration abort`",
        ));
    };
    // Under the workspace lock, as handback: no take-over is running, and none commits
    // between the checks and the put.
    let all = [crate::state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
    let locks = crate::acquire_run_locks(backend, &ws.id, &all, cli.lock_timeout).await?;
    let work = async {
        let rec = guard::active(backend, &ws)
            .await?
            .filter(|r| r.row.id == rec.row.id)
            .context("the migration record changed meanwhile: run the command again")?;
        if let Some(owned) = cutover::resume_owned(backend, &ws, &rec).await? {
            return Ok((owned, true));
        }
        // A cutover that stored its take-over may be between its last check and the take-over's
        // commit: refused while that process may be alive (on another host it cannot be told)
        // and the lock time has not passed since.
        if let Some(t) = (rec.verify.take_over_run.as_ref())
            .filter(|_| rec.state == MigrationState::CutoverVerified)
        {
            if let Some(until) = cutover::may_be_running(&*backend, &ws, &rec, t).await? {
                return Err(guard::precondition(
                    "state",
                    format!(
                        "A cutover of workspace \"{}\" ({}) may be taking it over now: wait for \
                         it, or until {} if it died on another host, then run `oxid migration \
                         abort` (or `cutover`) again. Nothing was changed.",
                        ws.name,
                        crate::provenance::sanitize(&t.holder, 128).unwrap_or_default(),
                        until.to_rfc3339()
                    ),
                    json!({ "holder": t.holder, "until": until.to_rfc3339() }),
                ));
            }
        }
        // Past the final sync the workspace must still be the mirror it synced: any other
        // write since (an owned class) means it is not abortable as it stands.
        if matches!(
            rec.state,
            MigrationState::FinalSync | MigrationState::CutoverVerified
        ) {
            let origin = backend.workspace_origin(&ws.id).await?;
            if let Some((run, op)) = origin.last_write.filter(|(_, op)| op != "sync") {
                return Err(guard::precondition(
                    "state",
                    format!(
                        "Workspace \"{}\" was written by run {run} ({op}) after the final sync, \
                         which is not this migration's take-over: oxid may own it now. Check \
                         `oxid migration status` and `oxid history` before ending the \
                         migration. Nothing was changed.",
                        ws.name
                    ),
                    json!({ "run": run, "operation": op }),
                ));
            }
        }
        let aborted = guard::put(backend, &ws, &rec, MigrationState::Aborted, json!({})).await?;
        Ok((aborted, false))
    };
    let done = crate::hold_run_locks(backend, &locks, work).await;
    crate::release_run_locks(backend, &locks).await;
    let (rec, owned) = done?;
    match owned {
        true => show(
            &rec,
            false,
            "The take-over had already committed; recorded instead of aborting",
            json!({}),
        ),
        false => show(&rec, false, "Aborted", json!({})),
    }
    Ok(())
}

/// Whether a reader's error says the source's container is gone (an s3 `NoSuchBucket`, a gcs
/// or azurerm 404), and nothing about credentials or permissions, which a deleted container
/// does not explain.
fn definitely_gone(why: &str) -> bool {
    let w = why.to_ascii_lowercase();
    let gone = [
        "nosuchbucket",
        "containernotfound",
        "bucket does not exist",
        "404",
    ]
    .iter()
    .any(|m| w.contains(m));
    let denied = [
        "403",
        "401",
        "accessdenied",
        "access denied",
        "forbidden",
        "unauthorized",
        "credential",
        "permission",
        "expired",
        "token",
        "signature",
    ]
    .iter()
    .any(|m| w.contains(m));
    gone && !denied
}

/// `oxid migration retire`: `oxid_owned -> retired` at any time; from `source_written` only
/// when the source is gone (no state there, or a definite not-found).
async fn retire(cli: &Cli, attest: &str, backend_config: &[String]) -> Result<()> {
    let attest = guard::attested_text("-attest", attest)?;
    let (backend, ws) = open(cli).await?;
    let backend = &*backend;
    let Some(mut rec) = guard::active(backend, &ws)
        .await?
        .filter(|r| r.state.watched())
    else {
        return Err(guard::wrong_state(
            &ws,
            guard::active(backend, &ws).await?.as_ref(),
            "oxid_owned or source_written",
            "`oxid migration retire`",
        ));
    };
    if rec.state == MigrationState::SourceWritten {
        let found = match rec.fingerprints.get(step::OWNED) {
            Some(fp) => guard::compare_source(cli, backend_config, &ws, fp).await,
            None => Watched::Gone,
        };
        // A decommissioned backend: no state there, or a definite not-found (the bucket or
        // container deleted). A credentials or permission error, a backend that did not answer
        // in time, or a configuration that cannot say where it is proves nothing: refused.
        let decommissioned = match &found {
            Watched::Gone => true,
            Watched::Unreadable(why) => definitely_gone(why),
            _ => false,
        };
        if !decommissioned {
            return Err(guard::precondition(
                "state",
                format!(
                    "The source of workspace \"{}\" is still readable, or this configuration \
                     cannot say where it is (pass its -backend-config flags): a source written \
                     after the cut-over is resolved by `oxid migration reconfirm` or `oxid \
                     migration handback`, not retired. Nothing was changed.",
                    ws.name
                ),
                json!({ "watch": found.json() }),
            ));
        }
    }
    let attestation = Attestation {
        by: actor(),
        at: chrono::Utc::now().to_rfc3339(),
        paused: rec.attestation.as_ref().and_then(|a| a.paused.clone()),
        retired: Some(attest),
    };
    rec.attestation = Some(attestation.clone());
    let event = json!({ "attestation": attestation });
    let rec = guard::put(backend, &ws, &rec, MigrationState::Retired, event).await?;
    show(
        &rec,
        false,
        "Retired; the source is no longer watched",
        json!({}),
    );
    Ok(())
}

// ─── reconfirm (5.7) ────────────────────────────────────────────────────────

/// `oxid migration reconfirm [-adopt-source]`: `source_written -> oxid_owned` after a fresh
/// verify against the source's new state.
async fn reconfirm(cli: &Cli, adopt: bool, accept: bool, options: &VerifyOptions) -> Result<()> {
    if accept && !adopt {
        anyhow::bail!("-accept-source goes with -adopt-source");
    }
    let (backend, ws) = open(cli).await?;
    let Some(rec) =
        (guard::active(&*backend, &ws).await?).filter(|r| r.state == MigrationState::SourceWritten)
    else {
        return Err(guard::wrong_state(
            &ws,
            guard::active(&*backend, &ws).await?.as_ref(),
            "source_written",
            "`oxid migration reconfirm`",
        ));
    };
    let owned = rec
        .fingerprints
        .get(step::OWNED)
        .cloned()
        .context("the record holds no cut-over fingerprint")?;
    let stored = guard::stored_source(&*backend, &ws).await?;
    let located = guard::locate(
        cli,
        &options.backend_config,
        &ws,
        &stored,
        owned.partial.as_ref(),
    )
    .map_err(|e| fingerprint_error(&ws, &stored.label, e))?;
    let read = located
        .read()
        .await
        .map_err(|e| fingerprint_error(&ws, &stored.label, e))?;
    let Some(json) = read.state.clone() else {
        return Err(fingerprint_error(
            &ws,
            &stored.label,
            anyhow::anyhow!("it holds no state (`oxid migration retire` when it is gone)"),
        ));
    };
    let json =
        crate::state::remote::prepare_tfstate(json, Some(std::path::Path::new(&cli.config)))?;
    let fp = located.fingerprint(&read, &stored);
    let report = match adopt {
        false => {
            // Both engines' plans of the new source state must be no-op: they are equal (the
            // verify), the source holds oxid's resources and outputs (so their plan is oxid's
            // own), and oxid's own plan has no changes.
            let ours = String::from_utf8(crate::export_tfstate(cli, &*backend, &ws).await?)?;
            if !crate::migration::fidelity::same_content(&ours, &json) {
                let (lacks, differs, extra, outputs) = source_changes(&ours, &json);
                return Err(not_noop(
                    &ws,
                    &format!(
                        "the source's new state holds other resources or outputs than oxid's \
                         (lacks {}; holds otherwise {}; adds {}; outputs differ {}); `oxid \
                         migration reconfirm -adopt-source` takes it into the workspace",
                        none_or(&lacks),
                        none_or(&differs),
                        none_or(&extra),
                        none_or(&outputs)
                    ),
                    json!({ "missing": lacks, "differs": differs, "extra": extra, "outputs": outputs }),
                ));
            }
            let report =
                Box::pin(verify::verify(cli, options, &ws, StateCopy::Source(json))).await?;
            print!("{}", report.text());
            if report.exit_code() != 0 {
                return Err(not_verified(&ws, &report));
            }
            if !plan_is_noop(cli).await? {
                return Err(not_noop(&ws, "apply or plan it first", json!({})));
            }
            report
        }
        true => adopt_source(cli, &*backend, &ws, &rec, &fp, json, accept, options).await?,
    };
    let run = uuid::Uuid::new_v4().to_string();
    let mut rec = with_verify(rec, &report, Some(run.clone()));
    rec.fingerprints.insert(step::OWNED.into(), fp.clone());
    let event = json!({ "fingerprint": fp, "adopt_source": adopt, "verify": verify_event(&report)["verify"] });
    let rec = guard::put(&*backend, &ws, &rec, MigrationState::OxidOwned, event).await?;
    // Once the record moved: the source's new serial, which the handback's export must go
    // above. Not written, the export check still holds the old serial and refuses (fails
    // closed).
    let entry = verify_event(&report)["verify"].clone();
    verify_run_as(&*backend, &ws, &run, entry, Some(&fp.source)).await?;
    show(
        &rec,
        false,
        "Reconfirmed the source's new version",
        json!({ "verify": report }),
    );
    Ok(())
}

/// `-adopt-source` (5.7, steps 1 to 3): the source's newer state written into the workspace as
/// a sync writes a mirror, the take-over recorded again so the workspace stays oxid's, then
/// verified.
#[allow(clippy::too_many_arguments)] // the reconfirm's inputs
async fn adopt_source(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &Workspace,
    rec: &Record,
    fp: &crate::migration::record::Fingerprint,
    json: String,
    accept: bool,
    options: &VerifyOptions,
) -> Result<VerifyReport> {
    let owned = rec
        .fingerprints
        .get(step::OWNED)
        .context("the record holds no cut-over fingerprint")?;
    let (lineage, serial) = (fp.version.lineage.as_deref(), fp.version.serial);
    let newer = matches!((serial, owned.version.serial), (Some(new), Some(old)) if new > old);
    if lineage != Some(ws.lineage.as_str()) || !newer {
        return Err(guard::precondition(
            "fingerprint",
            format!(
                "{} holds lineage {} serial {}, not a newer serial of lineage {} (above the \
                 cut-over's {}): it is not Terraform writing on top of oxid's state. Nothing \
                 was changed.",
                fp.source.label,
                lineage.unwrap_or("(none)"),
                serial.map_or("(none)".into(), |s| s.to_string()),
                ws.lineage,
                owned
                    .version
                    .serial
                    .map_or("(none)".into(), |s| s.to_string()),
            ),
            json!({}),
        ));
    }
    // What the source would replace: resources oxid holds that it lacks or holds otherwise
    // (oxid may have created or changed them since the cut-over).
    let ours = String::from_utf8(crate::export_tfstate(cli, backend, ws).await?)?;
    let (lacks, differs, ..) = source_changes(&ours, &json);
    if !accept && !(lacks.is_empty() && differs.is_empty()) {
        return Err(guard::precondition(
            "source_differs",
            format!(
                "{} lacks resources oxid holds ({}) or holds them otherwise ({}): adopting it \
                 replaces oxid's state of them. Compare (`tofu state pull`, `oxid state list`); \
                 to take the source's anyway, pass -accept-source. Nothing was changed.",
                fp.source.label,
                none_or(&lacks),
                none_or(&differs)
            ),
            json!({ "missing": lacks, "differs": differs }),
        ));
    }
    let source = fp.source.clone();
    let write = async {
        // Under the lock: still the record this reconfirm read (no other reconfirm, handback
        // or watch moved it meanwhile).
        let now = guard::active(backend, ws).await?;
        if !now.as_ref().is_some_and(|n| {
            n.row.id == rec.row.id
                && n.row.version == rec.row.version
                && n.state == MigrationState::SourceWritten
        }) {
            return Err(crate::state::error::Refused::error(
                "record_changed",
                "The migration record changed while this reconfirm ran: run it again. Nothing \
                 was changed.",
            ));
        }
        let provenance = crate::with_state_source(crate::run_provenance(None), Some(&source));
        let run = crate::begin_run(backend, &ws.id, "sync", 0, &provenance).await?;
        let holder = crate::state::lock::process_holder();
        let synced = backend
            .sync_tfstate(&ws.id, &json, Some(&run.id), holder)
            .await;
        let (status, n) = match &synced {
            Ok(r) => ("succeeded", (r.updated + r.removed) as i32),
            Err(_) => ("failed", 0),
        };
        crate::finish_run(
            backend,
            &run,
            status,
            n,
            i32::from(synced.is_err()),
            None,
            None,
        )
        .await?;
        synced?;
        // The take-over recorded again (no changes), so the class stays owned.
        let mut provenance = crate::run_provenance(None);
        if let Some(d) = provenance.details.as_mut().and_then(|d| d.as_object_mut()) {
            d.insert("take_over".into(), true.into());
            d.insert("adopt_source".into(), true.into());
        }
        let run = crate::begin_run(backend, &ws.id, "apply", 0, &provenance).await?;
        crate::finish_run(backend, &run, "succeeded", 0, 0, None, None).await
    };
    crate::with_workspace_lock(cli, backend, &ws.id, write).await?;
    let ws = backend
        .get_workspace(&ws.name)
        .await?
        .context("the workspace is gone")?;
    let report = Box::pin(verify::verify(cli, options, &ws, StateCopy::Export)).await?;
    print!("{}", report.text());
    if report.exit_code() != 0 {
        return Err(not_verified(&ws, &report));
    }
    Ok(report)
}

/// The resources of `ours` that `theirs` lacks, those it holds otherwise and those only it
/// holds, as addresses; then the names of the outputs that differ.
fn source_changes(
    ours: &str,
    theirs: &str,
) -> (Vec<String>, Vec<String>, Vec<String>, Vec<String>) {
    let content = crate::migration::fidelity::content_of;
    let (Some((ours, our_outputs)), Some((theirs, their_outputs))) =
        (content(ours), content(theirs))
    else {
        let unread = vec!["(the states could not be read)".into()];
        return (unread, Vec::new(), Vec::new(), Vec::new());
    };
    let address = |key: &str| {
        let parts: Vec<&str> = key.split('|').collect();
        let [module, mode, kind, name] = parts[..] else {
            return key.to_string();
        };
        let data = if mode == "data" { "data." } else { "" };
        match module {
            "" => format!("{data}{kind}.{name}"),
            m => format!("{m}.{data}{kind}.{name}"),
        }
    };
    let (mut lacks, mut differs) = (Vec::new(), Vec::new());
    for (k, v) in ours.as_object().into_iter().flatten() {
        match theirs.get(k) {
            None => lacks.push(address(k)),
            Some(t) if t != v => differs.push(address(k)),
            Some(_) => {}
        }
    }
    let extra = (theirs.as_object().into_iter().flatten())
        .filter(|(k, _)| ours.get(k).is_none())
        .map(|(k, _)| address(k))
        .collect();
    let names = |o: &serde_json::Value| o.as_object().cloned().unwrap_or_default();
    let (our_outputs, their_outputs) = (names(&our_outputs), names(&their_outputs));
    let mut outputs: Vec<String> = (our_outputs.keys().chain(their_outputs.keys()))
        .filter(|k| our_outputs.get(*k) != their_outputs.get(*k))
        .cloned()
        .collect();
    outputs.sort();
    outputs.dedup();
    (lacks, differs, extra, outputs)
}

fn none_or(v: &[String]) -> String {
    match v.is_empty() {
        true => "none".into(),
        false => v.join(", "),
    }
}
