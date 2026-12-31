//! `oxid migration handback` (design 0010, 9.2): refuse oxid's writes and export the current
//! state for Terraform to take back; `-cancel` before the push.

use anyhow::{Context, Result};
use colored::Colorize;
use serde_json::json;

use super::guard::{self, Watched};
use super::migration::{fingerprint_error, open, show, show_to, MigrationCommands};
use crate::migration::record::{step, HandbackExport, MigrationState};
use crate::state::backend::StateBackend;
use crate::state::models::{Workspace, DEPOSED_ACTION, WORKSPACE_LOCK_ADDRESS};
use crate::Cli;

pub async fn run(cli: &Cli, command: &MigrationCommands) -> Result<()> {
    let MigrationCommands::Handback {
        out_file,
        unencrypted,
        force,
        cancel,
        source_gone_ok,
        backend_config,
        json,
    } = command
    else {
        unreachable!("handback::run runs `oxid migration handback`")
    };
    if *json && out_file.is_none() && !*cancel {
        anyhow::bail!(
            "-json prints its document on standard output: give the export a file with -out FILE"
        );
    }
    let (backend, ws) = open(cli).await?;
    let backend = &*backend;
    if *cancel {
        return cancel_handback(cli, backend, &ws, backend_config, *source_gone_ok).await;
    }
    let Some(rec) = guard::active(backend, &ws).await?.filter(|r| {
        matches!(
            r.state,
            MigrationState::OxidOwned
                | MigrationState::SourceWritten
                | MigrationState::HandBackPending
        )
    }) else {
        return Err(guard::wrong_state(
            &ws,
            guard::active(backend, &ws).await?.as_ref(),
            "oxid_owned or source_written",
            "`oxid migration handback`",
        ));
    };
    let again = rec.state == MigrationState::HandBackPending;
    if !again {
        guard::refuse_old_runner(backend, &ws).await?;
    }
    let stored = guard::stored_source(backend, &ws).await?;
    let kept = rec.watched_fingerprint().and_then(|f| f.partial.clone());
    let (flags, _kept_file) = guard::flags_or_kept(backend_config, &stored, kept.as_ref())?;
    let options = crate::ExportOptions {
        out_file: out_file.clone(),
        unencrypted: *unencrypted,
        force: *force,
        backend_config: flags,
    };
    let all = [WORKSPACE_LOCK_ADDRESS.to_string()];
    let locks = crate::acquire_run_locks(backend, &ws.id, &all, cli.lock_timeout).await?;
    let work = async {
        let rec = match again {
            // Run again: export again (an interrupted export), no record write; the record
            // must still be the one read (not cancelled or ended meanwhile).
            true => {
                let now = guard::active(backend, &ws).await?;
                if !now.as_ref().is_some_and(|n| {
                    n.row.id == rec.row.id
                        && n.row.version == rec.row.version
                        && n.state == MigrationState::HandBackPending
                }) {
                    return Err(crate::state::error::Refused::error(
                        "record_changed",
                        "The migration record changed meanwhile: run the command again. Nothing \
                         was exported.",
                    ));
                }
                rec
            }
            false => {
                refuse_pending(cli, backend, &ws).await?;
                // The export's backend check, before the record moves: its refusal changes
                // nothing.
                let ours = crate::export_tfstate_as(cli, backend, &ws, true).await?;
                let ours = String::from_utf8(ours).context("export is not UTF-8")?;
                let (force, flags) = (options.force, &options.backend_config);
                crate::refuse_backend_changed(cli, backend, &ws, Some(&ours), force, flags).await?;
                let stored = guard::stored_source(backend, &ws).await?;
                let kept = rec.watched_fingerprint().and_then(|f| f.partial.clone());
                let located = guard::locate(cli, backend_config, &ws, &stored, kept.as_ref())
                    .map_err(|e| fingerprint_error(&ws, &stored.label, e))?;
                // The full read: its body hash decides where an ETag alone cannot (azurerm).
                let read = located
                    .read()
                    .await
                    .map_err(|e| fingerprint_error(&ws, &stored.label, e))?;
                let mut rec = rec;
                let fp = located.fingerprint(&read, &stored);
                rec.fingerprints.insert(step::HANDBACK.into(), fp.clone());
                let event = json!({ "fingerprint": fp });
                guard::put(backend, &ws, &rec, MigrationState::HandBackPending, event).await?
            }
        };
        let exported = Box::pin(crate::export_locked(cli, backend, &ws, &locks, &options)).await?;
        // Under the same lock no other export ran: the newest of this holder is this one. The
        // record names it, so only its push ends the handback.
        let holder = crate::state::lock::process_holder();
        let run = (backend
            .provenance_runs(&ws.id, "export", 5)
            .await?
            .into_iter())
        .map(|(r, _)| r)
        .find(|r| r.operation == "state export" && r.holder.as_deref() == Some(holder))
        .context("the export's run was not recorded")?;
        let mut rec = rec;
        rec.verify.handback_export = Some(HandbackExport {
            run_id: run.id,
            holder: holder.to_string(),
        });
        let event = json!({ "export": { "run_id": rec.verify.handback_export, "serial": exported.serial } });
        let rec = guard::put(backend, &ws, &rec, MigrationState::HandBackPending, event).await?;
        anyhow::Ok((rec, exported))
    };
    let done = crate::hold_run_locks(backend, &locks, work).await;
    crate::release_run_locks(backend, &locks).await;
    let (rec, exported) = done?;
    let file = exported.path.clone().unwrap_or_else(|| "FILE".into());
    eprintln!(
        "\n  {} Push it to the Terraform backend (`tofu state push {file}`), then run `oxid \
         sync`: that ends the migration. oxid refuses writes to workspace \"{}\" until then \
         (`oxid migration handback -cancel` takes it back before the push).",
        "→".blue(),
        ws.name
    );
    // Without -out the export went to standard output: nothing else goes there.
    show_to(
        &rec,
        false,
        "Handing back",
        json!({ "export": {
            "path": exported.path, "serial": exported.serial, "lineage": exported.lineage,
        }}),
        exported.path.is_none(),
    );
    Ok(())
}

/// Step 3: refused while journal rows (other than deposed objects) or errored files exist.
async fn refuse_pending(cli: &Cli, backend: &dyn StateBackend, ws: &Workspace) -> Result<()> {
    let pending: Vec<String> = (backend.all_pending_ops(&ws.id).await?.into_iter())
        .filter(|p| p.action != DEPOSED_ACTION)
        .map(|p| format!("{} ({})", p.address, p.action))
        .collect();
    let pattern = format!("{}/errored-*.json", glob::Pattern::escape(&cli.working_dir));
    let errored: Vec<String> = (glob::glob(&pattern).into_iter().flatten().flatten())
        .map(|p| p.display().to_string())
        .collect();
    if pending.is_empty() && errored.is_empty() {
        return Ok(());
    }
    Err(guard::precondition(
        "pending_operations",
        format!(
            "Workspace \"{}\" has unfinished operations ({}) or errored files ({}): resolve \
             them first (`oxid state pending inspect`, `oxid state pending reconcile ADDRESS`, \
             `oxid state recover FILE`). Nothing was changed.",
            ws.name,
            pending.join(", "),
            errored.join(", ")
        ),
        json!({ "pending": pending, "errored": errored }),
    ))
}

/// `-cancel`: `hand_back_pending -> oxid_owned`, under the workspace lock, only while the
/// source is still the state object oxid took over (compared as the watch compares, reading
/// the body where the metadata cannot tell): a push of the export, or a Terraform write before
/// the handback, refuses it.
async fn cancel_handback(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &Workspace,
    backend_config: &[String],
    source_gone_ok: bool,
) -> Result<()> {
    if source_gone_ok {
        crate::agent::mode::refuse_in_agent_mode(
            "`oxid migration handback -cancel -source-gone-ok` (Terraform may be writing to \
             another backend)",
        )?;
    }
    let all = [WORKSPACE_LOCK_ADDRESS.to_string()];
    let locks = crate::acquire_run_locks(backend, &ws.id, &all, cli.lock_timeout).await?;
    let work = cancel_locked(cli, backend, ws, backend_config, source_gone_ok);
    let done = crate::hold_run_locks(backend, &locks, work).await;
    crate::release_run_locks(backend, &locks).await;
    let rec = done?;
    show(&rec, false, "Handback cancelled", json!({}));
    Ok(())
}

async fn cancel_locked(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &Workspace,
    backend_config: &[String],
    source_gone_ok: bool,
) -> Result<crate::migration::record::Record> {
    let Some(rec) =
        (guard::active(backend, ws).await?).filter(|r| r.state == MigrationState::HandBackPending)
    else {
        return Err(guard::wrong_state(
            ws,
            guard::active(backend, ws).await?.as_ref(),
            "hand_back_pending",
            "`oxid migration handback -cancel`",
        ));
    };
    let fp = rec
        .fingerprints
        .get(step::OWNED)
        .cloned()
        .context("the record holds no cut-over fingerprint")?;
    match guard::compare_source(cli, backend_config, ws, &fp).await {
        Watched::Same => {}
        Watched::Written(now) => {
            return Err(guard::precondition(
                "fingerprint",
                format!(
                    "{} is at {}, not the state oxid took over ({}): the export may have been \
                     pushed, or Terraform wrote it before the handback. Push the export (`tofu \
                     state push FILE`) and run `oxid sync` to end the migration. Nothing was \
                     changed.",
                    fp.source.label,
                    guard::describe(&now),
                    guard::describe(&fp.version)
                ),
                json!({ "then": fp.version, "now": now }),
            ))
        }
        Watched::Gone if source_gone_ok => eprintln!(
            "{} {} holds no state: the export was not pushed there, but if Terraform's \
             configuration now names another backend, Terraform may be writing there. Cancelling.",
            "warning:".yellow().bold(),
            fp.source.label
        ),
        Watched::Gone => {
            return Err(guard::precondition(
                "source_gone",
                format!(
                    "{} holds no state: if Terraform's configuration now names another backend, \
                     Terraform may be writing there, and the export may have been pushed there. \
                     Check, then pass -source-gone-ok to cancel anyway. Nothing was changed.",
                    fp.source.label
                ),
                json!({}),
            ))
        }
        // Fail closed: what cannot be read may hold the pushed export.
        Watched::Unreadable(why) | Watched::NotLocated(why) => {
            return Err(guard::precondition(
                "fingerprint",
                format!(
                    "{} could not be checked ({why}): the export may have been pushed there. \
                     Pass its -backend-config flags, or run `oxid sync` once it is readable. \
                     Nothing was changed.",
                    fp.source.label
                ),
                json!({}),
            ))
        }
    }
    guard::put(
        backend,
        ws,
        &rec,
        MigrationState::OxidOwned,
        json!({ "cancel": true }),
    )
    .await
}
