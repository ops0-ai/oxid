//! `oxid migration handback` (design 0010, 9.2): refuse oxid's writes and export the current
//! state for Terraform to take back; `-cancel` before the push.

use anyhow::{Context, Result};
use colored::Colorize;
use serde_json::json;

use super::guard::{self, Watched};
use super::migration::{fingerprint_error, open, show, MigrationCommands};
use crate::migration::record::{step, MigrationState};
use crate::state::backend::StateBackend;
use crate::state::models::{Workspace, DEPOSED_ACTION, WORKSPACE_LOCK_ADDRESS};
use crate::Cli;

pub async fn run(cli: &Cli, command: &MigrationCommands) -> Result<()> {
    let MigrationCommands::Handback {
        out_file,
        unencrypted,
        force,
        cancel,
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
        return cancel_handback(cli, backend, &ws, backend_config).await;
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
    let options = crate::ExportOptions {
        out_file: out_file.clone(),
        unencrypted: *unencrypted,
        force: *force,
        backend_config: backend_config.clone(),
    };
    let all = [WORKSPACE_LOCK_ADDRESS.to_string()];
    let locks = crate::acquire_run_locks(backend, &ws.id, &all, cli.lock_timeout).await?;
    let work = async {
        let rec = match again {
            // Run again: export again (an interrupted export), no record write.
            true => rec,
            false => {
                refuse_pending(cli, backend, &ws).await?;
                let stored = guard::stored_source(backend, &ws).await?;
                let kept = rec.watched_fingerprint().and_then(|f| f.partial.clone());
                let located = guard::locate(cli, backend_config, &ws, &stored, kept.as_ref())
                    .map_err(|e| fingerprint_error(&ws, &stored.label, e))?;
                let version = located
                    .version()
                    .await
                    .map_err(|e| fingerprint_error(&ws, &stored.label, e))?;
                let read = crate::state::backends::Read {
                    source: stored.label.clone(),
                    version,
                    ..Default::default()
                };
                let mut rec = rec;
                let fp = located.fingerprint(&read, &stored);
                rec.fingerprints.insert(step::HANDBACK.into(), fp.clone());
                let event = json!({ "fingerprint": fp });
                guard::put(backend, &ws, &rec, MigrationState::HandBackPending, event).await?
            }
        };
        let exported = crate::export_locked(cli, backend, &ws, &locks, &options).await?;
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
    show(
        &rec,
        false,
        "Handing back",
        json!({ "export": {
            "path": exported.path, "serial": exported.serial, "lineage": exported.lineage,
        }}),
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

/// `-cancel`: `hand_back_pending -> oxid_owned`, unless the source moved since the handback.
async fn cancel_handback(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &Workspace,
    backend_config: &[String],
) -> Result<()> {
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
        .get(step::HANDBACK)
        .cloned()
        .context("the record holds no handback fingerprint")?;
    // A handback begun in source_written: going back to oxid_owned would trust the cut-over's
    // fingerprint over the Terraform write it saw. Push the export and sync instead.
    let owned = rec.fingerprints.get(step::OWNED);
    if owned.and_then(|o| o.version.same_object(&fp.version)) != Some(true) {
        return Err(guard::precondition(
            "fingerprint",
            format!(
                "The handback of workspace \"{}\" began after Terraform wrote {} \
                 (source_written): it cannot be cancelled back to oxid_owned. Push the export \
                 (`tofu state push FILE`) and run `oxid sync`. Nothing was changed.",
                ws.name, fp.source.label
            ),
            json!({}),
        ));
    }
    match guard::compare_source(cli, backend_config, ws, &fp).await {
        Watched::Same => {}
        Watched::Written(now) => {
            return Err(guard::precondition(
                "fingerprint",
                format!(
                    "{} is at {} since the handback ({} then): the export may have been pushed. \
                     Run `oxid sync` to end the migration instead. Nothing was changed.",
                    fp.source.label,
                    guard::describe(&now),
                    guard::describe(&fp.version)
                ),
                json!({ "then": fp.version, "now": now }),
            ))
        }
        Watched::Gone => eprintln!(
            "{} {} holds no state: no push can have landed there; cancelling.",
            "warning:".yellow().bold(),
            fp.source.label
        ),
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
    let rec = guard::put(
        backend,
        ws,
        &rec,
        MigrationState::OxidOwned,
        json!({ "cancel": true }),
    )
    .await?;
    show(&rec, false, "Handback cancelled", json!({}));
    Ok(())
}
