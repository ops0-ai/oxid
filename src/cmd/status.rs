//! `oxid migration status` (design 0010, 5.7): the record, the source watch's result and the
//! recent events.

use anyhow::Result;
use colored::Colorize;
use serde_json::{json, Value};

use super::guard;
use super::migration::{open, MigrationCommands};
use crate::migration::record::MigrationState;
use crate::Cli;

pub async fn run(cli: &Cli, command: &MigrationCommands) -> Result<()> {
    let MigrationCommands::Status {
        history,
        no_watch,
        backend_config,
        ..
    } = command
    else {
        unreachable!("status::run runs `oxid migration status`")
    };
    let (backend, ws) = open(cli).await?;
    let backend = &*backend;
    let mut notes: Vec<String> = Vec::new();
    let mut rec = guard::active(backend, &ws).await?;
    let mut watch = Value::Null;
    if let (Some(r), false) = (rec.take(), *no_watch) {
        let (r, found) = guard::run_watch(cli, backend_config, backend, &ws, r).await?;
        watch = found.map_or(Value::Null, |f| f.json());
        rec = Some(r);
    }
    // A 0.11.3 `oxid sync` mirrored the pushed export but could not end the record.
    if let Some(r) = rec
        .as_ref()
        .filter(|r| r.state == MigrationState::HandBackPending)
    {
        let origin = backend.workspace_origin(&ws.id).await?;
        let last = guard::last_write(backend, &ws).await?;
        let mirrored = matches!(origin.last_write.as_ref(), Some((_, op)) if op == "sync")
            && last.as_ref().is_some_and(|l| {
                let started = crate::migration::record::parse_time(&l.started_at);
                let changed = crate::migration::record::parse_time(&r.row.state_changed_at);
                matches!((started, changed), (Some(s), Some(c)) if s > c)
            });
        if let (true, Some(l)) = (mirrored, last) {
            let event =
                json!({ "sync_run": l.id, "note": "a sync by an older oxid mirrored the export" });
            let ended = guard::put(backend, &ws, r, MigrationState::SourceOwned, event).await?;
            notes.push(format!(
                "the pushed export was mirrored by sync run {}: migration {} ended (source_owned)",
                l.id, ended.row.id
            ));
            rec = None;
        }
    }
    let invalidated = match &rec {
        Some(r) => guard::invalidated(backend, &ws, r).await?,
        None => false,
    };
    let events = backend
        .provenance_runs(&ws.id, "migration_event", *history)
        .await?;
    let verifies = backend
        .provenance_runs(&ws.id, "migration_verify", *history)
        .await?;
    if let Some(r) = &rec {
        if let Some(id) = &r.row.last_event_run_id {
            if !events.iter().any(|(run, _)| &run.id == id)
                && backend
                    .get_runs(&ws.id, std::slice::from_ref(id))
                    .await?
                    .is_empty()
            {
                notes.push(format!(
                    "the record's last event names run {id}, which was not recorded"
                ));
            }
        }
    }
    for (run, _) in events.iter().filter(|(run, _)| run.status == "running") {
        notes.push(format!(
            "event run {} never completed (its process was killed)",
            run.id
        ));
    }

    match &rec {
        None => println!(
            "Workspace \"{}\" has no active workspace migration.",
            ws.name
        ),
        Some(r) => {
            println!(
                "Workspace \"{}\": workspace migration {} is {}{}.",
                ws.name,
                r.row.id,
                r.state,
                if invalidated {
                    " (invalidated: a write since its last event)"
                } else {
                    ""
                }
            );
            if let Some(a) = &r.attestation {
                let text = |s: &Option<String>| {
                    (s.as_deref())
                        .and_then(|s| crate::provenance::sanitize(s, 512))
                        .unwrap_or_default()
                };
                println!(
                    "  attested by {} at {}: {}{}",
                    text(&Some(a.by.clone())),
                    a.at,
                    text(&a.paused),
                    a.retired.as_ref().map_or(String::new(), |_| format!(
                        "; retired: {}",
                        text(&a.retired)
                    ))
                );
            }
            if let Some(fp) = r.watched_fingerprint() {
                println!(
                    "  source {} at {}",
                    fp.source.label,
                    guard::describe(&fp.version)
                );
            }
            if let Some(result) = &r.verify.result {
                println!(
                    "  last verify: {result} at serial {}",
                    r.verify.serial.unwrap_or_default()
                );
            }
        }
    }
    if !watch.is_null() {
        println!("  watch: {}", watch["result"].as_str().unwrap_or_default());
    }
    if !events.is_empty() {
        println!("  events:");
    }
    for (run, e) in &events {
        println!(
            "    {} {} -> {} ({})",
            run.started_at,
            e["from"].as_str().unwrap_or("none"),
            e["to"].as_str().unwrap_or("?"),
            run.id
        );
    }
    for (run, v) in &verifies {
        println!(
            "    {} verify {} at serial {} ({})",
            run.started_at,
            v["result"].as_str().unwrap_or("?"),
            v["serial"],
            run.id
        );
    }
    for note in &notes {
        eprintln!("{} {note}", "note:".bold());
    }
    let list = |runs: &[(crate::state::models::RunRecord, Value)]| -> Vec<Value> {
        runs.iter()
            .map(|(run, e)| json!({ "run_id": run.id, "at": run.started_at, "status": run.status, "event": e }))
            .collect()
    };
    crate::cli_json::emit(json!({
        "migration": rec.as_ref().map(|r| r.view(invalidated)),
        "watch": watch,
        "events": list(&events),
        "verifies": list(&verifies),
        "notes": notes,
    }));
    let attention = invalidated
        || rec
            .as_ref()
            .is_some_and(|r| r.state == MigrationState::SourceWritten);
    match attention {
        true => Err(crate::ExitStatus(2).into()),
        false => Ok(()),
    }
}
