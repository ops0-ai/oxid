//! `oxid migration cutover` (design 0010, 9.1): final sync, verify and take-over of a frozen
//! workspace, each step refused on its precondition, resumable after a crash (step 0).

use std::sync::atomic::Ordering;

use anyhow::{Context, Result};
use serde_json::json;

use super::guard;
use super::migration::{
    fingerprint_error, not_noop, not_verified, open, plan_is_noop, show, verify_run, with_verify,
    MigrationCommands,
};
use super::verify::{StateCopy, VerifyOptions};
use crate::migration::record::{step, Fingerprint, MigrationState, Record, StoredRun};
use crate::state::backend::StateBackend;
use crate::state::backends::Read;
use crate::state::models::Workspace;
use crate::state::source::SourceVersion;
use crate::Cli;

pub async fn run(cli: &Cli, command: &MigrationCommands) -> Result<()> {
    let MigrationCommands::Cutover {
        backend_config,
        reference,
        ..
    } = command
    else {
        unreachable!("cutover::run runs `oxid migration cutover`")
    };
    let options = VerifyOptions {
        reference: reference.clone(),
        keep: false,
        backend_config: backend_config.clone(),
    };
    let (backend, ws) = open(cli).await?;
    let backend = &*backend;
    let Some(rec) = guard::active(backend, &ws).await? else {
        return Err(guard::wrong_state(
            &ws,
            None,
            "source_frozen",
            "`oxid migration cutover`",
        ));
    };
    // Step 0: a take-over (or final sync) that committed before its event was recorded.
    if let Some(owned) = resume_owned(backend, &ws, &rec).await? {
        show(
            &owned,
            false,
            "The take-over had already committed; recorded",
            json!({}),
        );
        return Ok(());
    }
    let (rec, resumed) = match resume_synced(backend, &ws, &rec).await? {
        Some(synced) => (synced, true),
        None => (rec, false),
    };
    // Step 1.
    if !matches!(
        rec.state,
        MigrationState::SourceFrozen | MigrationState::FinalSync | MigrationState::CutoverVerified
    ) {
        return Err(guard::wrong_state(
            &ws,
            Some(&rec),
            "source_frozen (or final_sync / cutover_verified for a rerun)",
            "`oxid migration cutover`",
        ));
    }
    if guard::invalidated(backend, &ws, &rec).await? {
        return Err(guard::precondition(
            "record_current",
            format!(
                "Workspace \"{}\" was written after the migration's last event: `oxid migration \
                 abort` and start again, or (before the freeze) `oxid migration verify`. Nothing \
                 was changed.",
                ws.name
            ),
            json!({}),
        ));
    }
    if rec
        .attestation
        .as_ref()
        .and_then(|a| a.paused.as_ref())
        .is_none()
    {
        return Err(guard::precondition(
            "attestation",
            format!(
                "Workspace \"{}\"'s migration has no freeze attestation: `oxid migration freeze \
                 -paused TEXT` first. Nothing was changed.",
                ws.name
            ),
            json!({}),
        ));
    }
    // Steps 2 and 3.
    guard::refuse_old_runner(backend, &ws).await?;
    crate::refuse_sqlite_take_over(cli, backend, &ws)
        .await
        .map_err(|e| guard::precondition("sqlite_ci", format!("{e:#}"), json!({})))?;

    let stored = guard::stored_source(backend, &ws).await?;
    let kept = rec.watched_fingerprint().and_then(|f| f.partial.clone());
    let located = guard::locate(cli, backend_config, &ws, &stored, kept.as_ref())
        .map_err(|e| fingerprint_error(&ws, &stored.label, e))?;
    let frozen = rec
        .fingerprints
        .get(step::SOURCE_FROZEN)
        .cloned()
        .context("the record holds no freeze fingerprint")?;

    // Step 4: the final sync (repeated on a rerun from final_sync or cutover_verified, D3;
    // skipped when step 0 found the stored one committed).
    let rec = match resumed {
        true => rec,
        false => {
            let read = read_unchanged(&located, &ws, &frozen, "the freeze").await?;
            final_sync(
                cli,
                backend,
                &ws,
                rec,
                &located,
                read,
                &stored,
                backend_config,
            )
            .await?
        }
    };
    let synced = rec
        .fingerprints
        .get(step::FINAL_SYNC)
        .cloned()
        .context("the record holds no final sync fingerprint")?;

    // Step 5: verify at that serial.
    let ws = backend
        .get_workspace(&ws.name)
        .await?
        .context("the workspace is gone")?;
    let report = super::verify::verify(cli, &options, &ws, StateCopy::Export).await?;
    print!("{}", report.text());
    if report.exit_code() != 0 {
        return Err(not_verified(&ws, &report));
    }
    let run = verify_run(
        backend,
        &ws,
        json!({
            "migration": rec.row.id, "result": report.result, "serial": report.serial,
            "report_sha256": super::migration::report_sha256(&report),
        }),
    )
    .await?;
    let rec = with_verify(rec, &report, Some(run));
    let event = json!({ "verify": { "result": report.result, "serial": report.serial } });
    let rec = guard::put(backend, &ws, &rec, MigrationState::CutoverVerified, event).await?;

    // Step 6: the source once more, a no-op plan, then the take-over.
    read_unchanged(&located, &ws, &synced, "the final sync").await?;
    if !plan_is_noop(cli).await? {
        return Err(not_noop(
            &ws,
            "the take-over would change infrastructure; apply nothing \
                                  during a cut-over (`oxid migration abort` to stop)",
        ));
    }
    let mut rec = rec;
    rec.verify.take_over_run = Some(StoredRun {
        // shortcut: the apply makes its own run id until `cmd_apply` takes one (E's hook);
        // until then step 0 matches the holder and a take-over run alone.
        id: String::new(),
        holder: crate::state::lock::process_holder().to_string(),
    });
    let rec = guard::put(
        backend,
        &ws,
        &rec,
        MigrationState::CutoverVerified,
        json!({}),
    )
    .await?;
    // Nothing may have written the workspace since the verify (a `sync FILE`, say): the
    // take-over must adopt what was verified.
    if guard::invalidated(backend, &ws, &rec).await? {
        return Err(guard::precondition(
            "record_current",
            format!(
                "Workspace \"{}\" was written after the cut-over's verify: run `oxid migration \
                 cutover` again (it syncs and verifies again). Nothing was taken over.",
                ws.name
            ),
            json!({}),
        ));
    }
    crate::CUTOVER.store(true, Ordering::Relaxed);
    let applied = crate::cmd_apply(cli, &Default::default(), true, None).await;
    crate::CUTOVER.store(false, Ordering::Relaxed);
    applied?;
    let rec = owned(backend, &ws, rec, synced).await?;
    show(
        &rec,
        false,
        "Cut over: oxid owns the workspace",
        json!({ "verify": report }),
    );
    Ok(())
}

/// Record `oxid_owned`, the verified fingerprint as the one the watch compares.
async fn owned(
    backend: &dyn StateBackend,
    ws: &Workspace,
    mut rec: Record,
    synced: Fingerprint,
) -> Result<Record> {
    rec.fingerprints.insert(step::OWNED.into(), synced.clone());
    let event = json!({ "fingerprint": synced, "take_over_run": rec.verify.take_over_run });
    guard::put(backend, ws, &rec, MigrationState::OxidOwned, event).await
}

/// The succeeded run `stored` names (its id when it has one, and its holder) of `operation`,
/// started after the record's last event: this migration's own, never another login's run.
/// Searched among the workspace's runs since then, not only the newest (a later apply by
/// someone else does not hide it). A take-over must also record `take_over: true`.
pub(crate) async fn own_run(
    backend: &dyn StateBackend,
    ws: &Workspace,
    rec: &Record,
    stored: Option<&StoredRun>,
    operation: &str,
) -> Result<Option<crate::state::models::RunRecord>> {
    let Some(stored) = stored else {
        return Ok(None);
    };
    let runs: Vec<_> = match operation {
        "apply" => (backend
            .provenance_runs(&ws.id, "take_over", 200)
            .await?
            .into_iter())
        .filter(|(_, v)| v == &serde_json::Value::Bool(true))
        .map(|(r, _)| r)
        .collect(),
        _ => backend.list_runs(&ws.id, 200).await?,
    };
    let event = crate::migration::record::parse_time(&rec.row.last_event_at);
    Ok(runs.into_iter().find(|r| {
        let after = matches!(
            (crate::migration::record::parse_time(&r.started_at), event),
            (Some(run), Some(event)) if run > event
        );
        (stored.id.is_empty() || stored.id == r.id)
            && r.holder.as_deref() == Some(stored.holder.as_str())
            && r.operation == operation
            && r.status == "succeeded"
            && after
    }))
}

/// Step 0: a record at `final_sync` or `cutover_verified` whose take-over committed records
/// `oxid_owned` (with the final sync's fingerprint). `None`: nothing to resume.
pub(crate) async fn resume_owned(
    backend: &dyn StateBackend,
    ws: &Workspace,
    rec: &Record,
) -> Result<Option<Record>> {
    if !matches!(
        rec.state,
        MigrationState::FinalSync | MigrationState::CutoverVerified
    ) {
        return Ok(None);
    }
    if own_run(backend, ws, rec, rec.verify.take_over_run.as_ref(), "apply")
        .await?
        .is_none()
    {
        return Ok(None);
    }
    let Some(synced) = rec.fingerprints.get(step::FINAL_SYNC).cloned() else {
        return Ok(None);
    };
    owned(backend, ws, rec.clone(), synced).await.map(Some)
}

/// Step 0 for the final sync: a record still `source_frozen` whose stored final sync committed
/// records `final_sync` and goes on from the verify.
async fn resume_synced(
    backend: &dyn StateBackend,
    ws: &Workspace,
    rec: &Record,
) -> Result<Option<Record>> {
    if rec.state != MigrationState::SourceFrozen || !rec.fingerprints.contains_key(step::FINAL_SYNC)
    {
        return Ok(None);
    }
    if own_run(backend, ws, rec, rec.verify.final_sync_run.as_ref(), "sync")
        .await?
        .is_none()
    {
        return Ok(None);
    }
    let event = json!({ "resumed": true });
    guard::put(backend, ws, rec, MigrationState::FinalSync, event)
        .await
        .map(Some)
}

/// The source read in full, refused (`fingerprint`) unless it is the same state object as
/// `fp`'s (taken at `when`).
async fn read_unchanged(
    located: &guard::Located,
    ws: &Workspace,
    fp: &Fingerprint,
    when: &str,
) -> Result<Read> {
    let read = located
        .read()
        .await
        .map_err(|e| fingerprint_error(ws, &fp.source.label, e))?;
    // No version read is a mismatch, never a default that could equal another default.
    let now = read.version.clone().unwrap_or_default();
    if read.state.is_none() || !same(&fp.version, &now) {
        return Err(guard::precondition(
            "fingerprint",
            format!(
                "{} changed since {when} at {}: {} then, {} now. Someone wrote it; freeze its \
                 writers again (`oxid migration abort`, verify, freeze). Nothing was changed.",
                fp.source.label,
                fp.read_at,
                guard::describe(&fp.version),
                match read.state {
                    Some(_) => guard::describe(&now),
                    None => "no state".into(),
                },
            ),
            json!({ "then": fp.version, "now": now }),
        ));
    }
    Ok(read)
}

/// Two full reads of one state object: the object's version, and the same body.
/// A missing version on either side never matches (`None == None` is not the same object).
fn same(then: &SourceVersion, now: &SourceVersion) -> bool {
    then.content_sha256.is_some()
        && then.same_object(now) != Some(false)
        && then.content_sha256 == now.content_sha256
}

/// Step 4: store the final sync's run and fingerprint, sync, record `final_sync`.
#[allow(clippy::too_many_arguments)] // the steps' shared inputs
async fn final_sync(
    cli: &Cli,
    backend: &dyn StateBackend,
    ws: &Workspace,
    mut rec: Record,
    located: &guard::Located,
    read: Read,
    stored: &crate::state::source::Source,
    backend_config: &[String],
) -> Result<Record> {
    let fp = located.fingerprint(&read, stored);
    let json = read.state.clone().context("no state")?;
    let json =
        crate::state::remote::prepare_tfstate(json, Some(std::path::Path::new(&cli.config)))?;
    let mut source = fp.source.clone();
    source.partial = !backend_config.is_empty();
    rec.fingerprints.insert(step::FINAL_SYNC.into(), fp.clone());
    // A rerun after a failed take-over: that take-over is not this one's.
    rec.verify.take_over_run = None;
    rec.verify.final_sync_run = Some(StoredRun {
        // shortcut: the sync makes its own run id until `cmd_sync_into` takes one (E's hook).
        id: String::new(),
        holder: crate::state::lock::process_holder().to_string(),
    });
    let state = rec.state;
    let rec = guard::put(
        backend,
        ws,
        &rec,
        state,
        json!({ "final_sync": "starting" }),
    )
    .await?;
    let sync = crate::Sync {
        pathless: true,
        backend_config,
        rollback: None,
    };
    crate::cmd_sync_into(cli, backend, &ws.name, source, json, sync).await?;
    let event = json!({ "serial": fp.version.serial, "source_version": fp.version });
    guard::put(backend, ws, &rec, MigrationState::FinalSync, event).await
}
