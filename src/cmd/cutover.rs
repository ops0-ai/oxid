//! `oxid migration cutover` (design 0010, 9.1): final sync, verify and take-over of a frozen
//! workspace, each step refused on its precondition, resumable after a crash (step 0).

use anyhow::{Context, Result};
use serde_json::json;

use super::guard;
use super::migration::{
    fingerprint_error, not_verified, open, show, verify_run, with_verify, MigrationCommands,
};
use super::verify::{self, StateCopy, VerifyOptions};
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
    // Before anything is written: the verify of step 5 needs its reference.
    verify::require_reference(reference)?;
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
    // Step 1 (before any resume writes the record).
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
                "Workspace \"{}\" was written after the migration's last event: run `oxid \
                 migration verify` again (a passing verify makes the record current), or `oxid \
                 migration abort` and start over (`assess`, `verify`, `freeze`). Nothing was \
                 changed.",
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
    // Never over another cutover that may still be running (its final sync, verify or
    // take-over, or a resume of its sync): its next put would fail and so would this one's.
    let other = (rec.verify.take_over_run.as_ref()).or(rec.verify.final_sync_run.as_ref());
    let running = match other {
        Some(r) => may_be_running(backend, &ws, &rec, r).await?.map(|u| (r, u)),
        None => None,
    };
    if let Some((run, until)) = running {
        return Err(guard::precondition(
            "state",
            format!(
                "A cutover of workspace \"{}\" ({}) may be running now: wait for it, or \
                 until {} if it died on another host, then run `oxid migration cutover` \
                 (or `abort`) again. Nothing was changed.",
                ws.name,
                crate::provenance::sanitize(&run.holder, 128).unwrap_or_default(),
                until.to_rfc3339()
            ),
            json!({ "holder": run.holder, "until": until.to_rfc3339() }),
        ));
    }
    let (rec, resumed) = match resume_synced(backend, &ws, &rec).await? {
        Some(synced) => (synced, true),
        None => (rec, false),
    };
    // Steps 2 and 3.
    guard::refuse_old_runner(backend, &ws).await?;
    crate::refuse_sqlite_take_over(cli, backend, &ws)
        .await
        .map_err(|e| guard::precondition("sqlite_ci", format!("{e:#}"), json!({})))?;

    let stored = guard::stored_source(backend, &ws).await?;
    let kept = rec.watched_fingerprint().and_then(|f| f.partial.clone());
    let located = guard::locate(cli, backend_config, &ws, &stored, kept.as_ref())
        .map_err(|e| fingerprint_error(&ws, &stored.label, e))?;
    let (backend_config, kept_file) = guard::flags_or_kept(backend_config, &stored, kept.as_ref())?;
    let backend_config = &backend_config;
    let options = VerifyOptions {
        reference: reference.clone(),
        keep: false,
        backend_config: backend_config.clone(),
    };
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
            let synced = final_sync(
                cli,
                backend,
                &ws,
                rec,
                &located,
                read,
                &stored,
                backend_config,
            )
            .await;
            match synced {
                Ok(rec) => rec,
                Err(e) => {
                    forget_runs(backend, &ws, true).await;
                    return Err(e);
                }
            }
        }
    };
    let synced = rec
        .fingerprints
        .get(step::FINAL_SYNC)
        .cloned()
        .context("the record holds no final sync fingerprint")?;

    // Steps 5 and 6 up to the take-over: a refusal or error there clears this cutover's
    // stored runs, so a rerun does not wait on a process that stopped.
    let checked = async {
        // Step 5: verify at that serial, under the workspace lock (renewed: a rerun sees this
        // cutover running however long the verify takes).
        let ws = backend
            .get_workspace(&ws.name)
            .await?
            .context("the workspace is gone")?;
        let all = [crate::state::models::WORKSPACE_LOCK_ADDRESS.to_string()];
        let locks = crate::acquire_run_locks(backend, &ws.id, &all, cli.lock_timeout).await?;
        let verified = async {
            let json = crate::export_tfstate_as(cli, backend, &ws, true).await?;
            let json = String::from_utf8(json).context("export is not UTF-8")?;
            Box::pin(super::verify::verify(
                cli,
                &options,
                &ws,
                StateCopy::Source(json),
            ))
            .await
        };
        let report = crate::hold_run_locks(backend, &locks, verified).await;
        crate::release_run_locks(backend, &locks).await;
        let report = report?;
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

        let verified_serial = ws.serial;
        // Step 6: the source once more, then the take-over (whose own plan must be no-op and
        // whose read of the source must be the final sync's object: `cmd_apply`'s checks).
        read_unchanged(&located, &ws, &synced, "the final sync").await?;
        let mut rec = rec;
        rec.verify.take_over_run = Some(StoredRun {
            id: uuid::Uuid::new_v4().to_string(),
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
        // take-over must adopt what was verified. The puts since moved the last event, so the
        // workspace's newest write must be this final sync itself, at the serial verified.
        let origin = backend.workspace_origin(&ws.id).await?;
        let now = backend
            .get_workspace(&ws.name)
            .await?
            .context("the workspace is gone")?;
        let synced_last = (origin.last_write.as_ref()).map(|(id, _)| id)
            == rec.verify.final_sync_run.as_ref().map(|r| &r.id);
        if !synced_last || now.serial != verified_serial {
            return Err(guard::precondition(
                "record_current",
                format!(
                    "Workspace \"{}\" was written after the cut-over's verify (by something \
                     other than its final sync): what would be taken over was not verified. \
                     `oxid migration abort`, then start over (`assess`, `verify`, `freeze`). \
                     Nothing was taken over.",
                    ws.name
                ),
                json!({}),
            ));
        }
        anyhow::Ok((rec, report))
    };
    let (rec, report) = match checked.await {
        Ok(done) => done,
        Err(e) => {
            forget_runs(backend, &ws, false).await;
            return Err(e);
        }
    };
    let take_over_id = (rec.verify.take_over_run.as_ref()).map(|r| r.id.clone());
    let cutover = crate::set_cutover_run(crate::CutoverRun {
        run_id: take_over_id,
        migration_id: rec.row.id.clone(),
        backend_config: backend_config.clone(),
        source_version: Some(synced.version.clone()),
    });
    let opts = Default::default();
    let applied = on_big_stack(|| crate::cmd_apply(cli, &opts, true, None));
    drop(cutover);
    drop(kept_file);
    applied?;
    // Recorded only for the take-over this cutover stored.
    if own_run(
        backend,
        &ws,
        &rec,
        rec.verify.take_over_run.as_ref(),
        "apply",
    )
    .await?
    .is_none()
    {
        anyhow::bail!(
            "the take-over returned, but its stored run {} is not a succeeded take-over: see \
             `oxid history`, then `oxid migration status`",
            rec.verify
                .take_over_run
                .as_ref()
                .map_or("", |r| r.id.as_str())
        );
    }
    let rec = owned(backend, &ws, rec, synced).await?;
    show(
        &rec,
        false,
        "Cut over: oxid owns the workspace",
        json!({ "verify": report }),
    );
    Ok(())
}

/// The time until which `run`, a run `rec` stored, may still be running: `None` once its
/// process is gone from this host, or, on another host (where a live process cannot be told
/// from a dead one), once it holds no unexpired lock of the workspace (its final sync, verify
/// and take-over renew theirs) and the lock time has passed since the record's last put.
pub(crate) async fn may_be_running(
    backend: &dyn StateBackend,
    ws: &Workspace,
    rec: &Record,
    run: &StoredRun,
) -> Result<Option<chrono::DateTime<chrono::Utc>>> {
    if crate::state::lock::holder_is_dead_here(&run.holder) {
        return Ok(None);
    }
    let now = chrono::Utc::now();
    let ttl = chrono::Duration::seconds(crate::state::lock::run_lock_ttl_secs() as i64);
    let until =
        crate::migration::record::parse_time(&rec.row.updated_at).map_or(now + ttl, |t| t + ttl);
    let until = match backend.lock_holders(&ws.id).await?.contains(&run.holder) {
        true => until.max(now + ttl),
        false => until,
    };
    Ok((until > now).then_some(until))
}

/// After a cutover failed before its take-over: the runs it stored cleared, when the record
/// still holds them and nothing wrote the workspace since its last event (which the put would
/// hide), so a rerun need not wait for this process. `unsynced`: only while the stored final
/// sync did not commit (a rerun resumes one that did). Best effort: a rerun waits otherwise.
async fn forget_runs(backend: &dyn StateBackend, ws: &Workspace, unsynced: bool) {
    let holder = crate::state::lock::process_holder();
    let Ok(Some(mut rec)) = guard::active(backend, ws).await else {
        return;
    };
    let ours = |r: &Option<StoredRun>| r.as_ref().is_some_and(|r| r.holder == holder);
    if !(ours(&rec.verify.final_sync_run) || ours(&rec.verify.take_over_run))
        || !matches!(guard::invalidated(backend, ws, &rec).await, Ok(false))
    {
        return;
    }
    if let Some(sync) = rec.verify.final_sync_run.as_ref().filter(|_| unsynced) {
        let runs = backend
            .get_runs(&ws.id, std::slice::from_ref(&sync.id))
            .await;
        if !runs.is_ok_and(|r| r.iter().all(|r| r.status != "succeeded")) {
            return;
        }
    }
    (rec.verify.final_sync_run, rec.verify.take_over_run) = (None, None);
    let _ = guard::put(backend, ws, &rec, rec.state, json!({ "stopped": true })).await;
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
    // Committed: succeeded, or (killed between its commit and its end) the workspace's newest
    // write.
    let last = backend
        .workspace_origin(&ws.id)
        .await?
        .last_write
        .map(|(id, _)| id);
    Ok(runs.into_iter().find(|r| {
        let after = matches!(
            (crate::migration::record::parse_time(&r.started_at), event),
            (Some(run), Some(event)) if run > event
        );
        stored.id == r.id
            && r.holder.as_deref() == Some(stored.holder.as_str())
            && r.operation == operation
            && (r.status == "succeeded" || last.as_deref() == Some(r.id.as_str()))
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
    // Its stored sync must be the newest write: a stray `sync FILE` after it is not resumed.
    let last = backend
        .workspace_origin(&ws.id)
        .await?
        .last_write
        .map(|(id, _)| id);
    let own = own_run(backend, ws, rec, rec.verify.final_sync_run.as_ref(), "sync").await?;
    if !own.is_some_and(|r| last.as_deref() == Some(r.id.as_str())) {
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
                 writers again: `oxid migration abort`, then `assess`, `verify` and `freeze`. \
                 {}",
                fp.source.label,
                fp.read_at,
                guard::describe(&fp.version),
                match read.state {
                    Some(_) => guard::describe(&now),
                    None => "no state".into(),
                },
                match when {
                    "the freeze" => "Nothing was changed.",
                    // Step 6: the final sync is committed, the record at cutover_verified.
                    _ => "Nothing was taken over; the final sync stays.",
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
    source.partial = stored.partial || !backend_config.is_empty();
    rec.fingerprints.insert(step::FINAL_SYNC.into(), fp.clone());
    // A rerun after a failed take-over: that take-over is not this one's.
    rec.verify.take_over_run = None;
    let sync_id = uuid::Uuid::new_v4().to_string();
    rec.verify.final_sync_run = Some(StoredRun {
        id: sync_id.clone(),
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
        run_id: Some(&sync_id),
    };
    Box::pin(crate::cmd_sync_into(
        cli, backend, &ws.name, source, json, sync,
    ))
    .await?;
    let event = json!({ "serial": fp.version.serial, "source_version": fp.version });
    guard::put(backend, ws, &rec, MigrationState::FinalSync, event).await
}

/// Run `work` to its end on a thread of its own with a large stack: the take-over's apply,
/// nested under the cutover's frames, overflows the main thread's stack in debug builds.
fn on_big_stack<T: Send, F: std::future::Future<Output = T>>(work: impl FnOnce() -> F + Send) -> T {
    let handle = tokio::runtime::Handle::current();
    tokio::task::block_in_place(|| {
        std::thread::scope(|s| {
            std::thread::Builder::new()
                .name("oxid-take-over".into())
                .stack_size(256 << 20)
                .spawn_scoped(s, || handle.block_on(work()))
                .expect("a thread for the take-over")
                .join()
                .unwrap_or_else(|e| std::panic::resume_unwind(e))
        })
    })
}
