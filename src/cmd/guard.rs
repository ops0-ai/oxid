//! The migration record's hooks in other commands (design 0010, 5.3, 5.6): refusals a record's
//! state makes, the source watch, and the end of a handback; and what the migration commands
//! share (reading and putting a record with its event run, the older-runner check, reading the
//! source). Each hook returns at once for a workspace without an active record, as 0.11.3
//! behaves.

use std::path::Path;

use anyhow::{Context, Result};
use colored::Colorize;
use serde_json::{json, Value};

use crate::migration::record::{self, step, Fingerprint, MigrationState, Record};
use crate::state::backend::StateBackend;
use crate::state::backends::Read;
use crate::state::error::Refused;
use crate::state::models::{RunRecord, Workspace};
use crate::state::source::{Source, SourceVersion};
use crate::{Cli, Configured};

// ─── Reading and writing the record ─────────────────────────────────────────

/// The workspace's active record, decoded.
pub(crate) async fn active(backend: &dyn StateBackend, ws: &Workspace) -> Result<Option<Record>> {
    match backend.migration_record(&ws.id).await? {
        Some(row) if row.active => Record::decode(row).map(Some),
        _ => Ok(None),
    }
}

/// The workspace's newest state-writing run (`Origin::last_write`), with its start and holder.
pub(crate) async fn last_write(
    backend: &dyn StateBackend,
    ws: &Workspace,
) -> Result<Option<RunRecord>> {
    let origin = backend.workspace_origin(&ws.id).await?;
    let Some((id, _)) = origin.last_write else {
        return Ok(None);
    };
    Ok(backend.get_runs(&ws.id, &[id]).await?.into_iter().next())
}

/// Whether a state-writing run newer than the record's last event invalidates it (5.3).
pub(crate) async fn invalidated(
    backend: &dyn StateBackend,
    ws: &Workspace,
    rec: &Record,
) -> Result<bool> {
    let last = last_write(backend, ws).await?;
    // When it committed (its end), else its start.
    Ok(rec.invalidated((last.as_ref()).map(|r| {
        let at = r.completed_at.as_deref().unwrap_or(&r.started_at);
        (r.id.as_str(), at, r.holder.as_deref())
    })))
}

/// Put `rec` moved to `to` (or kept) with compare and set, then its event run (design 0010,
/// 5.4): a `plan` run whose provenance holds `migration_event` with `event`'s fields. Returns
/// the record as put.
pub(crate) async fn put(
    backend: &dyn StateBackend,
    ws: &Workspace,
    rec: &Record,
    to: MigrationState,
    event: Value,
) -> Result<Record> {
    let run_id = uuid::Uuid::new_v4().to_string();
    let row = rec.to_row(to, &run_id);
    let version = backend
        .put_migration_record(&row, Some(rec.row.version))
        .await?;
    // The record first, then its event run: a failure between leaves a record whose
    // `last_event_run_id` names no run, which `status` reports.
    let mut details = json!({ "id": rec.row.id, "from": rec.state.as_str(), "to": to.as_str() });
    if let (Some(d), Value::Object(extra)) = (details.as_object_mut(), event) {
        d.extend(extra);
    }
    if let Err(e) = event_run(backend, ws, &run_id, details).await {
        eprintln!(
            "{} the migration's event run was not recorded ({e:#}); `oxid migration status` \
             shows the record without it",
            "warning:".yellow().bold()
        );
    }
    let mut put = Record::decode(row)?;
    put.row.version = version;
    // The database's clock stamped the put: read it back while it is active, and only if it is
    // still this put (another writer's newer version must make the caller's next put fail).
    if let Some(stored) = active(backend, ws)
        .await?
        .filter(|r| r.row.id == put.row.id && r.row.version == version)
    {
        return Ok(stored);
    }
    Ok(put)
}

async fn event_run(
    backend: &dyn StateBackend,
    ws: &Workspace,
    run_id: &str,
    event: Value,
) -> Result<()> {
    let mut provenance = crate::run_provenance(None);
    let details = provenance.details.get_or_insert_with(|| json!({ "v": 1 }));
    if let Some(d) = details.as_object_mut() {
        // Never a cutover's `take_over`: an event run writes no state.
        d.remove("take_over");
        d.insert("migration_event".into(), event);
    }
    let op = crate::state::models::PLAN_OPERATION;
    backend
        .start_run_with_id(&ws.id, run_id, op, 0, &provenance)
        .await?;
    backend
        .complete_run(run_id, "succeeded", 0, 0, None, None)
        .await
}

/// `migration_precondition` naming `precondition`, with `extra` details.
pub(crate) fn precondition(precondition: &str, message: String, extra: Value) -> anyhow::Error {
    let mut details = json!({ "precondition": precondition });
    if let (Some(d), Value::Object(extra)) = (details.as_object_mut(), extra) {
        d.extend(extra);
    }
    Refused::with_details("migration_precondition", message, details)
}

/// `migration_precondition` `state`: the command needs the record in one of `wanted`.
pub(crate) fn wrong_state(
    ws: &Workspace,
    rec: Option<&Record>,
    wanted: &str,
    what: &str,
) -> anyhow::Error {
    let now = rec.map_or("no migration record".to_string(), |r| {
        format!("migration {} is in {}", r.row.id, r.state)
    });
    precondition(
        "state",
        format!(
            "{what} needs workspace \"{}\"'s migration in {wanted}, and {now}. Nothing was \
             changed.",
            ws.name
        ),
        json!({ "state": rec.map(|r| r.state.as_str()) }),
    )
}

/// Free text a person gave (`-paused`, `-by`, `-attest`) as stored and printed.
pub(crate) fn attested_text(flag: &str, value: &str) -> Result<String> {
    crate::provenance::sanitize(value, 512).with_context(|| {
        format!("{flag} is empty or looks like a secret: say in words what was done")
    })
}

// ─── No 0.11.3 runner (5.5) ─────────────────────────────────────────────────

/// Refuse (`old_runner`) while an oxid older than 0.11.4 ran on the workspace inside the
/// window, or (PostgreSQL) a write of one was noted in the last 7 days.
pub(crate) async fn refuse_old_runner(backend: &dyn StateBackend, ws: &Workspace) -> Result<()> {
    let now = chrono::Utc::now();
    let day = 86_400u64;
    let starts: Vec<_> = (backend.list_runs(&ws.id, 5000).await?.iter())
        .filter_map(|r| record::parse_time(&r.started_at))
        .collect();
    let window = record::runner_window(&starts, now);
    let runners = backend
        .recent_runners(&ws.id, record::MAX_WINDOW_DAYS as u64 * day)
        .await?;
    let old = record::old_runners(&runners, window, now);
    if let Some((r, until)) = old.iter().max_by_key(|(_, until)| *until) {
        let version = r
            .oxid_version
            .as_deref()
            .unwrap_or("an oxid older than 0.11.4");
        let host = (r.hostname.as_deref())
            .and_then(|h| crate::provenance::sanitize(h, 128))
            .unwrap_or_else(|| "an unknown host".into());
        return Err(precondition(
            "old_runner",
            format!(
                "oxid {version} ran on workspace \"{}\" from {host} at {}; it does not honour \
                 the migration's refusals. Upgrade every runner to 0.11.4, then wait: refused \
                 until {} ({} days after its last run{}). Nothing was changed.",
                ws.name,
                r.last_started_at,
                until.to_rfc3339(),
                window.num_days(),
                match window.num_days() > record::MIN_WINDOW_DAYS {
                    true => ", two of the longest gaps between this workspace's runs",
                    false => "",
                }
            ),
            json!({ "runners": old.iter().map(|(r, u)| json!({
                "oxid_version": r.oxid_version, "hostname": r.hostname,
                "last_started_at": r.last_started_at, "until": u.to_rfc3339(),
            })).collect::<Vec<_>>() }),
        ));
    }
    let seen = backend
        .older_client_seen(&ws.id, record::MIN_WINDOW_DAYS as u64 * day)
        .await?;
    if let Some(s) = seen.first() {
        let login = crate::provenance::sanitize(&s.db_user, 128).unwrap_or_default();
        return Err(precondition(
            "old_runner",
            format!(
                "An oxid older than 0.11.4 wrote workspace \"{}\" as database login {login} at \
                 {}; it does not honour the migration's refusals. Upgrade every runner to \
                 0.11.4, then wait 7 days after that write. Nothing was changed.",
                ws.name, s.last_seen
            ),
            json!({ "runners": seen.iter().map(|s| json!({
                "db_user": s.db_user, "client": s.client, "last_seen": s.last_seen,
            })).collect::<Vec<_>>() }),
        ));
    }
    Ok(())
}

// ─── The source (5.6) ────────────────────────────────────────────────────────

/// Where the workspace's source is read, as this configuration names it.
pub(crate) struct Located {
    configured: Configured,
    pub tf_ws: String,
    config_dir: std::path::PathBuf,
    /// The partial configuration's settings kept in fingerprints (`record::kept`).
    partial: Option<crate::state::backends::Settings>,
}

/// The configured source of `ws`, checked to name what `stored` was read from: `Err` says why
/// it cannot be read (another backend, settings given with `-backend-config` not given again).
/// A partial source without `-backend-config` is read with the settings a fingerprint kept
/// (`kept`), still checked against the stored settings hash.
pub(crate) fn locate(
    cli: &Cli,
    backend_config: &[String],
    ws: &Workspace,
    stored: &Source,
    kept: Option<&crate::state::backends::Settings>,
) -> Result<Located> {
    let config = Path::new(&cli.config);
    let mut configured = crate::configured_source(config, backend_config)?
        .unwrap_or(Configured::Local(Default::default()));
    let tf_ws = crate::guard_tf_workspace(ws, Some(stored));
    let partial = match (backend_config.is_empty(), kept) {
        (false, _) => {
            let t = match &configured {
                Configured::Backend(t, _) => t.as_str(),
                Configured::Local(_) => "local",
            };
            Some(record::kept(
                t,
                &crate::backend_config_settings(backend_config)?,
            ))
        }
        (true, Some(kept)) if stored.partial => {
            if let Configured::Backend(_, s) = &mut configured {
                s.extend(kept.clone());
            }
            Some(kept.clone())
        }
        (true, _) if stored.partial => anyhow::bail!(
            "{} was read with -backend-config settings: pass the same -backend-config flags",
            stored.label
        ),
        _ => None,
    };
    match &configured {
        Configured::Backend(..) if stored.hash.is_some() => {
            if !crate::same_settings(stored, &configured, &tf_ws) {
                anyhow::bail!(
                    "this configuration's backend settings name another state than {}",
                    stored.label
                );
            }
        }
        Configured::Backend(..) => {}
        Configured::Local(_) if stored.backend => anyhow::bail!(
            "this configuration names no backend, and the source is {}",
            stored.label
        ),
        Configured::Local(_) => {}
    }
    Ok(Located {
        configured,
        tf_ws,
        config_dir: crate::config_dir(config).to_path_buf(),
        partial,
    })
}

/// The `-backend-config` flags a step passes on (to a sync, verify, the take-over, an export):
/// those given, or for a partial source given none the settings its fingerprint kept, as a
/// file (removed when the returned handle drops).
pub(crate) fn flags_or_kept(
    backend_config: &[String],
    stored: &Source,
    kept: Option<&crate::state::backends::Settings>,
) -> Result<(Vec<String>, Option<tempfile::NamedTempFile>)> {
    match (backend_config.is_empty(), kept) {
        (true, Some(kept)) if stored.partial => {
            let mut f = tempfile::Builder::new()
                .prefix("oxid-kept-")
                .suffix(".hcl")
                .tempfile()?;
            std::io::Write::write_all(&mut f, record::kept_as_hcl(kept).as_bytes())?;
            let path = f.path().display().to_string();
            Ok((vec![path], Some(f)))
        }
        _ => Ok((backend_config.to_vec(), None)),
    }
}

impl Located {
    /// The state's version from its metadata where the backend has such a call (the watch).
    pub(crate) async fn version(&self) -> Result<Option<SourceVersion>> {
        let (t, s) = self.parts();
        crate::state::backends::version_in(t, s, &self.tf_ws, &self.config_dir).await
    }

    /// The state itself (the full reader), with its version.
    pub(crate) async fn read(&self) -> Result<Read> {
        let (t, s) = self.parts();
        let mut read = match &self.configured {
            Configured::Local(s) => {
                crate::state::backends::local::read_in(s, &self.tf_ws, &self.config_dir).await?
            }
            Configured::Backend(..) => crate::state::backends::read(t, s, &self.tf_ws)
                .await
                .with_context(|| {
                    format!("Could not read the Terraform state in the {t} backend")
                })?,
        };
        // Every reader hashes the body; one that did not say still has it.
        if read.version.is_none() {
            read.version = read.state.as_deref().map(SourceVersion::of_body);
        }
        Ok(read)
    }

    fn parts(&self) -> (&str, &crate::state::backends::Settings) {
        match &self.configured {
            Configured::Local(s) => ("local", s),
            Configured::Backend(t, s) => (t.as_str(), s),
        }
    }

    /// A fingerprint of `read` (no credential: `Source` holds none).
    pub(crate) fn fingerprint(&self, read: &Read, stored: &Source) -> Fingerprint {
        let version = read.version.clone().unwrap_or_default();
        let (lineage, serial) = (version.lineage.clone(), version.serial);
        Fingerprint {
            source: Source {
                label: read.source.clone(),
                hash: self.configured.hash(&self.tf_ws).or(stored.hash.clone()),
                config_hash: (self.configured.config_hash(&self.tf_ws))
                    .or(stored.config_hash.clone()),
                lineage,
                serial,
                ..stored.clone()
            },
            version,
            read_at: chrono::Utc::now().to_rfc3339(),
            partial: self.partial.clone(),
        }
    }
}

/// The source the workspace was imported or synced from (its newest `state_source`).
pub(crate) async fn stored_source(backend: &dyn StateBackend, ws: &Workspace) -> Result<Source> {
    let (_, stored) = crate::stored_source(backend, ws).await?;
    stored.with_context(|| {
        format!(
            "workspace \"{}\" records no Terraform source (it was not imported or synced from \
             one): there is nothing to migrate from",
            ws.name
        )
    })
}

/// What the source watch found.
#[derive(Debug)]
pub(crate) enum Watched {
    /// The same state object as the fingerprint's.
    Same,
    /// Another one (what it is now, for messages).
    Written(SourceVersion),
    /// No state there.
    Gone,
    /// The backend answered with an error or not in time (why).
    Unreadable(String),
    /// This configuration cannot say where the source is (why): the watch is blind.
    NotLocated(String),
}

impl Watched {
    pub(crate) fn json(&self) -> Value {
        match self {
            Watched::Same => json!({ "result": "same" }),
            Watched::Written(v) => json!({ "result": "written", "version": v }),
            Watched::Gone => json!({ "result": "gone" }),
            Watched::Unreadable(why) => json!({ "result": "unreadable", "error": why }),
            Watched::NotLocated(why) => json!({ "result": "blind", "error": why }),
        }
    }
}

/// Compare the source with `fp` (design 0010, 5.6): the metadata call, and the body only when
/// that cannot tell (an azurerm lock changes the ETag alone).
pub(crate) async fn compare_source(
    cli: &Cli,
    backend_config: &[String],
    ws: &Workspace,
    fp: &Fingerprint,
) -> Watched {
    let located = match locate(cli, backend_config, ws, &fp.source, fp.partial.as_ref()) {
        Ok(l) => l,
        Err(e) => return Watched::NotLocated(format!("{e:#}")),
    };
    let now = match located.version().await {
        Ok(Some(v)) => v,
        Ok(None) => return Watched::Gone,
        Err(e) => return Watched::Unreadable(format!("{e:#}")),
    };
    match fp.version.same_object(&now) {
        Some(true) => Watched::Same,
        Some(false) => Watched::Written(now),
        None => match located.read().await {
            Ok(Read { state: None, .. }) => Watched::Gone,
            Ok(read) => {
                let body = read.version.unwrap_or_default();
                // Without both content hashes nothing shows it is the same: written.
                let same = matches!(
                    (&fp.version.content_sha256, &body.content_sha256),
                    (Some(a), Some(b)) if a == b
                );
                match same {
                    true => Watched::Same,
                    false => Watched::Written(body),
                }
            }
            Err(e) => Watched::Unreadable(format!("{e:#}")),
        },
    }
}

/// How the watch names a version for a person.
pub(crate) fn describe(v: &SourceVersion) -> String {
    let id = (v.version_id.as_ref().map(|i| format!("version id {i}")))
        .or_else(|| v.generation.as_ref().map(|g| format!("generation {g}")))
        .or_else(|| {
            v.state_version_id
                .as_ref()
                .map(|s| format!("state version {s}"))
        })
        .or_else(|| v.etag.as_ref().map(|e| format!("ETag {e}")))
        .or_else(|| {
            (v.content_sha256.as_ref()).map(|h| format!("content {}", &h[..h.len().min(12)]))
        })
        .unwrap_or_else(|| "another version".into());
    match v.serial {
        Some(s) => format!("{id} (serial {s})"),
        None => id,
    }
}

/// The source watch on an active record (5.6): `oxid_owned -> source_written` when the source
/// changed; a warning when it is gone or unreadable. Returns the record as it is now and what
/// the watch found (`None`: not watched).
pub(crate) async fn run_watch(
    cli: &Cli,
    backend_config: &[String],
    backend: &dyn StateBackend,
    ws: &Workspace,
    rec: Record,
) -> Result<(Record, Option<Watched>)> {
    if !rec.state.watched() {
        return Ok((rec, None));
    }
    let Some(fp) = rec.fingerprints.get(step::OWNED).cloned() else {
        return Ok((rec, None));
    };
    let found = compare_source(cli, backend_config, ws, &fp).await;
    let rec = match (&found, rec.state) {
        (Watched::Written(now), MigrationState::OxidOwned) => {
            let event = json!({ "source_version": now, "cut_over_serial": fp.version.serial });
            match put(backend, ws, &rec, MigrationState::SourceWritten, event).await {
                Ok(moved) => moved,
                // Another run moved it meanwhile, or this login may not write: the next run
                // reads again (no retry, 9.2).
                Err(e) => {
                    tracing::debug!("source watch: the record was not moved: {e:#}");
                    active(backend, ws).await?.unwrap_or(rec)
                }
            }
        }
        _ => rec,
    };
    match &found {
        Watched::Same => {}
        Watched::Written(now) => eprintln!(
            "{} {} is at {} since the cut-over at serial {}: someone wrote it with Terraform \
             or OpenTofu. oxid refuses writes to workspace \"{}\" until `oxid migration \
             reconfirm`, `oxid migration handback`, or `oxid migration retire` (when the source \
             is gone).",
            "warning:".yellow().bold(),
            fp.source.label,
            describe(now),
            fp.version.serial.map_or("?".into(), |s| s.to_string()),
            ws.name
        ),
        Watched::Gone => eprintln!(
            "{} source_gone: {} holds no state any more; if the old backend is decommissioned, \
             `oxid migration retire -attest TEXT` ends the watch.",
            "warning:".yellow().bold(),
            fp.source.label
        ),
        Watched::Unreadable(why) => eprintln!(
            "{} the source watch could not read {} ({why}); the run goes on. If the old \
             backend is decommissioned, `oxid migration retire -attest TEXT` ends the watch.",
            "warning:".yellow().bold(),
            fp.source.label
        ),
        Watched::NotLocated(why) => eprintln!(
            "{} the source watch is blind for workspace \"{}\": {why}. Pass the source's \
             -backend-config flags to `oxid migration status` to check it.",
            "warning:".yellow().bold(),
            ws.name
        ),
    }
    Ok((rec, Some(found)))
}

// ─── The hooks ──────────────────────────────────────────────────────────────

/// Whether this command is a way out of a journal row (`state recover`, `state pending
/// reconcile`), which `source_written` never blocks.
fn recovery(cli: &Cli) -> bool {
    use crate::{Commands, PendingCommands, StateCommands};
    matches!(
        &cli.command,
        Commands::State {
            command: StateCommands::Recover { .. }
                | StateCommands::Pending {
                    command: PendingCommands::Reconcile(_)
                }
        }
    )
}

/// Before a run that writes state takes its locks: refused while the record is
/// `hand_back_pending` or `source_written`; runs the source watch first.
pub async fn refuse_write(cli: &Cli, backend: &dyn StateBackend, ws: &Workspace) -> Result<()> {
    let Some(rec) = active(backend, ws).await? else {
        return Ok(());
    };
    let (rec, _) = run_watch(cli, &[], backend, ws, rec).await?;
    match rec.state {
        MigrationState::HandBackPending => Err(Refused::with_details(
            "migration_in_progress",
            format!(
                "Workspace \"{}\" is being handed back to Terraform (workspace migration {} in \
                 hand_back_pending): oxid writes are refused. Push the export (`tofu state push \
                 FILE`), then `oxid sync` ends it; `oxid migration handback -cancel` takes it \
                 back before the push. Nothing was changed.",
                ws.name, rec.row.id
            ),
            json!({ "migration": rec.row.id, "state": rec.state.as_str() }),
        )),
        MigrationState::SourceWritten if !recovery(cli) => {
            let fp = rec.fingerprints.get(step::OWNED);
            let label = fp.map_or("the source".to_string(), |f| f.source.label.clone());
            Err(Refused::with_details(
                "source_written",
                format!(
                    "{label} was written by Terraform or OpenTofu after workspace \"{}\" was cut \
                     over to oxid (workspace migration {} in source_written): oxid writes are \
                     refused. `oxid migration reconfirm` (or `reconfirm -adopt-source`) accepts \
                     the new state, `oxid migration handback` hands it back, `oxid migration \
                     retire` ends the watch when the source is gone. Nothing was changed.",
                    ws.name, rec.row.id
                ),
                json!({ "migration": rec.row.id, "state": rec.state.as_str() }),
            ))
        }
        _ => Ok(()),
    }
}

/// End an `assessed` record that a bare take-over or adopt-lineage overrides (an existing
/// edge, `-> aborted`), so it is not left behind. Ended before the operation runs, so a
/// take-over refused later still leaves it aborted: an assessment is only a note, and a new
/// `oxid migration assess` makes another.
async fn end_assessed(backend: &dyn StateBackend, ws: &Workspace, rec: &Record, why: &str) {
    let event = json!({ "note": why });
    if let Err(e) = put(backend, ws, rec, MigrationState::Aborted, event).await {
        tracing::debug!("the assessed record was not ended: {e:#}");
    }
}

/// A bare `apply -take-over`: refused while a record past `assessed` is active (cutover's own
/// take-over passes).
pub async fn refuse_take_over(backend: &dyn StateBackend, ws: &Workspace) -> Result<()> {
    let rec = active(backend, ws).await?;
    if crate::cutover_active() {
        // Only this process's cutover, still at cutover_verified (an abort meanwhile ends it).
        let holder = crate::state::lock::process_holder();
        let ours = rec.as_ref().is_some_and(|r| {
            r.state == MigrationState::CutoverVerified
                && (r.verify.take_over_run.as_ref()).is_some_and(|t| t.holder == holder)
        });
        // Debug builds: a take-over driven without a record (`OXID_TEST_FAULT=cutover:apply`).
        let simulated = rec.is_none() && crate::executor::test_fault("cutover", "apply");
        return match ours || simulated {
            true => Ok(()),
            false => Err(precondition(
                "state",
                format!(
                    "Workspace \"{}\"'s migration is no longer this cutover's at \
                     cutover_verified (aborted or moved meanwhile): the take-over is refused. \
                     Nothing was changed.",
                    ws.name
                ),
                json!({}),
            )),
        };
    }
    let Some(rec) = rec else {
        return Ok(());
    };
    if rec.state == MigrationState::Assessed {
        end_assessed(backend, ws, &rec, "a bare `oxid apply -take-over` ran").await;
        return Ok(());
    }
    Err(Refused::with_details(
        "migration_in_progress",
        format!(
            "Workspace \"{}\" has a workspace migration in {} ({}): a bare `-take-over` is \
             refused. `oxid migration cutover` takes it over with its checks, or `oxid \
             migration abort` abandons the migration first. Nothing was changed.",
            ws.name, rec.state, rec.row.id
        ),
        json!({ "migration": rec.row.id, "state": rec.state.as_str() }),
    ))
}

/// `init -adopt-lineage` and `workspace delete`: refused while a record past `assessed` is
/// active.
pub async fn refuse_lineage_or_delete(backend: &dyn StateBackend, ws: &Workspace) -> Result<()> {
    let Some(rec) = active(backend, ws).await? else {
        return Ok(());
    };
    if rec.state == MigrationState::Assessed {
        end_assessed(
            backend,
            ws,
            &rec,
            "`init -adopt-lineage` or `workspace delete` ran",
        )
        .await;
        return Ok(());
    }
    let out = match rec.state.before_owned() {
        true => "`oxid migration abort`",
        false => {
            "`oxid migration retire`, or `oxid migration handback` and then `oxid sync` once \
             the export is pushed,"
        }
    };
    Err(Refused::with_details(
        "migration_in_progress",
        format!(
            "Workspace \"{}\" has a workspace migration in {} ({}): adopting another lineage \
             or deleting the workspace is refused while it is active; {out} ends it first. \
             Nothing was changed.",
            ws.name, rec.state, rec.row.id
        ),
        json!({ "migration": rec.row.id, "state": rec.state.as_str() }),
    ))
}

/// The source watch (`plan`, `drift`): a Terraform write after the cut-over moves the record to
/// `source_written`, with a warning.
pub async fn watch(cli: &Cli, backend: &dyn StateBackend, ws: &Workspace) -> Result<()> {
    // A read-only login without the record's grant: the plan goes on, the watch is skipped.
    let rec = match active(backend, ws).await {
        Ok(Some(rec)) => rec,
        Ok(None) => return Ok(()),
        Err(e) => {
            eprintln!(
                "{} the migration record could not be read ({e:#}); the source watch was \
                 skipped",
                "warning:".yellow().bold()
            );
            return Ok(());
        }
    };
    run_watch(cli, &[], backend, ws, rec).await.map(|_| ())
}

/// After a successful `oxid sync` in run `run_id`: a mirrored handback ends the record.
pub async fn after_sync(backend: &dyn StateBackend, ws: &Workspace, run_id: &str) -> Result<()> {
    let Some(rec) = active(backend, ws).await? else {
        return Ok(());
    };
    end_handback(backend, ws, &rec, run_id, None)
        .await
        .map(|_| ())
}

/// End `rec` (`-> source_owned`) for the succeeded sync run `run_id`, when it read the
/// migration's own source without a file (its recorded source has the handback's, else the
/// cut-over's, label and settings hash): a file or standard input may mirror the workspace
/// but proves nothing about the backend Terraform writes. Returns whether it ended.
pub(crate) async fn end_handback(
    backend: &dyn StateBackend,
    ws: &Workspace,
    rec: &Record,
    run_id: &str,
    note: Option<&str>,
) -> Result<bool> {
    // Only `sync_allowed` let an owned workspace be synced: the export was pushed.
    let note = match rec.state {
        MigrationState::HandBackPending => note,
        MigrationState::OxidOwned | MigrationState::SourceWritten => {
            Some("handed back outside `oxid migration handback`")
        }
        _ => return Ok(false),
    };
    let expected = (rec.fingerprints.get(step::HANDBACK))
        .or_else(|| rec.fingerprints.get(step::OWNED))
        .map(|f| f.source.clone());
    let synced = (backend
        .provenance_runs(&ws.id, crate::state::source::KEY, 20)
        .await?)
        .into_iter()
        .find(|(run, _)| run.id == run_id && run.operation == "sync" && run.status == "succeeded")
        .and_then(|(_, v)| serde_json::from_value::<Source>(v).ok());
    let ours = match (&expected, &synced) {
        (Some(e), Some(s)) => record::same_source(e, s),
        // A record without fingerprints (written by hand): `oxid sync` itself lets only a
        // sync through the configured backend end a handback or a rollback (design 9.2).
        (None, Some(_)) => true,
        _ => false,
    };
    if !ours {
        eprintln!(
            "{} sync run {run_id} read {}, not the migration's source{}: workspace migration {} \
             stays {}. `oxid sync` without a file, from the configured backend, ends it.",
            "warning:".yellow().bold(),
            synced
                .as_ref()
                .map_or("an unknown source".into(), |s| s.label.clone()),
            expected
                .as_ref()
                .map_or(String::new(), |e| format!(" ({})", e.label)),
            rec.row.id,
            rec.state
        );
        return Ok(false);
    }
    let event = json!({ "sync_run": run_id, "note": note });
    let ended = put(backend, ws, rec, MigrationState::SourceOwned, event).await?;
    println!(
        "  {} Workspace migration {} ended: Terraform owns workspace \"{}\" again (source_owned).",
        "✓".green().bold(),
        ended.row.id,
        ws.name
    );
    Ok(true)
}
