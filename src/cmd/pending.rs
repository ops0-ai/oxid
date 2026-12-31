//! `oxid state pending inspect` and `reconcile` (design 0010, 10.1, 10.3): show unfinished
//! provider operations, and resolve one by reading its object back.

use std::sync::Arc;

use anyhow::Result;
use colored::Colorize;
use serde::Serialize;

use crate::executor::engine::{ResourceEngine, Secrets, StoredInstance};
use crate::recovery::quarantine::{may_be_in_flight, quarantined};
use crate::state::backend::StateBackend;
use crate::state::models::{
    action, ChangeCommit, JournalClear, PendingOp, ResourceState, RowWrite, RunRecord,
    DEPOSED_ACTION,
};
use crate::{cli_json, state, Cli, ExitStatus};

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
    #[arg(long, conflicts_with_all = ["keep_state", "absent"])]
    pub accept_read: bool,
    /// The stored row stays as it is
    #[arg(long, conflicts_with = "absent")]
    pub keep_state: bool,
    /// The object does not exist: the row, if any, is removed
    #[arg(long)]
    pub absent: bool,
    /// Print the result as one JSON document on stdout
    #[arg(long)]
    pub json: bool,
}

/// One journal row as `inspect` shows it (design 0010, 10.1).
#[derive(Serialize)]
struct Operation {
    address: String,
    action: String,
    run_id: Option<String>,
    /// `None`: the run is not recorded (deleted from `runs`).
    run_status: Option<String>,
    started_at: String,
    /// `in_flight` (its run renews a lock), `unknown` (its run died or lost its lease) or
    /// `deposed` (a deposed object, which the next plan destroys).
    state: &'static str,
    planned_id: Option<String>,
    quarantined: bool,
}

#[derive(Serialize)]
struct LockSummary {
    holder: String,
    addresses: usize,
    expires_at: Option<String>,
}

#[derive(Serialize)]
struct Inspection {
    workspace: String,
    operations: Vec<Operation>,
    locks: Vec<LockSummary>,
    errored_files: Vec<String>,
    /// The SQLite file's `integrity_check` problems (none: sound).
    integrity: Vec<String>,
}

/// The id of a journaled object (a deposed one's under `attributes`).
fn planned_id(op: &PendingOp) -> Option<String> {
    let v: serde_json::Value = serde_json::from_str(op.planned_json.as_deref()?).ok()?;
    let id = v.get("id").or_else(|| v.get("attributes")?.get("id"))?;
    // A planned create's id is unknown (`UNKNOWN_SENTINEL`): it has none yet.
    (id.as_str())
        .filter(|id| *id != crate::cty::json::UNKNOWN_SENTINEL)
        .map(str::to_string)
}

/// The runs of `ops`.
async fn runs_of(
    backend: &dyn StateBackend,
    workspace_id: &str,
    ops: &[PendingOp],
) -> Result<Vec<RunRecord>> {
    let mut ids: Vec<String> = ops.iter().filter_map(|p| p.run_id.clone()).collect();
    ids.sort();
    ids.dedup();
    backend.get_runs(workspace_id, &ids).await
}

/// The `.oxid/errored-<run>.json` files not yet recovered, as `report_pending` finds them.
fn errored_files(cli: &Cli) -> Vec<String> {
    let pattern = format!("{}/errored-*.json", glob::Pattern::escape(&cli.working_dir));
    (glob::glob(&pattern).into_iter().flatten().flatten())
        .map(|p| p.display().to_string())
        .collect()
}

pub async fn inspect(cli: &Cli, args: &InspectArgs) -> Result<()> {
    let backend = crate::open_backend_as(&cli.working_dir, true, true).await?;
    backend.initialize_read().await?;
    let ws = crate::selected_workspace(cli, &*backend).await?;
    let mut ops = backend.all_pending_ops(&ws.id).await?;
    if let Some(a) = &args.address {
        ops.retain(|p| &p.address == a);
    }
    ops.sort_by(|a, b| (&a.address, &a.created_at).cmp(&(&b.address, &b.created_at)));
    let runs = runs_of(&*backend, &ws.id, &ops).await?;
    let locks = backend.locks_of(&ws.id).await?;
    // A holder renews its locks while its process lives: unexpired, and not a dead process of
    // this host (whose locks the next writer reaps).
    let renewing = |holder: &str| {
        locks.iter().any(|l| l.locked_by == holder) && !state::lock::holder_is_dead_here(holder)
    };
    let operations: Vec<Operation> = (ops.iter())
        .map(|p| {
            let run = (p.run_id.as_ref()).and_then(|id| runs.iter().find(|r| &r.id == id));
            let state = match () {
                _ if p.action == DEPOSED_ACTION => "deposed",
                _ if run.and_then(|r| r.holder.as_deref()).is_some_and(renewing) => "in_flight",
                _ => "unknown",
            };
            Operation {
                address: p.address.clone(),
                action: p.action.clone(),
                run_id: p.run_id.clone(),
                run_status: run.map(|r| r.status.clone()),
                started_at: p.created_at.clone(),
                state,
                planned_id: planned_id(p),
                // As apply refuses it, and a dead process of this host's, which the next
                // command marks crashed.
                quarantined: state == "unknown"
                    && (!quarantined(std::slice::from_ref(p), &runs).is_empty()
                        || run
                            .and_then(|r| r.holder.as_deref())
                            .is_some_and(state::lock::holder_is_dead_here)),
            }
        })
        .collect();
    let mut holders: Vec<LockSummary> = Vec::new();
    for l in &locks {
        match holders.iter_mut().find(|h| h.holder == l.locked_by) {
            Some(h) => {
                h.addresses += 1;
                h.expires_at = h.expires_at.take().max(l.expires_at.clone());
            }
            None => holders.push(LockSummary {
                holder: l.locked_by.clone(),
                addresses: 1,
                expires_at: l.expires_at.clone(),
            }),
        }
    }
    let inspection = Inspection {
        workspace: ws.name.clone(),
        operations,
        locks: holders,
        errored_files: errored_files(cli),
        integrity: backend.integrity_check().await?,
    };
    print_inspection(&inspection);
    let unknown = inspection.operations.iter().any(|o| o.state == "unknown");
    cli_json::emit(inspection);
    match unknown {
        true => Err(ExitStatus(2).into()),
        false => Ok(()),
    }
}

fn print_inspection(i: &Inspection) {
    if i.operations.is_empty() {
        println!(
            "No unfinished provider operations in workspace \"{}\".",
            i.workspace
        );
    } else {
        println!(
            "Unfinished provider operations in workspace \"{}\":",
            i.workspace
        );
    }
    for o in &i.operations {
        let run = o.run_id.as_deref().unwrap_or("unknown");
        let status = o.run_status.as_deref().unwrap_or("not recorded");
        let a = &o.address;
        // A create's id never came back: reconcile cannot read it.
        let errored = (i.errored_files.iter())
            .find(|f| f.ends_with(&format!("errored-{run}.json")))
            .map(String::as_str);
        let resolve = crate::recovery::quarantine::create_next_step(a, &o.action, errored)
            .unwrap_or_else(|| format!("`oxid state pending reconcile {a}`"));
        let next = match (o.state, o.quarantined) {
            ("deposed", _) => "an old object the next apply destroys".to_string(),
            ("in_flight", _) => "its run is still going: wait for it".to_string(),
            (_, true) => format!("outcome unknown, changes there are refused: {resolve}"),
            _ => format!(
                "outcome unknown, and its run may still be going (it holds no live lock, but \
                 its process may be asleep or on another machine): once its process is known to \
                 be gone, `oxid state unlock --run {run}`, then {resolve}"
            ),
        };
        let id = (o.planned_id.as_deref()).map_or(String::new(), |id| format!(", id {id}"));
        println!(
            "  - {} ({}{id}, run {run} {status}, started {}) [{}]: {next}",
            o.address.bold(),
            o.action,
            o.started_at,
            o.state
        );
    }
    for l in &i.locks {
        let until = l.expires_at.as_deref().unwrap_or("no expiry");
        println!(
            "Lock: {} holds {} address(es), until {until}",
            l.holder, l.addresses
        );
    }
    for f in &i.errored_files {
        println!("Errored file: {f} (run `oxid state recover {f}`)");
    }
    for p in &i.integrity {
        println!(
            "{} the state database is damaged: {p}",
            "Error:".red().bold()
        );
    }
}

/// What the provider's read found of a journaled object.
enum Read {
    /// No object to read: a create (or replace-create) whose id never came back, or no row.
    Unreadable,
    Gone,
    Found(StoredInstance),
}

/// The person's choice (`-accept-read`, `-keep-state`, `-absent`).
#[derive(Clone, Copy, PartialEq)]
enum Choice {
    AcceptRead,
    KeepState,
    Absent,
}

impl Choice {
    fn of(args: &ReconcileArgs) -> Option<Choice> {
        match (args.accept_read, args.keep_state, args.absent) {
            (true, _, _) => Some(Choice::AcceptRead),
            (_, true, _) => Some(Choice::KeepState),
            (_, _, true) => Some(Choice::Absent),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Choice::AcceptRead => "accept_read",
            Choice::KeepState => "keep_state",
            Choice::Absent => "absent",
        }
    }
}

#[derive(Serialize)]
struct Reconciled {
    address: String,
    action: String,
    run_id: Option<String>,
    /// Every unfinished operation at the address (this one first by start).
    operations: Vec<serde_json::Value>,
    /// The stored row's attributes (sensitive values masked), `null` when there is none.
    stored: Option<serde_json::Value>,
    /// The journaled object (`planned_json`), masked.
    planned: Option<serde_json::Value>,
    /// What the provider's read found, masked: `null` when it found nothing or nothing could
    /// be read (`readable`).
    read: Option<serde_json::Value>,
    readable: bool,
    /// What was recorded; `null`: only shown.
    resolved: Option<&'static str>,
}

const OPERATION: &str = "state pending reconcile";

pub async fn reconcile(cli: &Cli, args: &ReconcileArgs) -> Result<()> {
    let address = &args.address;
    crate::refuse_enforced(
        crate::root_settings(cli)?.as_ref(),
        "state",
        "oxid state pending reconcile",
    )?;
    crate::refuse_uninitialized(&cli.working_dir)?;
    let backend: Arc<dyn StateBackend> =
        Arc::from(crate::open_backend_as(&cli.working_dir, true, false).await?);
    backend.initialize().await?;
    let ws = crate::selected_workspace(cli, &*backend).await?;
    // A mirror's journal rows are resolved by `oxid sync`.
    let refused =
        match crate::refuse_other_root(cli, &*backend, &ws, crate::RootCheck::Other, &[]).await {
            Ok(_) => crate::refuse_mirror(cli, &*backend, &ws).await,
            Err(e) => Err(e),
        };
    if let Err(e) = refused {
        return Err(crate::record_refusal(&*backend, &ws.id, OPERATION, None, e).await);
    }
    crate::reap_dead_runs(&*backend, &ws.id).await?;
    let ops = open_ops(&*backend, &ws.id, address).await?;
    let Some(op) = ops.first().cloned() else {
        println!("No unfinished operation at {address}: nothing to reconcile.");
        return Ok(());
    };
    // Never while its run may still be sending it: the provider call may not have ended.
    let runs = runs_of(&*backend, &ws.id, &ops).await?;
    if let Some(r) = runs.iter().find(|r| may_be_in_flight(r)) {
        let e = state::error::Refused::with_details(
            "pending_operations",
            format!(
                "Refusing to reconcile {address}: run {} that started its {} may still be going \
                 (status {}{}), with the provider call in flight. Wait for it to finish. Once its \
                 process is known to be gone, run `oxid state unlock --run {}`, then reconcile.",
                r.id,
                op.action,
                r.status,
                r.error_code
                    .as_deref()
                    .map_or(String::new(), |c| format!(", {c}")),
                r.id
            ),
            serde_json::json!({ "pending": [address], "runs": [r.id] }),
        );
        return Err(crate::record_refusal(&*backend, &ws.id, OPERATION, None, e).await);
    }
    let workspace = crate::load_selected_workspace(cli)?;
    let locks = match crate::acquire_run_locks(
        &*backend,
        &ws.id,
        std::slice::from_ref(address),
        cli.lock_timeout,
    )
    .await
    {
        Ok(locks) => locks,
        Err(e) => return Err(crate::record_refusal(&*backend, &ws.id, OPERATION, None, e).await),
    };
    let resolve = resolve(cli, &backend, &ws, &workspace, &op.id, Choice::of(args));
    let done = crate::hold_run_locks(&*backend, &locks, resolve).await;
    crate::release_run_locks(&*backend, &locks).await;
    done
}

/// The address's journal rows other than deposed objects, oldest first.
async fn open_ops(
    backend: &dyn StateBackend,
    workspace_id: &str,
    address: &str,
) -> Result<Vec<PendingOp>> {
    let mut ops: Vec<PendingOp> = (backend.all_pending_ops(workspace_id).await?.into_iter())
        .filter(|p| p.address == address && p.action != DEPOSED_ACTION)
        .collect();
    ops.sort_by(|a, b| a.created_at.cmp(&b.created_at));
    Ok(ops)
}

/// Under the address's lock: read the operation `op_id` back, show it, and record `choice`.
async fn resolve(
    cli: &Cli,
    backend: &Arc<dyn StateBackend>,
    ws: &state::models::Workspace,
    workspace: &crate::config::types::WorkspaceConfig,
    op_id: &str,
    choice: Option<Choice>,
) -> Result<()> {
    // Another reconcile or a `pending clear` may have resolved it before this lock.
    let all = backend.all_pending_ops(&ws.id).await?;
    let Some(op) = all.iter().find(|p| p.id == op_id).cloned() else {
        println!(
            "The operation was resolved meanwhile (by another reconcile or `oxid state pending \
             clear`): nothing to do."
        );
        return Ok(());
    };
    let address = op.address.as_str();
    let ops: Vec<&PendingOp> = (all.iter())
        .filter(|p| p.address == address && p.action != DEPOSED_ACTION)
        .collect();
    let stored = backend.get_resource(&ws.id, address).await?;
    let read = read_back(cli, workspace, &op, stored.as_ref()).await?;
    let mut doc = shown(cli, ws, workspace, &op, &ops, stored.as_ref(), &read).await?;
    print_side_by_side(&op, &doc, &read);
    let errored = (errored_files(cli).into_iter())
        .find(|f| (op.run_id.as_ref()).is_some_and(|r| f.ends_with(&format!("errored-{r}.json"))));
    let facts = Facts {
        op: &op,
        read: &read,
        has_row: stored.is_some(),
        rows: ops.len(),
        errored: errored.as_deref(),
    };
    let Some(choice) = choice else {
        println!("\n{}", facts.next_step());
        cli_json::emit(doc);
        use std::io::Write;
        std::io::stdout().flush()?;
        return Err(ExitStatus(2).into());
    };
    if let Err(e) = facts.allowed(choice) {
        return Err(crate::record_refusal(&**backend, &ws.id, OPERATION, None, e).await);
    }
    if choice == Choice::Absent && matches!(read, Read::Unreadable) {
        eprintln!(
            "{} oxid could not check that {address} does not exist (its id never came back): if \
             the provider made it, it stays as an object no state tracks.",
            "Warning:".yellow().bold()
        );
    }
    let what = record(backend, ws, &op, stored.as_ref(), &read, choice).await?;
    doc.resolved = Some(choice.name());
    let left = (backend.all_pending_ops(&ws.id).await?.iter())
        .filter(|p| p.address == address && p.action != DEPOSED_ACTION)
        .count();
    let lifted = match left {
        0 => "Its quarantine is lifted; run `oxid plan`.".to_string(),
        n => format!(
            "{n} unfinished operation(s) remain there: run `oxid state pending reconcile \
             {address}` again."
        ),
    };
    crate::output::formatter::print_success(&format!(
        "Reconciled {address} ({} of run {}): {what}. {lifted}",
        op.action,
        op.run_id.as_deref().unwrap_or("unknown")
    ));
    cli_json::emit(doc);
    Ok(())
}

/// Read the operation's object back with the provider (read-only): an update's or delete's
/// stored row, a replace-destroy's old object (by its id). A create's id never came back, and a
/// replace-create's row is the old object, which says nothing of the new one.
async fn read_back(
    cli: &Cli,
    workspace: &crate::config::types::WorkspaceConfig,
    op: &PendingOp,
    stored: Option<&ResourceState>,
) -> Result<Read> {
    let target = match op.action.as_str() {
        "update" | "delete" => stored.cloned(),
        "replace-destroy" => (stored.cloned().zip(op.planned_json.clone()))
            .map(|(mut r, old)| {
                r.attributes_json = old;
                r.private = Vec::new();
                r
            })
            .filter(|r| {
                serde_json::from_str::<serde_json::Value>(&r.attributes_json)
                    .is_ok_and(|v| v.get("id").is_some_and(|id| id.is_string()))
            }),
        _ => None,
    };
    let Some(row) = target else {
        return Ok(Read::Unreadable);
    };
    let pm = Arc::new(crate::provider_manager(&cli.working_dir));
    crate::warn_dev_overrides(&pm, false)?;
    let engine = ResourceEngine::new(pm, cli.parallelism);
    let mut read = engine
        .refresh_for_destroy(
            workspace,
            std::slice::from_ref(&row),
            std::slice::from_ref(&op.address),
        )
        .await?;
    Ok(match read.remove(&op.address) {
        Some(found) if !found.state.is_null() => Read::Found(found),
        _ => Read::Gone,
    })
}

/// The stored row, journaled object and read, masked, with every operation at the address.
async fn shown(
    cli: &Cli,
    ws: &state::models::Workspace,
    workspace: &crate::config::types::WorkspaceConfig,
    op: &PendingOp,
    ops: &[&PendingOp],
    stored: Option<&ResourceState>,
    read: &Read,
) -> Result<Reconciled> {
    let address = op.address.as_str();
    // A create has no row: its provider's schema marks, by the type's default provider (an
    // alias shares its schema).
    let marked = stored.cloned().or_else(|| {
        let a = crate::config::address::Address::parse(address).ok()?;
        let prefix = a.type_.split('_').next()?.to_string();
        let mut r = ResourceState::new(&ws.id, &a.type_, &a.name, address);
        r.provider_source = (crate::executor::engine::build_provider_map(workspace).get(&prefix))
            .cloned()
            .unwrap_or_else(|| format!("hashicorp/{prefix}"));
        Some(r)
    });
    let marks = match &marked {
        Some(r) => crate::shown_marks(cli, r).await,
        None => Vec::new(),
    };
    let secrets = match crate::executor::eval::build_variable_defaults(workspace) {
        Ok(vars) => crate::executor::engine::sensitive_values(workspace, &vars),
        Err(e) => {
            eprintln!(
                "{} the variables could not be evaluated ({e:#}): values of sensitive variables \
                 are masked only where the provider schema or state marks them.",
                "Warning:".yellow().bold()
            );
            Vec::new()
        }
    };
    let secrets = Secrets::new(&secrets)?;
    let show = |v: serde_json::Value| {
        let mut plain = v;
        crate::cty::json::strip_wrappers(&mut plain);
        known_after_apply(&mut plain);
        crate::executor::engine::history_masked(&plain, &marks, &secrets)
    };
    let parse = |s: &str| serde_json::from_str::<serde_json::Value>(s).ok();
    Ok(Reconciled {
        address: address.to_string(),
        action: op.action.clone(),
        run_id: op.run_id.clone(),
        operations: (ops.iter())
            .map(|p| serde_json::json!({"id": p.id, "action": p.action, "run_id": p.run_id, "started_at": p.created_at}))
            .collect(),
        stored: stored.and_then(|r| parse(&r.attributes_json)).map(show),
        planned: op.planned_json.as_deref().and_then(parse).map(show),
        read: match read {
            Read::Found(f) => Some(show(f.state.clone())),
            _ => None,
        },
        readable: !matches!(read, Read::Unreadable),
        resolved: None,
    })
}

/// Commit `choice` with the journal row cleared, in one transaction, as a run of its own.
/// Returns what was recorded, in words.
async fn record(
    backend: &Arc<dyn StateBackend>,
    ws: &state::models::Workspace,
    op: &PendingOp,
    stored: Option<&ResourceState>,
    read: &Read,
    choice: Choice,
) -> Result<&'static str> {
    let replace_destroy = op.action == "replace-destroy";
    let row: Option<ResourceState> = match (read, stored) {
        (Read::Found(f), Some(s)) if choice == Choice::AcceptRead && !replace_destroy => {
            let mut row = s.clone();
            row.attributes_json = serde_json::to_string(&f.state)?;
            row.private = f.private.clone();
            row.schema_version = f.schema_version.or(row.schema_version);
            row.updated_at = chrono::Utc::now().to_rfc3339();
            Some(row)
        }
        _ => None,
    };
    let run = crate::begin_run(
        &**backend,
        &ws.id,
        OPERATION,
        1,
        &crate::run_provenance(None),
    )
    .await?;
    // A replace-destroy's old object that still exists becomes a deposed object: the next
    // apply destroys it, as it destroys any.
    let deposed = match (read, stored) {
        (Read::Found(f), Some(s)) if choice == Choice::AcceptRead && replace_destroy => {
            use base64::Engine;
            let object = state::models::DeposedObject {
                key: uuid::Uuid::new_v4().simple().to_string()[..8].to_string(),
                resource_type: s.resource_type.clone(),
                provider_source: s.provider_source.clone(),
                attributes: f.state.clone(),
                private: (!f.private.is_empty())
                    .then(|| base64::engine::general_purpose::STANDARD.encode(&f.private)),
                schema_version: f.schema_version,
            };
            Some(PendingOp {
                id: uuid::Uuid::new_v4().to_string(),
                workspace_id: ws.id.clone(),
                run_id: Some(run.id.clone()),
                address: op.address.clone(),
                action: DEPOSED_ACTION.to_string(),
                planned_json: Some(serde_json::to_string(&object)?),
                created_at: chrono::Utc::now().to_rfc3339(),
            })
        }
        _ => None,
    };
    let (write, history, what) = match (choice, stored, &row) {
        (Choice::AcceptRead, Some(s), Some(row)) => (
            RowWrite::Upsert(row, Some(s.version)),
            action::REFRESH,
            "the provider's read is now its state",
        ),
        (Choice::AcceptRead, ..) => (
            RowWrite::Keep,
            action::NOOP,
            "the old object is now deposed: the next apply destroys it",
        ),
        (Choice::KeepState, ..) => (RowWrite::Keep, action::NOOP, "its stored state is kept"),
        // Only an update's or delete's row is the object the operation was about: a
        // replace-create's or replace-destroy's row is another, live object.
        (Choice::Absent, Some(s), _) if matches!(op.action.as_str(), "update" | "delete") => (
            RowWrite::Delete(s.version),
            action::DELETE,
            "the object does not exist: its row is removed",
        ),
        (Choice::Absent, ..) => (RowWrite::Keep, action::NOOP, "the object does not exist"),
    };
    let change = ChangeCommit {
        workspace_id: &ws.id,
        address: &op.address,
        run_id: Some(run.id.as_str()),
        write,
        history_action: history,
        history_attributes: None,
        clears: JournalClear::Op(&op.id),
        journal: deposed.as_ref(),
    };
    let committed = backend
        .commit_change(&change, state::lock::process_holder())
        .await;
    let status = match committed {
        Ok(_) => "succeeded",
        Err(_) => "failed",
    };
    let finished = crate::finish_run(&**backend, &run, status, 1, 0, None, None).await;
    committed?;
    finished?;
    Ok(what)
}

/// A planned create's unknown values, as a plan shows them.
fn known_after_apply(v: &mut serde_json::Value) {
    match v {
        serde_json::Value::String(s) if s == crate::cty::json::UNKNOWN_SENTINEL => {
            *v = "(known after apply)".into()
        }
        serde_json::Value::Array(a) => a.iter_mut().for_each(known_after_apply),
        serde_json::Value::Object(o) => o.values_mut().for_each(known_after_apply),
        _ => {}
    }
}

fn print_side_by_side(op: &PendingOp, doc: &Reconciled, read: &Read) {
    let pretty = |v: &Option<serde_json::Value>, none: &str| match v {
        Some(v) => serde_json::to_string_pretty(v).unwrap_or_default(),
        None => none.to_string(),
    };
    println!(
        "{} ({}, run {}, started {}): its outcome was never saved.",
        op.address.bold(),
        op.action,
        op.run_id.as_deref().unwrap_or("unknown"),
        op.created_at
    );
    println!("\nStored row:\n{}", pretty(&doc.stored, "(none)"));
    println!("\nJournaled plan:\n{}", pretty(&doc.planned, "(none)"));
    let read_none = match read {
        Read::Unreadable => "(not read: there is no id to read it by)",
        _ => "(the provider found no object)",
    };
    println!("\nProvider's read:\n{}", pretty(&doc.read, read_none));
}

/// What reconcile knows of an operation, for what the person may choose.
struct Facts<'a> {
    op: &'a PendingOp,
    read: &'a Read,
    has_row: bool,
    /// Unfinished operations at the address (with this one).
    rows: usize,
    /// The errored file of its run, which may hold the object.
    errored: Option<&'a str>,
}

impl Facts<'_> {
    /// What the person can do with what was read.
    fn next_step(&self) -> String {
        let (op, a, has_row) = (self.op, &self.op.address, self.has_row);
        if self.rows > 1 {
            return format!(
                "{} unfinished operations are at {a}: only reading the object back resolves \
                 them, `oxid state pending reconcile {a} -accept-read` (once for each), when the \
                 read finds it; otherwise resolve them by hand.",
                self.rows
            );
        }
        if let Some(file) = self.errored {
            return format!(
                "Its run left {file}, which may hold the object: run `oxid state recover {file}` \
                 first."
            );
        }
        match (self.read, op.action.as_str()) {
            (Read::Found(_), "replace-destroy") => format!(
                "The old object of a create_before_destroy replacement still exists (id {}), and \
                 no row tracks it: `oxid state pending reconcile {a} -accept-read` keeps it as a \
                 deposed object, which the next apply destroys.",
                planned_id(op).unwrap_or_else(|| "?".into())
            ),
            (Read::Found(_), _) => format!(
                "The object exists. Choose: `oxid state pending reconcile {a} -accept-read` \
                 (record what the provider read){}.",
                match has_row {
                    true => format!(
                        " or `oxid state pending reconcile {a} -keep-state` (keep the stored row)"
                    ),
                    false => String::new(),
                }
            ),
            (Read::Gone, _) => format!(
                "The provider found no object: `oxid state pending reconcile {a} -absent` \
                 records that{}.",
                match has_row && matches!(op.action.as_str(), "update" | "delete") {
                    true => " (and removes its row)",
                    false => "",
                }
            ),
            (Read::Unreadable, _) => format!(
                "Its id never came back, so it cannot be read. If the object exists, import it \
                 with `oxid import resource {a} <id>` (an `import` block is refused while it is \
                 quarantined){}; if it does not, run `oxid state pending reconcile {a} -absent`.",
                match (has_row, op.action.as_str()) {
                    // The row is the old object's: the replacement's outcome is unknown.
                    (true, "replace-create") => format!(
                        ", or keep the old object's row with `oxid state pending reconcile {a} \
                         -keep-state` (the next plan replaces it again)"
                    ),
                    (true, _) => format!(
                        ", or keep the stored row with `oxid state pending reconcile {a} \
                         -keep-state`"
                    ),
                    (false, _) => String::new(),
                }
            ),
        }
    }

    /// Refuse a choice the read does not allow (design 0010, 10.3's table), naming what does.
    fn allowed(&self, choice: Choice) -> Result<()> {
        let found = matches!(self.read, Read::Found(_));
        let ok = match choice {
            // Several rows: a commit there ends other runs' crashed updates and deletes, which
            // only a read of the object settles.
            _ if self.rows > 1 => choice == Choice::AcceptRead && found,
            Choice::AcceptRead => found,
            Choice::KeepState => self.has_row && self.op.action != "replace-destroy",
            Choice::Absent => !found && self.errored.is_none(),
        };
        if ok {
            return Ok(());
        }
        let flag = choice.name().replace('_', "-");
        Err(state::error::Refused::error(
            "quarantined",
            format!(
                "Refusing -{flag} for {}: {} It stays quarantined; nothing was changed.",
                self.op.address,
                self.next_step()
            ),
        ))
    }
}
