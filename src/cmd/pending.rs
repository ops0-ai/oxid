//! `oxid state pending inspect` and `reconcile` (design 0010, 10.1, 10.3): show unfinished
//! provider operations, and resolve one by reading its object back.

use std::sync::Arc;

use anyhow::Result;
use colored::Colorize;
use serde::Serialize;

use crate::executor::engine::{ResourceEngine, Secrets, StoredInstance};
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
    id.as_str().map(str::to_string)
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
                // As apply refuses it: a run that may still be going is not (yet) quarantined,
                // unless it is a dead process of this host, which the next command marks crashed.
                quarantined: state == "unknown"
                    && run.is_none_or(|r| {
                        !crate::possibly_in_flight(r)
                            || r.holder
                                .as_deref()
                                .is_some_and(state::lock::holder_is_dead_here)
                    }),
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
        let next = match (o.state, o.quarantined) {
            ("deposed", _) => "an old object the next apply destroys".to_string(),
            ("in_flight", _) => "its run is still going: wait for it".to_string(),
            (_, true) => format!(
                "outcome unknown, changes there are refused: `oxid state pending reconcile {}`",
                o.address
            ),
            _ => format!(
                "outcome unknown, and its run may still be going (it holds no live lock, but \
                 its process may be asleep or on another machine): once its process is known to \
                 be gone, `oxid state unlock --run {run}`, then `oxid state pending reconcile {}`",
                o.address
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
    if let Some(r) = runs.iter().find(|r| crate::possibly_in_flight(r)) {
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
    let resolve = resolve(cli, &backend, &ws, &workspace, &op, Choice::of(args));
    let done = crate::hold_run_locks(&*backend, &locks, resolve).await;
    crate::release_run_locks(&*backend, &locks).await;
    let more = ops.len() - 1;
    if more > 0 && done.is_ok() {
        println!(
            "{more} more unfinished operation(s) at {address}: run `oxid state pending reconcile \
             {address}` again for each."
        );
    }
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

/// Under the address's lock: read `op`'s object back, show it, and record `choice`.
async fn resolve(
    cli: &Cli,
    backend: &Arc<dyn StateBackend>,
    ws: &state::models::Workspace,
    workspace: &crate::config::types::WorkspaceConfig,
    op: &PendingOp,
    choice: Option<Choice>,
) -> Result<()> {
    let address = op.address.as_str();
    // Another reconcile or a `pending clear` may have resolved it before this lock.
    if !(backend.all_pending_ops(&ws.id).await?.iter()).any(|p| p.id == op.id) {
        println!(
            "The operation at {address} was resolved meanwhile (by another reconcile or `oxid \
             state pending clear`): nothing to do."
        );
        return Ok(());
    }
    let stored = backend.get_resource(&ws.id, address).await?;
    // The object the operation was about, when it has an id to read: an update's or delete's
    // stored row, a replace-destroy's old object. A create's id never came back.
    let target = match op.action.as_str() {
        "update" | "delete" => stored.clone(),
        "replace-destroy" => (stored.clone().zip(op.planned_json.clone())).map(|(mut r, old)| {
            r.attributes_json = old;
            r.private = Vec::new();
            r
        }),
        _ => None,
    }
    .filter(|r| {
        serde_json::from_str::<serde_json::Value>(&r.attributes_json)
            .is_ok_and(|v| v.get("id").is_some_and(|id| id.is_string()))
    });
    let read = match target {
        None => Read::Unreadable,
        Some(row) => {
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
            match read.remove(address) {
                Some(found) if !found.state.is_null() => Read::Found(found),
                _ => Read::Gone,
            }
        }
    };

    // Shown side by side, masked.
    // A create has no row: its provider's schema marks, by the type's default provider (an
    // alias shares its schema).
    let marked = stored.clone().or_else(|| {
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
    let secrets = crate::executor::eval::build_variable_defaults(workspace)
        .map(|vars| crate::executor::engine::sensitive_values(workspace, &vars))
        .unwrap_or_default();
    let secrets = Secrets::new(&secrets)?;
    let shown = |v: serde_json::Value| {
        let mut plain = v;
        crate::cty::json::strip_wrappers(&mut plain);
        known_after_apply(&mut plain);
        crate::executor::engine::history_masked(&plain, &marks, &secrets)
    };
    let parse = |s: &str| serde_json::from_str::<serde_json::Value>(s).ok();
    let mut doc = Reconciled {
        address: address.to_string(),
        action: op.action.clone(),
        run_id: op.run_id.clone(),
        stored: (stored.as_ref())
            .and_then(|r| parse(&r.attributes_json))
            .map(shown),
        planned: op.planned_json.as_deref().and_then(parse).map(shown),
        read: match &read {
            Read::Found(f) => Some(shown(f.state.clone())),
            _ => None,
        },
        readable: !matches!(read, Read::Unreadable),
        resolved: None,
    };
    print_side_by_side(op, &doc, &read);

    let Some(choice) = choice else {
        println!("\n{}", next_step(op, &read, stored.is_some()));
        cli_json::emit(doc);
        use std::io::Write;
        std::io::stdout().flush()?;
        return Err(ExitStatus(2).into());
    };
    if let Err(e) = allowed(op, &read, stored.is_some(), choice) {
        return Err(crate::record_refusal(&**backend, &ws.id, OPERATION, None, e).await);
    }
    let row: Option<ResourceState> = match (&read, &stored) {
        (Read::Found(f), Some(s)) if choice == Choice::AcceptRead => {
            let mut row = s.clone();
            row.attributes_json = serde_json::to_string(&f.state)?;
            row.private = f.private.clone();
            row.schema_version = f.schema_version.or(row.schema_version);
            row.updated_at = chrono::Utc::now().to_rfc3339();
            Some(row)
        }
        _ => None,
    };
    let (write, history) = match (choice, &stored, &row) {
        (Choice::AcceptRead, Some(s), Some(row)) => {
            (RowWrite::Upsert(row, Some(s.version)), action::REFRESH)
        }
        // A replace-destroy's row is its replacement, which exists.
        (Choice::Absent, Some(s), _) if op.action != "replace-destroy" => {
            (RowWrite::Delete(s.version), action::DELETE)
        }
        _ => (RowWrite::Keep, action::NOOP),
    };
    let run = crate::begin_run(
        &**backend,
        &ws.id,
        OPERATION,
        1,
        &crate::run_provenance(None),
    )
    .await?;
    let change = ChangeCommit {
        workspace_id: &ws.id,
        address,
        run_id: Some(run.id.as_str()),
        write,
        history_action: history,
        history_attributes: None,
        clears: JournalClear::Op(&op.id),
        journal: None,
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
    doc.resolved = Some(choice.name());
    let what = match choice {
        Choice::AcceptRead => "the provider's read is now its state",
        Choice::KeepState => "its stored state is kept",
        Choice::Absent if matches!(change.write, RowWrite::Delete(_)) => {
            "the object does not exist: its row is removed"
        }
        Choice::Absent => "the object does not exist",
    };
    crate::output::formatter::print_success(&format!(
        "Reconciled {address} ({} of run {}): {what}. Its quarantine is lifted; run `oxid plan`.",
        op.action,
        op.run_id.as_deref().unwrap_or("unknown")
    ));
    cli_json::emit(doc);
    Ok(())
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

/// What the person can do with what was read.
fn next_step(op: &PendingOp, read: &Read, has_row: bool) -> String {
    let a = &op.address;
    match (read, op.action.as_str()) {
        (Read::Found(_), "replace-destroy") => format!(
            "The old object of a create_before_destroy replacement still exists (id {}), and no \
             row tracks it. Delete it with the provider's tools, then run `oxid state pending \
             reconcile {a} -absent`.",
            planned_id(op).unwrap_or_else(|| "?".into())
        ),
        (Read::Found(_), _) => format!(
            "The object exists. Choose: `oxid state pending reconcile {a} -accept-read` (record \
             what the provider read){}.",
            match has_row {
                true => format!(
                    " or `oxid state pending reconcile {a} -keep-state` (keep the stored row)"
                ),
                false => String::new(),
            }
        ),
        (Read::Gone, _) => format!(
            "The provider found no object: `oxid state pending reconcile {a} -absent` records \
             that{}.",
            match has_row && op.action != "replace-destroy" {
                true => " (and removes its row)",
                false => "",
            }
        ),
        (Read::Unreadable, _) => format!(
            "Its id never came back, so it cannot be read. If the object exists, import it with \
             `oxid import resource {a} <id>` (an `import` block is refused while it is \
             quarantined){}; if it does not, run `oxid state pending reconcile {a} -absent`.",
            match has_row {
                true => format!(
                    ", or keep the stored row with `oxid state pending reconcile {a} -keep-state`"
                ),
                false => String::new(),
            }
        ),
    }
}

/// Refuse a choice the read does not allow (design 0010, 10.3's table), naming what does.
fn allowed(op: &PendingOp, read: &Read, has_row: bool, choice: Choice) -> Result<()> {
    let ok = match choice {
        Choice::AcceptRead => matches!(read, Read::Found(_)) && op.action != "replace-destroy",
        Choice::KeepState => has_row && op.action != "replace-destroy",
        Choice::Absent => !matches!(read, Read::Found(_)),
    };
    if ok {
        return Ok(());
    }
    let flag = choice.name().replace('_', "-");
    Err(state::error::Refused::error(
        "quarantined",
        format!(
            "Refusing -{flag} for {}: {} It stays quarantined; nothing was changed.",
            op.address,
            next_step(op, read, has_row)
        ),
    ))
}
