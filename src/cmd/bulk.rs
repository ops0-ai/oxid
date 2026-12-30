//! `oxid migration bulk <assess|verify|cutover>` (design 0010, 9.3): one step for many
//! workspaces, each a child `oxid -chdir DIR` with `OXID_WORKSPACE`, canary first; any failure
//! stops new children from starting (running ones finish).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Subcommand;
use colored::Colorize;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::Cli;

#[derive(Subcommand)]
pub enum BulkCommands {
    /// Assess every workspace of the inventory
    Assess(BulkArgs),
    /// Verify every workspace of the inventory
    Verify(BulkArgs),
    /// Cut every workspace of the inventory over (for a human only)
    Cutover(BulkArgs),
}

#[derive(clap::Args)]
pub struct BulkArgs {
    /// The workspaces, as JSON lines `{"name", "dir", "workspace"}`
    #[arg(long, value_name = "FILE")]
    pub inventory: std::path::PathBuf,
    /// How many to run at a time
    #[arg(long, value_name = "N", default_value = "4")]
    pub concurrency: usize,
    /// The entry to run alone first (default: the first)
    #[arg(long, value_name = "NAME")]
    pub canary: Option<String>,
    /// Given to every entry
    #[arg(long = "backend-config", value_name = "PATH_OR_KEY=VALUE")]
    pub backend_config: Vec<String>,
    /// Given to every entry (verify and cutover)
    #[command(flatten)]
    pub reference: super::verify::ReferenceArgs,
    /// Print the result as one JSON document on stdout
    #[arg(long)]
    pub json: bool,
}

impl BulkCommands {
    pub fn args(&self) -> &BulkArgs {
        match self {
            BulkCommands::Assess(a) | BulkCommands::Verify(a) | BulkCommands::Cutover(a) => a,
        }
    }
}

/// One line of the inventory.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    name: String,
    dir: std::path::PathBuf,
    /// The oxid workspace (`OXID_WORKSPACE`).
    workspace: String,
}

/// The inventory's entries, the canary first.
fn inventory(args: &BulkArgs) -> Result<Vec<Entry>> {
    let text = std::fs::read_to_string(&args.inventory)
        .with_context(|| format!("Failed to read {}", args.inventory.display()))?;
    let mut entries: Vec<Entry> = Vec::new();
    for (n, line) in text.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let mut e: Entry = serde_json::from_str(line).with_context(|| {
            format!(
                "{} line {}: not {{\"name\", \"dir\", \"workspace\"}}",
                args.inventory.display(),
                n + 1
            )
        })?;
        crate::check_workspace_name(&e.workspace)?;
        // A relative directory is the inventory file's.
        if e.dir.is_relative() {
            let base = args.inventory.parent().unwrap_or(std::path::Path::new(""));
            e.dir = base.join(&e.dir);
        }
        anyhow::ensure!(
            !entries.iter().any(|o| o.name == e.name),
            "{}: entry {:?} is listed twice",
            args.inventory.display(),
            e.name
        );
        // One workspace of one root twice would run two migrations of it at once.
        let same_dir = |o: &Entry| {
            let canonical = |d: &std::path::Path| std::fs::canonicalize(d).unwrap_or(d.into());
            canonical(&o.dir) == canonical(&e.dir)
        };
        anyhow::ensure!(
            !entries
                .iter()
                .any(|o| o.workspace == e.workspace && same_dir(o)),
            "{}: workspace {:?} of {} is listed twice",
            args.inventory.display(),
            e.workspace,
            e.dir.display()
        );
        entries.push(e);
    }
    anyhow::ensure!(
        !entries.is_empty(),
        "{} lists no workspace",
        args.inventory.display()
    );
    if let Some(canary) = &args.canary {
        let i = (entries.iter().position(|e| &e.name == canary))
            .with_context(|| format!("-canary {canary}: not in the inventory"))?;
        let c = entries.remove(i);
        entries.insert(0, c);
    }
    Ok(entries)
}

pub async fn run(cli: &Cli, command: &BulkCommands) -> Result<()> {
    let (step, args) = match command {
        BulkCommands::Assess(a) => ("assess", a),
        BulkCommands::Verify(a) => ("verify", a),
        BulkCommands::Cutover(a) => ("cutover", a),
    };
    let entries = inventory(args)?;
    let passed = Arc::new(child_args(cli, step, args));
    let exe = std::env::current_exe().context("Could not find the oxid binary")?;
    // For cutover a child that needs attention (exit 2) stops the rest too.
    let failed = move |code: Option<i32>| match code {
        Some(0) => false,
        Some(2) => step == "cutover",
        _ => true,
    };
    let stop = Arc::new(AtomicBool::new(false));
    let gate = Arc::new(tokio::sync::Semaphore::new(args.concurrency.max(1)));
    let mut results: Vec<Option<Value>> = vec![None; entries.len()];

    let (canary, rest) = entries.split_first().expect("not empty");
    let first = child(&exe, step, &passed, canary).await;
    let canary_failed = failed(first["exit"].as_i64().map(|c| c as i32));
    results[0] = Some(first);
    let stopped_after = if canary_failed {
        Some(canary.name.clone())
    } else {
        let mut tasks = tokio::task::JoinSet::new();
        for (i, e) in rest.iter().enumerate() {
            // Started in the inventory's order: the permit is taken here, not in the task.
            let permit = gate
                .clone()
                .acquire_owned()
                .await
                .context("bulk gate closed")?;
            if stop.load(Ordering::SeqCst) {
                break;
            }
            let (stop, exe, e, passed) = (stop.clone(), exe.clone(), e.clone(), passed.clone());
            tasks.spawn(async move {
                let _permit = permit;
                let r = child(&exe, step, &passed, &e).await;
                if failed(r["exit"].as_i64().map(|c| c as i32)) {
                    stop.store(true, Ordering::SeqCst);
                }
                (i + 1, r)
            });
        }
        while let Some(done) = tasks.join_next().await {
            let (i, r) = done.context("a bulk child task panicked")?;
            results[i] = Some(r);
        }
        // The first to fail, by finishing time.
        (results.iter().flatten())
            .filter(|r| failed(r["exit"].as_i64().map(|c| c as i32)))
            .min_by_key(|r| r["finished_at"].as_str().unwrap_or_default().to_string())
            .and_then(|r| r["name"].as_str().map(String::from))
    };
    let entries_out: Vec<Value> = (entries.iter().zip(results))
        .map(|(e, r)| r.unwrap_or_else(|| json!({ "name": e.name, "exit": null, "skipped": true })))
        .collect();
    let mut worst = 0;
    for r in &entries_out {
        let code = r["exit"].as_i64();
        let label = match code {
            Some(0) => "ok".green(),
            Some(2) => "needs attention".yellow(),
            None => "not run".normal(),
            Some(_) => "failed".red(),
        };
        println!(
            "  {} {}: {label}",
            "→".blue(),
            r["name"].as_str().unwrap_or_default()
        );
        worst = match code {
            None | Some(0) => worst,
            Some(2) => worst.max(2),
            Some(_) => 3,
        };
    }
    if let Some(name) = &stopped_after {
        match entries_out.iter().any(|r| r["skipped"] == true) {
            true => println!("  {name} failed: the entries not yet started were not run"),
            false => println!("  {name} failed (every entry had started by then)"),
        }
    }
    crate::cli_json::emit(json!({ "entries": entries_out, "stopped_after": stopped_after }));
    match worst {
        0 => Ok(()),
        2 => Err(crate::ExitStatus(2).into()),
        _ => Err(crate::ExitStatus(1).into()),
    }
}

/// Run one entry: its exit code, document and times.
/// The flags every child gets: this run's `-var`, `-var-file` and `-lock-timeout`, then the
/// step's `-backend-config` and (verify, cutover) reference flags.
fn child_args(cli: &Cli, step: &str, args: &BulkArgs) -> Vec<std::ffi::OsString> {
    let mut out: Vec<std::ffi::OsString> = Vec::new();
    for v in &cli.var {
        out.extend(["-var".into(), v.into()]);
    }
    for f in &cli.var_file {
        out.extend(["-var-file".into(), f.into()]);
    }
    out.push(format!("-lock-timeout={}ms", cli.lock_timeout.as_millis()).into());
    out.extend(["migration".into(), step.into(), "-json".into()]);
    for b in &args.backend_config {
        out.push(format!("-backend-config={b}").into());
    }
    if step != "assess" {
        let r = &args.reference;
        if let Some(p) = &r.reference {
            out.extend(["-reference".into(), p.into()]);
        }
        if let Some(v) = &r.reference_version {
            out.extend(["-reference-version".into(), v.into()]);
        }
        if let Some(a) = &r.accepted {
            out.extend(["-accepted".into(), a.into()]);
        }
    }
    out
}

async fn child(
    exe: &std::path::Path,
    step: &str,
    passed: &[std::ffi::OsString],
    e: &Entry,
) -> Value {
    let started_at = chrono::Utc::now().to_rfc3339();
    let out = tokio::process::Command::new(exe)
        .arg("--chdir")
        .arg(&e.dir)
        .args(passed)
        .env("OXID_WORKSPACE", &e.workspace)
        .stdin(std::process::Stdio::null())
        .output()
        .await;
    let finished_at = chrono::Utc::now().to_rfc3339();
    let (exit, document, error) = match out {
        Ok(o) => (
            o.status.code(),
            serde_json::from_slice::<Value>(&o.stdout).unwrap_or(Value::Null),
            (!o.status.success()).then(|| String::from_utf8_lossy(&o.stderr).trim().to_string()),
        ),
        Err(err) => (
            None,
            Value::Null,
            Some(format!("could not run oxid: {err}")),
        ),
    };
    // A child that could not run counts as failed.
    let exit = exit.unwrap_or(1);
    let mut r = json!({
        "name": e.name, "dir": e.dir, "workspace": e.workspace, "exit": exit,
        "document": document, "started_at": started_at, "finished_at": finished_at,
    });
    if step == "cutover" {
        // Moved when the record says so, not when the child exited 0.
        r["moved"] = (r["document"]["migration"]["state"] == "oxid_owned").into();
    }
    if let Some(err) = error.filter(|s| !s.is_empty()) {
        // The last lines: the child's error, not its progress.
        let tail: Vec<&str> = err.lines().rev().take(5).collect();
        r["stderr"] = tail.into_iter().rev().collect::<Vec<_>>().join("\n").into();
    }
    r
}
