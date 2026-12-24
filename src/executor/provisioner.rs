//! Runs `local-exec` provisioners (design 0007 section 4.2): the program a provisioner names,
//! with its output shown as OpenTofu shows it. Other provisioner types are refused by the plan
//! that would run them (`refuse_unsupported`), so they never reach this module.

use anyhow::{bail, Context, Result};
use tracing::info;

use crate::config::types::{OnFailure, ProvisionerConfig, ProvisionerWhen};
use crate::cty::{Marks, Value};
use crate::output::formatter;
use crate::output::json_ui;

use super::eval::EvalContext;

const LOCAL_EXEC: &str = "local-exec";

/// A `local-exec` provisioner's evaluated arguments.
#[derive(Debug, Clone, PartialEq)]
pub struct LocalExec {
    pub command: String,
    /// The program and its first arguments; the command is the last argument.
    pub interpreter: Vec<String>,
    pub working_dir: Option<String>,
    pub environment: Vec<(String, String)>,
    pub quiet: bool,
}

/// What hides a provisioner's output: a sensitive or an ephemeral value in its configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Suppress {
    No,
    Sensitive,
    Ephemeral,
}

impl LocalExec {
    /// From a `local-exec`'s evaluated configuration `v` (an object), with what its marks hide.
    pub fn from_value(address: &str, v: &Value) -> Result<(Self, Suppress)> {
        let suppress = match () {
            _ if v.has_mark(Marks::EPHEMERAL) => Suppress::Ephemeral,
            _ if v.has_marks() => Suppress::Sensitive,
            _ => Suppress::No,
        };
        let json = super::eval::to_json(v)?;
        if super::unknown::contains_unknown(&json) {
            bail!("{address}: the local-exec configuration is not known during apply");
        }
        let invalid = |what: &str| anyhow::anyhow!("{address}: local-exec: `{what}` is invalid");
        let string = |j: &serde_json::Value| match j {
            serde_json::Value::String(s) => Some(s.clone()),
            serde_json::Value::Number(n) => Some(n.to_string()),
            serde_json::Value::Bool(b) => Some(b.to_string()),
            _ => None,
        };
        let arg = |name: &str| json.get(name).filter(|j| !j.is_null());
        let command = arg("command")
            .and_then(string)
            .ok_or_else(|| anyhow::anyhow!("{address}: local-exec: `command` is required"))?;
        let interpreter = match arg("interpreter") {
            None => crate::os_process::default_shell(),
            Some(serde_json::Value::Array(items)) if !items.is_empty() => items
                .iter()
                .map(string)
                .collect::<Option<_>>()
                .ok_or_else(|| invalid("interpreter"))?,
            Some(_) => return Err(invalid("interpreter")),
        };
        let working_dir = match arg("working_dir") {
            None => None,
            Some(j) => Some(string(j).ok_or_else(|| invalid("working_dir"))?),
        };
        let environment = match arg("environment") {
            None => Vec::new(),
            Some(serde_json::Value::Object(m)) => m
                .iter()
                .filter(|(_, v)| !v.is_null())
                .map(|(k, v)| Some((k.clone(), string(v)?)))
                .collect::<Option<_>>()
                .ok_or_else(|| invalid("environment"))?,
            Some(_) => return Err(invalid("environment")),
        };
        let quiet = match arg("quiet") {
            None => false,
            Some(serde_json::Value::Bool(b)) => *b,
            Some(_) => return Err(invalid("quiet")),
        };
        let cfg = LocalExec {
            command,
            interpreter,
            working_dir,
            environment,
            quiet,
        };
        Ok((cfg, suppress))
    }
}

/// Run `provisioners` of the instance at `address` in order, their configuration evaluated in
/// `ctx` (`self` bound). One that fails with `on_failure = continue` is a warning; with `fail`
/// its error is returned and the rest do not run.
pub async fn run_all(
    address: &str,
    provisioners: &[&ProvisionerConfig],
    ctx: &EvalContext,
) -> Result<()> {
    for p in provisioners {
        let when = match p.when {
            ProvisionerWhen::Create => "create",
            ProvisionerWhen::Destroy => "destroy",
        };
        if p.provisioner_type != LOCAL_EXEC {
            // `refuse_unsupported` refuses the plan first.
            bail!(
                "internal error: {address}: provisioner \"{}\" reached apply",
                p.provisioner_type
            );
        }
        // Interrupted, or a state write failed: nothing new starts, and the object stays tainted.
        if crate::state::lock::stop_requested() {
            bail!("{address}: provisioner not started: the run is stopping");
        }
        println!("{}", formatter::provision_start_line(address, LOCAL_EXEC));
        json_ui::provision_start(address, LOCAL_EXEC);
        info!(event = "resource.provisioner.start", address = %address, provisioner = LOCAL_EXEC, when, "Provisioner started");
        let ran = async {
            let v = super::eval::attributes_to_value(&p.config, ctx)
                .with_context(|| format!("{address}: invalid local-exec configuration"))?;
            super::eval::note_marked(&v);
            let (cfg, suppress) = LocalExec::from_value(address, &v)?;
            run_local_exec(address, &cfg, suppress).await
        }
        .await;
        match ran {
            Ok(()) => {
                info!(event = "resource.provisioner.complete", address = %address, provisioner = LOCAL_EXEC, when, "Provisioner complete");
                json_ui::provision_complete(address, LOCAL_EXEC);
            }
            Err(e) => {
                info!(event = "resource.provisioner.failed", address = %address, provisioner = LOCAL_EXEC, when, "Provisioner failed");
                json_ui::provision_errored(address, LOCAL_EXEC);
                // An interrupt fails it whatever `on_failure` says.
                match p.on_failure {
                    _ if crate::state::lock::stop_requested() => return Err(e),
                    OnFailure::Fail => return Err(e),
                    OnFailure::Continue => eprintln!(
                        "Warning: {address}: {e:#} (on_failure = continue: the apply goes on)"
                    ),
                }
            }
        }
    }
    Ok(())
}

/// Show one message of the provisioner (its `Executing` line, or a line it printed): masked,
/// or replaced whole when its configuration is sensitive or ephemeral.
fn show(address: &str, suppress: Suppress, line: &str) {
    let text = match suppress {
        Suppress::Ephemeral => formatter::OUTPUT_SUPPRESSED_EPHEMERAL.to_string(),
        Suppress::Sensitive => formatter::OUTPUT_SUPPRESSED_SENSITIVE.to_string(),
        Suppress::No => super::eval::mask_run_secrets(line),
    };
    for l in formatter::provision_output_lines(address, LOCAL_EXEC, &text) {
        println!("{l}");
    }
    json_ui::provision_progress(address, LOCAL_EXEC, &text);
}

/// Run `cfg`'s command with the parent's environment (with the provider child-environment
/// changes: no collector headers) plus its `environment`, streaming its output line by line.
/// The child has its own process group, killed when the run is interrupted.
pub async fn run_local_exec(address: &str, cfg: &LocalExec, suppress: Suppress) -> Result<()> {
    use tokio::io::AsyncBufReadExt;
    let argv: Vec<String> = (cfg.interpreter.iter().cloned())
        .chain([cfg.command.clone()])
        .collect();
    let executing = match cfg.quiet {
        true => formatter::LOCAL_EXEC_QUIET.to_string(),
        false => formatter::local_exec_executing(&argv),
    };
    show(address, suppress, &executing);

    let mut cmd = tokio::process::Command::new(&argv[0]);
    cmd.args(&argv[1..])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    let (set, remove) = crate::provenance::child_env(|k| std::env::var(k).ok());
    for name in remove {
        cmd.env_remove(name);
    }
    cmd.envs(set).envs(cfg.environment.iter().cloned());
    if let Some(dir) = &cfg.working_dir {
        cmd.current_dir(dir);
    }
    let mut child = crate::os_process::spawn_in_group(&mut cmd)
        .with_context(|| format!("{address}: local-exec: starting {:?} failed", argv[0]))?;
    let pid = child.id();
    if let Some(pid) = pid {
        crate::provider::transport::track_child(pid);
    }
    // Untracked however this ends, also when its future is dropped early (the child then
    // dies with it): an interrupt kills only children that are still ours.
    struct Tracked(Option<u32>);
    impl Drop for Tracked {
        fn drop(&mut self) {
            if let Some(pid) = self.0 {
                crate::provider::transport::untrack_child(pid);
            }
        }
    }
    let tracked = Tracked(pid);
    let kill = |pid: Option<u32>| {
        if let Some(pid) = pid {
            // Not reaped yet: the child is waited for after this.
            crate::os_process::kill_group(pid);
            crate::provider::transport::untrack_child(pid);
        }
    };

    // Both streams, line by line as they come.
    let (tx, mut lines) = tokio::sync::mpsc::unbounded_channel::<String>();
    let readers: [Option<Box<dyn tokio::io::AsyncRead + Unpin + Send>>; 2] = [
        child.stdout.take().map(|s| Box::new(s) as _),
        child.stderr.take().map(|s| Box::new(s) as _),
    ];
    for pipe in readers.into_iter().flatten() {
        let tx = tx.clone();
        tokio::spawn(async move {
            let mut reader = tokio::io::BufReader::new(pipe);
            let mut buf = Vec::new();
            while reader.read_until(b'\n', &mut buf).await.unwrap_or(0) > 0 {
                let _ = tx.send(String::from_utf8_lossy(&buf).into_owned());
                buf.clear();
            }
        });
    }
    drop(tx);
    let mut output = String::new();
    let interrupted = crate::state::lock::interrupted();
    tokio::pin!(interrupted);
    // Its output first, then its exit (it may close its pipes and go on running).
    let mut open = true;
    let status = loop {
        tokio::select! {
            line = lines.recv(), if open => match line {
                Some(line) => {
                    show(address, suppress, &line);
                    output.push_str(&line);
                }
                None => open = false,
            },
            status = child.wait(), if !open => break status,
            _ = &mut interrupted => {
                kill(pid);
                bail!("{address}: local-exec: interrupted (the command was killed)");
            }
        }
    };
    drop(tracked);
    let status = status.with_context(|| format!("{address}: local-exec: waiting failed"))?;
    if status.success() {
        return Ok(());
    }
    let code = match status.code() {
        Some(c) => format!("exit status {c}"),
        None => "killed by a signal".to_string(),
    };
    // Its command and output are hidden as its lines were.
    let detail = match (suppress, cfg.quiet) {
        (Suppress::No, false) => format!(
            "Error running command '{}': {code}. Output: {}",
            cfg.command,
            output.trim_end()
        ),
        (Suppress::No, true) => format!(
            "Error running command: {code}. Output: {}",
            output.trim_end()
        ),
        _ => format!("Error running command: {code}."),
    };
    bail!(
        "{address}: local-exec provisioner error: {}",
        super::eval::mask_run_secrets(&detail)
    )
}
