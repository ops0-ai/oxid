//! Runs provisioners (design 0007 section 4.2, design 0008 section 3.3): `local-exec`, the
//! program it names, and `remote-exec` and `file` over SSH (`super::ssh`), with their output
//! shown as OpenTofu shows it. A WinRM connection is refused by the plan that would use it
//! (`refuse_unsupported`) or, when its `type` is computed, here.

use anyhow::{anyhow, bail, Context, Result};
use serde_json::Value as Json;
use tracing::info;

use crate::config::types::{ConnectionConfig, OnFailure, ProvisionerConfig, ProvisionerWhen};
use crate::cty::{Marks, Value};
use crate::output::formatter;
use crate::output::json_ui;

use super::eval::EvalContext;
use super::ssh;

const LOCAL_EXEC: &str = "local-exec";
const REMOTE_EXEC: &str = "remote-exec";
const FILE: &str = "file";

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

impl Suppress {
    /// What the marks of a provisioner's evaluated configuration `v` hide.
    fn of(v: &Value) -> Suppress {
        match () {
            _ if v.has_mark(Marks::EPHEMERAL) => Suppress::Ephemeral,
            _ if v.has_marks() => Suppress::Sensitive,
            _ => Suppress::No,
        }
    }
}

impl LocalExec {
    /// From a `local-exec`'s evaluated configuration `v` (an object), with what its marks hide.
    pub fn from_value(address: &str, v: &Value) -> Result<(Self, Suppress)> {
        let suppress = Suppress::of(v);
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
/// `ctx` (`self` bound); `connection` is the resource's `connection` block, which a `remote-exec`
/// or `file` provisioner's own one is merged over. One that fails with `on_failure = continue`
/// is a warning; with `fail` its error is returned and the rest do not run.
pub async fn run_all(
    address: &str,
    provisioners: &[&ProvisionerConfig],
    connection: Option<&ConnectionConfig>,
    ctx: &EvalContext,
) -> Result<()> {
    for p in provisioners {
        let when = match p.when {
            ProvisionerWhen::Create => "create",
            ProvisionerWhen::Destroy => "destroy",
        };
        // The parser admits no other type.
        let name = p.provisioner_type.as_str();
        // Interrupted, or a state write failed: nothing new starts, and the object stays tainted.
        if crate::state::lock::stop_requested() {
            bail!("{address}: provisioner not started: the run is stopping");
        }
        println!("{}", formatter::provision_start_line(address, name));
        json_ui::provision_start(address, name);
        info!(event = "resource.provisioner.start", address = %address, provisioner = name, when, "Provisioner started");
        let ran = async {
            let v = super::eval::attributes_to_value(&p.config, ctx)
                .with_context(|| format!("{address}: invalid {name} configuration"))?;
            super::eval::note_marked(&v);
            match name {
                LOCAL_EXEC => {
                    let (cfg, suppress) = LocalExec::from_value(address, &v)?;
                    run_local_exec(address, &cfg, suppress).await
                }
                _ => run_remote(address, p, connection, &v, ctx).await,
            }
        }
        .await;
        match ran {
            Ok(()) => {
                info!(event = "resource.provisioner.complete", address = %address, provisioner = name, when, "Provisioner complete");
                json_ui::provision_complete(address, name);
            }
            Err(e) => {
                info!(event = "resource.provisioner.failed", address = %address, provisioner = name, when, "Provisioner failed");
                json_ui::provision_errored(address, name);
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

/// Show one message of the provisioner `name` (its `Executing` or `Connecting` message, or a
/// line it printed): masked, or replaced whole when its configuration is sensitive or ephemeral.
fn show(address: &str, name: &str, suppress: Suppress, line: &str) {
    let text = match suppress {
        Suppress::Ephemeral => formatter::OUTPUT_SUPPRESSED_EPHEMERAL.to_string(),
        Suppress::Sensitive => formatter::OUTPUT_SUPPRESSED_SENSITIVE.to_string(),
        Suppress::No => super::eval::mask_run_secrets(line),
    };
    for l in formatter::provision_output_lines(address, name, &text) {
        println!("{l}");
    }
    json_ui::provision_progress(address, name, &text);
}

/// Run the `remote-exec` or `file` provisioner `p` (its evaluated configuration `v`) over SSH,
/// as its connection says; its errors as OpenTofu's `<type> provisioner error`, masked. An
/// interrupt closes the connection (what runs on the server is not stopped, as in OpenTofu).
async fn run_remote(
    address: &str,
    p: &ProvisionerConfig,
    base: Option<&ConnectionConfig>,
    v: &Value,
    ctx: &EvalContext,
) -> Result<()> {
    let name = p.provisioner_type.as_str();
    let suppress = Suppress::of(v);
    let say = |text: &str| show(address, name, suppress, text);
    let ran = async {
        let config = super::eval::to_json(v)?;
        if super::unknown::contains_unknown(&config) {
            bail!("the {name} configuration is not known during apply");
        }
        let conn = connection(p, base, ctx)?
            .ok_or_else(|| anyhow!("Missing connection configuration for provisioner."))?;
        let conn = ssh::Conn::from_json(&conn)?;
        match name {
            REMOTE_EXEC => remote_exec(&config, &conn, &say).await,
            _ => file(&config, &conn).await,
        }
    };
    let interrupted = crate::state::lock::interrupted();
    tokio::select! {
        r = ran => r.map_err(|e| anyhow!(
            "{address}: {name} provisioner error: {}",
            super::eval::mask_run_secrets(&format!("{e:#}"))
        )),
        _ = interrupted => bail!("{address}: {name}: interrupted (the connection was closed)"),
    }
}

/// The connection of `p`: its own block's arguments over the resource's `base`, one by one (as
/// OpenTofu merges them), evaluated in `ctx`; `None` without either. Its secrets join the run's
/// at once, so no line, error or log shows them, marked sensitive or not.
fn connection(
    p: &ProvisionerConfig,
    base: Option<&ConnectionConfig>,
    ctx: &EvalContext,
) -> Result<Option<Json>> {
    let blocks: Vec<&ConnectionConfig> = base.into_iter().chain(p.connection.as_ref()).collect();
    if blocks.is_empty() {
        return Ok(None);
    }
    let mut settings = std::collections::HashMap::new();
    for b in blocks {
        settings.extend(b.settings.clone());
        if let Some(kind) = &b.kind {
            settings.insert("type".to_string(), kind.clone());
        }
    }
    let v = super::eval::attributes_to_value(&settings, ctx)
        .context("invalid connection configuration")?;
    super::eval::note_marked(&v);
    let json = super::eval::to_json(&v)?;
    let secrets: Vec<String> = (ssh::SECRET_ARGS.iter())
        .filter_map(|k| json_string(json.get(*k)?))
        .filter(|s| !s.is_empty())
        .collect();
    super::eval::note_run_secrets(&secrets);
    if super::unknown::contains_unknown(&json) {
        bail!("the connection configuration is not known during apply");
    }
    Ok(Some(json))
}

/// What OpenTofu checks when it validates, before any plan: the arguments of the `remote-exec`
/// or `file` provisioner `p`, and of the connection it uses (its own over the resource's
/// `base`). The rest (types, empty strings) is checked when it runs.
pub fn check_arguments(p: &ProvisionerConfig, base: Option<&ConnectionConfig>) -> Result<()> {
    use crate::config::types::{Expression, Value as Literal};
    let name = p.provisioner_type.as_str();
    let (allowed, one_of): (&[&str], &[&str]) = match name {
        REMOTE_EXEC => (
            &["inline", "script", "scripts"],
            &["inline", "script", "scripts"],
        ),
        FILE => (
            &["source", "content", "destination"],
            &["source", "content"],
        ),
        _ => return Ok(()),
    };
    // Set, or maybe (a variable can be null); surely set only as a literal: a module's
    // `content = var.content` beside `source = var.source` is valid when one is null.
    let set = |k: &str| {
        (p.config.get(k)).is_some_and(|e| !matches!(e, Expression::Literal(Literal::Null)))
    };
    let literal = |k: &str| {
        (p.config.get(k)).is_some_and(|e| {
            matches!(e, Expression::Literal(v) if !matches!(v, Literal::Null | Literal::Expr(_)))
        })
    };
    let maybe = one_of.iter().filter(|k| set(k)).count();
    let at = (p.location.as_ref())
        .map(|l| format!("{}:{}: ", l.file, l.line))
        .unwrap_or_default();
    let fail = |m: &str| Err(anyhow!("{at}provisioner \"{name}\": {m}"));
    let unsupported =
        |k: &str| format!("Unsupported argument: An argument named \"{k}\" is not expected here.");
    if let Some(k) = p.config.keys().find(|k| !allowed.contains(&k.as_str())) {
        return fail(&unsupported(k));
    }
    let mut connection =
        (base.into_iter().chain(p.connection.as_ref())).flat_map(|c| c.settings.keys());
    if let Some(k) = connection.find(|k| !ssh::ARGS.contains(&k.as_str())) {
        return fail(&format!("connection: {}", unsupported(k)));
    }
    match (
        name,
        one_of
            .iter()
            .filter(|k| literal(k))
            .count()
            .max(maybe.min(1)),
    ) {
        (REMOTE_EXEC, 1) => Ok(()),
        (REMOTE_EXEC, _) => fail(
            r#"Invalid remote-exec provisioner configuration: Only one of "inline", "script", or "scripts" must be set"#,
        ),
        (_, 2) => fail("Cannot set both 'source' and 'content'"),
        (_, 0) => fail("Must provide one of 'source' or 'content'"),
        _ if !set("destination") => fail(
            "Missing required argument: The argument \"destination\" is required, but no \
             definition was found.",
        ),
        _ => Ok(()),
    }
}

/// A string argument (a number or a bool as its text, as OpenTofu converts them).
fn json_string(j: &Json) -> Option<String> {
    match j {
        Json::String(s) => Some(s.clone()),
        Json::Number(n) => Some(n.to_string()),
        Json::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

/// Refuse an argument of `config` not in `allowed`, with OpenTofu's text.
fn check_args(config: &Json, allowed: &[&str]) -> Result<()> {
    let unknown =
        (config.as_object()).and_then(|m| m.keys().find(|k| !allowed.contains(&k.as_str())));
    match unknown {
        Some(k) => bail!("Unsupported argument: An argument named \"{k}\" is not expected here."),
        None => Ok(()),
    }
}

/// `remote-exec`'s scripts, as OpenTofu collects them: `inline`'s lines joined as one, or the
/// files `script` or `scripts` name.
fn scripts_of(config: &Json) -> Result<Vec<Vec<u8>>> {
    check_args(config, &["inline", "script", "scripts"])?;
    let invalid = |m: &str| anyhow!("Invalid remote-exec provisioner configuration: {m}");
    let get = |k: &str| config.get(k).filter(|j| !j.is_null());
    let (inline, script, scripts) = (get("inline"), get("script"), get("scripts"));
    if [inline, script, scripts].iter().flatten().count() != 1 {
        return Err(invalid(
            r#"Only one of "inline", "script", or "scripts" must be set"#,
        ));
    }
    // OpenTofu's texts, `'scripts'` for `inline` too.
    let strings = |j: &Json, what: &str| -> Result<Vec<String>> {
        let items = match j {
            Json::Array(items) => items.as_slice(),
            _ => std::slice::from_ref(j),
        };
        (items.iter())
            .map(|i| match (i, json_string(i)) {
                (Json::Null, _) => bail!("invalid null string in '{what}'"),
                (_, Some(s)) if s.is_empty() => bail!("invalid empty string in '{what}'"),
                (_, Some(s)) => Ok(s),
                (_, None) => Err(invalid("a list of strings is required")),
            })
            .collect()
    };
    if let Some(j) = inline {
        let mut lines = strings(j, "scripts")?;
        lines.push(String::new());
        return Ok(vec![lines.join("\n").into_bytes()]);
    }
    let files = strings(script.or(scripts).unwrap_or(&Json::Null), "script")?;
    (files.iter())
        .map(|f| {
            std::fs::read(f).map_err(|e| anyhow!("Failed to open script '{f}': open {f}: {e}"))
        })
        .collect()
}

/// Run `remote-exec`: each script uploaded to the connection's script path, run (in a pty on
/// unix) with its output shown by `say`, then emptied, all over one connection.
async fn remote_exec(config: &Json, conn: &ssh::Conn, say: &(dyn Fn(&str) + Sync)) -> Result<()> {
    let scripts = scripts_of(config)?;
    let mut session = ssh::connect(conn, Some(say)).await?;
    for body in scripts {
        let path = conn.script_path();
        (session.upload_script(conn, &path, body).await)
            .map_err(|e| anyhow!("Failed to upload script: {e:#}"))?;
        let ran = session
            .exec(conn, &conn.quote(&path)?, !conn.windows(), say)
            .await;
        if let Some(why) = ran.map_err(|e| anyhow!("Error starting script: {e:#}"))? {
            bail!("error executing \"{path}\": {why}");
        }
        // Emptied, as OpenTofu does; a failure is only logged.
        if let Err(e) = session.upload(conn, &path, b"".as_slice(), 0).await {
            let e = super::eval::mask_run_secrets(&format!("{e:#}"));
            tracing::warn!("Failed to upload empty follow up script: {e}");
        }
    }
    Ok(())
}

/// Run `file`: `content`, or the file or directory `source` (`~` expanded), uploaded to
/// `destination` with SCP. It connects without the `Connecting` lines, as OpenTofu's.
async fn file(config: &Json, conn: &ssh::Conn) -> Result<()> {
    check_args(config, &["source", "content", "destination"])?;
    let get = |k: &str| config.get(k).filter(|j| !j.is_null());
    let string = |k: &str| -> Result<Option<String>> {
        get(k)
            .map(|j| json_string(j).ok_or_else(|| anyhow!("`{k}` must be a string")))
            .transpose()
    };
    let Some(destination) = string("destination")? else {
        bail!(
            "Missing required argument: The argument \"destination\" is required, but no \
             definition was found."
        );
    };
    let (source, content) = (string("source")?, string("content")?);
    match (&source, &content) {
        (Some(_), Some(_)) => bail!("Cannot set both 'source' and 'content'"),
        (None, None) => bail!("Must provide one of 'source' or 'content'"),
        _ => {}
    }
    let mut session = ssh::connect(conn, None).await?;
    let failed = |e: anyhow::Error| anyhow!("Upload failed: {e:#}");
    if let Some(c) = content {
        let size = c.len() as u64;
        return (session.upload(conn, &destination, c.as_bytes(), size).await).map_err(failed);
    }
    let source = source.unwrap_or_default();
    let source = match (source.strip_prefix('~'), std::env::var("HOME")) {
        (Some(rest), Ok(home)) if rest.is_empty() || rest.starts_with('/') => {
            format!("{home}{rest}")
        }
        _ => source,
    };
    let meta = std::fs::metadata(&source).map_err(|e| anyhow!("stat {source}: {e}"))?;
    let uploaded = match meta.is_dir() {
        true => session.upload_dir(conn, &destination, &source).await,
        false => {
            let f = (tokio::fs::File::open(&source).await)
                .map_err(|e| anyhow!("open {source}: {e}"))?;
            session.upload(conn, &destination, f, meta.len()).await
        }
    };
    uploaded.map_err(failed)
}

/// Run `cfg`'s command with the parent's environment (with the provider child-environment
/// changes: no collector headers) plus its `environment`, streaming its output line by line.
/// The child has its own process group, killed when the run is interrupted.
pub async fn run_local_exec(address: &str, cfg: &LocalExec, suppress: Suppress) -> Result<()> {
    let argv: Vec<String> = (cfg.interpreter.iter().cloned())
        .chain([cfg.command.clone()])
        .collect();
    let executing = match cfg.quiet {
        true => formatter::LOCAL_EXEC_QUIET.to_string(),
        false => formatter::local_exec_executing(&argv),
    };
    show(address, LOCAL_EXEC, suppress, &executing);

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
    // As a provider's: with its watchdog, and not while another's watchdog pipe may be
    // inheritable (see `SPAWNING`).
    let spawning = (crate::provider::transport::SPAWNING.lock()).unwrap_or_else(|p| p.into_inner());
    let mut child = crate::os_process::spawn_in_group(&mut cmd)
        .with_context(|| format!("{address}: local-exec: starting {:?} failed", argv[0]))?;
    let pid = child.id();
    // Kills its process group if oxid dies first (`kill -9`), as a provider's.
    #[cfg(unix)]
    let watchdog = pid.and_then(crate::provider::transport::spawn_watchdog);
    drop(spawning);
    if let Some(pid) = pid {
        crate::provider::transport::track_child(pid);
    }
    // Until it is reaped, the whole process group dies however this ends: an interrupt, or the
    // future dropped early or by a panic (`kill_on_drop` kills only the command itself).
    // Then untracked, and the watchdog (`kill_on_drop`) goes with it.
    struct Tracked {
        pid: Option<u32>,
        #[cfg(unix)]
        _watchdog: Option<tokio::process::Child>,
    }
    impl Drop for Tracked {
        fn drop(&mut self) {
            if let Some(pid) = self.pid {
                // Not reaped yet (`pid` is taken once it is).
                crate::os_process::kill_group(pid);
                crate::provider::transport::untrack_child(pid);
            }
        }
    }
    let mut tracked = Tracked {
        pid,
        #[cfg(unix)]
        _watchdog: watchdog,
    };

    // Both streams, line by line as they come (a long line in 64 KiB pieces); bounded, so a
    // command writing faster than it is shown waits.
    let (tx, mut lines) = tokio::sync::mpsc::channel::<String>(64);
    let readers: [Option<Box<dyn tokio::io::AsyncRead + Unpin + Send>>; 2] = [
        child.stdout.take().map(|s| Box::new(s) as _),
        child.stderr.take().map(|s| Box::new(s) as _),
    ];
    for pipe in readers.into_iter().flatten() {
        let tx = tx.clone();
        tokio::spawn(async move {
            let mut reader = tokio::io::BufReader::new(pipe);
            let mut buf = Vec::new();
            while (crate::provider::transport::read_line_capped(&mut reader, &mut buf).await)
                .unwrap_or(0)
                > 0
            {
                if tx
                    .send(String::from_utf8_lossy(&buf).into_owned())
                    .await
                    .is_err()
                {
                    break;
                }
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
                    show(address, LOCAL_EXEC, suppress, &line);
                    keep_tail(&mut output, &line);
                }
                None => open = false,
            },
            status = child.wait(), if !open => break status,
            _ = &mut interrupted => {
                drop(tracked);
                bail!("{address}: local-exec: interrupted (the command was killed)");
            }
        }
    };
    // Reaped: what it left running keeps running.
    if let Some(pid) = tracked.pid.take() {
        crate::provider::transport::untrack_child(pid);
    }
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

/// The most of a command's output kept for its error message: the last 64 KiB.
const OUTPUT_TAIL: usize = 64 << 10;

/// Append `line` to `output`, keeping only about the last [`OUTPUT_TAIL`] bytes (trimmed in
/// one go once it holds twice that, at a character boundary).
pub fn keep_tail(output: &mut String, line: &str) {
    output.push_str(line);
    if output.len() > 2 * OUTPUT_TAIL {
        let mut cut = output.len() - OUTPUT_TAIL;
        while !output.is_char_boundary(cut) {
            cut += 1;
        }
        output.drain(..cut);
    }
}
