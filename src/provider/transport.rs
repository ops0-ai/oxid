//! Starting a provider process and reaching it (design 0008, 7.2): the go-plugin handshake,
//! the dial (unix socket or TCP), the watchdog, and the processes an interrupt kills.

use std::path::Path;
use std::process::Stdio;

use anyhow::{bail, Context, Result};
#[cfg(unix)]
use hyper_util::rt::TokioIo;
use tokio::io::AsyncBufReadExt;
#[cfg(unix)]
use tokio::net::UnixStream;
use tokio::process::{Child, Command};
use tonic::transport::Channel;
use tracing::{debug, info};

use super::ProtocolVersion;

/// The go-plugin handshake magic cookie.
const MAGIC_COOKIE_KEY: &str = "TF_PLUGIN_MAGIC_COOKIE";
const MAGIC_COOKIE_VALUE: &str = "d602bf8f470bc67ca7faa0386276bbdd4330efaf76d1a219cb4d6991ca9872b2";

/// Held while a provider and its watchdog are spawned (see [`spawn`]).
pub(crate) static SPAWNING: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// A provider process just started, before its handshake.
pub struct Spawned {
    pub child: Child,
    /// Kills the provider if oxid dies (see [`spawn_watchdog`]).
    pub watchdog: Option<Child>,
}

/// Start the provider binary at `binary_path`, its stdout and stderr piped, in its own process
/// group for the watchdog to kill (with anything it started).
pub fn spawn(binary_path: &Path) -> Result<Spawned> {
    info!("Starting provider: {}", binary_path.display());

    let mut cmd = Command::new(binary_path);
    cmd.env(MAGIC_COOKIE_KEY, MAGIC_COOKIE_VALUE)
        .env("PLUGIN_MIN_PORT", "10000")
        .env("PLUGIN_MAX_PORT", "25000")
        // Without this go-plugin falls back to the SDK's default (4 for older SDKs).
        .env("PLUGIN_PROTOCOL_VERSIONS", "5,6")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .stdin(Stdio::null())
        .kill_on_drop(true);
    // The user-agent tag that joins cloud audit logs to this run, and no collector
    // headers (design 0006, 5.3 and 5.4).
    let (set, remove) = crate::provenance::child_env(|k| std::env::var(k).ok());
    for name in remove {
        cmd.env_remove(name);
    }
    cmd.envs(set);
    // One provider and its watchdog at a time: where pipes are not made close-on-exec
    // atomically (macOS), two concurrent starts could each inherit the other's watchdog
    // pipe, and neither watchdog would ever fire.
    let spawning = SPAWNING.lock().unwrap_or_else(|p| p.into_inner());
    let child =
        crate::os_process::spawn_in_group(&mut cmd).context("Failed to start provider binary")?;
    #[cfg(unix)]
    let watchdog = child.id().and_then(spawn_watchdog);
    #[cfg(not(unix))]
    let watchdog = None;
    drop(spawning);
    Ok(Spawned { child, watchdog })
}

/// Read the handshake line from `child`'s stdout and dial the provider: its protocol version
/// and gRPC channel.
pub async fn connect(child: &mut Child) -> Result<(ProtocolVersion, Channel)> {
    let stdout = child
        .stdout
        .take()
        .context("Failed to capture provider stdout")?;

    let mut reader = tokio::io::BufReader::new(stdout);
    let mut handshake_line = String::new();

    let read_result = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        reader.read_line(&mut handshake_line),
    )
    .await;

    match read_result {
        Ok(Ok(0)) => bail!("Provider exited before handshake"),
        Ok(Err(e)) => bail!("Failed to read provider handshake: {}", e),
        Err(_) => bail!("Provider handshake timed out after 30 seconds"),
        Ok(Ok(_)) => {}
    }

    let handshake = parse_handshake(handshake_line.trim())?;
    debug!("Provider handshake: {:?}", handshake);

    let protocol_version = if handshake.app_protocol == 6 {
        ProtocolVersion::V6
    } else if handshake.app_protocol == 5 {
        ProtocolVersion::V5
    } else {
        bail!(
            "Unsupported provider protocol version: {}",
            handshake.app_protocol
        );
    };

    // Dial the provider's own socket, as OpenTofu does. go-plugin creates it in the user's
    // temp dir, not writable by other users, so no one else can call the provider; a
    // loopback proxy would let any local user in.
    let endpoint = if handshake.network_type == "unix" {
        // The URI is unused: the connector dials the socket.
        "http://[::]:0".to_string()
    } else {
        format!("http://{}", handshake.address)
    };
    info!("Connecting to provider gRPC at {}", handshake.address);
    let endpoint = Channel::from_shared(endpoint)
        .context("Invalid provider endpoint")?
        .initial_stream_window_size((1 << 31) - 1)
        .initial_connection_window_size((1 << 31) - 1);
    let channel = match handshake.network_type.as_str() {
        #[cfg(unix)]
        "unix" => {
            let path = handshake.address.clone();
            endpoint
                .connect_with_connector(tower::service_fn(move |_| {
                    let path = path.clone();
                    async move { UnixStream::connect(path).await.map(TokioIo::new) }
                }))
                .await
        }
        _ => endpoint.connect().await,
    }
    .context("Failed to connect to provider gRPC")?;
    Ok((protocol_version, channel))
}

/// A process that kills the provider's process group `pgid` once oxid is gone, however it
/// ends (`kill -9` and OOM kills included, which run no cleanup): a shell blocked reading a
/// pipe whose only writer is oxid, so the read ends when oxid does. Its own process group,
/// so a signal to oxid's group does not take it down first. Linux's parent-death signal is
/// not used: it fires when the spawning thread exits, and macOS has none. Killed with the
/// connection on a normal stop.
// shortcut: if the pid is reused as a new process group in the instant between oxid's
// exit and the shell's kill, that group is killed; pids are not reused that fast.
#[cfg(unix)]
fn spawn_watchdog(pgid: u32) -> Option<Child> {
    let mut cmd = Command::new("/bin/sh");
    cmd.args([
        "-c",
        r#"read _; kill -s KILL -- "-$1""#,
        "oxid-provider-watchdog",
    ])
    .arg(pgid.to_string())
    .stdin(Stdio::piped())
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .kill_on_drop(true);
    crate::os_process::spawn_in_group(&mut cmd)
        .map_err(|e| {
            tracing::warn!(
                "Provider watchdog not started (the provider may outlive a killed oxid): {e}"
            )
        })
        .ok()
}

/// PIDs of running provider processes. An interrupted run kills them before it exits:
/// `process::exit` skips `kill_on_drop`, and go-plugin providers ignore SIGINT.
static LIVE_PIDS: std::sync::Mutex<Vec<u32>> = std::sync::Mutex::new(Vec::new());

fn lock_live_pids() -> std::sync::MutexGuard<'static, Vec<u32>> {
    LIVE_PIDS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Track a child oxid started in its own process group (a provider, a `local-exec` command),
/// so an interrupted run kills it.
pub fn track_child(pid: u32) {
    lock_live_pids().push(pid);
}

/// Stop tracking a child of [`track_child`] (it has exited, or is about to be reaped).
pub fn untrack_child(pid: u32) {
    lock_live_pids().retain(|p| *p != pid);
}

/// Kill every running provider process (before exiting on Ctrl-C).
pub fn kill_live_providers() {
    for pid in lock_live_pids().drain(..) {
        crate::os_process::kill_group(pid);
    }
}

#[derive(Debug)]
struct Handshake {
    _core_protocol: u32,
    app_protocol: u32,
    network_type: String,
    address: String,
    _protocol: String,
}

fn parse_handshake(line: &str) -> Result<Handshake> {
    let parts: Vec<&str> = line.split('|').collect();
    if parts.len() < 5 {
        bail!(
            "Invalid provider handshake (expected 5 pipe-separated fields): '{}'",
            line
        );
    }

    Ok(Handshake {
        _core_protocol: parts[0].parse().context("Invalid core protocol version")?,
        app_protocol: parts[1].parse().context("Invalid app protocol version")?,
        network_type: parts[2].to_string(),
        address: parts[3].to_string(),
        _protocol: parts[4].to_string(),
    })
}
