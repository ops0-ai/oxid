use std::path::Path;
use std::process::Stdio;

use anyhow::{bail, Context, Result};
use hyper_util::rt::TokioIo;
use tokio::io::AsyncBufReadExt;
use tokio::net::UnixStream;
use tokio::process::{Child, Command};
use tonic::transport::Channel;
use tracing::{debug, error, info, warn};

use super::tfplugin5::provider_client::ProviderClient as V5Client;
use super::tfplugin6::provider_client::ProviderClient as V6Client;
use super::ProtocolVersion;

/// The go-plugin handshake magic cookie.
const MAGIC_COOKIE_KEY: &str = "TF_PLUGIN_MAGIC_COOKIE";
const MAGIC_COOKIE_VALUE: &str = "d602bf8f470bc67ca7faa0386276bbdd4330efaf76d1a219cb4d6991ca9872b2";

/// A connected provider instance wrapping the gRPC client.
pub struct ProviderConnection {
    pub protocol_version: ProtocolVersion,
    v5_client: Option<V5Client<Channel>>,
    v6_client: Option<V6Client<Channel>>,
    child: Child,
    pid: Option<u32>,
    /// Kills the provider if oxid dies (see [`spawn_watchdog`]).
    watchdog: Option<Child>,
    /// Sends Stop on the first interrupt (see `state::lock::interrupted`).
    on_interrupt: tokio::task::JoinHandle<()>,
    schema: Option<std::sync::Arc<ProviderSchema>>,
}

/// Held while a provider and its watchdog are spawned (see `ProviderConnection::start`).
pub(crate) static SPAWNING: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Debug builds: the fault `apply-null-state:<type>` makes a create or update answer with no
/// object and no error (a provider bug no local provider shows).
fn null_state_fault(
    type_name: &str,
    planned_state: Option<&serde_json::Value>,
    new_state: Option<serde_json::Value>,
) -> Option<serde_json::Value> {
    let changes = planned_state.is_some_and(|p| !p.is_null());
    match changes && crate::executor::test_fault("apply-null-state", type_name) {
        // As a provider sends it: a msgpack nil.
        true => Some(serde_json::Value::Null),
        false => new_state,
    }
}

/// The Stop (tfplugin5) or StopProvider (tfplugin6) call; its answer is not needed.
async fn send_stop(v5: Option<V5Client<Channel>>, v6: Option<V6Client<Channel>>) {
    if let Some(mut client) = v5 {
        let _ = client.stop(super::tfplugin5::stop::Request {}).await;
    }
    if let Some(mut client) = v6 {
        let _ = client
            .stop_provider(super::tfplugin6::stop_provider::Request {})
            .await;
    }
}

/// How long a provider gets to answer Stop before it is killed.
const STOP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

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
    Command::new("/bin/sh")
        .args([
            "-c",
            r#"read _; kill -s KILL -- "-$1""#,
            "oxid-provider-watchdog",
        ])
        .arg(pgid.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| {
            warn!("Provider watchdog not started (the provider may outlive a killed oxid): {e}")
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

/// Kill every running provider process (before exiting on Ctrl-C).
pub fn kill_live_providers() {
    #[cfg(unix)]
    for pid in lock_live_pids().drain(..) {
        // SAFETY: plain kill(2) on the process group of a child we started and have not
        // reaped (reaping happens on drop, which removes the pid first); it leads the group.
        unsafe {
            libc::kill(-(pid as libc::pid_t), libc::SIGKILL);
        }
    }
}

impl Drop for ProviderConnection {
    fn drop(&mut self) {
        self.on_interrupt.abort();
        if let Some(pid) = self.pid {
            lock_live_pids().retain(|p| *p != pid);
        }
    }
}

type SchemaMemo =
    std::sync::Mutex<std::collections::HashMap<String, std::sync::Arc<serde_json::Value>>>;

/// A provider's GetProviderSchema response. Per-type JSON schemas are converted on first
/// use: converting all of them (~2,300 types for AWS) up front costs about a second per run.
pub struct ProviderSchema {
    raw: RawSchema,
    /// Provider config schema plus the resource and data source type names.
    summary: serde_json::Value,
    provider_meta: Option<serde_json::Value>,
    resources: SchemaMemo,
    data_sources: SchemaMemo,
}

enum RawSchema {
    V5(super::tfplugin5::get_provider_schema::Response),
    V6(super::tfplugin6::get_provider_schema::Response),
}

impl ProviderSchema {
    fn new(raw: RawSchema) -> Result<Self> {
        let (summary, provider_meta) = match &raw {
            RawSchema::V5(r) => {
                check_diagnostics_v5(&r.diagnostics)?;
                (
                    serde_json::json!({
                        "provider": r.provider.as_ref().map(schema_to_json_v5),
                        "resource_types": r.resource_schemas.keys().collect::<Vec<_>>(),
                        "data_source_types": r.data_source_schemas.keys().collect::<Vec<_>>(),
                    }),
                    r.provider_meta.as_ref().map(schema_to_json_v5),
                )
            }
            RawSchema::V6(r) => {
                check_diagnostics_v6(&r.diagnostics)?;
                (
                    serde_json::json!({
                        "provider": r.provider.as_ref().map(schema_to_json_v6),
                        "resource_types": r.resource_schemas.keys().collect::<Vec<_>>(),
                        "data_source_types": r.data_source_schemas.keys().collect::<Vec<_>>(),
                    }),
                    r.provider_meta.as_ref().map(schema_to_json_v6),
                )
            }
        };
        Ok(Self {
            raw,
            summary,
            provider_meta,
            resources: Default::default(),
            data_sources: Default::default(),
        })
    }

    /// Decode a response previously serialized with [`ProviderSchema::encode`].
    pub fn decode(protocol: ProtocolVersion, bytes: &[u8]) -> Result<Self> {
        use prost::Message;
        Self::new(match protocol {
            ProtocolVersion::V5 => RawSchema::V5(
                super::tfplugin5::get_provider_schema::Response::decode(bytes)?,
            ),
            ProtocolVersion::V6 => RawSchema::V6(
                super::tfplugin6::get_provider_schema::Response::decode(bytes)?,
            ),
        })
    }

    /// The raw response as protobuf bytes.
    pub fn encode(&self) -> Vec<u8> {
        use prost::Message;
        match &self.raw {
            RawSchema::V5(r) => r.encode_to_vec(),
            RawSchema::V6(r) => r.encode_to_vec(),
        }
    }

    pub fn protocol(&self) -> ProtocolVersion {
        match self.raw {
            RawSchema::V5(_) => ProtocolVersion::V5,
            RawSchema::V6(_) => ProtocolVersion::V6,
        }
    }

    /// The provider lets callers skip GetProviderSchema and use a cached copy.
    pub fn schema_optional(&self) -> bool {
        match &self.raw {
            RawSchema::V5(r) => r
                .server_capabilities
                .as_ref()
                .is_some_and(|c| c.get_provider_schema_optional),
            RawSchema::V6(r) => r
                .server_capabilities
                .as_ref()
                .is_some_and(|c| c.get_provider_schema_optional),
        }
    }

    /// `{"provider": <config schema>, "resource_types": [...], "data_source_types": [...]}`.
    pub fn summary(&self) -> &serde_json::Value {
        &self.summary
    }

    pub fn resource(&self, type_name: &str) -> Option<std::sync::Arc<serde_json::Value>> {
        memo(&self.resources, type_name, || match &self.raw {
            RawSchema::V5(r) => r.resource_schemas.get(type_name).map(schema_to_json_v5),
            RawSchema::V6(r) => r.resource_schemas.get(type_name).map(schema_to_json_v6),
        })
    }

    pub fn data_source(&self, type_name: &str) -> Option<std::sync::Arc<serde_json::Value>> {
        memo(&self.data_sources, type_name, || match &self.raw {
            RawSchema::V5(r) => r.data_source_schemas.get(type_name).map(schema_to_json_v5),
            RawSchema::V6(r) => r.data_source_schemas.get(type_name).map(schema_to_json_v6),
        })
    }
}

fn memo(
    map: &SchemaMemo,
    name: &str,
    convert: impl FnOnce() -> Option<serde_json::Value>,
) -> Option<std::sync::Arc<serde_json::Value>> {
    let lock = || map.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(v) = lock().get(name) {
        return Some(v.clone());
    }
    let converted = std::sync::Arc::new(convert()?);
    Some(lock().entry(name.to_string()).or_insert(converted).clone())
}

/// The level of a go-hclog JSON log line (`{..."@level":"debug",...}`), read without parsing
/// the line. `None` when the line is not one: it must be a `{...}` object whose top-level
/// keys come first (hclog sorts them, so only `@caller` precedes `@level`).
pub fn hclog_level(line: &str) -> Option<&str> {
    const KEY: &str = "\"@level\":\"";
    if !line.starts_with('{') || !line.ends_with('}') {
        return None;
    }
    let at = line.find(KEY)?;
    // A `{` before it would make it a nested object's key
    if line[1..at].contains('{') {
        return None;
    }
    let rest = &line[at + KEY.len()..];
    rest.get(..rest.find('"')?)
}

/// A provider's text shown with control characters (newlines, the ESC of terminal sequences)
/// escaped; formatted only when shown, so debug lines cost nothing unless logged.
struct Escaped<'a>(&'a str);

impl std::fmt::Display for Escaped<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use std::fmt::Write;
        for c in self.0.chars() {
            match c.is_control() {
                true => write!(f, "{}", c.escape_debug())?,
                false => f.write_char(c)?,
            }
        }
        Ok(())
    }
}

fn escape_controls(s: &str) -> String {
    Escaped(s).to_string()
}

/// A go-hclog JSON log line as oxid's own log lines read: its message, then its own fields
/// (not hclog's `@` ones) as `key=value`. `None` when it is not such a line. The provider's
/// text is escaped: a newline or terminal control sequence never reaches the terminal raw.
pub fn hclog_text(line: &serde_json::Value) -> Option<String> {
    let obj = line.as_object()?;
    let mut out = escape_controls(obj.get("@message")?.as_str()?);
    for (k, v) in obj.iter().filter(|(k, _)| !k.starts_with('@')) {
        let k = escape_controls(k);
        match v {
            serde_json::Value::String(s) => out.push_str(&format!(" {k}={s:?}")),
            // serde_json escapes control characters in what it writes.
            v => out.push_str(&format!(" {k}={v}")),
        }
    }
    Some(out)
}

/// Grace on top of a configured `timeouts` value before oxid stops waiting for the provider.
const APPLY_GRACE: std::time::Duration = std::time::Duration::from_secs(10 * 60);
/// How long oxid waits for an operation with no configured `timeouts` value.
const APPLY_DEFAULT_DEADLINE: std::time::Duration = std::time::Duration::from_secs(24 * 3600);

/// How long to wait for ApplyResourceChange. The provider enforces the resource's `timeouts`
/// block itself (Terraform sets no client deadline at all); this only bounds a provider that
/// never answers: the configured `create`/`update`/`delete` timeout (or `default`) plus
/// [`APPLY_GRACE`], else [`APPLY_DEFAULT_DEADLINE`]. Debug builds: the fault
/// `apply-timeout:<type>` makes it one second.
pub fn apply_deadline(
    type_name: &str,
    prior_state: Option<&serde_json::Value>,
    planned_state: Option<&serde_json::Value>,
    config: &serde_json::Value,
) -> std::time::Duration {
    if crate::executor::test_fault("apply-timeout", type_name) {
        return std::time::Duration::from_secs(1);
    }
    let null = |v: Option<&serde_json::Value>| v.is_none_or(|v| v.is_null());
    let op = match (null(prior_state), null(planned_state)) {
        (true, _) => "create",
        (_, true) => "delete",
        _ => "update",
    };
    // A single nested block: an object (a list of one in some encodings). An orphan's delete
    // has no configuration, so no value: the default (Terraform reads it from private data).
    let timeouts = match config.get("timeouts") {
        Some(serde_json::Value::Array(a)) => a.first(),
        t => t,
    };
    [op, "default"]
        .iter()
        .find_map(|k| timeouts?.get(k)?.as_str())
        .and_then(|t| crate::state::lock::parse_duration(t).ok())
        .map_or(APPLY_DEFAULT_DEADLINE, |t| t.saturating_add(APPLY_GRACE))
}

/// ApplyResourceChange got no answer within `deadline`. Not an [`ApplyFailed`]: the journal
/// row stays, so the next run reports the operation (the object may exist or have changed).
fn apply_timed_out(type_name: &str, deadline: std::time::Duration) -> anyhow::Error {
    anyhow::anyhow!(
        "ApplyResourceChange for {type_name} got no answer within {}s (the resource's `timeouts` \
         value plus a grace period, or a day without one); the provider may have stopped part way \
         or still be working, so the operation stays journaled and the next plan reports it",
        deadline.as_secs()
    )
}

impl ProviderConnection {
    /// Start a provider binary and establish a gRPC connection.
    pub async fn start(binary_path: &Path) -> Result<Self> {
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
        // Its own process group, for the watchdog to kill (with anything it started).
        #[cfg(unix)]
        cmd.process_group(0);
        // One provider and its watchdog at a time: where pipes are not made close-on-exec
        // atomically (macOS), two concurrent starts could each inherit the other's watchdog
        // pipe, and neither watchdog would ever fire.
        let spawning = SPAWNING.lock().unwrap_or_else(|p| p.into_inner());
        let mut child = cmd.spawn().context("Failed to start provider binary")?;
        #[cfg(unix)]
        let watchdog = child.id().and_then(spawn_watchdog);
        #[cfg(not(unix))]
        let watchdog = None;
        drop(spawning);

        // Drain stderr in a background task to prevent the provider from blocking
        // when its log output exceeds the OS pipe buffer (typically 64KB on macOS).
        let stderr = child
            .stderr
            .take()
            .context("Failed to capture provider stderr")?;
        tokio::spawn(async move {
            let mut reader = tokio::io::BufReader::new(stderr);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line).await {
                    Ok(0) => break, // EOF
                    Ok(_) => {
                        let trimmed = line.trim_end();
                        if !trimmed.is_empty() {
                            // Provider stderr is JSON-structured logs (go-hclog format).
                            // Only surface warn/error/fatal at warn level; everything else
                            // goes to debug to avoid flooding the terminal.
                            // Most lines are debug/trace: settle those from the level alone
                            // (a full parse of each was about half of plan CPU).
                            let quiet = hclog_level(trimmed)
                                .is_some_and(|l| !matches!(l, "warn" | "error" | "fatal"));
                            let parsed = match quiet {
                                true => None,
                                false => serde_json::from_str::<serde_json::Value>(trimmed).ok(),
                            };
                            let level = parsed
                                .as_ref()
                                .and_then(|p| p.get("@level"))
                                .and_then(|l| l.as_str());
                            let is_important = if quiet {
                                false
                            } else if parsed.is_some() {
                                matches!(level, Some("warn" | "error" | "fatal"))
                            } else {
                                // Non-JSON output — only show lines that look like actual
                                // errors (panic, fatal, stack traces). Provider startup
                                // messages and debug/trace/info lines are suppressed.
                                let upper = trimmed.to_uppercase();
                                upper.contains("PANIC")
                                    || upper.contains("FATAL")
                                    || upper.starts_with("GOROUTINE ")
                                    || upper.starts_with("[ERROR]")
                                    || upper.starts_with("[WARN]")
                            };
                            if is_important {
                                // As oxid's own log lines read: not raw JSON, and escaped.
                                let text = parsed.as_ref().and_then(hclog_text);
                                let text = text.unwrap_or_else(|| escape_controls(trimmed));
                                let text = crate::executor::eval::mask_run_secrets(&text);
                                match level {
                                    Some("error" | "fatal") => {
                                        error!(target: "provider_stderr", "{}", text)
                                    }
                                    _ => warn!(target: "provider_stderr", "{}", text),
                                }
                            } else {
                                debug!(target: "provider_stderr", "{}", Escaped(trimmed));
                            }
                        }
                    }
                    Err(_) => break,
                }
            }
        });

        // Read the handshake line from stdout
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
        let channel = if handshake.network_type == "unix" {
            let path = handshake.address.clone();
            endpoint
                .connect_with_connector(tower::service_fn(move |_| {
                    let path = path.clone();
                    async move { UnixStream::connect(path).await.map(TokioIo::new) }
                }))
                .await
        } else {
            endpoint.connect().await
        }
        .context("Failed to connect to provider gRPC")?;

        // AWS provider schema is ~256MB, so we need large message limits
        const MAX_MSG_SIZE: usize = 256 * 1024 * 1024;

        let (v5_client, v6_client) = match protocol_version {
            ProtocolVersion::V5 => {
                info!("Using tfplugin5 protocol");
                let client = V5Client::new(channel)
                    .max_decoding_message_size(MAX_MSG_SIZE)
                    .max_encoding_message_size(MAX_MSG_SIZE);
                (Some(client), None)
            }
            ProtocolVersion::V6 => {
                info!("Using tfplugin6 protocol");
                let client = V6Client::new(channel)
                    .max_decoding_message_size(MAX_MSG_SIZE)
                    .max_encoding_message_size(MAX_MSG_SIZE);
                (None, Some(client))
            }
        };

        // On the first interrupt, as Terraform does: ask the provider to cancel what it is
        // doing. Calls in flight still answer (an error, maybe with a partial object), and
        // are saved or stay journaled as usual.
        let (v5, v6) = (v5_client.clone(), v6_client.clone());
        let on_interrupt = tokio::spawn(async move {
            crate::state::lock::interrupted().await;
            info!(
                "Interrupted: sending Stop to the provider so it can cancel operations in progress"
            );
            let _ = tokio::time::timeout(STOP_TIMEOUT, send_stop(v5, v6)).await;
        });
        let pid = child.id();
        lock_live_pids().extend(pid);
        Ok(Self {
            protocol_version,
            v5_client,
            v6_client,
            child,
            pid,
            watchdog,
            on_interrupt,
            schema: None,
        })
    }

    /// Fetch the provider schema with the GetProviderSchema RPC.
    pub async fn fetch_schema(&self) -> Result<ProviderSchema> {
        info!("Fetching provider schema (this may take a moment for large providers)...");
        let timeout_dur = std::time::Duration::from_secs(300);
        let raw = match self.protocol_version {
            ProtocolVersion::V5 => {
                let mut client = self.v5_client.clone().context("No v5 client")?;
                let response = tokio::time::timeout(
                    timeout_dur,
                    client.get_schema(super::tfplugin5::get_provider_schema::Request {}),
                )
                .await
                .map_err(|_| anyhow::anyhow!("GetSchema RPC timed out after 300s"))?
                .context("GetSchema RPC failed")?;
                RawSchema::V5(response.into_inner())
            }
            ProtocolVersion::V6 => {
                let mut client = self.v6_client.clone().context("No v6 client")?;
                let response = tokio::time::timeout(
                    timeout_dur,
                    client.get_provider_schema(super::tfplugin6::get_provider_schema::Request {}),
                )
                .await
                .map_err(|_| anyhow::anyhow!("GetProviderSchema RPC timed out after 300s"))?
                .context("GetProviderSchema RPC failed")?;
                RawSchema::V6(response.into_inner())
            }
        };
        ProviderSchema::new(raw)
    }

    /// Use `schema` (fetched from this or another instance of the same binary).
    pub fn set_schema(&mut self, schema: std::sync::Arc<ProviderSchema>) {
        self.schema = Some(schema);
    }

    /// Configure the provider.
    pub async fn configure(
        &mut self,
        terraform_version: &str,
        config: &serde_json::Value,
    ) -> Result<()> {
        info!("Sending Configure RPC...");
        let timeout_dur = std::time::Duration::from_secs(30);

        match self.protocol_version {
            ProtocolVersion::V5 => {
                let client = self.v5_client.as_mut().context("No v5 client")?;
                let config_msgpack = json_to_msgpack(config)?;
                let request = super::tfplugin5::configure::Request {
                    terraform_version: terraform_version.to_string(),
                    config: Some(super::tfplugin5::DynamicValue {
                        msgpack: config_msgpack,
                        json: vec![],
                    }),
                    client_capabilities: None,
                };
                let response = tokio::time::timeout(timeout_dur, client.configure(request))
                    .await
                    .map_err(|_| anyhow::anyhow!("Configure RPC timed out after 30s"))?
                    .context("Configure RPC failed")?;
                check_diagnostics_v5(&response.into_inner().diagnostics)?;
            }
            ProtocolVersion::V6 => {
                let client = self.v6_client.as_mut().context("No v6 client")?;
                let config_msgpack = json_to_msgpack(config)?;
                let request = super::tfplugin6::configure_provider::Request {
                    terraform_version: terraform_version.to_string(),
                    config: Some(super::tfplugin6::DynamicValue {
                        msgpack: config_msgpack,
                        json: vec![],
                    }),
                    client_capabilities: None,
                };
                let response =
                    tokio::time::timeout(timeout_dur, client.configure_provider(request))
                        .await
                        .map_err(|_| anyhow::anyhow!("ConfigureProvider RPC timed out after 30s"))?
                        .context("ConfigureProvider RPC failed")?;
                check_diagnostics_v6(&response.into_inner().diagnostics)?;
            }
        }
        info!("Provider configured successfully");
        Ok(())
    }

    /// Plan a resource change.
    pub async fn plan_resource_change(
        &self,
        type_name: &str,
        prior_state: Option<&serde_json::Value>,
        proposed_new_state: Option<&serde_json::Value>,
        config: &serde_json::Value,
        prior_private: &[u8],
    ) -> Result<PlanResult> {
        debug!(
            "PlanResourceChange for {}: config keys = {:?}",
            type_name,
            config.as_object().map(|m| m.keys().collect::<Vec<_>>())
        );

        let timeout_dur = std::time::Duration::from_secs(30);

        // Build provider_meta from schema (populate all attrs as null)
        let provider_meta_val = self.build_provider_meta();

        match self.protocol_version {
            ProtocolVersion::V5 => {
                // Clone is cheap — shares the underlying HTTP/2 channel
                let mut client = self.v5_client.as_ref().context("No v5 client")?.clone();
                let null_val = serde_json::Value::Null;
                let request = super::tfplugin5::plan_resource_change::Request {
                    type_name: type_name.to_string(),
                    prior_state: Some(json_to_dynamic_v5(prior_state.unwrap_or(&null_val))),
                    proposed_new_state: Some(json_to_dynamic_v5(
                        proposed_new_state.unwrap_or(&null_val),
                    )),
                    config: Some(json_to_dynamic_v5(config)),
                    prior_private: prior_private.to_vec(),
                    provider_meta: Some(json_to_dynamic_v5(&provider_meta_val)),
                    client_capabilities: None,
                    prior_identity: None,
                };
                let response =
                    tokio::time::timeout(timeout_dur, client.plan_resource_change(request))
                        .await
                        .map_err(|_| {
                            anyhow::anyhow!(
                                "PlanResourceChange RPC timed out after 30s for {}",
                                type_name
                            )
                        })?
                        .map_err(|e| {
                            anyhow::anyhow!(
                                "PlanResourceChange RPC failed for {}: {}",
                                type_name,
                                e
                            )
                        })?;
                let inner = response.into_inner();
                // Log the error details for debugging
                for d in &inner.diagnostics {
                    if d.severity == super::tfplugin5::diagnostic::Severity::Error as i32 {
                        if let Some(ref attr) = d.attribute {
                            info!(
                                "{}",
                                crate::executor::eval::mask_run_secrets(&format!(
                                    "Diagnostic error at {:?}: {} - {}",
                                    attribute_path_to_string_v5(attr),
                                    d.summary,
                                    d.detail
                                ))
                            );
                        } else {
                            info!(
                                "{}",
                                crate::executor::eval::mask_run_secrets(&format!(
                                    "Diagnostic error: {} - {}",
                                    d.summary, d.detail
                                ))
                            );
                        }
                    }
                }
                check_diagnostics_v5(&inner.diagnostics)?;
                let planned_state = self.normalize_state(
                    type_name,
                    inner
                        .planned_state
                        .map(|dv| dynamic_to_json_v5(&dv))
                        .transpose()?,
                );
                let requires_replace: Vec<String> = inner
                    .requires_replace
                    .iter()
                    .map(attribute_path_to_string_v5)
                    .collect();
                Ok(PlanResult {
                    planned_state,
                    requires_replace,
                    planned_private: inner.planned_private,
                })
            }
            ProtocolVersion::V6 => {
                let mut client = self.v6_client.as_ref().context("No v6 client")?.clone();
                let null_val = serde_json::Value::Null;
                let request = super::tfplugin6::plan_resource_change::Request {
                    type_name: type_name.to_string(),
                    prior_state: Some(json_to_dynamic_v6(prior_state.unwrap_or(&null_val))),
                    proposed_new_state: Some(json_to_dynamic_v6(
                        proposed_new_state.unwrap_or(&null_val),
                    )),
                    config: Some(json_to_dynamic_v6(config)),
                    prior_private: prior_private.to_vec(),
                    provider_meta: None,
                    client_capabilities: None,
                    prior_identity: None,
                };
                let response =
                    tokio::time::timeout(timeout_dur, client.plan_resource_change(request))
                        .await
                        .map_err(|_| {
                            anyhow::anyhow!(
                                "PlanResourceChange RPC timed out after 30s for {}",
                                type_name
                            )
                        })?
                        .map_err(|e| {
                            anyhow::anyhow!(
                                "PlanResourceChange RPC failed for {}: {}",
                                type_name,
                                e
                            )
                        })?;
                let inner = response.into_inner();
                check_diagnostics_v6(&inner.diagnostics)?;
                let planned_state = self.normalize_state(
                    type_name,
                    inner
                        .planned_state
                        .map(|dv| dynamic_to_json_v6(&dv))
                        .transpose()?,
                );
                let requires_replace: Vec<String> = inner
                    .requires_replace
                    .iter()
                    .map(attribute_path_to_string_v6)
                    .collect();
                Ok(PlanResult {
                    planned_state,
                    requires_replace,
                    planned_private: inner.planned_private,
                })
            }
        }
    }

    /// Apply a resource change.
    pub async fn apply_resource_change(
        &self,
        type_name: &str,
        prior_state: Option<&serde_json::Value>,
        planned_state: Option<&serde_json::Value>,
        config: &serde_json::Value,
        planned_private: &[u8],
    ) -> Result<ApplyResult> {
        let timeout_dur = apply_deadline(type_name, prior_state, planned_state, config);

        // Build provider_meta from schema (required by framework-based resources)
        let provider_meta_val = self.build_provider_meta();

        let null_val = serde_json::Value::Null;

        match self.protocol_version {
            ProtocolVersion::V5 => {
                let mut client = self.v5_client.as_ref().context("No v5 client")?.clone();
                let request = super::tfplugin5::apply_resource_change::Request {
                    type_name: type_name.to_string(),
                    prior_state: Some(json_to_dynamic_v5(prior_state.unwrap_or(&null_val))),
                    planned_state: Some(json_to_dynamic_v5(planned_state.unwrap_or(&null_val))),
                    config: Some(json_to_dynamic_v5(config)),
                    planned_private: planned_private.to_vec(),
                    provider_meta: Some(json_to_dynamic_v5(&provider_meta_val)),
                    planned_identity: None,
                };
                let response =
                    tokio::time::timeout(timeout_dur, client.apply_resource_change(request))
                        .await
                        .map_err(|_| apply_timed_out(type_name, timeout_dur))?
                        .map_err(|e| {
                            anyhow::anyhow!(
                                "ApplyResourceChange RPC failed for {}: {}",
                                type_name,
                                e
                            )
                        })?;
                let mut inner = response.into_inner();
                if crate::executor::test_fault("apply-diagnostic", type_name) {
                    inner.diagnostics.push(super::tfplugin5::Diagnostic {
                        severity: super::tfplugin5::diagnostic::Severity::Error as i32,
                        summary: "injected apply error".into(),
                        ..Default::default()
                    });
                }
                for d in &inner.diagnostics {
                    if d.severity == super::tfplugin5::diagnostic::Severity::Error as i32 {
                        if let Some(ref attr) = d.attribute {
                            info!(
                                "{}",
                                crate::executor::eval::mask_run_secrets(&format!(
                                    "Apply diagnostic error at {:?}: {} - {}",
                                    attribute_path_to_string_v5(attr),
                                    d.summary,
                                    d.detail
                                ))
                            );
                        } else {
                            info!(
                                "{}",
                                crate::executor::eval::mask_run_secrets(&format!(
                                    "Apply diagnostic error: {} - {}",
                                    d.summary, d.detail
                                ))
                            );
                        }
                    }
                }
                // The new state first: with errors it is what the provider did in part.
                let decoded = inner
                    .new_state
                    .map(|dv| dynamic_to_json_v5(&dv))
                    .transpose();
                let diagnostics = check_diagnostics_v5(&inner.diagnostics);
                let new_state = match decoded {
                    Ok(state) => self.normalize_state(type_name, state),
                    // The provider's own error first, if it reported one.
                    // Unknown what exists: no ApplyFailed (the journal row stays).
                    Err(e) => return Err(undecodable_state(diagnostics, e)),
                };
                apply_outcome(
                    diagnostics,
                    null_state_fault(type_name, planned_state, new_state),
                    inner.private,
                )
            }
            ProtocolVersion::V6 => {
                let mut client = self.v6_client.as_ref().context("No v6 client")?.clone();
                let request = super::tfplugin6::apply_resource_change::Request {
                    type_name: type_name.to_string(),
                    prior_state: Some(json_to_dynamic_v6(prior_state.unwrap_or(&null_val))),
                    planned_state: Some(json_to_dynamic_v6(planned_state.unwrap_or(&null_val))),
                    config: Some(json_to_dynamic_v6(config)),
                    planned_private: planned_private.to_vec(),
                    provider_meta: Some(json_to_dynamic_v6(&provider_meta_val)),
                    planned_identity: None,
                };
                let response =
                    tokio::time::timeout(timeout_dur, client.apply_resource_change(request))
                        .await
                        .map_err(|_| apply_timed_out(type_name, timeout_dur))?
                        .map_err(|e| {
                            anyhow::anyhow!(
                                "ApplyResourceChange RPC failed for {}: {}",
                                type_name,
                                e
                            )
                        })?;
                let mut inner = response.into_inner();
                if crate::executor::test_fault("apply-diagnostic", type_name) {
                    inner.diagnostics.push(super::tfplugin6::Diagnostic {
                        severity: super::tfplugin6::diagnostic::Severity::Error as i32,
                        summary: "injected apply error".into(),
                        ..Default::default()
                    });
                }
                // The new state first: with errors it is what the provider did in part.
                let decoded = inner
                    .new_state
                    .map(|dv| dynamic_to_json_v6(&dv))
                    .transpose();
                let diagnostics = check_diagnostics_v6(&inner.diagnostics);
                let new_state = match decoded {
                    Ok(state) => self.normalize_state(type_name, state),
                    // The provider's own error first, if it reported one.
                    // Unknown what exists: no ApplyFailed (the journal row stays).
                    Err(e) => return Err(undecodable_state(diagnostics, e)),
                };
                apply_outcome(
                    diagnostics,
                    null_state_fault(type_name, planned_state, new_state),
                    inner.private,
                )
            }
        }
    }

    /// Read the current state of a resource from the provider.
    pub async fn read_resource(
        &self,
        type_name: &str,
        current_state: &serde_json::Value,
        private: &[u8],
    ) -> Result<ReadResult> {
        let timeout_dur = std::time::Duration::from_secs(30);
        let provider_meta_val = self.build_provider_meta();

        match self.protocol_version {
            ProtocolVersion::V5 => {
                let mut client = self.v5_client.as_ref().context("No v5 client")?.clone();
                let request = super::tfplugin5::read_resource::Request {
                    type_name: type_name.to_string(),
                    current_state: Some(json_to_dynamic_v5(current_state)),
                    private: private.to_vec(),
                    provider_meta: Some(json_to_dynamic_v5(&provider_meta_val)),
                    client_capabilities: None,
                    current_identity: None,
                };
                let response = tokio::time::timeout(timeout_dur, client.read_resource(request))
                    .await
                    .map_err(|_| {
                        anyhow::anyhow!("ReadResource RPC timed out after 30s for {}", type_name)
                    })?
                    .map_err(|e| {
                        anyhow::anyhow!("ReadResource RPC failed for {}: {}", type_name, e)
                    })?;
                let inner = response.into_inner();
                check_diagnostics_v5(&inner.diagnostics)?;
                let new_state = inner
                    .new_state
                    .map(|dv| dynamic_to_json_v5(&dv))
                    .transpose()?;
                Ok(ReadResult {
                    new_state: self.normalize_state(type_name, new_state.filter(|v| !v.is_null())),
                    private: inner.private,
                })
            }
            ProtocolVersion::V6 => {
                let mut client = self.v6_client.as_ref().context("No v6 client")?.clone();
                let request = super::tfplugin6::read_resource::Request {
                    type_name: type_name.to_string(),
                    current_state: Some(json_to_dynamic_v6(current_state)),
                    private: private.to_vec(),
                    provider_meta: Some(json_to_dynamic_v6(&provider_meta_val)),
                    client_capabilities: None,
                    current_identity: None,
                };
                let response = tokio::time::timeout(timeout_dur, client.read_resource(request))
                    .await
                    .map_err(|_| {
                        anyhow::anyhow!("ReadResource RPC timed out after 30s for {}", type_name)
                    })?
                    .map_err(|e| {
                        anyhow::anyhow!("ReadResource RPC failed for {}: {}", type_name, e)
                    })?;
                let inner = response.into_inner();
                check_diagnostics_v6(&inner.diagnostics)?;
                let new_state = inner
                    .new_state
                    .map(|dv| dynamic_to_json_v6(&dv))
                    .transpose()?;
                Ok(ReadResult {
                    new_state: self.normalize_state(type_name, new_state.filter(|v| !v.is_null())),
                    private: inner.private,
                })
            }
        }
    }

    /// Upgrade a stored state (JSON, written with schema `version`) to the provider's
    /// current schema for `type_name` (UpgradeResourceState).
    pub async fn upgrade_resource_state(
        &self,
        type_name: &str,
        version: i64,
        raw_json: &[u8],
    ) -> Result<serde_json::Value> {
        let timeout_dur = std::time::Duration::from_secs(30);
        let timed_out = || {
            anyhow::anyhow!(
                "UpgradeResourceState RPC timed out after 30s for {}",
                type_name
            )
        };
        let failed =
            |e| anyhow::anyhow!("UpgradeResourceState RPC failed for {}: {}", type_name, e);
        let upgraded = match self.protocol_version {
            ProtocolVersion::V5 => {
                let mut client = self.v5_client.as_ref().context("No v5 client")?.clone();
                let request = super::tfplugin5::upgrade_resource_state::Request {
                    type_name: type_name.to_string(),
                    version,
                    raw_state: Some(super::tfplugin5::RawState {
                        json: raw_json.to_vec(),
                        flatmap: Default::default(),
                    }),
                };
                let inner =
                    tokio::time::timeout(timeout_dur, client.upgrade_resource_state(request))
                        .await
                        .map_err(|_| timed_out())?
                        .map_err(failed)?
                        .into_inner();
                check_diagnostics_v5(&inner.diagnostics)?;
                inner
                    .upgraded_state
                    .map(|dv| dynamic_to_json_v5(&dv))
                    .transpose()?
            }
            ProtocolVersion::V6 => {
                let mut client = self.v6_client.as_ref().context("No v6 client")?.clone();
                let request = super::tfplugin6::upgrade_resource_state::Request {
                    type_name: type_name.to_string(),
                    version,
                    raw_state: Some(super::tfplugin6::RawState {
                        json: raw_json.to_vec(),
                        flatmap: Default::default(),
                    }),
                };
                let inner =
                    tokio::time::timeout(timeout_dur, client.upgrade_resource_state(request))
                        .await
                        .map_err(|_| timed_out())?
                        .map_err(failed)?
                        .into_inner();
                check_diagnostics_v6(&inner.diagnostics)?;
                inner
                    .upgraded_state
                    .map(|dv| dynamic_to_json_v6(&dv))
                    .transpose()?
            }
        };
        let upgraded = upgraded
            .filter(|v| !v.is_null())
            .with_context(|| format!("UpgradeResourceState returned no state for {}", type_name))?;
        Ok(self
            .normalize_state(type_name, Some(upgraded))
            .unwrap_or_default())
    }

    /// Read a data source.
    pub async fn read_data_source(
        &self,
        type_name: &str,
        config: &serde_json::Value,
    ) -> Result<serde_json::Value> {
        let provider_meta_val = self.build_provider_meta();
        match self.protocol_version {
            ProtocolVersion::V5 => {
                let mut client = self.v5_client.as_ref().context("No v5 client")?.clone();
                let request = super::tfplugin5::read_data_source::Request {
                    type_name: type_name.to_string(),
                    config: Some(json_to_dynamic_v5(config)),
                    provider_meta: Some(json_to_dynamic_v5(&provider_meta_val)),
                    client_capabilities: None,
                };
                let response = client.read_data_source(request).await.map_err(|e| {
                    anyhow::anyhow!("ReadDataSource RPC failed for {}: {}", type_name, e)
                })?;
                let inner = response.into_inner();
                check_diagnostics_v5(&inner.diagnostics)?;
                inner
                    .state
                    .map(|dv| dynamic_to_json_v5(&dv))
                    .transpose()?
                    .ok_or_else(|| anyhow::anyhow!("Data source returned no state"))
            }
            ProtocolVersion::V6 => {
                let mut client = self.v6_client.as_ref().context("No v6 client")?.clone();
                let request = super::tfplugin6::read_data_source::Request {
                    type_name: type_name.to_string(),
                    config: Some(json_to_dynamic_v6(config)),
                    provider_meta: None,
                    client_capabilities: None,
                };
                let response = client.read_data_source(request).await.map_err(|e| {
                    anyhow::anyhow!("ReadDataSource RPC failed for {}: {}", type_name, e)
                })?;
                let inner = response.into_inner();
                check_diagnostics_v6(&inner.diagnostics)?;
                inner
                    .state
                    .map(|dv| dynamic_to_json_v6(&dv))
                    .transpose()?
                    .ok_or_else(|| anyhow::anyhow!("Data source returned no state"))
            }
        }
    }

    /// Import a resource by its ID.
    pub async fn import_resource(
        &self,
        type_name: &str,
        id: &str,
    ) -> Result<Vec<ImportedResource>> {
        match self.protocol_version {
            ProtocolVersion::V5 => {
                let mut client = self.v5_client.as_ref().context("No v5 client")?.clone();
                let request = super::tfplugin5::import_resource_state::Request {
                    type_name: type_name.to_string(),
                    id: id.to_string(),
                    client_capabilities: None,
                    identity: None,
                };
                let response = client.import_resource_state(request).await.map_err(|e| {
                    anyhow::anyhow!("ImportResourceState RPC failed for {}: {}", type_name, e)
                })?;
                let inner = response.into_inner();
                check_diagnostics_v5(&inner.diagnostics)?;
                let mut results = Vec::new();
                for imported in inner.imported_resources {
                    let state = imported
                        .state
                        .map(|dv| dynamic_to_json_v5(&dv))
                        .transpose()?;
                    let state = self.normalize_state(&imported.type_name, state);
                    results.push(ImportedResource {
                        type_name: imported.type_name,
                        state: state.unwrap_or(serde_json::Value::Null),
                        private_data: imported.private,
                    });
                }
                Ok(results)
            }
            ProtocolVersion::V6 => {
                let mut client = self.v6_client.as_ref().context("No v6 client")?.clone();
                let request = super::tfplugin6::import_resource_state::Request {
                    type_name: type_name.to_string(),
                    id: id.to_string(),
                    client_capabilities: None,
                    identity: None,
                };
                let response = client.import_resource_state(request).await.map_err(|e| {
                    anyhow::anyhow!("ImportResourceState RPC failed for {}: {}", type_name, e)
                })?;
                let inner = response.into_inner();
                check_diagnostics_v6(&inner.diagnostics)?;
                let mut results = Vec::new();
                for imported in inner.imported_resources {
                    let state = imported
                        .state
                        .map(|dv| dynamic_to_json_v6(&dv))
                        .transpose()?;
                    let state = self.normalize_state(&imported.type_name, state);
                    results.push(ImportedResource {
                        type_name: imported.type_name,
                        state: state.unwrap_or(serde_json::Value::Null),
                        private_data: imported.private,
                    });
                }
                Ok(results)
            }
        }
    }

    /// Validate a resource configuration.
    pub async fn validate_resource_config(
        &self,
        type_name: &str,
        config: &serde_json::Value,
    ) -> Result<()> {
        match self.protocol_version {
            ProtocolVersion::V5 => {
                let mut client = self.v5_client.as_ref().context("No v5 client")?.clone();
                let request = super::tfplugin5::validate_resource_type_config::Request {
                    type_name: type_name.to_string(),
                    config: Some(json_to_dynamic_v5(config)),
                    client_capabilities: None,
                };
                let response = client
                    .validate_resource_type_config(request)
                    .await
                    .map_err(|e| {
                        anyhow::anyhow!(
                            "ValidateResourceTypeConfig RPC failed for {}: {}",
                            type_name,
                            e
                        )
                    })?;
                check_diagnostics_v5(&response.into_inner().diagnostics)?;
            }
            ProtocolVersion::V6 => {
                let mut client = self.v6_client.as_ref().context("No v6 client")?.clone();
                let request = super::tfplugin6::validate_resource_config::Request {
                    type_name: type_name.to_string(),
                    config: Some(json_to_dynamic_v6(config)),
                    client_capabilities: None,
                };
                let response = client
                    .validate_resource_config(request)
                    .await
                    .map_err(|e| {
                        anyhow::anyhow!(
                            "ValidateResourceConfig RPC failed for {}: {}",
                            type_name,
                            e
                        )
                    })?;
                check_diagnostics_v6(&response.into_inner().diagnostics)?;
            }
        }
        Ok(())
    }

    /// Gracefully stop the provider.
    pub async fn stop(&mut self) -> Result<()> {
        if let Some(pid) = self.pid.take() {
            lock_live_pids().retain(|p| *p != pid);
        }
        self.on_interrupt.abort();
        let (v5, v6) = (self.v5_client.clone(), self.v6_client.clone());
        let graceful = async move {
            // Debug builds: a provider that never answers Stop.
            if crate::executor::test_fault("stop-hang", "any") {
                std::future::pending::<()>().await;
            }
            send_stop(v5, v6).await;
        };
        // A wedged provider must not hang exit: it is killed below either way.
        if tokio::time::timeout(STOP_TIMEOUT, graceful).await.is_err() {
            warn!(
                "Provider did not answer Stop within {}s; killing it",
                STOP_TIMEOUT.as_secs()
            );
        }
        // The watchdog first: once the provider is reaped its pid may be reused.
        if let Some(mut watchdog) = self.watchdog.take() {
            let _ = watchdog.kill().await;
        }
        // Its whole group (what it started too), then reap it.
        #[cfg(unix)]
        if let Some(pid) = self.child.id() {
            // SAFETY: kill(2) on the group our unreaped child leads.
            unsafe { libc::kill(-(pid as libc::pid_t), libc::SIGKILL) };
        }
        let _ = self.child.kill().await;
        Ok(())
    }

    /// Normalize a managed resource object returned by the provider (null list/set/map
    /// blocks become empty), so stored, planned and refreshed states compare equal.
    fn normalize_state(
        &self,
        type_name: &str,
        state: Option<serde_json::Value>,
    ) -> Option<serde_json::Value> {
        let schema = self.get_resource_schema(type_name);
        match (state, schema.as_ref().and_then(|s| s.get("block"))) {
            (Some(v), Some(b)) => Some(crate::executor::objchange::normalize_blocks(b, v)),
            (state, _) => state,
        }
    }

    /// Get the schema for a specific resource type.
    pub fn get_resource_schema(
        &self,
        type_name: &str,
    ) -> Option<std::sync::Arc<serde_json::Value>> {
        self.schema.as_ref()?.resource(type_name)
    }

    /// Get the schema for a specific data source type.
    pub fn get_data_source_schema(
        &self,
        type_name: &str,
    ) -> Option<std::sync::Arc<serde_json::Value>> {
        self.schema.as_ref()?.data_source(type_name)
    }

    /// The provider_meta value sent with resource RPCs: a null of the meta schema's type, as
    /// Terraform sends when the configuration has no `provider_meta` block. An object of null
    /// attributes is not the same value: the Google provider refuses it at apply.
    fn build_provider_meta(&self) -> serde_json::Value {
        serde_json::Value::Null
    }
}

// ─── Result Types ────────────────────────────────────────────────────────────

#[derive(Debug)]
pub struct PlanResult {
    pub planned_state: Option<serde_json::Value>,
    pub requires_replace: Vec<String>,
    pub planned_private: Vec<u8>,
}

#[derive(Debug)]
pub struct ReadResult {
    /// `None` when the object no longer exists (the provider returned null).
    pub new_state: Option<serde_json::Value>,
    pub private: Vec<u8>,
}

#[derive(Debug)]
pub struct ApplyResult {
    pub new_state: Option<serde_json::Value>,
    pub private_data: Vec<u8>,
}

/// ApplyResourceChange answered with errors. `new_state` is the object as the provider left
/// it (`None`: there is none, e.g. a create that made nothing); a create's partial object must
/// be saved, tainted, as OpenTofu does.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct ApplyFailed {
    pub message: String,
    pub new_state: Option<serde_json::Value>,
    pub private_data: Vec<u8>,
}

/// A new state that could not be decoded, with the provider's own errors first if any.
fn undecodable_state(diagnostics: Result<()>, e: anyhow::Error) -> anyhow::Error {
    match diagnostics {
        Ok(()) => e,
        Err(d) => anyhow::anyhow!("{d:#}\n(and its new state could not be decoded: {e:#})"),
    }
}

/// An ApplyResourceChange response as a result: its state, or [`ApplyFailed`] carrying it.
pub fn apply_outcome(
    diagnostics: Result<()>,
    new_state: Option<serde_json::Value>,
    private_data: Vec<u8>,
) -> Result<ApplyResult> {
    match diagnostics {
        // A null object (msgpack nil) is no object: a delete's answer, or a provider bug.
        Ok(()) => Ok(ApplyResult {
            new_state: new_state.filter(|s| !s.is_null()),
            private_data,
        }),
        Err(e) => Err(ApplyFailed {
            message: format!("{e:#}"),
            new_state: new_state.filter(|s| !s.is_null()),
            private_data,
        }
        .into()),
    }
}

#[derive(Debug)]
pub struct ImportedResource {
    pub type_name: String,
    pub state: serde_json::Value,
    pub private_data: Vec<u8>,
}

// ─── Handshake ───────────────────────────────────────────────────────────────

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

// ─── Msgpack/cty Helpers ─────────────────────────────────────────────────────

/// Convert rmpv::Value to serde_json::Value, handling cty extension types.
/// cty uses msgpack extension type 0 for "unknown" values (computed at apply time).
fn rmpv_to_json(val: rmpv::Value) -> serde_json::Value {
    match val {
        rmpv::Value::Nil => serde_json::Value::Null,
        rmpv::Value::Boolean(b) => serde_json::Value::Bool(b),
        rmpv::Value::Integer(i) => {
            if let Some(n) = i.as_i64() {
                serde_json::Value::Number(n.into())
            } else if let Some(n) = i.as_u64() {
                serde_json::Value::Number(n.into())
            } else {
                serde_json::Value::Null
            }
        }
        rmpv::Value::F32(f) => serde_json::Number::from_f64(f as f64)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        rmpv::Value::F64(f) => serde_json::Number::from_f64(f)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        rmpv::Value::String(s) => {
            serde_json::Value::String(s.into_str().unwrap_or_default().to_string())
        }
        rmpv::Value::Binary(b) => serde_json::Value::String(base64_encode(&b)),
        rmpv::Value::Array(arr) => {
            serde_json::Value::Array(arr.into_iter().map(rmpv_to_json).collect())
        }
        rmpv::Value::Map(entries) => {
            let mut map = serde_json::Map::new();
            for (k, v) in entries {
                let key = match k {
                    rmpv::Value::String(s) => s.into_str().unwrap_or_default().to_string(),
                    other => format!("{}", other),
                };
                map.insert(key, rmpv_to_json(v));
            }
            serde_json::Value::Object(map)
        }
        // cty uses ext 0 for unknown and ext 12 for refined unknown; cty defines no others.
        rmpv::Value::Ext(_type_id, _data) => crate::executor::unknown::unknown(),
    }
}

/// Encode JSON as msgpack for the provider, mapping the unknown sentinel to the cty
/// unknown extension (fixext1, type 0, data [0]).
fn json_to_msgpack(value: &serde_json::Value) -> Result<Vec<u8>> {
    if !crate::executor::unknown::contains_unknown(value) {
        return rmp_serde::to_vec_named(value).context("Failed to encode value as msgpack");
    }
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &json_to_rmpv(value))
        .context("Failed to encode value as msgpack")?;
    Ok(buf)
}

fn json_to_rmpv(value: &serde_json::Value) -> rmpv::Value {
    match value {
        serde_json::Value::Null => rmpv::Value::Nil,
        serde_json::Value::Bool(b) => rmpv::Value::Boolean(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                rmpv::Value::from(i)
            } else if let Some(u) = n.as_u64() {
                rmpv::Value::from(u)
            } else {
                rmpv::Value::F64(n.as_f64().unwrap_or(0.0))
            }
        }
        v if crate::executor::unknown::is_unknown(v) => rmpv::Value::Ext(0, vec![0]),
        serde_json::Value::String(s) => rmpv::Value::from(s.as_str()),
        serde_json::Value::Array(items) => {
            rmpv::Value::Array(items.iter().map(json_to_rmpv).collect())
        }
        serde_json::Value::Object(map) => rmpv::Value::Map(
            map.iter()
                .map(|(k, v)| (rmpv::Value::from(k.as_str()), json_to_rmpv(v)))
                .collect(),
        ),
    }
}

/// Round-trip helpers exposed for tests of the unknown-value codec.
pub fn encode_json_msgpack(value: &serde_json::Value) -> Result<Vec<u8>> {
    json_to_msgpack(value)
}

pub fn decode_msgpack_json(bytes: &[u8]) -> Result<serde_json::Value> {
    let raw: rmpv::Value =
        rmpv::decode::read_value(&mut &bytes[..]).context("Failed to decode msgpack")?;
    Ok(rmpv_to_json(raw))
}

/// Simple base64 encoding for binary msgpack values.
fn base64_encode(data: &[u8]) -> String {
    use std::fmt::Write;
    let mut s = String::with_capacity(data.len() * 4 / 3 + 4);
    const CHARS: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    for chunk in data.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        let _ = write!(s, "{}", CHARS[(n >> 18 & 63) as usize] as char);
        let _ = write!(s, "{}", CHARS[(n >> 12 & 63) as usize] as char);
        if chunk.len() > 1 {
            let _ = write!(s, "{}", CHARS[(n >> 6 & 63) as usize] as char);
        } else {
            s.push('=');
        }
        if chunk.len() > 2 {
            let _ = write!(s, "{}", CHARS[(n & 63) as usize] as char);
        } else {
            s.push('=');
        }
    }
    s
}

// ─── v5 Helpers ──────────────────────────────────────────────────────────────

fn json_to_dynamic_v5(value: &serde_json::Value) -> super::tfplugin5::DynamicValue {
    super::tfplugin5::DynamicValue {
        msgpack: json_to_msgpack(value).unwrap_or_default(),
        json: vec![],
    }
}

fn dynamic_to_json_v5(dv: &super::tfplugin5::DynamicValue) -> Result<serde_json::Value> {
    if !dv.msgpack.is_empty() {
        // Use rmpv to handle cty extension types (e.g., unknown values = ext type 0)
        let raw: rmpv::Value =
            rmpv::decode::read_value(&mut &dv.msgpack[..]).context("Failed to decode msgpack")?;
        Ok(rmpv_to_json(raw))
    } else if !dv.json.is_empty() {
        Ok(serde_json::from_slice(&dv.json)?)
    } else {
        Ok(serde_json::Value::Null)
    }
}

/// A path as `attr["key"][0]["nested"]`, the form `executor::marks::path_steps` reads.
fn attribute_path_to_string_v5(path: &super::tfplugin5::AttributePath) -> String {
    path.steps
        .iter()
        .enumerate()
        .map(|(i, step)| {
            use super::tfplugin5::attribute_path::step::Selector;
            match &step.selector {
                Some(Selector::AttributeName(name)) if i == 0 => name.clone(),
                Some(Selector::AttributeName(key) | Selector::ElementKeyString(key)) => {
                    format!("[{}]", serde_json::Value::from(key.as_str()))
                }
                Some(Selector::ElementKeyInt(idx)) => format!("[{}]", idx),
                None => "[?]".to_string(),
            }
        })
        .collect()
}

fn check_diagnostics_v5(diagnostics: &[super::tfplugin5::Diagnostic]) -> Result<()> {
    let errors: Vec<String> = diagnostics
        .iter()
        .filter(|d| d.severity == super::tfplugin5::diagnostic::Severity::Error as i32)
        .map(|d| {
            crate::executor::eval::mask_run_secrets(&if d.detail.is_empty() {
                d.summary.clone()
            } else {
                format!("{}: {}", d.summary, d.detail)
            })
        })
        .collect();

    if errors.is_empty() {
        for d in diagnostics {
            if d.severity == super::tfplugin5::diagnostic::Severity::Warning as i32 {
                warn!(
                    "Provider warning: {}",
                    crate::executor::eval::mask_run_secrets(&d.summary)
                );
            }
        }
        Ok(())
    } else {
        bail!("Provider errors:\n{}", errors.join("\n"))
    }
}

// ─── v6 Helpers ──────────────────────────────────────────────────────────────

fn json_to_dynamic_v6(value: &serde_json::Value) -> super::tfplugin6::DynamicValue {
    super::tfplugin6::DynamicValue {
        msgpack: json_to_msgpack(value).unwrap_or_default(),
        json: vec![],
    }
}

fn dynamic_to_json_v6(dv: &super::tfplugin6::DynamicValue) -> Result<serde_json::Value> {
    if !dv.msgpack.is_empty() {
        let raw: rmpv::Value =
            rmpv::decode::read_value(&mut &dv.msgpack[..]).context("Failed to decode msgpack")?;
        Ok(rmpv_to_json(raw))
    } else if !dv.json.is_empty() {
        Ok(serde_json::from_slice(&dv.json)?)
    } else {
        Ok(serde_json::Value::Null)
    }
}

/// A path as `attr["key"][0]["nested"]`, the form `executor::marks::path_steps` reads.
fn attribute_path_to_string_v6(path: &super::tfplugin6::AttributePath) -> String {
    path.steps
        .iter()
        .enumerate()
        .map(|(i, step)| {
            use super::tfplugin6::attribute_path::step::Selector;
            match &step.selector {
                Some(Selector::AttributeName(name)) if i == 0 => name.clone(),
                Some(Selector::AttributeName(key) | Selector::ElementKeyString(key)) => {
                    format!("[{}]", serde_json::Value::from(key.as_str()))
                }
                Some(Selector::ElementKeyInt(idx)) => format!("[{}]", idx),
                None => "[?]".to_string(),
            }
        })
        .collect()
}

fn check_diagnostics_v6(diagnostics: &[super::tfplugin6::Diagnostic]) -> Result<()> {
    let errors: Vec<String> = diagnostics
        .iter()
        .filter(|d| d.severity == super::tfplugin6::diagnostic::Severity::Error as i32)
        .map(|d| {
            crate::executor::eval::mask_run_secrets(&if d.detail.is_empty() {
                d.summary.clone()
            } else {
                format!("{}: {}", d.summary, d.detail)
            })
        })
        .collect();

    if errors.is_empty() {
        for d in diagnostics {
            if d.severity == super::tfplugin6::diagnostic::Severity::Warning as i32 {
                warn!(
                    "Provider warning: {}",
                    crate::executor::eval::mask_run_secrets(&d.summary)
                );
            }
        }
        Ok(())
    } else {
        bail!("Provider errors:\n{}", errors.join("\n"))
    }
}

// ─── Schema-to-JSON Conversions ──────────────────────────────────────────────

fn schema_to_json_v5(schema: &super::tfplugin5::Schema) -> serde_json::Value {
    serde_json::json!({
        "version": schema.version,
        "block": schema.block.as_ref().map(block_to_json_v5),
    })
}

fn block_to_json_v5(block: &super::tfplugin5::schema::Block) -> serde_json::Value {
    serde_json::json!({
        "version": block.version,
        "attributes": block.attributes.iter().map(|a| {
            // Parse cty type from bytes (JSON-encoded)
            let cty_type = if !a.r#type.is_empty() {
                serde_json::from_slice::<serde_json::Value>(&a.r#type).ok()
            } else {
                None
            };
            serde_json::json!({
                "name": a.name,
                "type": cty_type,
                "required": a.required,
                "optional": a.optional,
                "computed": a.computed,
                "sensitive": a.sensitive,
                "description": a.description,
            })
        }).collect::<Vec<_>>(),
        "block_types": block.block_types.iter().map(|bt| {
            serde_json::json!({
                "type_name": bt.type_name,
                "nesting": bt.nesting,
                "min_items": bt.min_items,
                "max_items": bt.max_items,
                "block": bt.block.as_ref().map(block_to_json_v5),
            })
        }).collect::<Vec<_>>(),
    })
}

fn schema_to_json_v6(schema: &super::tfplugin6::Schema) -> serde_json::Value {
    serde_json::json!({
        "version": schema.version,
        "block": schema.block.as_ref().map(block_to_json_v6),
    })
}

/// A protocol 6 attribute. A nested attribute (`nested_type`) has no cty type of its own:
/// it gets `nested_type` (`{"nesting", "attributes"}`) and the type it implies, so padding,
/// coercion and msgpack encoding treat it like any object-typed attribute.
fn attribute_to_json_v6(a: &super::tfplugin6::schema::Attribute) -> serde_json::Value {
    let nested_type = a.nested_type.as_ref().map(|o| {
        serde_json::json!({
            "nesting": o.nesting,
            "attributes": o.attributes.iter().map(attribute_to_json_v6).collect::<Vec<_>>(),
        })
    });
    let cty_type = match nested_type {
        Some(ref nt) => Some(nested_cty_type(nt)),
        None if !a.r#type.is_empty() => serde_json::from_slice::<serde_json::Value>(&a.r#type).ok(),
        None => None,
    };
    serde_json::json!({
        "name": a.name,
        "type": cty_type,
        "nested_type": nested_type,
        "required": a.required,
        "optional": a.optional,
        "computed": a.computed,
        "sensitive": a.sensitive,
        "description": a.description,
    })
}

/// The cty type of a nested attribute: an object of its attributes; for LIST, SET and MAP
/// nesting a list, set or map of that object.
pub fn nested_cty_type(nested_type: &serde_json::Value) -> serde_json::Value {
    let attrs: serde_json::Map<String, serde_json::Value> = nested_type
        .get("attributes")
        .and_then(|a| a.as_array())
        .into_iter()
        .flatten()
        .filter_map(|a| {
            let name = a.get("name")?.as_str()?;
            Some((name.to_string(), a.get("type").cloned().unwrap_or_default()))
        })
        .collect();
    let object = serde_json::json!(["object", attrs]);
    match nested_type.get("nesting").and_then(|n| n.as_i64()) {
        Some(2) => serde_json::json!(["list", object]),
        Some(3) => serde_json::json!(["set", object]),
        Some(4) => serde_json::json!(["map", object]),
        _ => object,
    }
}

fn block_to_json_v6(block: &super::tfplugin6::schema::Block) -> serde_json::Value {
    serde_json::json!({
        "version": block.version,
        "attributes": block.attributes.iter().map(attribute_to_json_v6).collect::<Vec<_>>(),
        "block_types": block.block_types.iter().map(|bt| {
            serde_json::json!({
                "type_name": bt.type_name,
                "nesting": bt.nesting,
                "min_items": bt.min_items,
                "max_items": bt.max_items,
                "block": bt.block.as_ref().map(block_to_json_v6),
            })
        }).collect::<Vec<_>>(),
    })
}

#[cfg(test)]
mod tests {
    use super::super::tfplugin5::{attribute_path::step::Selector, attribute_path::Step};

    #[test]
    fn attribute_paths_read_back_as_mark_paths() {
        let path = super::super::tfplugin5::AttributePath {
            steps: [
                Selector::AttributeName("rule".into()),
                Selector::ElementKeyInt(0),
                Selector::AttributeName("ports".into()),
                Selector::ElementKeyString("a\"]b".into()),
            ]
            .into_iter()
            .map(|s| Step { selector: Some(s) })
            .collect(),
        };
        let s = super::attribute_path_to_string_v5(&path);
        assert_eq!(s, r#"rule[0]["ports"]["a\"]b"]"#);
        let (top, steps) = crate::executor::marks::path_steps(&s);
        assert_eq!(top, "rule");
        assert_eq!(
            serde_json::Value::from(steps.unwrap()),
            serde_json::json!([0, "ports", "a\"]b"])
        );
    }
}
