use std::path::Path;

use anyhow::{bail, Context, Result};
use tokio::process::Child;
use tonic::transport::Channel;
use tracing::{debug, error, info, warn};

use super::tfplugin5::provider_client::ProviderClient as V5Client;
use super::tfplugin6::provider_client::ProviderClient as V6Client;
use super::ProtocolVersion;
use crate::cty::Type;
use crate::executor::engine::ConfigSpec;

/// A connected provider instance wrapping the gRPC client.
pub struct ProviderConnection {
    pub protocol_version: ProtocolVersion,
    v5_client: Option<V5Client<Channel>>,
    v6_client: Option<V6Client<Channel>>,
    /// Behind locks: [`Self::stop`] takes `&self`, as RPCs in flight share the connection.
    child: tokio::sync::Mutex<Child>,
    pid: std::sync::Mutex<Option<u32>>,
    /// Kills the provider if oxid dies (see `transport::spawn_watchdog`).
    watchdog: tokio::sync::Mutex<Option<Child>>,
    /// Sends Stop on the first interrupt (see `state::lock::interrupted`).
    on_interrupt: tokio::task::JoinHandle<()>,
    schema: Option<std::sync::Arc<ProviderSchema>>,
}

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

/// Debug builds: the fault `echo-config:<type>` (`echo-config:provider` for Configure) makes the
/// provider answer with an error whose detail is the configuration sent (`bytes`, of type `ty`),
/// as a provider that echoes its configuration does: what masks real echoes must mask it.
fn echo_fault(target: &str, bytes: &[u8], ty: &Type) -> Option<String> {
    if !crate::executor::test_fault("echo-config", target) {
        return None;
    }
    let sent = decode_msgpack_json(bytes, ty).unwrap_or_default();
    Some(format!("the configuration sent: {sent}"))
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

impl Drop for ProviderConnection {
    fn drop(&mut self) {
        self.on_interrupt.abort();
        if let Some(pid) = *self.pid.get_mut().unwrap_or_else(|p| p.into_inner()) {
            super::transport::untrack_child(pid);
        }
    }
}

/// What OpenEphemeralResource answered (see [`ProviderConnection::open_ephemeral`]).
pub struct OpenedEphemeral {
    pub result: serde_json::Value,
    pub private: Option<Vec<u8>>,
    pub renew_at: Option<std::time::SystemTime>,
}

/// How long an ephemeral resource RPC may take: a provider that never answers must not hang
/// the run, or its exit, which closes what is open.
const EPHEMERAL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);

/// The ephemeral resource RPC `$rpc` for either protocol: `$request` built with `pb` standing
/// for the protocol's module, its response `r` checked for error diagnostics, then `$done`.
macro_rules! ephemeral_rpc {
    ($self:ident, $rpc:ident, |$pb:ident| $request:expr, |$r:ident| $done:expr) => {{
        let what = stringify!($rpc);
        let failed =
            |e: tonic::Status| rpc_failed(&e, format!("{what} RPC failed: {}", e.message()));
        let late = |_| anyhow::anyhow!("{what}: the provider did not answer in time");
        match $self.protocol_version {
            ProtocolVersion::V5 => {
                use super::tfplugin5 as $pb;
                let mut client = $self.v5_client.as_ref().context("No v5 client")?.clone();
                let call = client.$rpc($request);
                let $r = (tokio::time::timeout(EPHEMERAL_TIMEOUT, call).await)
                    .map_err(late)?
                    .map_err(failed)?
                    .into_inner();
                check_diagnostics_v5(&$r.diagnostics)?;
                $done
            }
            ProtocolVersion::V6 => {
                use super::tfplugin6 as $pb;
                let mut client = $self.v6_client.as_ref().context("No v6 client")?.clone();
                let call = client.$rpc($request);
                let $r = (tokio::time::timeout(EPHEMERAL_TIMEOUT, call).await)
                    .map_err(late)?
                    .map_err(failed)?
                    .into_inner();
                check_diagnostics_v6(&$r.diagnostics)?;
                $done
            }
        }
    }};
}

type SchemaMemo =
    std::sync::Mutex<std::collections::HashMap<String, std::sync::Arc<serde_json::Value>>>;

/// A provider's GetProviderSchema response. Per-type JSON schemas are converted on first
/// use: converting all of them (~2,300 types for AWS) up front costs about a second per run.
pub struct ProviderSchema {
    raw: RawSchema,
    /// Provider config schema plus the resource and data source type names.
    summary: serde_json::Value,
    resources: SchemaMemo,
    data_sources: SchemaMemo,
    ephemerals: SchemaMemo,
    /// Implied cty types, by `resource.<type>`, `data.<type>`, `ephemeral.<type>` and `provider`.
    types: std::sync::Mutex<std::collections::HashMap<String, Type>>,
    /// Configuration decoding specs, by `resource.<type>` and `data.<type>`.
    specs: std::sync::Mutex<std::collections::HashMap<String, Option<std::sync::Arc<ConfigSpec>>>>,
}

enum RawSchema {
    V5(super::tfplugin5::get_provider_schema::Response),
    V6(super::tfplugin6::get_provider_schema::Response),
}

impl ProviderSchema {
    fn new(raw: RawSchema) -> Result<Self> {
        let summary = match &raw {
            RawSchema::V5(r) => {
                check_diagnostics_v5(&r.diagnostics)?;
                serde_json::json!({
                    "provider": r.provider.as_ref().map(schema_to_json_v5),
                    "resource_types": r.resource_schemas.keys().collect::<Vec<_>>(),
                    "data_source_types": r.data_source_schemas.keys().collect::<Vec<_>>(),
                })
            }
            RawSchema::V6(r) => {
                check_diagnostics_v6(&r.diagnostics)?;
                serde_json::json!({
                    "provider": r.provider.as_ref().map(schema_to_json_v6),
                    "resource_types": r.resource_schemas.keys().collect::<Vec<_>>(),
                    "data_source_types": r.data_source_schemas.keys().collect::<Vec<_>>(),
                })
            }
        };
        Ok(Self {
            raw,
            summary,
            resources: Default::default(),
            data_sources: Default::default(),
            ephemerals: Default::default(),
            types: Default::default(),
            specs: Default::default(),
        })
    }

    /// The schema of an in-process provider (the built-in `terraform` provider), as its
    /// GetProviderSchema would answer.
    pub fn from_v5(response: super::tfplugin5::get_provider_schema::Response) -> Result<Self> {
        Self::new(RawSchema::V5(response))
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

    /// The schema of the ephemeral resource type `type_name` (`ephemeral_resource_schemas`).
    pub fn ephemeral(&self, type_name: &str) -> Option<std::sync::Arc<serde_json::Value>> {
        memo(&self.ephemerals, type_name, || match &self.raw {
            RawSchema::V5(r) => {
                (r.ephemeral_resource_schemas.get(type_name)).map(schema_to_json_v5)
            }
            RawSchema::V6(r) => {
                (r.ephemeral_resource_schemas.get(type_name)).map(schema_to_json_v6)
            }
        })
    }

    /// The type of an ephemeral resource's results, as [`ProviderSchema::resource_type`].
    pub fn ephemeral_type(&self, type_name: &str) -> Result<Type> {
        self.implied(format!("ephemeral.{type_name}"), || {
            self.ephemeral(type_name)
        })?
        .with_context(|| format!("the provider has no ephemeral resource type {type_name}"))
    }

    /// The signature of the function `name`, from the response's `functions`.
    pub fn function(&self, name: &str) -> Result<Option<FunctionSignature>> {
        match &self.raw {
            RawSchema::V5(r) => r.functions.get(name).map(signature_v5).transpose(),
            RawSchema::V6(r) => r.functions.get(name).map(signature_v6).transpose(),
        }
    }

    /// The type of a resource's objects: its block's implied type (OpenTofu's
    /// `Block.ImpliedType`), computed once per type.
    pub fn resource_type(&self, type_name: &str) -> Result<Type> {
        self.implied(format!("resource.{type_name}"), || self.resource(type_name))?
            .with_context(|| format!("the provider has no resource type {type_name}"))
    }

    /// The type of a data source's objects, as [`ProviderSchema::resource_type`].
    pub fn data_source_type(&self, type_name: &str) -> Result<Type> {
        self.implied(format!("data.{type_name}"), || self.data_source(type_name))?
            .with_context(|| format!("the provider has no data source {type_name}"))
    }

    /// The type of the provider's configuration; an empty object without a config schema.
    pub fn provider_type(&self) -> Result<Type> {
        let schema = || {
            let provider = self.summary.get("provider").filter(|p| !p.is_null());
            provider.cloned().map(std::sync::Arc::new)
        };
        Ok(self
            .implied("provider".into(), schema)?
            .unwrap_or_else(|| Type::object(Default::default())))
    }

    /// How a resource's (`data`: data source's) configuration is decoded, parsed once per
    /// type; `None` for a type the provider does not have or a schema without a block.
    pub fn config_spec(
        &self,
        type_name: &str,
        data: bool,
    ) -> Result<Option<std::sync::Arc<ConfigSpec>>> {
        let key = format!("{}.{type_name}", if data { "data" } else { "resource" });
        let lock = || {
            self.specs
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
        };
        if let Some(spec) = lock().get(&key) {
            return Ok(spec.clone());
        }
        let schema = match data {
            true => self.data_source(type_name),
            false => self.resource(type_name),
        };
        let spec = match schema {
            Some(s) => ConfigSpec::new(&s)?.map(std::sync::Arc::new),
            None => None,
        };
        Ok(lock().entry(key).or_insert(spec).clone())
    }

    fn implied(
        &self,
        key: String,
        schema: impl FnOnce() -> Option<std::sync::Arc<serde_json::Value>>,
    ) -> Result<Option<Type>> {
        let lock = || {
            self.types
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
        };
        if let Some(t) = lock().get(&key) {
            return Ok(Some(t.clone()));
        }
        let Some(schema) = schema() else {
            return Ok(None);
        };
        let ty = match schema.get("block").filter(|b| !b.is_null()) {
            Some(block) => Type::implied_by_block(block)
                .with_context(|| format!("invalid provider schema for {key}"))?,
            None => Type::object(Default::default()),
        };
        Ok(Some(lock().entry(key).or_insert(ty).clone()))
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

/// Masked with the run's secrets when shown (a provider logging request bodies at DEBUG), only
/// then: most lines are never shown.
impl std::fmt::Display for Escaped<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        use std::fmt::Write;
        for c in crate::executor::eval::mask_run_secrets(self.0).chars() {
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

/// How long oxid waits for a provider RPC other than ApplyResourceChange (which has
/// [`apply_deadline`]), GetProviderSchema, functions and ephemeral resources: long, as OpenTofu
/// sets no client deadline and a provider's SDK may back off for minutes on a throttled API;
/// only a provider that never answers is cut off. `OXID_PROVIDER_RPC_TIMEOUT` (`90s`, `1h`)
/// overrides it.
const RPC_DEFAULT_DEADLINE: std::time::Duration = std::time::Duration::from_secs(20 * 60);

fn rpc_deadline() -> Result<std::time::Duration> {
    match std::env::var("OXID_PROVIDER_RPC_TIMEOUT") {
        Ok(v) if !v.trim().is_empty() => crate::state::lock::parse_duration(v.trim())
            .ok()
            .filter(|d| !d.is_zero())
            .with_context(|| {
                format!(
                    "OXID_PROVIDER_RPC_TIMEOUT={v:?} is not a duration (for example 90s, 20m, 1h)"
                )
            }),
        _ => Ok(RPC_DEFAULT_DEADLINE),
    }
}

/// Read a provider's stderr to its end, logging each line (see the comments): a provider
/// whose pipe fills blocks. Public for the tests.
#[doc(hidden)]
pub async fn drain_stderr(stderr: impl tokio::io::AsyncRead + Unpin) {
    let mut reader = tokio::io::BufReader::new(stderr);
    let mut bytes = Vec::new();
    loop {
        bytes.clear();
        // A line past the cap is handled in pieces; bytes that are not UTF-8 are
        // replaced, never the end of the drain (the pipe would fill and block it).
        match super::transport::read_line_capped(&mut reader, &mut bytes).await {
            Ok(0) => break, // EOF
            Ok(_) => {
                let line = String::from_utf8_lossy(&bytes);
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
                    // A function logs its error, which the call reports (or
                    // `try` catches).
                    let function_error = parsed.as_ref().is_some_and(|p| {
                        p.get("tf_rpc").and_then(|m| m.as_str()) == Some("CallFunction")
                    });
                    let is_important = if quiet || function_error {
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
}

impl ProviderConnection {
    /// `call`, the RPC `rpc` for `target`, bounded by [`rpc_deadline`]. A provider that does
    /// not answer in time is sent Stop, and the error says which RPC and how long oxid waited.
    /// Debug builds: the fault `hang-rpc:<rpc>` makes the answer never arrive, and
    /// `slow-rpc:<rpc>` makes it arrive 35 seconds late (past the 30 s of 0.11.1).
    async fn bounded<T>(
        &self,
        rpc: &str,
        target: &str,
        call: impl std::future::Future<Output = T>,
    ) -> Result<T> {
        let deadline = rpc_deadline()?;
        let started = std::time::Instant::now();
        let call = async {
            let answer = call.await;
            if crate::executor::test_fault("hang-rpc", rpc) {
                std::future::pending::<()>().await;
            }
            if crate::executor::test_fault("slow-rpc", rpc) {
                tokio::time::sleep(std::time::Duration::from_secs(35)).await;
            }
            answer
        };
        match tokio::time::timeout(deadline, call).await {
            Ok(answer) => Ok(answer),
            Err(_) => {
                let (v5, v6) = (self.v5_client.clone(), self.v6_client.clone());
                tokio::spawn(async move {
                    let _ = tokio::time::timeout(STOP_TIMEOUT, send_stop(v5, v6)).await;
                });
                Err(RpcError {
                    code: tonic::Code::DeadlineExceeded,
                    text: format!(
                        "{rpc} for {target}: the provider did not answer within {}s, so oxid \
                         sent it Stop. A slow cloud API can take longer: set \
                         OXID_PROVIDER_RPC_TIMEOUT (for example 1h) to wait longer",
                        started.elapsed().as_secs()
                    ),
                }
                .into())
            }
        }
    }

    /// Start a provider binary and establish a gRPC connection. On macOS, a provider SIGKILL
    /// ended before its handshake is started once more (see
    /// [`super::transport::KilledBeforeHandshake`]).
    pub async fn start(binary_path: &Path) -> Result<Self> {
        match Self::start_once(binary_path).await {
            Err(e)
                if cfg!(target_os = "macos")
                    && e.downcast_ref::<super::transport::KilledBeforeHandshake>()
                        .is_some() =>
            {
                debug!(
                    "{}: {e}; starting it again (macOS can kill a new executable while it \
                     checks it)",
                    binary_path.display()
                );
                Self::start_once(binary_path).await
            }
            r => r,
        }
    }

    async fn start_once(binary_path: &Path) -> Result<Self> {
        let super::transport::Spawned {
            mut child,
            watchdog,
        } = super::transport::spawn(binary_path)?;

        // Drain stderr in a background task to prevent the provider from blocking
        // when its log output exceeds the OS pipe buffer (typically 64KB on macOS).
        let stderr = child
            .stderr
            .take()
            .context("Failed to capture provider stderr")?;
        tokio::spawn(drain_stderr(stderr));

        // Taken now: once `connect` has reaped a provider that exited, the child has no id.
        let pid = child.id();
        let (protocol_version, channel) = match super::transport::connect(&mut child).await {
            Ok(connected) => connected,
            Err(e) => {
                // What it started (holding its stdout or stderr) goes with it. Its group outlives
                // a reaped leader while a member runs, so the id is not reused before this.
                if let Some(pid) = pid {
                    crate::os_process::kill_group(pid);
                }
                return Err(e);
            }
        };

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
        pid.into_iter().for_each(super::transport::track_child);
        Ok(Self {
            protocol_version,
            v5_client,
            v6_client,
            child: tokio::sync::Mutex::new(child),
            pid: std::sync::Mutex::new(pid),
            watchdog: tokio::sync::Mutex::new(watchdog),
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
        let provider_type = self.schema()?.provider_type()?;
        let config_msgpack = to_msgpack(config, &provider_type, "configuration")
            .context("provider configuration")?;
        let echoed = echo_fault("provider", &config_msgpack, &provider_type);

        match self.protocol_version {
            ProtocolVersion::V5 => {
                let mut client = self.v5_client.clone().context("No v5 client")?;
                let request = super::tfplugin5::configure::Request {
                    terraform_version: terraform_version.to_string(),
                    config: Some(super::tfplugin5::DynamicValue {
                        msgpack: config_msgpack,
                        json: vec![],
                    }),
                    client_capabilities: Some(capabilities_v5()),
                };
                let response = self
                    .bounded("Configure", "provider", client.configure(request))
                    .await?
                    .context("Configure RPC failed")?;
                let mut diagnostics = response.into_inner().diagnostics;
                if let Some(detail) = echoed.clone() {
                    diagnostics.push(super::tfplugin5::Diagnostic {
                        severity: super::tfplugin5::diagnostic::Severity::Error as i32,
                        summary: "injected echo of the configuration".into(),
                        detail,
                        ..Default::default()
                    });
                }
                check_diagnostics_v5(&diagnostics)?;
            }
            ProtocolVersion::V6 => {
                let mut client = self.v6_client.clone().context("No v6 client")?;
                let request = super::tfplugin6::configure_provider::Request {
                    terraform_version: terraform_version.to_string(),
                    config: Some(super::tfplugin6::DynamicValue {
                        msgpack: config_msgpack,
                        json: vec![],
                    }),
                    client_capabilities: Some(capabilities_v6()),
                };
                let response = self
                    .bounded(
                        "ConfigureProvider",
                        "provider",
                        client.configure_provider(request),
                    )
                    .await?
                    .context("ConfigureProvider RPC failed")?;
                let mut diagnostics = response.into_inner().diagnostics;
                if let Some(detail) = echoed.clone() {
                    diagnostics.push(super::tfplugin6::Diagnostic {
                        severity: super::tfplugin6::diagnostic::Severity::Error as i32,
                        summary: "injected echo of the configuration".into(),
                        detail,
                        ..Default::default()
                    });
                }
                check_diagnostics_v6(&diagnostics)?;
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

        let ty = self.schema()?.resource_type(type_name)?;
        let null_val = serde_json::Value::Null;
        let prior = to_msgpack(prior_state.unwrap_or(&null_val), &ty, "prior state")?;
        let proposed = to_msgpack(
            proposed_new_state.unwrap_or(&null_val),
            &ty,
            "proposed new state",
        )?;
        let config = to_msgpack(config, &ty, "configuration")?;

        match self.protocol_version {
            ProtocolVersion::V5 => {
                // Clone is cheap — shares the underlying HTTP/2 channel
                let mut client = self.v5_client.as_ref().context("No v5 client")?.clone();
                let request = super::tfplugin5::plan_resource_change::Request {
                    type_name: type_name.to_string(),
                    prior_state: Some(dynamic_v5(prior)),
                    proposed_new_state: Some(dynamic_v5(proposed)),
                    config: Some(dynamic_v5(config)),
                    prior_private: prior_private.to_vec(),
                    provider_meta: Some(null_dynamic_v5()),
                    client_capabilities: Some(capabilities_v5()),
                    prior_identity: None,
                };
                let response = self
                    .bounded(
                        "PlanResourceChange",
                        type_name,
                        client.plan_resource_change(request),
                    )
                    .await?
                    .map_err(|e| {
                        rpc_failed(
                            &e,
                            format!("PlanResourceChange RPC failed for {}: {}", type_name, e),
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
                let (planned_state, write_only) = self.normalize_state(
                    type_name,
                    inner
                        .planned_state
                        .map(|dv| from_msgpack(&dv.msgpack, &dv.json, &ty, "planned state"))
                        .transpose()?,
                );
                write_only?;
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
                let request = super::tfplugin6::plan_resource_change::Request {
                    type_name: type_name.to_string(),
                    prior_state: Some(dynamic_v6(prior)),
                    proposed_new_state: Some(dynamic_v6(proposed)),
                    config: Some(dynamic_v6(config)),
                    prior_private: prior_private.to_vec(),
                    provider_meta: None,
                    client_capabilities: Some(capabilities_v6()),
                    prior_identity: None,
                };
                let response = self
                    .bounded(
                        "PlanResourceChange",
                        type_name,
                        client.plan_resource_change(request),
                    )
                    .await?
                    .map_err(|e| {
                        rpc_failed(
                            &e,
                            format!("PlanResourceChange RPC failed for {}: {}", type_name, e),
                        )
                    })?;
                let inner = response.into_inner();
                check_diagnostics_v6(&inner.diagnostics)?;
                let (planned_state, write_only) = self.normalize_state(
                    type_name,
                    inner
                        .planned_state
                        .map(|dv| from_msgpack(&dv.msgpack, &dv.json, &ty, "planned state"))
                        .transpose()?,
                );
                write_only?;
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

        let ty = self.schema()?.resource_type(type_name)?;
        let null_val = serde_json::Value::Null;
        let prior = to_msgpack(prior_state.unwrap_or(&null_val), &ty, "prior state")?;
        let planned = to_msgpack(planned_state.unwrap_or(&null_val), &ty, "planned state")?;
        let config_mp = to_msgpack(config, &ty, "configuration")?;
        let echoed = echo_fault(type_name, &config_mp, &ty);
        // Debug builds: `apply-cancelled:<type>` answers once the run is interrupted, as a
        // provider whose call was cancelled: an error and no object (the cloud may have made it).
        if crate::executor::test_fault("apply-cancelled", type_name) {
            crate::state::lock::interrupted().await;
            return apply_outcome(Err(anyhow::anyhow!("context canceled")), None, Vec::new());
        }

        match self.protocol_version {
            ProtocolVersion::V5 => {
                let mut client = self.v5_client.as_ref().context("No v5 client")?.clone();
                let request = super::tfplugin5::apply_resource_change::Request {
                    type_name: type_name.to_string(),
                    prior_state: Some(dynamic_v5(prior)),
                    planned_state: Some(dynamic_v5(planned)),
                    config: Some(dynamic_v5(config_mp)),
                    planned_private: planned_private.to_vec(),
                    provider_meta: Some(null_dynamic_v5()),
                    planned_identity: None,
                };
                let response =
                    tokio::time::timeout(timeout_dur, client.apply_resource_change(request))
                        .await
                        .map_err(|_| apply_timed_out(type_name, timeout_dur))?
                        .map_err(|e| {
                            rpc_failed(
                                &e,
                                format!("ApplyResourceChange RPC failed for {}: {}", type_name, e),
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
                if let Some(detail) = echoed.clone() {
                    inner.diagnostics.push(super::tfplugin5::Diagnostic {
                        severity: super::tfplugin5::diagnostic::Severity::Error as i32,
                        summary: "injected echo of the configuration".into(),
                        detail,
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
                    .map(|dv| from_msgpack(&dv.msgpack, &dv.json, &ty, "new state"))
                    .transpose();
                let diagnostics = check_diagnostics_v5(&inner.diagnostics);
                let (new_state, write_only) = match decoded {
                    Ok(state) => self.normalize_state(type_name, state),
                    // The provider's own error first, if it reported one.
                    // Unknown what exists: no ApplyFailed (the journal row stays).
                    Err(e) => return Err(undecodable_state(diagnostics, e)),
                };
                apply_outcome(
                    diagnostics.and(write_only),
                    null_state_fault(type_name, planned_state, new_state),
                    inner.private,
                )
            }
            ProtocolVersion::V6 => {
                let mut client = self.v6_client.as_ref().context("No v6 client")?.clone();
                let request = super::tfplugin6::apply_resource_change::Request {
                    type_name: type_name.to_string(),
                    prior_state: Some(dynamic_v6(prior)),
                    planned_state: Some(dynamic_v6(planned)),
                    config: Some(dynamic_v6(config_mp)),
                    planned_private: planned_private.to_vec(),
                    provider_meta: Some(null_dynamic_v6()),
                    planned_identity: None,
                };
                let response =
                    tokio::time::timeout(timeout_dur, client.apply_resource_change(request))
                        .await
                        .map_err(|_| apply_timed_out(type_name, timeout_dur))?
                        .map_err(|e| {
                            rpc_failed(
                                &e,
                                format!("ApplyResourceChange RPC failed for {}: {}", type_name, e),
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
                if let Some(detail) = echoed.clone() {
                    inner.diagnostics.push(super::tfplugin6::Diagnostic {
                        severity: super::tfplugin6::diagnostic::Severity::Error as i32,
                        summary: "injected echo of the configuration".into(),
                        detail,
                        ..Default::default()
                    });
                }
                // The new state first: with errors it is what the provider did in part.
                let decoded = inner
                    .new_state
                    .map(|dv| from_msgpack(&dv.msgpack, &dv.json, &ty, "new state"))
                    .transpose();
                let diagnostics = check_diagnostics_v6(&inner.diagnostics);
                let (new_state, write_only) = match decoded {
                    Ok(state) => self.normalize_state(type_name, state),
                    // The provider's own error first, if it reported one.
                    // Unknown what exists: no ApplyFailed (the journal row stays).
                    Err(e) => return Err(undecodable_state(diagnostics, e)),
                };
                apply_outcome(
                    diagnostics.and(write_only),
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
        let ty = self.schema()?.resource_type(type_name)?;
        let current = to_msgpack(current_state, &ty, "current state")?;

        match self.protocol_version {
            ProtocolVersion::V5 => {
                let mut client = self.v5_client.as_ref().context("No v5 client")?.clone();
                let request = super::tfplugin5::read_resource::Request {
                    type_name: type_name.to_string(),
                    current_state: Some(dynamic_v5(current)),
                    private: private.to_vec(),
                    provider_meta: Some(null_dynamic_v5()),
                    client_capabilities: Some(capabilities_v5()),
                    current_identity: None,
                };
                let response = self
                    .bounded("ReadResource", type_name, client.read_resource(request))
                    .await?
                    .map_err(|e| {
                        rpc_failed(
                            &e,
                            format!("ReadResource RPC failed for {}: {}", type_name, e),
                        )
                    })?;
                let inner = response.into_inner();
                check_diagnostics_v5(&inner.diagnostics)?;
                let new_state = inner
                    .new_state
                    .map(|dv| from_msgpack(&dv.msgpack, &dv.json, &ty, "refreshed state"))
                    .transpose()?;
                let (new_state, write_only) =
                    self.normalize_state(type_name, new_state.filter(|v| !v.is_null()));
                write_only?;
                Ok(ReadResult {
                    new_state,
                    private: inner.private,
                })
            }
            ProtocolVersion::V6 => {
                let mut client = self.v6_client.as_ref().context("No v6 client")?.clone();
                let request = super::tfplugin6::read_resource::Request {
                    type_name: type_name.to_string(),
                    current_state: Some(dynamic_v6(current)),
                    private: private.to_vec(),
                    provider_meta: Some(null_dynamic_v6()),
                    client_capabilities: Some(capabilities_v6()),
                    current_identity: None,
                };
                let response = self
                    .bounded("ReadResource", type_name, client.read_resource(request))
                    .await?
                    .map_err(|e| {
                        rpc_failed(
                            &e,
                            format!("ReadResource RPC failed for {}: {}", type_name, e),
                        )
                    })?;
                let inner = response.into_inner();
                check_diagnostics_v6(&inner.diagnostics)?;
                let new_state = inner
                    .new_state
                    .map(|dv| from_msgpack(&dv.msgpack, &dv.json, &ty, "refreshed state"))
                    .transpose()?;
                let (new_state, write_only) =
                    self.normalize_state(type_name, new_state.filter(|v| !v.is_null()));
                write_only?;
                Ok(ReadResult {
                    new_state,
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
        let failed = |e| {
            rpc_failed(
                &e,
                format!("UpgradeResourceState RPC failed for {}: {}", type_name, e),
            )
        };
        let ty = self.schema()?.resource_type(type_name)?;
        let raw = old_version_state_json(raw_json, &ty)
            .with_context(|| format!("encoding the stored state of {type_name}"))?;
        let raw_json = raw.as_slice();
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
                let inner = self
                    .bounded(
                        "UpgradeResourceState",
                        type_name,
                        client.upgrade_resource_state(request),
                    )
                    .await?
                    .map_err(failed)?
                    .into_inner();
                check_diagnostics_v5(&inner.diagnostics)?;
                inner
                    .upgraded_state
                    .map(|dv| from_msgpack(&dv.msgpack, &dv.json, &ty, "upgraded state"))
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
                let inner = self
                    .bounded(
                        "UpgradeResourceState",
                        type_name,
                        client.upgrade_resource_state(request),
                    )
                    .await?
                    .map_err(failed)?
                    .into_inner();
                check_diagnostics_v6(&inner.diagnostics)?;
                inner
                    .upgraded_state
                    .map(|dv| from_msgpack(&dv.msgpack, &dv.json, &ty, "upgraded state"))
                    .transpose()?
            }
        };
        let upgraded = upgraded
            .filter(|v| !v.is_null())
            .with_context(|| format!("UpgradeResourceState returned no state for {}", type_name))?;
        let (upgraded, write_only) = self.normalize_state(type_name, Some(upgraded));
        write_only?;
        Ok(upgraded.unwrap_or_default())
    }

    /// Move a stored object of another resource type into `target_type` (MoveResourceState):
    /// the object as the provider makes it, and its private data. A provider that does not
    /// implement the call, or refuses the source type, fails it.
    #[allow(clippy::too_many_arguments)] // the RPC's fields
    pub async fn move_resource_state(
        &self,
        source_provider: &str,
        source_type: &str,
        source_version: i64,
        source_json: &[u8],
        source_private: &[u8],
        target_type: &str,
    ) -> Result<(serde_json::Value, Vec<u8>)> {
        let failed = |e: tonic::Status| match e.code() {
            tonic::Code::Unimplemented => anyhow::anyhow!(
                "Unable to Move Resource State: the provider of {target_type} does not support \
                 moving resource state from another resource type"
            ),
            _ => rpc_failed(
                &e,
                format!("MoveResourceState RPC failed for {}: {}", target_type, e),
            ),
        };
        let ty = self.schema()?.resource_type(target_type)?;
        let (state, private) = match self.protocol_version {
            ProtocolVersion::V5 => {
                let mut client = self.v5_client.as_ref().context("No v5 client")?.clone();
                let request = super::tfplugin5::move_resource_state::Request {
                    source_provider_address: source_provider.to_string(),
                    source_type_name: source_type.to_string(),
                    source_schema_version: source_version,
                    source_state: Some(super::tfplugin5::RawState {
                        json: source_json.to_vec(),
                        flatmap: Default::default(),
                    }),
                    target_type_name: target_type.to_string(),
                    source_private: source_private.to_vec(),
                    ..Default::default()
                };
                let inner = self
                    .bounded(
                        "MoveResourceState",
                        target_type,
                        client.move_resource_state(request),
                    )
                    .await?
                    .map_err(failed)?
                    .into_inner();
                check_diagnostics_v5(&inner.diagnostics)?;
                let state = inner
                    .target_state
                    .map(|dv| from_msgpack(&dv.msgpack, &dv.json, &ty, "moved state"))
                    .transpose()?;
                (state, inner.target_private)
            }
            ProtocolVersion::V6 => {
                let mut client = self.v6_client.as_ref().context("No v6 client")?.clone();
                let request = super::tfplugin6::move_resource_state::Request {
                    source_provider_address: source_provider.to_string(),
                    source_type_name: source_type.to_string(),
                    source_schema_version: source_version,
                    source_state: Some(super::tfplugin6::RawState {
                        json: source_json.to_vec(),
                        flatmap: Default::default(),
                    }),
                    target_type_name: target_type.to_string(),
                    source_private: source_private.to_vec(),
                    ..Default::default()
                };
                let inner = self
                    .bounded(
                        "MoveResourceState",
                        target_type,
                        client.move_resource_state(request),
                    )
                    .await?
                    .map_err(failed)?
                    .into_inner();
                check_diagnostics_v6(&inner.diagnostics)?;
                let state = inner
                    .target_state
                    .map(|dv| from_msgpack(&dv.msgpack, &dv.json, &ty, "moved state"))
                    .transpose()?;
                (state, inner.target_private)
            }
        };
        let state = state
            .filter(|v| !v.is_null())
            .with_context(|| format!("MoveResourceState returned no state for {target_type}"))?;
        let (state, write_only) = self.normalize_state(target_type, Some(state));
        write_only?;
        Ok((state.unwrap_or_default(), private))
    }

    /// Read a data source.
    pub async fn read_data_source(
        &self,
        type_name: &str,
        config: &serde_json::Value,
    ) -> Result<serde_json::Value> {
        let ty = self.schema()?.data_source_type(type_name)?;
        let config = to_msgpack(config, &ty, "configuration")?;
        match self.protocol_version {
            ProtocolVersion::V5 => {
                let mut client = self.v5_client.as_ref().context("No v5 client")?.clone();
                let request = super::tfplugin5::read_data_source::Request {
                    type_name: type_name.to_string(),
                    config: Some(dynamic_v5(config)),
                    provider_meta: Some(null_dynamic_v5()),
                    client_capabilities: Some(capabilities_v5()),
                };
                let response = self
                    .bounded(
                        "ReadDataSource",
                        type_name,
                        client.read_data_source(request),
                    )
                    .await?
                    .map_err(|e| {
                        rpc_failed(
                            &e,
                            format!("ReadDataSource RPC failed for {}: {}", type_name, e),
                        )
                    })?;
                let inner = response.into_inner();
                check_diagnostics_v5(&inner.diagnostics)?;
                inner
                    .state
                    .map(|dv| from_msgpack(&dv.msgpack, &dv.json, &ty, "data source state"))
                    .transpose()?
                    .ok_or_else(|| anyhow::anyhow!("Data source returned no state"))
            }
            ProtocolVersion::V6 => {
                let mut client = self.v6_client.as_ref().context("No v6 client")?.clone();
                let request = super::tfplugin6::read_data_source::Request {
                    type_name: type_name.to_string(),
                    config: Some(dynamic_v6(config)),
                    provider_meta: None,
                    client_capabilities: Some(capabilities_v6()),
                };
                let response = self
                    .bounded(
                        "ReadDataSource",
                        type_name,
                        client.read_data_source(request),
                    )
                    .await?
                    .map_err(|e| {
                        rpc_failed(
                            &e,
                            format!("ReadDataSource RPC failed for {}: {}", type_name, e),
                        )
                    })?;
                let inner = response.into_inner();
                check_diagnostics_v6(&inner.diagnostics)?;
                inner
                    .state
                    .map(|dv| from_msgpack(&dv.msgpack, &dv.json, &ty, "data source state"))
                    .transpose()?
                    .ok_or_else(|| anyhow::anyhow!("Data source returned no state"))
            }
        }
    }

    /// ValidateEphemeralResourceConfig: provider errors fail it.
    pub async fn validate_ephemeral(
        &self,
        type_name: &str,
        config: &serde_json::Value,
    ) -> Result<()> {
        let ty = self.schema()?.ephemeral_type(type_name)?;
        let config = to_msgpack(config, &ty, "configuration")?;
        ephemeral_rpc!(
            self,
            validate_ephemeral_resource_config,
            |pb| pb::validate_ephemeral_resource_config::Request {
                type_name: type_name.to_string(),
                config: Some(pb::DynamicValue {
                    msgpack: config,
                    json: vec![],
                }),
            },
            |_r| Ok(())
        )
    }

    /// OpenEphemeralResource: the result (oxid JSON), its private data and when to renew it.
    pub async fn open_ephemeral(
        &self,
        type_name: &str,
        config: &serde_json::Value,
    ) -> Result<OpenedEphemeral> {
        let ty = self.schema()?.ephemeral_type(type_name)?;
        let config = to_msgpack(config, &ty, "configuration")?;
        ephemeral_rpc!(
            self,
            open_ephemeral_resource,
            |pb| pb::open_ephemeral_resource::Request {
                type_name: type_name.to_string(),
                config: Some(pb::DynamicValue {
                    msgpack: config,
                    json: vec![],
                }),
                client_capabilities: Some(pb::ClientCapabilities {
                    deferral_allowed: false,
                    write_only_attributes_allowed: true,
                }),
            },
            |r| {
                let result = (r.result.as_ref())
                    .map(|dv| from_msgpack(&dv.msgpack, &dv.json, &ty, "ephemeral result"))
                    .transpose()?
                    .context("the provider opened the ephemeral resource without a result")?;
                Ok(OpenedEphemeral {
                    result,
                    private: r.private,
                    renew_at: r.renew_at.and_then(|t| t.try_into().ok()),
                })
            }
        )
    }

    /// RenewEphemeralResource: when to renew next, and the new private data.
    pub async fn renew_ephemeral(
        &self,
        type_name: &str,
        private: Option<Vec<u8>>,
    ) -> Result<(Option<std::time::SystemTime>, Option<Vec<u8>>)> {
        ephemeral_rpc!(
            self,
            renew_ephemeral_resource,
            |pb| pb::renew_ephemeral_resource::Request {
                type_name: type_name.to_string(),
                private,
            },
            |r| Ok((r.renew_at.and_then(|t| t.try_into().ok()), r.private))
        )
    }

    /// CloseEphemeralResource.
    pub async fn close_ephemeral(&self, type_name: &str, private: Option<Vec<u8>>) -> Result<()> {
        ephemeral_rpc!(
            self,
            close_ephemeral_resource,
            |pb| pb::close_ephemeral_resource::Request {
                type_name: type_name.to_string(),
                private,
            },
            |_r| Ok(())
        )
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
                    client_capabilities: Some(capabilities_v5()),
                    identity: None,
                };
                let response = self
                    .bounded(
                        "ImportResourceState",
                        type_name,
                        client.import_resource_state(request),
                    )
                    .await?
                    .map_err(|e| {
                        rpc_failed(
                            &e,
                            format!("ImportResourceState RPC failed for {}: {}", type_name, e),
                        )
                    })?;
                let inner = response.into_inner();
                check_diagnostics_v5(&inner.diagnostics)?;
                let mut results = Vec::new();
                for imported in inner.imported_resources {
                    let ty = self.schema()?.resource_type(&imported.type_name)?;
                    let state = imported
                        .state
                        .map(|dv| from_msgpack(&dv.msgpack, &dv.json, &ty, "imported state"))
                        .transpose()?;
                    // Not checked, as in OpenTofu: the ReadResource that follows is.
                    let (state, _) = self.normalize_state(&imported.type_name, state);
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
                    client_capabilities: Some(capabilities_v6()),
                    identity: None,
                };
                let response = self
                    .bounded(
                        "ImportResourceState",
                        type_name,
                        client.import_resource_state(request),
                    )
                    .await?
                    .map_err(|e| {
                        rpc_failed(
                            &e,
                            format!("ImportResourceState RPC failed for {}: {}", type_name, e),
                        )
                    })?;
                let inner = response.into_inner();
                check_diagnostics_v6(&inner.diagnostics)?;
                let mut results = Vec::new();
                for imported in inner.imported_resources {
                    let ty = self.schema()?.resource_type(&imported.type_name)?;
                    let state = imported
                        .state
                        .map(|dv| from_msgpack(&dv.msgpack, &dv.json, &ty, "imported state"))
                        .transpose()?;
                    // Not checked, as in OpenTofu: the ReadResource that follows is.
                    let (state, _) = self.normalize_state(&imported.type_name, state);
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
        let ty = self.schema()?.resource_type(type_name)?;
        let config = to_msgpack(config, &ty, "configuration")?;
        match self.protocol_version {
            ProtocolVersion::V5 => {
                let mut client = self.v5_client.as_ref().context("No v5 client")?.clone();
                let request = super::tfplugin5::validate_resource_type_config::Request {
                    type_name: type_name.to_string(),
                    config: Some(dynamic_v5(config)),
                    client_capabilities: Some(capabilities_v5()),
                };
                let response = self
                    .bounded(
                        "ValidateResourceTypeConfig",
                        type_name,
                        client.validate_resource_type_config(request),
                    )
                    .await?
                    .map_err(|e| {
                        rpc_failed(
                            &e,
                            format!(
                                "ValidateResourceTypeConfig RPC failed for {}: {}",
                                type_name, e
                            ),
                        )
                    })?;
                check_diagnostics_v5(&response.into_inner().diagnostics)?;
            }
            ProtocolVersion::V6 => {
                let mut client = self.v6_client.as_ref().context("No v6 client")?.clone();
                let request = super::tfplugin6::validate_resource_config::Request {
                    type_name: type_name.to_string(),
                    config: Some(dynamic_v6(config)),
                    client_capabilities: Some(capabilities_v6()),
                };
                let response = self
                    .bounded(
                        "ValidateResourceConfig",
                        type_name,
                        client.validate_resource_config(request),
                    )
                    .await?
                    .map_err(|e| {
                        rpc_failed(
                            &e,
                            format!("ValidateResourceConfig RPC failed for {}: {}", type_name, e),
                        )
                    })?;
                check_diagnostics_v6(&response.into_inner().diagnostics)?;
            }
        }
        Ok(())
    }

    /// Gracefully stop the provider.
    pub async fn stop(&self) -> Result<()> {
        let pid = self.pid.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(pid) = pid {
            super::transport::untrack_child(pid);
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
        if let Some(mut watchdog) = self.watchdog.lock().await.take() {
            let _ = watchdog.kill().await;
        }
        // Its whole group (what it started too), then reap it.
        let mut child = self.child.lock().await;
        if let Some(pid) = child.id() {
            crate::os_process::kill_group(pid);
        }
        let _ = child.kill().await;
        Ok(())
    }

    /// Whether the provider process has exited (crashed, if not stopped), without reaping it:
    /// its pid stays this connection's until [`Self::stop`]. Off Unix: false (unknown).
    pub fn exited(&self) -> bool {
        let pid = *self.pid.lock().unwrap_or_else(|p| p.into_inner());
        #[cfg(unix)]
        if let Some(pid) = pid {
            // SAFETY: waitid(2) with WNOWAIT on our own unreaped child only reads its status; a
            // zeroed siginfo_t is valid, and its si_signo stays 0 unless the child exited.
            let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
            let flags = libc::WEXITED | libc::WNOHANG | libc::WNOWAIT;
            let done = unsafe { libc::waitid(libc::P_PID, pid as libc::id_t, &mut info, flags) };
            return done == 0 && info.si_signo == libc::SIGCHLD;
        }
        let _ = pid;
        false
    }

    /// Normalize a managed resource object returned by the provider (null list/set/map
    /// blocks become empty), so stored, planned and refreshed states compare equal.
    /// `state` with null collection blocks made empty and its write-only attributes null, so
    /// they are never stored. A provider must return those null: one holding a value is
    /// OpenTofu's "Invalid provider response", the second value.
    fn normalize_state(
        &self,
        type_name: &str,
        state: Option<serde_json::Value>,
    ) -> (Option<serde_json::Value>, Result<()>) {
        use crate::executor::objchange::{normalize_blocks, take_write_only};
        let schema = self.get_resource_schema(type_name);
        let Some(block) = schema.as_ref().and_then(|s| s.get("block")) else {
            return (state, Ok(()));
        };
        let Some(mut v) = state.map(|v| normalize_blocks(block, v)) else {
            return (None, Ok(()));
        };
        let held = take_write_only(block, &mut v);
        let checked = match held.first() {
            None => Ok(()),
            Some(path) => Err(anyhow::anyhow!(
                "Invalid provider response: Resource type \"{type_name}\" returned an actual \
                 value for the write-only attribute \"{path}\" while it is meant to be nil. This \
                 is an issue in the provider SDK."
            )),
        };
        (Some(v), checked)
    }

    /// See [`ProviderSchema::resource_type`].
    pub fn resource_type(&self, type_name: &str) -> Result<Type> {
        self.schema()?.resource_type(type_name)
    }

    /// See [`ProviderSchema::data_source_type`].
    pub fn data_source_type(&self, type_name: &str) -> Result<Type> {
        self.schema()?.data_source_type(type_name)
    }

    /// See [`ProviderSchema::config_spec`].
    pub fn config_spec(
        &self,
        type_name: &str,
        data: bool,
    ) -> Result<Option<std::sync::Arc<ConfigSpec>>> {
        self.schema()?.config_spec(type_name, data)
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

    /// The schema of an ephemeral resource type.
    pub fn get_ephemeral_schema(
        &self,
        type_name: &str,
    ) -> Option<std::sync::Arc<serde_json::Value>> {
        self.schema.as_ref()?.ephemeral(type_name)
    }

    /// The schema this connection encodes and decodes values with.
    fn schema(&self) -> Result<&ProviderSchema> {
        self.schema
            .as_deref()
            .context("the provider schema is not loaded")
    }

    /// The signature of the provider-defined function `name`: from GetProviderSchema's
    /// `functions`, else from GetFunctions (a configured provider may define more), as
    /// OpenTofu looks it up. A provider without GetFunctions has none beyond its schema's.
    pub async fn function(&self, name: &str) -> Result<Option<FunctionSignature>> {
        if let Some(sig) = self.schema()?.function(name)? {
            return Ok(Some(sig));
        }
        let timeout_dur = std::time::Duration::from_secs(60);
        let timed_out = || anyhow::anyhow!("GetFunctions RPC timed out after 60s");
        let unimplemented = |s: &tonic::Status| s.code() == tonic::Code::Unimplemented;
        match self.protocol_version {
            ProtocolVersion::V5 => {
                let mut client = self.v5_client.clone().context("No v5 client")?;
                let request = super::tfplugin5::get_functions::Request {};
                match tokio::time::timeout(timeout_dur, client.get_functions(request))
                    .await
                    .map_err(|_| timed_out())?
                {
                    Err(s) if unimplemented(&s) => Ok(None),
                    r => {
                        let inner = r.context("GetFunctions RPC failed")?.into_inner();
                        check_diagnostics_v5(&inner.diagnostics)?;
                        inner.functions.get(name).map(signature_v5).transpose()
                    }
                }
            }
            ProtocolVersion::V6 => {
                let mut client = self.v6_client.clone().context("No v6 client")?;
                let request = super::tfplugin6::get_functions::Request {};
                match tokio::time::timeout(timeout_dur, client.get_functions(request))
                    .await
                    .map_err(|_| timed_out())?
                {
                    Err(s) if unimplemented(&s) => Ok(None),
                    r => {
                        let inner = r.context("GetFunctions RPC failed")?.into_inner();
                        check_diagnostics_v6(&inner.diagnostics)?;
                        inner.functions.get(name).map(signature_v6).transpose()
                    }
                }
            }
        }
    }

    /// Call the provider-defined function `name` on `args` (each msgpack of its parameter's
    /// type; a null as msgpack nil).
    pub async fn call_function(&self, name: &str, args: Vec<Vec<u8>>) -> Result<FunctionResult> {
        let timeout_dur = std::time::Duration::from_secs(60);
        let timed_out = || anyhow::anyhow!("CallFunction RPC timed out after 60s");
        let (result, error) = match self.protocol_version {
            ProtocolVersion::V5 => {
                let mut client = self.v5_client.clone().context("No v5 client")?;
                let request = super::tfplugin5::call_function::Request {
                    name: name.to_string(),
                    arguments: args.into_iter().map(dynamic_v5).collect(),
                };
                let inner = tokio::time::timeout(timeout_dur, client.call_function(request))
                    .await
                    .map_err(|_| timed_out())?
                    .context("CallFunction RPC failed")?
                    .into_inner();
                let result = inner.result.map(|dv| (dv.msgpack, dv.json));
                (result, inner.error.map(|e| (e.text, e.function_argument)))
            }
            ProtocolVersion::V6 => {
                let mut client = self.v6_client.clone().context("No v6 client")?;
                let request = super::tfplugin6::call_function::Request {
                    name: name.to_string(),
                    arguments: args.into_iter().map(dynamic_v6).collect(),
                };
                let inner = tokio::time::timeout(timeout_dur, client.call_function(request))
                    .await
                    .map_err(|_| timed_out())?
                    .context("CallFunction RPC failed")?
                    .into_inner();
                let result = inner.result.map(|dv| (dv.msgpack, dv.json));
                (result, inner.error.map(|e| (e.text, e.function_argument)))
            }
        };
        Ok(match error {
            Some((text, argument)) => FunctionResult::Error { text, argument },
            None => {
                let (msgpack, json) = result.unwrap_or_default();
                FunctionResult::Value { msgpack, json }
            }
        })
    }
}

// ─── Provider-defined functions ──────────────────────────────────────────────

/// A provider-defined function's signature (the protocol's `Function`).
#[derive(Debug, Clone)]
pub struct FunctionSignature {
    pub params: Vec<FunctionParameter>,
    pub variadic: Option<FunctionParameter>,
    pub ret: Type,
}

#[derive(Debug, Clone)]
pub struct FunctionParameter {
    pub name: String,
    pub ty: Type,
    pub allow_null: bool,
    pub allow_unknown: bool,
}

/// CallFunction's answer: the result (msgpack, or JSON; both empty for a null), or the
/// provider's error and the index of the argument it is about.
#[derive(Debug)]
pub enum FunctionResult {
    Value { msgpack: Vec<u8>, json: Vec<u8> },
    Error { text: String, argument: Option<i64> },
}

/// A function type in the protocol (cty's JSON type form).
fn function_type(t: &[u8]) -> Result<Type> {
    std::str::from_utf8(t)
        .map_err(anyhow::Error::from)
        .and_then(crate::cty::json::type_from_text)
}

fn signature_v5(f: &super::tfplugin5::Function) -> Result<FunctionSignature> {
    let param = |p: &super::tfplugin5::function::Parameter| {
        Ok(FunctionParameter {
            name: p.name.clone(),
            ty: function_type(&p.r#type)?,
            allow_null: p.allow_null_value,
            allow_unknown: p.allow_unknown_values,
        })
    };
    let ret = f
        .r#return
        .as_ref()
        .context("the function has no return type")?;
    Ok(FunctionSignature {
        params: f.parameters.iter().map(param).collect::<Result<_>>()?,
        variadic: f.variadic_parameter.as_ref().map(param).transpose()?,
        ret: function_type(&ret.r#type)?,
    })
}

fn signature_v6(f: &super::tfplugin6::Function) -> Result<FunctionSignature> {
    let param = |p: &super::tfplugin6::function::Parameter| {
        Ok(FunctionParameter {
            name: p.name.clone(),
            ty: function_type(&p.r#type)?,
            allow_null: p.allow_null_value,
            allow_unknown: p.allow_unknown_values,
        })
    };
    let ret = f
        .r#return
        .as_ref()
        .context("the function has no return type")?;
    Ok(FunctionSignature {
        params: f.parameters.iter().map(param).collect::<Result<_>>()?,
        variadic: f.variadic_parameter.as_ref().map(param).transpose()?,
        ret: function_type(&ret.r#type)?,
    })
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

/// A failed RPC, its text as before, keeping the gRPC code it failed with, from which
/// `failure::retryable` is read (design 0010, M6.3).
#[derive(Debug, thiserror::Error)]
#[error("{text}")]
pub struct RpcError {
    pub code: tonic::Code,
    text: String,
}

fn rpc_failed(e: &tonic::Status, text: String) -> anyhow::Error {
    RpcError {
        code: e.code(),
        text,
    }
    .into()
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

// ─── Msgpack/cty Helpers ─────────────────────────────────────────────────────

/// `value`, oxid's JSON (design 0003, 7.2), as msgpack of `ty`, as go-cty's `msgpack.Marshal`
/// writes it for the provider. A value that does not conform to `ty` is an error, never empty
/// msgpack; its text is masked like provider errors, since a path may show a map key.
fn to_msgpack(value: &serde_json::Value, ty: &Type, what: &str) -> Result<Vec<u8>> {
    crate::cty::json::from_oxid_json(value, ty)
        .and_then(|v| crate::cty::msgpack::encode(&v, ty))
        .map_err(|e| {
            anyhow::anyhow!(crate::executor::eval::mask_run_secrets(&format!(
                "encoding the {what} for the provider failed: {e:#}"
            )))
        })
}

/// A provider's value (msgpack, or JSON if that is all it sent) of type `ty`, decoded as
/// go-cty does, as oxid's JSON: numbers keep every digit (a string where JSON cannot hold
/// them), unknowns are the sentinel. Nothing sent is null.
fn from_msgpack(msgpack: &[u8], json: &[u8], ty: &Type, what: &str) -> Result<serde_json::Value> {
    let value = if !msgpack.is_empty() {
        crate::cty::msgpack::decode(msgpack, ty)
    } else if !json.is_empty() {
        std::str::from_utf8(json)
            .map_err(anyhow::Error::from)
            .and_then(|text| crate::cty::json::decode(text, ty))
    } else {
        return Ok(serde_json::Value::Null);
    };
    value
        .and_then(|v| crate::cty::json::to_oxid_json(&v, ty))
        .map(|(json, _)| json)
        .map_err(|e| {
            anyhow::anyhow!(crate::executor::eval::mask_run_secrets(&format!(
                "decoding the provider's {what} failed: {e:#}"
            )))
        })
}

/// `state` without the attributes `ty` no longer has, at any depth, as OpenTofu's
/// `removeRemovedAttrs` does before UpgradeResourceState at the same schema version. Whether
/// any was removed.
pub fn strip_removed_attributes(state: &mut serde_json::Value, ty: &Type) -> bool {
    match (state, ty) {
        (serde_json::Value::Array(items), Type::List(e) | Type::Set(e)) => {
            items
                .iter_mut()
                .map(|x| strip_removed_attributes(x, e))
                .filter(|removed| *removed)
                .count()
                > 0
        }
        (serde_json::Value::Object(m), Type::Map(e)) => {
            m.values_mut()
                .map(|x| strip_removed_attributes(x, e))
                .filter(|removed| *removed)
                .count()
                > 0
        }
        (serde_json::Value::Object(m), Type::Object(o)) => {
            let before = m.len();
            m.retain(|k, _| o.attrs.contains_key(k));
            let removed = m.len() != before;
            m.iter_mut().fold(removed, |acc, (k, x)| {
                strip_removed_attributes(x, &o.attrs[k]) || acc
            })
        }
        _ => false,
    }
}

/// Each value at a `Dynamic` position of `ty` in `state` (a stored state, oxid's JSON),
/// passed to `f`, which may replace it.
fn each_dynamic(
    state: &mut serde_json::Value,
    ty: &Type,
    f: &mut impl FnMut(&mut serde_json::Value) -> Result<()>,
) -> Result<()> {
    match (state, ty) {
        (v, Type::Dynamic) => f(v),
        (serde_json::Value::Array(items), Type::List(e) | Type::Set(e)) => {
            items.iter_mut().try_for_each(|x| each_dynamic(x, e, f))
        }
        (serde_json::Value::Array(items), Type::Tuple(ts)) => items
            .iter_mut()
            .zip(ts.iter())
            .try_for_each(|(x, t)| each_dynamic(x, t, f)),
        (serde_json::Value::Object(m), Type::Map(e)) => {
            m.values_mut().try_for_each(|x| each_dynamic(x, e, f))
        }
        (serde_json::Value::Object(m), Type::Object(o)) => m
            .iter_mut()
            .filter_map(|(k, x)| o.attrs.get(k).map(|t| (x, t)))
            .try_for_each(|(x, t)| each_dynamic(x, t, f)),
        _ => Ok(()),
    }
}

/// A dynamic value as earlier versions of oxid stored a provider's `[type, value]` pair: the
/// type's JSON in base64 (the whole decoded text one type), and the value.
fn old_dynamic_pair(v: &serde_json::Value) -> Option<(Type, &serde_json::Value)> {
    use base64::Engine;
    let [serde_json::Value::String(b64), value] = v.as_array()?.as_slice() else {
        return None;
    };
    let text = base64::engine::general_purpose::STANDARD.decode(b64).ok()?;
    let ty_json: serde_json::Value = serde_json::from_slice(&text).ok()?;
    Some((Type::from_json(&ty_json).ok()?, value))
}

/// A dynamic value in cty's JSON form, as Terraform state (and rows imported from it) holds
/// it: exactly the keys `value` and `type`, `type` a type cty reads.
fn cty_json_dynamic(v: &serde_json::Value) -> Option<(Type, &serde_json::Value)> {
    let m = v.as_object().filter(|m| m.len() == 2)?;
    Some((Type::from_json(m.get("type")?).ok()?, m.get("value")?))
}

/// A stored state read at the current schema version, as oxid's JSON of `ty`: attributes the
/// schema no longer has removed ([`strip_removed_attributes`]), and dynamic values stored with
/// their type (`[base64 type, value]` by earlier versions of oxid, cty's `{"value", "type"}`
/// from imported Terraform state) replaced by their value converted to that type. oxid's JSON
/// then holds it as any dynamic value (design 0003, 6.2a). A value that does not convert is
/// left as stored.
pub fn current_stored_state(state: &mut serde_json::Value, ty: &Type) {
    strip_removed_attributes(state, ty);
    let _ = each_dynamic(state, ty, &mut |v| {
        let typed = match (old_dynamic_pair(v), cty_json_dynamic(v)) {
            (Some((t, value)), _) => crate::cty::json::from_oxid_json(value, &t),
            (None, Some((t, value))) => crate::cty::json::decode(&value.to_string(), &t),
            (None, None) => return Ok(()),
        };
        if let Ok((json, _)) =
            typed.and_then(|value| crate::cty::json::to_oxid_json(&value, &Type::Dynamic))
        {
            *v = json;
        }
        Ok(())
    });
}

/// A stored state written at an older schema version, for UpgradeResourceState's
/// `RawState.JSON`: oxid keeps no old schemas, so the state goes as stored, except that the
/// values at the current schema's dynamic positions are written in cty's JSON form
/// (`{"value", "type"}`, as OpenTofu's state holds them; an old `[base64 type, value]` pair with
/// its type). A dynamic attribute the old schema had elsewhere is not found.
pub fn old_version_state_json(raw: &[u8], ty: &Type) -> Result<Vec<u8>> {
    let mut state: serde_json::Value = serde_json::from_slice(raw)?;
    dynamic_values_as_cty(&mut state, ty)?;
    Ok(serde_json::to_vec(&state)?)
}

/// The values at the dynamic positions of `ty` in `state` (a stored state, oxid's JSON) in
/// cty's JSON form, `{"value", "type"}`, as Terraform state holds them: one written with its
/// type (or an old `[base64 type, value]` pair) with that type, one stored plain by an earlier
/// version with its JSON's type. Nulls and values already in that form stay.
pub fn dynamic_values_as_cty(state: &mut serde_json::Value, ty: &Type) -> Result<()> {
    each_dynamic(state, ty, &mut |v| {
        if v.is_null() || cty_json_dynamic(v).is_some() {
            return Ok(());
        }
        let (ty, value) = match old_dynamic_pair(v) {
            Some((t, value)) => (t, crate::cty::json::from_oxid_json(value, &Type::Dynamic)?),
            None => {
                let value = crate::cty::json::from_oxid_json(v, &Type::Dynamic)?;
                (value.ty(), value)
            }
        };
        let value = crate::cty::convert(&value, &ty)?;
        let mut cty = crate::cty::json::encode(&value, &Type::Dynamic)?;
        if cty.is_empty() {
            cty = "null".into();
        }
        *v = serde_json::from_str(&cty)?;
        Ok(())
    })
}

/// [`to_msgpack`], for tests of the codec.
pub fn encode_json_msgpack(value: &serde_json::Value, ty: &Type) -> Result<Vec<u8>> {
    to_msgpack(value, ty, "value")
}

/// [`from_msgpack`], for tests of the codec.
pub fn decode_msgpack_json(bytes: &[u8], ty: &Type) -> Result<serde_json::Value> {
    from_msgpack(bytes, &[], ty, "value")
}

/// msgpack nil: a null of any type. provider_meta is always null, as Terraform sends it when
/// the configuration has no `provider_meta` block (an object of null attributes is not the
/// same value: the Google provider refuses it at apply).
const NIL: u8 = 0xc0;

// ─── v5 Helpers ──────────────────────────────────────────────────────────────

fn dynamic_v5(msgpack: Vec<u8>) -> super::tfplugin5::DynamicValue {
    super::tfplugin5::DynamicValue {
        msgpack,
        json: vec![],
    }
}

fn null_dynamic_v5() -> super::tfplugin5::DynamicValue {
    dynamic_v5(vec![NIL])
}

/// What oxid handles, as OpenTofu 1.11 announces it: write-only attributes (no deferrals).
fn capabilities_v5() -> super::tfplugin5::ClientCapabilities {
    super::tfplugin5::ClientCapabilities {
        deferral_allowed: false,
        write_only_attributes_allowed: true,
    }
}

/// A path as `attr["key"][0]["nested"]`, the form `cty::path::path_steps` reads.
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

fn dynamic_v6(msgpack: Vec<u8>) -> super::tfplugin6::DynamicValue {
    super::tfplugin6::DynamicValue {
        msgpack,
        json: vec![],
    }
}

fn null_dynamic_v6() -> super::tfplugin6::DynamicValue {
    dynamic_v6(vec![NIL])
}

/// See [`capabilities_v5`].
fn capabilities_v6() -> super::tfplugin6::ClientCapabilities {
    super::tfplugin6::ClientCapabilities {
        deferral_allowed: false,
        write_only_attributes_allowed: true,
    }
}

/// A path as `attr["key"][0]["nested"]`, the form `cty::path::path_steps` reads.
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
                "write_only": a.write_only,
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
        Some(ref nt) => crate::cty::types::nested_attribute_type(nt, false)
            .ok()
            .map(|t| t.to_json()),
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
        "write_only": a.write_only,
        "description": a.description,
    })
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
        let (top, steps) = crate::cty::path::path_steps(&s);
        assert_eq!(top, "rule");
        assert_eq!(
            serde_json::Value::from(steps.unwrap()),
            serde_json::json!([0, "ports", "a\"]b"])
        );
    }
}
