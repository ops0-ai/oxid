//! Logging and OpenTelemetry setup, and the process exit that flushes them (design 0006,
//! section 7).
//!
//! Spans use the target `run_span` and audit events `run_audit`. Only those two targets are
//! exported, and they reach `--log-file` but never the console.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use colored::Colorize;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer, Registry};

use crate::private_fs;
use crate::state::models::RunProvenance;

/// What `init` needs from the command line.
pub struct Options {
    pub verbose: bool,
    pub log_file: Option<String>,
    pub no_color: bool,
    /// False for `watch`, whose events relay Terraform's own output.
    pub otel: bool,
}

type BoxedLayer = Box<dyn Layer<Registry> + Send + Sync>;

/// Install the tracing subscriber. Exits 1 if `--log-file` cannot be opened.
pub fn init(cli: &Options) {
    use tracing_subscriber::fmt;
    // Design 0007, 5.10: TF_LOG raises oxid's own targets, TF_LOG_PROVIDER provider stderr.
    let tf_log = tf_log_level("TF_LOG");
    let provider = tf_log_level("TF_LOG_PROVIDER").map_or("warn", |(level, _)| level);
    let tf_log_path = tf_log
        .and(std::env::var_os("TF_LOG_PATH"))
        .filter(|path| !path.is_empty());

    // Each layer filters for itself: the spans and audit events stay off the console.
    let text = fmt::layer()
        .with_target(false)
        .with_ansi(!cli.no_color)
        .with_writer(Masking(std::io::stderr));
    let (console_layer, console_filter): (BoxedLayer, EnvFilter) = match (tf_log, &tf_log_path) {
        _ if cli.verbose => (
            text.boxed(),
            EnvFilter::new("debug,run_span=off,run_audit=off"),
        ),
        (Some((level, true)), None) => (
            fmt::layer()
                .event_format(Hclog)
                .with_writer(Masking(std::io::stderr))
                .boxed(),
            scoped_filter(level, provider),
        ),
        (tf_log, None) => (
            text.boxed(),
            scoped_filter(tf_log.map_or("warn", |(level, _)| level), provider),
        ),
        // With TF_LOG_PATH, stderr stays as it is without TF_LOG.
        (_, Some(_)) => (
            text.boxed(),
            EnvFilter::new("warn,run_span=off,run_audit=off"),
        ),
    };

    let mut tf_log_file = None;
    if let (Some((level, json)), Some(path)) = (tf_log, tf_log_path) {
        // Unlike `--log-file`, a file that cannot be opened never fails the run.
        match private_fs::open_log(std::path::Path::new(&path)) {
            Ok(f) => {
                let writer = Masking(std::sync::Mutex::new(f));
                let layer = match json {
                    true => fmt::layer().event_format(Hclog).with_writer(writer).boxed(),
                    false => fmt::layer().with_ansi(false).with_writer(writer).boxed(),
                };
                tf_log_file = Some((layer, scoped_filter(level, provider)));
            }
            Err(e) => warn(&format!(
                "TF_LOG_PATH {path:?} cannot be opened ({e}): no log is written to it"
            )),
        }
    }

    let mut file = None;
    if let Some(ref log_path) = cli.log_file {
        // Structured JSON file next to the human console
        let log_dir = std::path::Path::new(log_path)
            .parent()
            .unwrap_or(std::path::Path::new("."));
        let log_name = std::path::Path::new(log_path)
            .file_name()
            .unwrap_or(std::ffi::OsStr::new("oxid.log"));

        // Owner-only: logs can hold resource values.
        let file_appender = private_fs::create_dir(log_dir)
            .and_then(|_| private_fs::open_log(&log_dir.join(log_name)))
            .map(std::sync::Mutex::new)
            .unwrap_or_else(|e| {
                eprintln!("Error: cannot open log file {log_path}: {e}");
                exit(1)
            });

        let file_layer = tracing_subscriber::fmt::layer()
            .json()
            .with_target(true)
            .with_thread_ids(false)
            .with_file(false)
            .with_line_number(false)
            .with_writer(Masking(file_appender));

        let file_filter = EnvFilter::new("info");

        file = Some((file_layer, file_filter));
    }

    // `oxid migration assess -bundle`: this run's log at debug level, in memory (design 0010,
    // 6.3); its argument is not parsed yet, hence the look at the raw arguments.
    let bundle = std::env::args().skip(1).any(|a| {
        let flag = a.trim_start_matches('-');
        a.starts_with('-') && (flag == "bundle" || flag.starts_with("bundle="))
    });
    let capture = bundle.then(|| {
        let layer = fmt::layer()
            .with_ansi(false)
            .with_writer(Masking(|| Captured))
            .boxed();
        (layer, EnvFilter::new("debug,run_span=off,run_audit=off"))
    });

    let mut otel_layers = Vec::new();
    if cli.otel {
        // The SDK panics if it cannot start its export thread: run without export then.
        match std::panic::catch_unwind(otel::layers) {
            Ok(built) => otel_layers = built,
            Err(_) => otel::warn_once("OpenTelemetry export is off: it could not be started"),
        }
    }

    let exporting = !otel_layers.is_empty();
    let mut layers = vec![local(console_layer, console_filter, exporting)];
    if let Some((layer, filter)) = tf_log_file {
        layers.push(local(layer, filter, exporting));
    }
    if let Some((file_layer, file_filter)) = file {
        layers.push(local(file_layer, file_filter, exporting));
    }
    if let Some((layer, filter)) = capture {
        *CAPTURED.lock().unwrap_or_else(|e| e.into_inner()) = Some(String::new());
        layers.push(local(layer, filter, exporting));
    }
    layers.extend(otel_layers);
    tracing_subscriber::registry().with(layers).init();
}

/// A log writer that masks each event with the run's secrets
/// ([`crate::executor::eval::mask_run_secrets`]) as it is written: what any target logs, provider
/// output at DEBUG included, reaches no log or terminal unmasked.
struct Masking<M>(M);

impl<'a, M: tracing_subscriber::fmt::MakeWriter<'a>> tracing_subscriber::fmt::MakeWriter<'a>
    for Masking<M>
{
    type Writer = Masked<M::Writer>;
    fn make_writer(&'a self) -> Self::Writer {
        Masked(self.0.make_writer())
    }
}

/// One event's writer (see [`Masking`]): the formatter writes an event in one call.
struct Masked<W>(W);

impl<W: std::io::Write> std::io::Write for Masked<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let text = String::from_utf8_lossy(buf);
        let masked = crate::executor::eval::mask_run_secrets(&text);
        self.0.write_all(masked.as_bytes())?;
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.0.flush()
    }
}

/// This run's log for `-bundle` (see [`captured_log`]); `None` when not captured.
static CAPTURED: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

/// A writer appending to [`CAPTURED`] (each event already masked by [`Masking`]).
struct Captured;

impl std::io::Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut log = CAPTURED.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(log) = log.as_mut() {
            log.push_str(&String::from_utf8_lossy(buf));
        }
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// This run's log so far at debug level, each line masked with the run's secrets, when the
/// command line asked for a `-bundle`; `None` otherwise. The caller masks the rest of what a
/// bundle must not hold.
pub fn captured_log() -> Option<String> {
    CAPTURED.lock().unwrap_or_else(|e| e.into_inner()).clone()
}

/// The level `var` (`TF_LOG` or `TF_LOG_PROVIDER`) asks for, and whether it asks for JSON
/// lines; `None` when it is unset, empty or `OFF`. Never below `warn`: oxid's own warnings go
/// through these targets, and users see them today.
fn tf_log_level(var: &str) -> Option<(&'static str, bool)> {
    let value = std::env::var(var).ok().filter(|v| !v.is_empty())?;
    match value.to_ascii_uppercase().as_str() {
        "OFF" => None,
        "WARN" | "ERROR" => Some(("warn", false)),
        "INFO" => Some(("info", false)),
        "DEBUG" => Some(("debug", false)),
        "TRACE" => Some(("trace", false)),
        "JSON" => Some(("trace", true)),
        _ => {
            warn(&format!(
                "{var}={value:?} is not a log level (TRACE, DEBUG, INFO, WARN, ERROR, OFF or JSON): TRACE is used"
            ));
            Some(("trace", false))
        }
    }
}

/// Never global, so dependencies' internals (h2, hyper, sqlx) do not flood the output. The
/// targets are disjoint: `EnvFilter` matches by prefix, and `run_span` does not start `oxid`.
/// `oxid::executor::terraform` relays a terraform child's raw output, as provider stderr is.
fn scoped_filter(oxid: &str, provider: &str) -> EnvFilter {
    EnvFilter::new(format!(
        "warn,oxid={oxid},oxid::executor::terraform={provider},provider_stderr={provider},\
         run_span=off,run_audit=off"
    ))
}

/// `TF_LOG=JSON` lines, with OpenTofu's hclog keys and the event's own fields flattened.
struct Hclog;

impl<S, N> tracing_subscriber::fmt::FormatEvent<S, N> for Hclog
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
    N: for<'a> tracing_subscriber::fmt::FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        _ctx: &tracing_subscriber::fmt::FmtContext<'_, S, N>,
        mut writer: tracing_subscriber::fmt::format::Writer<'_>,
        event: &tracing::Event<'_>,
    ) -> std::fmt::Result {
        let meta = event.metadata();
        let mut fields = HclogFields(serde_json::Map::new());
        event.record(&mut fields);
        let mut line = fields.0;
        let message = line.remove("message").unwrap_or_default();
        let target = meta.target().replace("::", ".");
        let module = match target == "oxid" || target.starts_with("oxid.") {
            true => target,
            false => format!("oxid.{target}"),
        };
        // The hclog keys win over an event field of the same name.
        line.insert(
            "@level".into(),
            meta.level().as_str().to_ascii_lowercase().into(),
        );
        line.insert("@message".into(), message);
        line.insert("@module".into(), module.into());
        line.insert(
            "@timestamp".into(),
            chrono::Local::now()
                .to_rfc3339_opts(chrono::SecondsFormat::Micros, false)
                .into(),
        );
        writeln!(writer, "{}", serde_json::Value::Object(line))
    }
}

struct HclogFields(serde_json::Map<String, serde_json::Value>);

impl tracing::field::Visit for HclogFields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let value = format!("{value:?}");
        self.0.insert(field.name().into(), value.into());
    }
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().into(), value.into());
    }
    fn record_i64(&mut self, field: &tracing::field::Field, value: i64) {
        self.0.insert(field.name().into(), value.into());
    }
    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.0.insert(field.name().into(), value.into());
    }
    fn record_f64(&mut self, field: &tracing::field::Field, value: f64) {
        self.0.insert(field.name().into(), value.into());
    }
    fn record_bool(&mut self, field: &tracing::field::Field, value: bool) {
        self.0.insert(field.name().into(), value.into());
    }
}

/// A console or `--log-file` layer. While exporting, events from the exporter's own threads
/// (its HTTP client's debug lines) stay out of it.
fn local<L>(layer: L, filter: EnvFilter, exporting: bool) -> BoxedLayer
where
    L: Layer<Registry> + Send + Sync + 'static,
{
    use tracing_subscriber::filter::{filter_fn, FilterExt};
    if !exporting {
        return layer.with_filter(filter).boxed();
    }
    let outside_exporter = filter_fn(|_| {
        std::thread::current().name().is_none_or(|name| {
            !name.starts_with("OpenTelemetry.") && name != "reqwest-internal-sync-runtime"
        })
    });
    layer.with_filter(filter.and(outside_exporter)).boxed()
}

/// Flush telemetry, then exit with `code`. Every process exit goes through here.
pub fn exit(code: i32) -> ! {
    shutdown();
    #[allow(clippy::disallowed_methods)]
    std::process::exit(code)
}

/// Flush and stop the exporters, in at most [`otel::FLUSH_CAP`] in all, and print the first
/// export failure. Runs once; later calls do nothing.
pub fn shutdown() {
    otel::shutdown();
}

/// The root span (`oxid`) of the command `command`.
pub fn root_span(provenance: &RunProvenance, command: &str) -> tracing::Span {
    let p = provenance;
    let span = tracing::info_span!(
        target: "run_span",
        "oxid",
        oxid.command = command,
        oxid.invocation_id = p.invocation_id.as_deref(),
        oxid.run.id = tracing::field::Empty,
        oxid.initiator.kind = p.initiator_kind.as_deref(),
        oxid.actor = p.actor.as_deref(),
        oxid.actor.source = p.actor_source.as_deref(),
        oxid.agent = p.agent.as_deref(),
        oxid.agent.session = p.agent_session.as_deref(),
        oxid.ci.system = p.ci_system.as_deref(),
        oxid.ci.run_url = p.ci_run_url.as_deref(),
        oxid.vcs.commit = p.vcs_commit.as_deref(),
        oxid.reason = p.reason.as_deref(),
        oxid.plan.sha256 = p.plan_sha256.as_deref(),
        otel.status_code = tracing::field::Empty,
    );
    otel::adopt_root(&span);
    span
}

/// The root span's trace id, when tracing is on.
pub fn trace_id() -> Option<String> {
    otel::TRACE_ID.get().cloned()
}

/// The W3C `traceparent` of the current span, for `local-exec`'s `TRACEPARENT` (OpenTofu
/// 1.13). `None` until track W builds it (design 0008, section 4).
pub fn traceparent() -> Option<String> {
    None
}

/// The `run.started` audit event, after a run row is written.
pub fn audit_run_started(provenance: &RunProvenance, run_id: &str, operation: &str) {
    let p = provenance;
    // Named: the default name holds the source path, which the log bridge exports.
    tracing::info!(
        name: "run.started",
        target: "run_audit",
        event = "run.started",
        run_id,
        operation,
        oxid.invocation_id = p.invocation_id.as_deref(),
        oxid.initiator.kind = p.initiator_kind.as_deref(),
        oxid.actor = p.actor.as_deref(),
        oxid.actor.source = p.actor_source.as_deref(),
        oxid.agent = p.agent.as_deref(),
        oxid.agent.session = p.agent_session.as_deref(),
        oxid.ci.system = p.ci_system.as_deref(),
        oxid.ci.run_url = p.ci_run_url.as_deref(),
        oxid.vcs.commit = p.vcs_commit.as_deref(),
        oxid.reason = p.reason.as_deref(),
        oxid.plan.sha256 = p.plan_sha256.as_deref(),
    );
}

/// The `run.completed` audit event, when a run is completed (`started`: when it began).
pub fn audit_run_completed(
    run_id: &str,
    operation: &str,
    status: &str,
    error_code: Option<&str>,
    resources_succeeded: i32,
    resources_failed: i32,
    started: Instant,
) {
    tracing::info!(
        name: "run.completed",
        target: "run_audit",
        event = "run.completed",
        run_id,
        operation,
        status,
        error_code,
        resources_succeeded,
        resources_failed,
        duration_ms = started.elapsed().as_millis() as u64,
    );
}

/// One `warning:` line on stderr. Never through `tracing`: it may not be installed yet.
fn warn(message: &str) {
    eprintln!("{} {message}", "warning:".yellow().bold());
}

// ─── OpenTelemetry export ────────────────────────────────────────────────────

mod otel {
    use super::*;

    use opentelemetry::propagation::TextMapPropagator;
    use opentelemetry::trace::{TraceContextExt, TracerProvider as _};
    use opentelemetry_http::{Bytes, HttpClient, HttpError, Request, Response};
    use opentelemetry_otlp::{Protocol, WithExportConfig, WithHttpConfig};
    use opentelemetry_sdk::error::OTelSdkResult;
    use opentelemetry_sdk::logs::SdkLoggerProvider;
    use opentelemetry_sdk::trace::SdkTracerProvider;
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    use tracing_subscriber::filter::Targets;

    /// All of the flush on exit, whatever the collector does.
    pub(super) const FLUSH_CAP: Duration = Duration::from_secs(2);

    /// [`FLUSH_CAP`]; debug builds take `OXID_TEST_FLUSH_CAP_SECS` instead (the tests' way to
    /// check what is sent without a stalled host cutting the flush off).
    fn flush_cap() -> Duration {
        #[cfg(debug_assertions)]
        if let Some(secs) = std::env::var("OXID_TEST_FLUSH_CAP_SECS")
            .ok()
            .and_then(|s| s.parse().ok())
        {
            return Duration::from_secs(secs);
        }
        FLUSH_CAP
    }
    const DEFAULT_TIMEOUT_MS: u64 = 3000;
    const MAX_TIMEOUT_MS: u64 = 10000;

    pub(super) static TRACE_ID: OnceLock<String> = OnceLock::new();

    /// The providers, kept for the life of the process: dropping the last one would run a
    /// second shutdown with no time cap.
    struct Exporters {
        traces: Option<(SdkTracerProvider, String)>,
        logs: Option<(SdkLoggerProvider, String)>,
    }
    static EXPORTERS: OnceLock<Exporters> = OnceLock::new();

    /// The first export failure: `<endpoint> (<kind>)`, never an error text.
    static FAILURE: OnceLock<String> = OnceLock::new();

    /// Spans ended, and spans handed to the exporter: the rest were dropped (the batch queue
    /// was full), which the exit warning counts.
    static ENDED: AtomicU64 = AtomicU64::new(0);
    static SENT: AtomicU64 = AtomicU64::new(0);

    /// The OTLP span exporter, counting what it is given ([`SENT`]).
    #[derive(Debug)]
    struct Counted<E>(E);

    impl<E: opentelemetry_sdk::trace::SpanExporter> opentelemetry_sdk::trace::SpanExporter
        for Counted<E>
    {
        fn export(
            &self,
            batch: Vec<opentelemetry_sdk::trace::SpanData>,
        ) -> impl std::future::Future<Output = OTelSdkResult> + Send {
            SENT.fetch_add(batch.len() as u64, Ordering::Relaxed);
            self.0.export(batch)
        }
        fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
            self.0.shutdown_with_timeout(timeout)
        }
        fn force_flush(&self) -> OTelSdkResult {
            self.0.force_flush()
        }
        fn set_resource(&mut self, resource: &opentelemetry_sdk::Resource) {
            self.0.set_resource(resource)
        }
    }

    /// Counts the spans that end ([`ENDED`]), beside the batch processor.
    #[derive(Debug)]
    struct Ended;

    impl opentelemetry_sdk::trace::SpanProcessor for Ended {
        fn on_start(&self, _: &mut opentelemetry_sdk::trace::Span, _: &opentelemetry::Context) {}
        fn on_end(&self, _: opentelemetry_sdk::trace::SpanData) {
            ENDED.fetch_add(1, Ordering::Relaxed);
        }
        fn force_flush(&self) -> OTelSdkResult {
            Ok(())
        }
        fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
            Ok(())
        }
    }

    /// The one OpenTelemetry warning line a process prints (section 6.11): the first
    /// configuration problem, or else the first export failure.
    pub(super) fn warn_once(message: &str) {
        static WARNED: AtomicBool = AtomicBool::new(false);
        if !WARNED.swap(true, Ordering::SeqCst) {
            warn(message);
        }
    }

    fn env(name: &str) -> Option<String> {
        std::env::var(name).ok().filter(|v| !v.is_empty())
    }

    /// The trace and log layers the environment asks for (section 7.1).
    pub(super) fn layers() -> Vec<BoxedLayer> {
        let mut layers = Vec::new();
        if env("OTEL_SDK_DISABLED").is_some_and(|v| v.eq_ignore_ascii_case("true")) {
            return layers;
        }
        let traces = env("OTEL_TRACES_EXPORTER").as_deref() == Some("otlp");
        let logs = env("OTEL_LOGS_EXPORTER").as_deref() == Some("otlp");
        if !traces && !logs {
            return layers;
        }

        let timeout = Duration::from_millis(
            env("OTEL_EXPORTER_OTLP_TIMEOUT")
                .and_then(|v| v.trim().parse::<u64>().ok())
                .filter(|&ms| ms > 0)
                .unwrap_or(DEFAULT_TIMEOUT_MS)
                .min(MAX_TIMEOUT_MS),
        );
        let ca = match env("OTEL_EXPORTER_OTLP_CERTIFICATE") {
            None => None,
            // `from_pem` would accept anything and fail only at the first export.
            Some(path) => match std::fs::read(path)
                .ok()
                .and_then(|pem| reqwest::Certificate::from_pem_bundle(&pem).ok())
                .filter(|certs| !certs.is_empty())
            {
                Some(certs) => Some(certs),
                None => {
                    warn_once("OpenTelemetry export is off: OTEL_EXPORTER_OTLP_CERTIFICATE is not a readable PEM certificate");
                    return layers;
                }
            },
        };
        let resource = resource();
        let mut exporters = Exporters {
            traces: None,
            logs: None,
        };

        if let Some((endpoint, client)) = traces
            .then(|| signal("TRACES", "traces", timeout, &ca))
            .flatten()
        {
            let built = opentelemetry_otlp::SpanExporter::builder()
                .with_http()
                .with_http_client(client)
                .with_endpoint(endpoint.as_str())
                .with_protocol(Protocol::HttpBinary)
                .with_timeout(timeout)
                .with_retry_policy(opentelemetry_otlp::RetryPolicy::disabled())
                .build();
            match built {
                Ok(exporter) => {
                    use opentelemetry_sdk::trace as sdk;
                    let mut config = sdk::BatchConfigBuilder::default();
                    if queue_size_is_zero(sdk::OTEL_BSP_MAX_QUEUE_SIZE) {
                        // The SDK has already lowered the batch size to that queue size.
                        let batch = env(sdk::OTEL_BSP_MAX_EXPORT_BATCH_SIZE)
                            .and_then(|v| v.parse().ok())
                            .unwrap_or(sdk::OTEL_BSP_MAX_EXPORT_BATCH_SIZE_DEFAULT);
                        config = config
                            .with_max_queue_size(sdk::OTEL_BSP_MAX_QUEUE_SIZE_DEFAULT)
                            .with_max_export_batch_size(batch);
                    }
                    let processor = sdk::BatchSpanProcessor::builder(Counted(exporter))
                        .with_batch_config(config.build())
                        .build();
                    let provider = SdkTracerProvider::builder()
                        .with_span_processor(Ended)
                        .with_span_processor(processor)
                        .with_resource(resource.clone())
                        .build();
                    // Only the span's own fields: no code location, thread or timing attributes.
                    let layer = tracing_opentelemetry::layer()
                        .with_tracer(provider.tracer("oxid"))
                        .with_location(false)
                        .with_threads(false)
                        .with_target(false)
                        .with_level(false)
                        .with_tracked_inactivity(false)
                        .with_filter(Targets::new().with_target("run_span", tracing::Level::INFO));
                    layers.push(layer.boxed());
                    exporters.traces = Some((provider, origin(&endpoint)));
                }
                Err(_) => warn_once(
                    "OpenTelemetry export is off: the OTLP exporter could not be configured",
                ),
            }
        }

        if let Some((endpoint, client)) =
            logs.then(|| signal("LOGS", "logs", timeout, &ca)).flatten()
        {
            let built = opentelemetry_otlp::LogExporter::builder()
                .with_http()
                .with_http_client(client)
                .with_endpoint(endpoint.as_str())
                .with_protocol(Protocol::HttpBinary)
                .with_timeout(timeout)
                .with_retry_policy(opentelemetry_otlp::RetryPolicy::disabled())
                .build();
            match built {
                Ok(exporter) => {
                    use opentelemetry_sdk::logs as sdk;
                    let mut config = sdk::BatchConfigBuilder::default();
                    if queue_size_is_zero(sdk::OTEL_BLRP_MAX_QUEUE_SIZE) {
                        config = config.with_max_queue_size(sdk::OTEL_BLRP_MAX_QUEUE_SIZE_DEFAULT);
                    }
                    let processor = sdk::BatchLogProcessor::builder(exporter)
                        .with_batch_config(config.build())
                        .build();
                    let provider = SdkLoggerProvider::builder()
                        .with_log_processor(processor)
                        .with_resource(resource)
                        .build();
                    let layer =
                        opentelemetry_appender_tracing::layer::OpenTelemetryTracingBridge::new(
                            &provider,
                        )
                        .with_filter(Targets::new().with_target("run_audit", tracing::Level::INFO));
                    layers.push(layer.boxed());
                    exporters.logs = Some((provider, origin(&endpoint)));
                }
                Err(_) => warn_once(
                    "OpenTelemetry export is off: the OTLP exporter could not be configured",
                ),
            }
        }

        let _ = EXPORTERS.set(exporters);
        layers
    }

    /// Whether the queue size variable `name` is 0, which the SDK takes and then drops every
    /// span or record. The specification's valid values are positive, and an invalid one is
    /// warned about and treated as not set (sdk-environment-variables.md): so the default.
    /// Not [`warn_once`]: export goes on, and its failure must still be reported.
    fn queue_size_is_zero(name: &str) -> bool {
        // Parsed as the SDK parses it: anything else it already ignores.
        let zero = env(name).is_some_and(|v| v.parse::<usize>() == Ok(0));
        if zero {
            warn(&format!(
                "{name}=0 is not a valid queue size: the default is used"
            ));
        }
        zero
    }

    /// One signal's endpoint and client, or `None` with one warning when it cannot be exported.
    /// `name` is `TRACES` or `LOGS`, as in the variable names; `path` the default URL path.
    fn signal(
        name: &str,
        path: &str,
        timeout: Duration,
        ca: &Option<Vec<reqwest::Certificate>>,
    ) -> Option<(reqwest::Url, Client)> {
        let protocol = env(&format!("OTEL_EXPORTER_OTLP_{name}_PROTOCOL"))
            .or_else(|| env("OTEL_EXPORTER_OTLP_PROTOCOL"));
        if protocol.is_some_and(|p| p != "http/protobuf") {
            warn_once("OpenTelemetry export is off: oxid supports only the http/protobuf protocol");
            return None;
        }
        let endpoint = match env(&format!("OTEL_EXPORTER_OTLP_{name}_ENDPOINT")) {
            Some(url) => url,
            None => format!(
                "{}/v1/{path}",
                env("OTEL_EXPORTER_OTLP_ENDPOINT")
                    .as_deref()
                    .unwrap_or("http://localhost:4318")
                    .trim_end_matches('/')
            ),
        };
        let endpoint = match reqwest::Url::parse(&endpoint) {
            Ok(url) if matches!(url.scheme(), "http" | "https") && url.host().is_some() => url,
            _ => {
                warn_once(
                    "OpenTelemetry export is off: the OTLP endpoint is not an http or https URL",
                );
                return None;
            }
        };
        // Section 6.9: no credentials in cleartext beyond this machine.
        // Read as the exporter reads them: a per-signal variable, even empty, wins.
        let credentials = std::env::var(format!("OTEL_EXPORTER_OTLP_{name}_HEADERS"))
            .or_else(|_| std::env::var("OTEL_EXPORTER_OTLP_HEADERS"))
            .is_ok_and(|headers| !headers.trim().is_empty())
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            // A query (`?token=`) carries credentials as headers do.
            || endpoint.query().is_some();
        let loopback = endpoint.host_str().is_some_and(|host| {
            host.eq_ignore_ascii_case("localhost")
                || (host.trim_matches(['[', ']']).parse::<std::net::IpAddr>())
                    .is_ok_and(|ip| ip.is_loopback())
        });
        if endpoint.scheme() == "http" && !loopback && credentials {
            warn_once(&format!(
                "OpenTelemetry export is off: credentials would be sent over plain http to {}",
                origin(&endpoint)
            ));
            return None;
        }
        let client = Client {
            loopback,
            timeout,
            ca: ca.clone(),
            origin: origin(&endpoint),
            inner: OnceLock::new(),
        };
        Some((endpoint, client))
    }

    /// `scheme://host:port`, what warnings name: no path, query or userinfo.
    fn origin(url: &reqwest::Url) -> String {
        format!(
            "{}://{}:{}",
            url.scheme(),
            url.host_str().unwrap_or_default(),
            url.port_or_known_default().unwrap_or_default()
        )
    }

    /// `service.name` is `OTEL_SERVICE_NAME` (or the resource attributes' one), else `oxid`.
    fn resource() -> opentelemetry_sdk::Resource {
        let detected = opentelemetry_sdk::Resource::builder().build();
        let named = detected
            .get(&opentelemetry::Key::from_static_str("service.name"))
            .is_some_and(|name| !name.as_str().starts_with("unknown_service"));
        let builder = opentelemetry_sdk::Resource::builder().with_attribute(
            opentelemetry::KeyValue::new("service.version", env!("CARGO_PKG_VERSION")),
        );
        match named {
            true => builder.build(),
            false => builder.with_service_name("oxid").build(),
        }
    }

    /// Parent the root span from `TRACEPARENT`/`TRACESTATE` and keep its trace id. Before
    /// anything enters the span: a started span can no longer take a parent.
    pub(super) fn adopt_root(span: &tracing::Span) {
        if !EXPORTERS.get().is_some_and(|e| e.traces.is_some()) {
            return;
        }
        let carrier: std::collections::HashMap<String, String> =
            [("TRACEPARENT", "traceparent"), ("TRACESTATE", "tracestate")]
                .into_iter()
                .filter_map(|(var, key)| env(var).map(|v| (key.to_string(), v)))
                .collect();
        let parent =
            opentelemetry_sdk::propagation::TraceContextPropagator::new().extract(&carrier);
        // An invalid TRACEPARENT gives an empty context, and so a new root.
        let _ = span.set_parent(parent);
        let context = span.context();
        let span_context = context.span().span_context().clone();
        if span_context.is_valid() {
            let _ = TRACE_ID.set(span_context.trace_id().to_string());
        }
    }

    pub(super) fn shutdown() {
        static DONE: AtomicBool = AtomicBool::new(false);
        let Some(exporters) = EXPORTERS.get() else {
            return;
        };
        if DONE.swap(true, Ordering::SeqCst) {
            return;
        }
        // Each provider shuts down on its own thread, in parallel, so neither uses up the
        // other's time and a hung export thread cannot hold the process.
        let cap = flush_cap();
        let (tx, rx) = std::sync::mpsc::channel::<usize>();
        let mut origins: Vec<&'static str> = Vec::new();
        let mut unfinished: Vec<usize> = Vec::new();
        let mut flush =
            |origin: &'static str, shutdown: Box<dyn FnOnce() -> OTelSdkResult + Send>| {
                let (tx, i) = (tx.clone(), origins.len());
                origins.push(origin);
                let spawned = std::thread::Builder::new().spawn(move || {
                    // Its own cap can run out just before ours (the SDK wraps that timeout).
                    // An export that failed outright was recorded by the client before this
                    // returns, and the first failure is the one kept.
                    if shutdown().is_err() {
                        failed(origin, "timeout");
                    }
                    let _ = tx.send(i);
                });
                if spawned.is_ok() {
                    unfinished.push(i);
                }
            };
        if let Some((provider, origin)) = &exporters.traces {
            let provider = provider.clone();
            flush(
                origin,
                Box::new(move || provider.shutdown_with_timeout(cap)),
            );
        }
        if let Some((provider, origin)) = &exporters.logs {
            let provider = provider.clone();
            flush(
                origin,
                Box::new(move || provider.shutdown_with_timeout(cap)),
            );
        }
        drop(tx);
        let deadline = Instant::now() + cap;
        while !unfinished.is_empty() {
            match rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(i) => unfinished.retain(|&u| u != i),
                Err(_) => break,
            }
        }
        if let Some(&i) = unfinished.first() {
            failed(origins[i], "timeout");
        }
        if let Some(failure) = FAILURE.get() {
            warn_once(&format!(
                "OpenTelemetry export to {failure} failed; some telemetry from this run was not sent"
            ));
        }
        // Only when every export finished: spans a flush cut off are the failure's (above).
        let (ended, sent) = (ENDED.load(Ordering::Relaxed), SENT.load(Ordering::Relaxed));
        if FAILURE.get().is_none() && ended > sent {
            use opentelemetry_sdk::trace as sdk;
            let queue = env(sdk::OTEL_BSP_MAX_QUEUE_SIZE)
                .and_then(|v| v.trim().parse::<usize>().ok())
                .filter(|&n| n > 0)
                .unwrap_or(sdk::OTEL_BSP_MAX_QUEUE_SIZE_DEFAULT);
            warn_once(&format!(
                "OpenTelemetry dropped {} of {ended} spans from this run: they ended faster than \
                 the exporter sent them and its queue of {queue} was full \
                 (OTEL_BSP_MAX_QUEUE_SIZE); set it higher to keep them",
                ended - sent
            ));
        }
    }

    fn failed(origin: &str, kind: &str) {
        let _ = FAILURE.set(format!("{origin} ({kind})"));
    }

    /// The OTLP client: our reqwest 0.12, run to completion on the SDK's export threads (never
    /// a tokio thread). One attempt, no redirects, the response body never read.
    #[derive(Debug)]
    struct Client {
        /// No proxy then: `HTTP_PROXY` would carry the headers off this machine.
        loopback: bool,
        timeout: Duration,
        ca: Option<Vec<reqwest::Certificate>>,
        origin: String,
        /// Built on the first export, on the export thread (never inside a tokio runtime): a
        /// runtime of its own that runs each request on that thread. Not reqwest's blocking
        /// client, whose start-up handshake with its runtime thread could hang the export.
        inner: OnceLock<Option<(tokio::runtime::Runtime, reqwest::Client)>>,
    }

    impl Client {
        fn send(&self, request: Request<Bytes>) -> Result<Response<Bytes>, String> {
            let (runtime, client) = self
                .inner
                .get_or_init(|| {
                    // Windows retries a refused loopback connect for about 2 s, past the flush
                    // cap, so a dead local collector read as a timeout there; a live one
                    // answers at once, so 500 ms is plenty. Elsewhere the connect timeout
                    // also covers an https collector's TLS handshake, and is left as it is.
                    let connect = match self.loopback && cfg!(windows) {
                        true => self.timeout.min(Duration::from_millis(500)),
                        false => self.timeout,
                    };
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .ok()?;
                    let mut builder = reqwest::Client::builder()
                        .timeout(self.timeout)
                        .connect_timeout(connect)
                        .redirect(reqwest::redirect::Policy::none());
                    if self.loopback {
                        builder = builder.no_proxy();
                    }
                    for ca in self.ca.iter().flatten() {
                        builder = builder.add_root_certificate(ca.clone());
                    }
                    let client = runtime.block_on(async { builder.build() }).ok()?;
                    Some((runtime, client))
                })
                .as_ref()
                .ok_or("client")?;
            let (parts, body) = request.into_parts();
            let sent = client
                .request(parts.method, parts.uri.to_string())
                .headers(parts.headers)
                .body(body);
            // In the runtime, to the end: the response is dropped unread there, which closes
            // the connection, whatever the collector sends.
            let status = runtime.block_on(async { sent.send().await.map(|r| r.status()) });
            let status = status.map_err(|e| {
                // A connect that times out (Windows retries a refused SYN for a while)
                // is a connect failure.
                if e.is_connect() {
                    "connect"
                } else if e.is_timeout() {
                    "timeout"
                } else {
                    "invalid response"
                }
            })?;
            if !status.is_success() {
                return Err(format!("HTTP {}", status.as_u16()));
            }
            Response::builder()
                .status(status)
                .body(Bytes::new())
                .map_err(|_| "response".to_string())
        }
    }

    #[async_trait::async_trait]
    impl HttpClient for Client {
        async fn send_bytes(&self, request: Request<Bytes>) -> Result<Response<Bytes>, HttpError> {
            self.send(request).map_err(|kind| {
                failed(&self.origin, &kind);
                HttpError::from(kind)
            })
        }
    }
}
