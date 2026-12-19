//! Logging and OpenTelemetry setup, and the process exit that flushes them (design 0006,
//! section 7).
//!
//! Interface stubs: logging is today's; spans, audit events and export are no-ops.

use tracing_subscriber::EnvFilter;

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

/// Install the tracing subscriber. Exits 1 if `--log-file` cannot be opened.
// `cli`: the block below moved verbatim from main.rs.
pub fn init(cli: &Options) {
    let console_filter = if cli.verbose {
        EnvFilter::new("debug")
    } else {
        EnvFilter::new("warn")
    };

    if let Some(ref log_path) = cli.log_file {
        // Dual-layer: human console + structured JSON file
        use tracing_subscriber::layer::SubscriberExt;
        use tracing_subscriber::util::SubscriberInitExt;
        use tracing_subscriber::Layer;

        let log_dir = std::path::Path::new(log_path)
            .parent()
            .unwrap_or(std::path::Path::new("."));
        let log_name = std::path::Path::new(log_path)
            .file_name()
            .unwrap_or(std::ffi::OsStr::new("oxid.log"));

        // Owner-only: logs can hold resource values.
        let file_appender = private_fs::create_dir(log_dir)
            .and_then(|_| private_fs::open_append(&log_dir.join(log_name)))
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
            .with_writer(file_appender);

        let console_layer = tracing_subscriber::fmt::layer()
            .with_target(false)
            .with_ansi(!cli.no_color)
            .with_writer(std::io::stderr);

        let file_filter = EnvFilter::new("info");

        tracing_subscriber::registry()
            .with(console_layer.with_filter(console_filter))
            .with(file_layer.with_filter(file_filter))
            .init();
    } else {
        // Console only
        tracing_subscriber::fmt()
            .with_env_filter(console_filter)
            .with_target(false)
            .with_ansi(!cli.no_color)
            .with_writer(std::io::stderr)
            .init();
    };
}

/// Flush telemetry, then exit with `code`. Every process exit goes through here.
pub fn exit(code: i32) -> ! {
    shutdown();
    #[allow(clippy::disallowed_methods)]
    std::process::exit(code)
}

/// Flush and stop the exporters.
pub fn shutdown() {}

/// The root span (`oxid`) of the command `command`.
pub fn root_span(_provenance: &RunProvenance, _command: &str) -> tracing::Span {
    tracing::Span::none()
}

/// The root span's trace id, when tracing is on.
pub fn trace_id() -> Option<String> {
    None
}

/// The `run.started` audit event, after a run row is written.
pub fn audit_run_started(_provenance: &RunProvenance, _run_id: &str, _operation: &str) {}

/// The `run.completed` audit event, when a run is completed (`started`: when it began).
pub fn audit_run_completed(
    _run_id: &str,
    _operation: &str,
    _status: &str,
    _error_code: Option<&str>,
    _resources_succeeded: i32,
    _resources_failed: i32,
    _started: std::time::Instant,
) {
}
