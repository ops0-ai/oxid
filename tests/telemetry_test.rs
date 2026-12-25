//! OpenTelemetry export (design 0006, section 10.5) against a collector served by the test
//! itself on 127.0.0.1: good, dead, black-hole and hostile ones. Offline: the runs use only
//! `terraform_data`, under an empty environment plus the variables each test sets.

#[allow(dead_code)]
mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{any_value, KeyValue};
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use opentelemetry_proto::tonic::trace::v1::Span;
use prost014::Message;

const CANARY: &str = "CANARY-7f3a91c2";
const TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

// ─── Test collector ──────────────────────────────────────────────────────────

/// How the collector answers each request.
#[derive(Clone, Copy, Debug)]
enum Answer {
    Ok,
    Status(u16),
    /// 429 with `Retry-After: 3600`
    Throttle,
    /// 301 to this port
    Redirect(u16),
    /// Reads the request and never answers.
    BlackHole,
    /// 200 with a 1 GB body, written until the client hangs up.
    Huge,
    /// Not HTTP at all.
    Garbage,
}

/// Each request's path and body.
type Requests = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

struct Collector {
    port: u16,
    requests: Requests,
    connections: Arc<AtomicUsize>,
    body_bytes_written: Arc<AtomicU64>,
}

impl Collector {
    fn start(answer: Answer) -> Collector {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let collector = Collector {
            port: listener.local_addr().unwrap().port(),
            requests: Arc::default(),
            connections: Arc::default(),
            body_bytes_written: Arc::default(),
        };
        let (requests, connections, written) = (
            Arc::clone(&collector.requests),
            Arc::clone(&collector.connections),
            Arc::clone(&collector.body_bytes_written),
        );
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                connections.fetch_add(1, Ordering::SeqCst);
                let (requests, written) = (Arc::clone(&requests), Arc::clone(&written));
                std::thread::spawn(move || serve(stream, answer, &requests, &written));
            }
        });
        collector
    }

    fn endpoint(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    fn requests(&self) -> Vec<(String, Vec<u8>)> {
        self.requests.lock().unwrap().clone()
    }

    fn spans(&self) -> Vec<Span> {
        let requests = self.requests();
        let bodies = requests.iter().filter(|(path, _)| path == "/v1/traces");
        bodies
            .flat_map(|(_, body)| {
                ExportTraceServiceRequest::decode(&body[..])
                    .unwrap()
                    .resource_spans
            })
            .flat_map(|r| r.scope_spans)
            .flat_map(|s| s.spans)
            .collect()
    }

    fn logs(&self) -> Vec<LogRecord> {
        let requests = self.requests();
        let bodies = requests.iter().filter(|(path, _)| path == "/v1/logs");
        bodies
            .flat_map(|(_, body)| {
                ExportLogsServiceRequest::decode(&body[..])
                    .unwrap()
                    .resource_logs
            })
            .flat_map(|r| r.scope_logs)
            .flat_map(|s| s.log_records)
            .collect()
    }
}

/// HTTP/1.1 with `Content-Length` bodies, as the OTLP client sends them; keep-alive.
fn serve(
    stream: TcpStream,
    answer: Answer,
    requests: &Mutex<Vec<(String, Vec<u8>)>>,
    written: &AtomicU64,
) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(60)));
    let mut writer = stream.try_clone().unwrap();
    let mut reader = BufReader::new(stream);
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            return;
        }
        let path = line
            .split_whitespace()
            .nth(1)
            .unwrap_or_default()
            .to_string();
        let mut length = 0;
        loop {
            let mut header = String::new();
            if reader.read_line(&mut header).unwrap_or(0) == 0 {
                return;
            }
            if header == "\r\n" {
                break;
            }
            if let Some((name, value)) = header.split_once(':') {
                if name.eq_ignore_ascii_case("content-length") {
                    length = value.trim().parse().unwrap_or(0);
                }
            }
        }
        let mut body = vec![0; length];
        if reader.read_exact(&mut body).is_err() {
            return;
        }
        requests.lock().unwrap().push((path, body));
        let reply = match answer {
            Answer::Ok => "HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n".to_string(),
            Answer::Status(code) => format!("HTTP/1.1 {code} Error\r\ncontent-length: 0\r\n\r\n"),
            Answer::Throttle => {
                "HTTP/1.1 429 Too Many Requests\r\nretry-after: 3600\r\ncontent-length: 0\r\n\r\n"
                    .to_string()
            }
            Answer::Redirect(port) => format!(
                "HTTP/1.1 301 Moved Permanently\r\nlocation: http://127.0.0.1:{port}/v1/traces\r\ncontent-length: 0\r\n\r\n"
            ),
            Answer::BlackHole => {
                std::thread::sleep(Duration::from_secs(120));
                return;
            }
            Answer::Huge => {
                let head = "HTTP/1.1 200 OK\r\ncontent-length: 1073741824\r\n\r\n";
                if writer.write_all(head.as_bytes()).is_err() {
                    return;
                }
                let chunk = vec![b'x'; 16 * 1024];
                while written.load(Ordering::SeqCst) < 1 << 30 {
                    match writer.write(&chunk) {
                        Ok(0) | Err(_) => return,
                        Ok(n) => written.fetch_add(n as u64, Ordering::SeqCst),
                    };
                }
                return;
            }
            Answer::Garbage => {
                let _ = writer.write_all(b"garbage garbage\r\n\r\n");
                return;
            }
        };
        if writer.write_all(reply.as_bytes()).is_err() {
            return;
        }
    }
}

/// Held by every test: they run one at a time, so those that measure time are not loaded by
/// the others.
static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

/// A port nothing listens on.
fn dead_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

// ─── Running oxid ────────────────────────────────────────────────────────────

/// `n` independent `terraform_data` resources, plus `extra` configuration; initialized.
fn workspace(n: usize, extra: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let mut config = String::from(extra);
    for i in 0..n {
        config.push_str(&format!(
            "resource \"terraform_data\" \"r{i}\" {{\n  input = \"{CANARY}\"\n}}\n"
        ));
    }
    std::fs::write(dir.path().join("main.tf"), config).unwrap();
    succeeded(&oxid(dir.path(), &["init"], &[]).0);
    dir
}

/// `oxid -c . -w .oxid <args>` with only `HOME`, `PATH`, `NO_COLOR` and `env` set.
fn oxid(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> (Output, Duration) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(dir)
        .env_clear()
        .envs(common::system_env())
        .env("HOME", dir)
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("NO_COLOR", "1")
        .args(["-c", ".", "-w", ".oxid"])
        .args(args)
        .stdin(Stdio::null());
    for (k, v) in env {
        cmd.env(k, v);
    }
    let start = Instant::now();
    let output = cmd.output().unwrap();
    (output, start.elapsed())
}

fn apply(dir: &Path, env: &[(&str, &str)]) -> (Output, Duration) {
    oxid(dir, &["apply", "--auto-approve"], env)
}

fn stderr(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

#[track_caller]
fn succeeded(o: &Output) {
    assert!(
        o.status.success(),
        "oxid failed ({}):\n{}{}",
        o.status,
        String::from_utf8_lossy(&o.stdout),
        stderr(o)
    );
}

fn warnings(o: &Output) -> usize {
    stderr(o).lines().filter(|l| l.contains("warning:")).count()
}

/// Both signals on, to `endpoint`. The flush at exit and each export may take up to 60 s and
/// 10 s (debug builds; 2 s and 3 s by default), so what a stalled host sends still arrives and
/// the assertions on it do not depend on export latency. [`real_caps`] restores the defaults.
fn otel_env(endpoint: &str) -> Vec<(&'static str, String)> {
    vec![
        ("OTEL_TRACES_EXPORTER", "otlp".to_string()),
        ("OTEL_LOGS_EXPORTER", "otlp".to_string()),
        ("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint.to_string()),
        ("OXID_TEST_FLUSH_CAP_SECS", "60".to_string()),
        ("OTEL_EXPORTER_OTLP_TIMEOUT", "10000".to_string()),
    ]
}

/// `env` with oxid's own flush cap and export timeout, for the tests that measure them.
fn real_caps(mut env: Vec<(&'static str, String)>) -> Vec<(&'static str, String)> {
    env.retain(|(k, _)| {
        !matches!(
            *k,
            "OXID_TEST_FLUSH_CAP_SECS" | "OTEL_EXPORTER_OTLP_TIMEOUT"
        )
    });
    env
}

fn refs<'a>(env: &'a [(&'static str, String)]) -> Vec<(&'static str, &'a str)> {
    env.iter().map(|(k, v)| (*k, v.as_str())).collect()
}

fn attr(attributes: &[KeyValue], key: &str) -> Option<String> {
    let value = attributes
        .iter()
        .find(|kv| kv.key == key)?
        .value
        .as_ref()?
        .value
        .as_ref()?;
    Some(match value {
        any_value::Value::StringValue(s) => s.clone(),
        any_value::Value::BoolValue(b) => b.to_string(),
        any_value::Value::IntValue(i) => i.to_string(),
        other => format!("{other:?}"),
    })
}

// ─── Tests ───────────────────────────────────────────────────────────────────

/// Attribute keys the spans may carry (design 0006, 7.2).
const SPAN_KEYS: &[&str] = &[
    "oxid.command",
    "oxid.invocation_id",
    "oxid.run.id",
    "oxid.initiator.kind",
    "oxid.actor",
    "oxid.actor.source",
    "oxid.agent",
    "oxid.agent.session",
    "oxid.ci.system",
    "oxid.ci.run_url",
    "oxid.vcs.commit",
    "oxid.reason",
    "oxid.plan.sha256",
    "oxid.plan.mode",
    "oxid.plan.refresh",
    "oxid.apply.mode",
    "oxid.provider.source",
    "oxid.provider_config.address",
    "oxid.resource_instance.address",
    "oxid.action",
    "oxid.status",
];

/// Attribute keys the audit log records may carry (7.3): the root's, plus these.
const LOG_KEYS: &[&str] = &[
    "event",
    "run_id",
    "operation",
    "status",
    "error_code",
    "resources_succeeded",
    "resources_failed",
    "duration_ms",
];

#[test]
fn test_otel_good_collector_receives_spans_and_audit_events() {
    let _serial = serial();
    let collector = Collector::start(Answer::Ok);
    let dir = workspace(2, "");
    let mut env = otel_env(&collector.endpoint());
    env.push(("TRACEPARENT", TRACEPARENT.to_string()));
    let (o, _) = apply(dir.path(), &refs(&env));
    succeeded(&o);
    assert_eq!(warnings(&o), 0, "{}", stderr(&o));

    let spans = collector.spans();
    let named = |name: &str| spans.iter().filter(|s| s.name == name).collect::<Vec<_>>();
    let root = named("oxid");
    assert_eq!(root.len(), 1, "{spans:#?}");
    let root = root[0];
    // TRACEPARENT is the root's parent, and so the trace of every span.
    assert_eq!(hex::encode(&root.parent_span_id), "00f067aa0ba902b7");
    for span in &spans {
        assert_eq!(
            hex::encode(&span.trace_id),
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
    }
    assert_eq!(
        attr(&root.attributes, "oxid.command").as_deref(),
        Some("apply")
    );
    assert_ne!(root.status.as_ref().map(|s| s.code), Some(2), "not ERROR");

    let plan = named("Plan phase");
    assert_eq!(plan.len(), 1);
    assert_eq!(
        attr(&plan[0].attributes, "oxid.plan.mode").as_deref(),
        Some("normal")
    );
    assert_eq!(
        attr(&plan[0].attributes, "oxid.plan.refresh").as_deref(),
        Some("true")
    );
    assert_eq!(plan[0].parent_span_id, root.span_id);
    let phase = named("Apply phase");
    assert_eq!(phase.len(), 1);
    assert_eq!(
        attr(&phase[0].attributes, "oxid.apply.mode").as_deref(),
        Some("apply")
    );

    let planned = named("Plan resource instance changes");
    assert_eq!(planned.len(), 2, "{spans:#?}");
    assert!(planned.iter().all(|s| s.parent_span_id == plan[0].span_id));
    let applied = named("Apply resource instance changes");
    assert_eq!(applied.len(), 2, "{spans:#?}");
    for span in &applied {
        assert_eq!(span.parent_span_id, phase[0].span_id);
        let address = attr(&span.attributes, "oxid.resource_instance.address").unwrap();
        assert!(address.starts_with("terraform_data.r"), "{address}");
        assert_eq!(
            attr(&span.attributes, "oxid.action").as_deref(),
            Some("create")
        );
        assert_eq!(
            attr(&span.attributes, "oxid.status").as_deref(),
            Some("succeeded")
        );
    }
    for span in &spans {
        for kv in &span.attributes {
            assert!(
                SPAN_KEYS.contains(&kv.key.as_str()),
                "{} on {}",
                kv.key,
                span.name
            );
        }
        assert!(span.events.is_empty(), "no events are bridged: {span:#?}");
    }

    let logs = collector.logs();
    let event = |name: &str| {
        let found: Vec<_> = (logs.iter())
            .filter(|l| attr(&l.attributes, "event").as_deref() == Some(name))
            .collect();
        assert_eq!(found.len(), 1, "{name}: {logs:#?}");
        found[0]
    };
    let started = event("run.started");
    let completed = event("run.completed");
    // Named, not tracing's default `event <source path>:<line>`.
    assert_eq!(started.event_name, "run.started");
    assert_eq!(completed.event_name, "run.completed");
    assert_eq!(
        attr(&started.attributes, "operation").as_deref(),
        Some("apply")
    );
    assert_eq!(
        attr(&completed.attributes, "status").as_deref(),
        Some("succeeded")
    );
    assert_eq!(
        attr(&completed.attributes, "resources_succeeded").as_deref(),
        Some("2")
    );
    let run_id = attr(&started.attributes, "run_id").unwrap();
    assert_eq!(attr(&completed.attributes, "run_id"), Some(run_id));
    // The bridge puts the records in the run's trace.
    assert_eq!(
        hex::encode(&started.trace_id),
        "4bf92f3577b34da6a3ce929d0e0e4736"
    );
    for record in &logs {
        for kv in &record.attributes {
            let key = kv.key.as_str();
            assert!(LOG_KEYS.contains(&key) || SPAN_KEYS.contains(&key), "{key}");
        }
    }

    // Attribute values never leave the process.
    for (_, body) in collector.requests() {
        assert!(!String::from_utf8_lossy(&body).contains(CANARY));
    }
}

#[test]
fn test_otel_failed_node_span_carries_error_code_only() {
    let _serial = serial();
    let collector = Collector::start(Answer::Ok);
    let dir = workspace(
        0,
        &format!(
            r#"resource "terraform_data" "bad" {{
  input = "x"
  lifecycle {{
    postcondition {{
      condition     = self.output == "y"
      error_message = "{CANARY} postcondition"
    }}
  }}
}}
"#
        ),
    );
    let (o, _) = apply(dir.path(), &refs(&otel_env(&collector.endpoint())));
    assert_eq!(o.status.code(), Some(1), "{}", stderr(&o));

    let spans = collector.spans();
    let root = spans.iter().find(|s| s.name == "oxid");
    let root = root.unwrap_or_else(|| panic!("the root is exported: {spans:#?}"));
    // The failed run's root is an error too, with no message.
    let status = root.status.as_ref().unwrap();
    assert_eq!((status.code, status.message.as_str()), (2, ""), "ERROR");
    let failed: Vec<_> = (spans.iter())
        .filter(|s| s.name == "Apply resource instance changes")
        .collect();
    assert_eq!(failed.len(), 1, "{spans:#?}");
    assert_eq!(
        attr(&failed[0].attributes, "oxid.status").as_deref(),
        Some("failed")
    );
    let status = failed[0].status.as_ref().unwrap();
    assert_eq!(status.code, 2, "ERROR");
    assert_eq!(status.message, "");
    for (_, body) in collector.requests() {
        assert!(!String::from_utf8_lossy(&body).contains(CANARY));
    }
}

#[test]
fn test_otel_off_makes_no_connection_and_leaves_stderr_alone() {
    let _serial = serial();
    let collector = Collector::start(Answer::Ok);
    let endpoint = collector.endpoint();
    let (baseline, _) = apply(workspace(2, "").path(), &[]);
    succeeded(&baseline);
    for env in [
        vec![("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint.as_str())],
        vec![
            ("OTEL_TRACES_EXPORTER", "otlp"),
            ("OTEL_LOGS_EXPORTER", "otlp"),
            ("OTEL_SDK_DISABLED", "true"),
            ("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint.as_str()),
        ],
        vec![
            ("OTEL_TRACES_EXPORTER", "console"),
            ("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint.as_str()),
        ],
    ] {
        let (o, _) = apply(workspace(2, "").path(), &env);
        succeeded(&o);
        assert_eq!(o.stderr, baseline.stderr, "{env:?}");
    }
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(collector.connections.load(Ordering::SeqCst), 0);
}

#[test]
fn test_otel_console_shows_no_spans_and_log_file_gains_them() {
    let _serial = serial();
    let collector = Collector::start(Answer::Ok);
    let dir = workspace(1, "");
    let log = dir.path().join("oxid.log");
    let log_arg = log.to_str().unwrap();
    // OTEL off: `--log-file` gains the span keys and the audit events (7.3).
    let (o, _) = oxid(
        dir.path(),
        &["--log-file", log_arg, "apply", "--auto-approve"],
        &[],
    );
    succeeded(&o);
    let lines: Vec<serde_json::Value> = std::fs::read_to_string(&log)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    for line in &lines {
        for key in ["timestamp", "level", "fields", "target"] {
            assert!(line.get(key).is_some(), "{key} in {line}");
        }
    }
    assert!(
        lines.iter().any(|l| l["fields"]["event"] == "run.started"),
        "{lines:#?}"
    );
    assert!(lines
        .iter()
        .any(|l| l["fields"]["event"] == "run.completed"));
    assert!(lines
        .iter()
        .any(|l| l["span"]["name"] == "oxid" || l["spans"][0]["name"] == "oxid"));

    // OTEL on, `--verbose`: the console never shows the spans or the audit events.
    let (o, _) = oxid(
        dir.path(),
        &[
            "--verbose",
            "--log-file",
            log_arg,
            "destroy",
            "--auto-approve",
        ],
        &refs(&otel_env(&collector.endpoint())),
    );
    succeeded(&o);
    let err = stderr(&o);
    let port = collector.port.to_string();
    for needle in [
        port.as_str(),
        "oxid{",
        "phase",
        "resource instance",
        "run.started",
        "run_audit",
        "run_span",
    ] {
        assert!(!err.contains(needle), "{needle} on the console:\n{err}");
    }
    assert!(collector.spans().iter().any(|s| s.name == "oxid"));
}

#[test]
fn test_otel_dead_collector_adds_no_time_and_one_warning() {
    let _serial = serial();
    let port = dead_port();
    let (off, off_time) = apply(workspace(2, "").path(), &[]);
    succeeded(&off);
    let (o, time) = apply(
        workspace(2, "").path(),
        &refs(&real_caps(otel_env(&format!("http://127.0.0.1:{port}")))),
    );
    succeeded(&o);
    assert_eq!(o.stdout.len(), off.stdout.len());
    assert_eq!(warnings(&o), 1, "{}", stderr(&o));
    assert!(
        stderr(&o).contains(&format!(
            "OpenTelemetry export to http://127.0.0.1:{port} (connect) failed"
        )),
        "{}",
        stderr(&o)
    );
    assert!(
        time <= off_time + Duration::from_secs(2),
        "{time:?} against {off_time:?}"
    );
}

#[test]
fn test_otel_black_hole_collector_is_capped() {
    let _serial = serial();
    let collector = Collector::start(Answer::BlackHole);
    let (off, off_time) = apply(workspace(300, "").path(), &[]);
    succeeded(&off);
    let (o, time) = apply(
        workspace(300, "").path(),
        &refs(&real_caps(otel_env(&collector.endpoint()))),
    );
    succeeded(&o);
    assert_eq!(warnings(&o), 1, "{}", stderr(&o));
    assert!(stderr(&o).contains("(timeout) failed"), "{}", stderr(&o));
    // The run itself is not held up (within 10%), and the flush adds at most its 2 s cap (plus
    // 1 s for a CI runner's scheduling: 2.5 s was missed by 10 ms there).
    let bound = off_time.mul_f64(1.1) + Duration::from_millis(3000);
    assert!(time <= bound, "{time:?} against {off_time:?}");
}

#[test]
fn test_otel_hostile_collectors_never_change_the_run() {
    let _serial = serial();
    let (off, _) = apply(workspace(2, "").path(), &[]);
    succeeded(&off);
    let elsewhere = Collector::start(Answer::Ok);
    for answer in [
        Answer::Status(500),
        Answer::Throttle,
        Answer::Redirect(elsewhere.port),
        Answer::Huge,
        Answer::Garbage,
    ] {
        let collector = Collector::start(answer);
        let (o, _) = apply(
            workspace(2, "").path(),
            &refs(&otel_env(&collector.endpoint())),
        );
        succeeded(&o);
        assert_eq!(o.stdout.len(), off.stdout.len(), "{answer:?}");
        // A 200 with a body nobody reads is a success; every other answer is one warning, and
        // never a timeout: the answer is taken as it comes (no Retry-After wait, no body read),
        // so nothing holds the run up.
        let expected = usize::from(!matches!(answer, Answer::Huge));
        assert_eq!(warnings(&o), expected, "{answer:?}: {}", stderr(&o));
        assert!(
            !stderr(&o).contains("(timeout)"),
            "{answer:?}: {}",
            stderr(&o)
        );
        // One attempt per batch: a small run is one batch per signal, never retried.
        let requests = collector.requests();
        for path in ["/v1/traces", "/v1/logs"] {
            let sent = requests.iter().filter(|(p, _)| p == path).count();
            assert_eq!(sent, 1, "{answer:?}: {path}");
        }
        // Not followed, so the headers cannot go to another host.
        assert_eq!(elsewhere.connections.load(Ordering::SeqCst), 0);
        // The body is never read: the client hangs up after the status line. Socket buffers
        // take a few MB on Linux before any read, so allow for them, far below the 1 GB body.
        let written = collector.body_bytes_written.load(Ordering::SeqCst);
        assert!(
            written < 64 << 20,
            "{written} bytes of the body were written"
        );
    }
}

#[test]
fn test_otel_cleartext_credentials_disable_export() {
    let _serial = serial();
    // Never contacted: export is off before any connection.
    let mut env = otel_env("http://192.0.2.1:4318");
    env.push((
        "OTEL_EXPORTER_OTLP_HEADERS",
        format!("authorization=Bearer%20{CANARY}"),
    ));
    let (o, time) = apply(workspace(1, "").path(), &refs(&env));
    succeeded(&o);
    let err = stderr(&o);
    assert_eq!(warnings(&o), 1, "{err}");
    assert!(err.contains("plain http to http://192.0.2.1:4318"), "{err}");
    assert!(!err.contains(CANARY));
    assert!(time < Duration::from_secs(30));

    // Loopback with headers exports, and the headers arrive.
    let collector = Collector::start(Answer::Ok);
    let mut env = otel_env(&collector.endpoint());
    env.push(("OTEL_EXPORTER_OTLP_HEADERS", "x-test=1".to_string()));
    let (o, _) = apply(workspace(1, "").path(), &refs(&env));
    succeeded(&o);
    assert_eq!(warnings(&o), 0, "{}", stderr(&o));
    assert!(collector.spans().iter().any(|s| s.name == "oxid"));

    // Credentials in the URL count too.
    let env = otel_env("http://user:secret@192.0.2.1:4318");
    let (o, _) = apply(workspace(1, "").path(), &refs(&env));
    succeeded(&o);
    assert_eq!(warnings(&o), 1, "{}", stderr(&o));
    assert!(stderr(&o).contains("plain http"), "{}", stderr(&o));
    assert!(!stderr(&o).contains("secret"));

    // So does a query string.
    let env = otel_env(&format!("http://192.0.2.1:4318/?token={CANARY}"));
    let (o, _) = apply(workspace(1, "").path(), &refs(&env));
    succeeded(&o);
    assert_eq!(warnings(&o), 1, "{}", stderr(&o));
    assert!(stderr(&o).contains("plain http"), "{}", stderr(&o));
    assert!(!stderr(&o).contains(CANARY));
}

#[test]
fn test_otel_certificate_that_is_not_pem_is_one_warning() {
    let _serial = serial();
    let collector = Collector::start(Answer::Ok);
    let dir = workspace(1, "");
    let ca = dir.path().join("ca.pem");
    std::fs::write(&ca, "not a certificate").unwrap();
    let mut env = otel_env(&collector.endpoint());
    env.push((
        "OTEL_EXPORTER_OTLP_CERTIFICATE",
        ca.to_str().unwrap().to_string(),
    ));
    let (o, _) = apply(dir.path(), &refs(&env));
    succeeded(&o);
    assert_eq!(warnings(&o), 1, "{}", stderr(&o));
    assert!(stderr(&o).contains("OTEL_EXPORTER_OTLP_CERTIFICATE"));
    assert_eq!(collector.connections.load(Ordering::SeqCst), 0);
}

#[test]
fn test_otel_unsupported_protocol_is_one_warning() {
    let _serial = serial();
    let collector = Collector::start(Answer::Ok);
    let mut env = otel_env(&collector.endpoint());
    env.push(("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc".to_string()));
    let (o, _) = apply(workspace(1, "").path(), &refs(&env));
    succeeded(&o);
    assert_eq!(warnings(&o), 1, "{}", stderr(&o));
    assert!(stderr(&o).contains("http/protobuf"));
    assert_eq!(collector.connections.load(Ordering::SeqCst), 0);

    // Traces refused, logs failing too: still one line for the process.
    let dead = format!("http://127.0.0.1:{}", dead_port());
    let mut env = otel_env(&dead);
    env.push(("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", "grpc".to_string()));
    let (o, _) = apply(workspace(1, "").path(), &refs(&env));
    succeeded(&o);
    assert_eq!(warnings(&o), 1, "{}", stderr(&o));
}

#[test]
fn test_otel_per_signal_endpoint_and_invalid_traceparent() {
    let _serial = serial();
    let collector = Collector::start(Answer::Ok);
    let endpoint = format!("{}/custom/traces", collector.endpoint());
    let env = [
        ("OTEL_TRACES_EXPORTER", "otlp"),
        ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", endpoint.as_str()),
        ("TRACEPARENT", "garbage"),
    ];
    let (o, _) = apply(workspace(1, "").path(), &env);
    succeeded(&o);
    assert_eq!(warnings(&o), 0, "{}", stderr(&o));
    // Used as given, with no `/v1/traces` added.
    let requests = collector.requests();
    assert!(!requests.is_empty());
    assert!(requests.iter().all(|(p, _)| p == "/custom/traces"));
    let spans: Vec<Span> = (requests.iter())
        .flat_map(|(_, b)| {
            ExportTraceServiceRequest::decode(&b[..])
                .unwrap()
                .resource_spans
        })
        .flat_map(|r| r.scope_spans)
        .flat_map(|s| s.spans)
        .collect();
    // An invalid TRACEPARENT is ignored: a new root.
    let root = spans.iter().find(|s| s.name == "oxid").unwrap();
    assert!(root.parent_span_id.is_empty());
    assert_ne!(hex::encode(&root.trace_id), "0".repeat(32));
}

/// The root span of a command: its status for a refused run and for an exit status, and its
/// `oxid.command` for a subcommand.
#[test]
fn test_otel_root_span_status_and_command() {
    let _serial = serial();
    let collector = Collector::start(Answer::Ok);
    let env = otel_env(&collector.endpoint());
    let dir = workspace(1, "");
    let d = dir.path();
    let root = |args: &[&str], code: i32| {
        let before = collector.spans().len();
        let (o, _) = oxid(d, args, &refs(&env));
        assert_eq!(o.status.code(), Some(code), "{args:?}: {}", stderr(&o));
        let spans = collector.spans();
        let roots: Vec<Span> = (spans[before..].iter())
            .filter(|s| s.name == "oxid")
            .cloned()
            .collect();
        assert_eq!(roots.len(), 1, "{args:?}: {spans:#?}");
        roots[0].clone()
    };
    let error = |span: &Span| span.status.as_ref().is_some_and(|s| s.code == 2);

    // Changes under -detailed-exitcode: exit status 2, not an error.
    let span = root(&["plan", "-detailed-exitcode"], 2);
    assert!(!error(&span), "{span:#?}");
    // Refused (the configuration changed since the saved plan): an error.
    succeeded(&oxid(d, &["plan", "-out", "p.bin"], &[]).0);
    std::fs::write(
        d.join("vars.tf"),
        "variable \"v\" {\n  default = \"x\"\n}\n",
    )
    .unwrap();
    let span = root(&["apply", "p.bin"], 1);
    assert!(error(&span), "{span:#?}");
    std::fs::remove_file(d.join("vars.tf")).unwrap();

    succeeded(&apply(d, &[]).0);
    let span = root(&["state", "rm", "terraform_data.r0"], 0);
    assert_eq!(
        attr(&span.attributes, "oxid.command").as_deref(),
        Some("state rm")
    );
    assert!(!error(&span), "{span:#?}");
}

/// A queue size of 0 is invalid (the specification's valid values are positive): a warning for
/// each, and the default queue, so the spans and events are still exported.
#[test]
fn test_otel_zero_queue_size_is_one_warning_and_the_default() {
    let _serial = serial();
    let collector = Collector::start(Answer::Ok);
    let mut env = otel_env(&collector.endpoint());
    env.push(("OTEL_BSP_MAX_QUEUE_SIZE", "0".to_string()));
    env.push(("OTEL_BLRP_MAX_QUEUE_SIZE", "0".to_string()));
    let (o, _) = apply(workspace(3, "").path(), &refs(&env));
    succeeded(&o);
    assert_eq!(warnings(&o), 2, "{}", stderr(&o));
    assert!(
        stderr(&o).contains("OTEL_BSP_MAX_QUEUE_SIZE=0")
            && stderr(&o).contains("OTEL_BLRP_MAX_QUEUE_SIZE=0"),
        "{}",
        stderr(&o)
    );
    let spans = collector.spans();
    assert!(spans.iter().any(|s| s.name == "oxid"));
    // Batched as by default (512 a request), not one request per span.
    let requests = (collector.requests().iter())
        .filter(|(p, _)| p == "/v1/traces")
        .count();
    assert!(
        spans.len() >= 8 && requests <= 2,
        "{requests} for {}",
        spans.len()
    );
    assert!(!collector.logs().is_empty());
}

// ─── TF_LOG (design 0007, 5.10; design 0006, 10.5.8) ─────────────────────────

/// `OXID_RUN_CONTEXT` that is not an object: one of today's warnings, through `tracing`.
const TODAYS_WARNING: (&str, &str) = ("OXID_RUN_CONTEXT", "not json");

/// stderr without the timestamps that start `tracing`'s lines.
fn untimed(o: &Output) -> String {
    let err = stderr(o);
    let lines: Vec<&str> = err
        .lines()
        .map(|l| match l.split_once(' ') {
            Some((ts, rest)) if ts.starts_with("20") && ts.ends_with('Z') => rest.trim_start(),
            _ => l,
        })
        .collect();
    lines.join("\n")
}

#[test]
fn test_tf_log_levels_select_what_is_shown() {
    let _serial = serial();
    let run = |env: &[(&str, &str)]| {
        let (o, _) = apply(workspace(1, "").path(), env);
        succeeded(&o);
        untimed(&o)
    };
    let info = run(&[("TF_LOG", "INFO")]);
    assert!(info.contains("Detected HCL mode"), "{info}");
    assert!(!info.contains("Node completed"), "{info}");
    for level in ["debug", "TRACE"] {
        let err = run(&[("TF_LOG", level)]);
        assert!(err.contains("Node completed"), "{level}: {err}");
        assert!(!err.contains("warning:"), "{level}: {err}");
    }
    let bogus = run(&[("TF_LOG", "LOUD")]);
    assert!(bogus.contains("Node completed"), "{bogus}");
    assert_eq!(bogus.matches("warning:").count(), 1, "{bogus}");
    assert!(bogus.contains("TF_LOG=\"LOUD\""), "{bogus}");

    // A level below warn never hides today's warnings: stderr is as without TF_LOG.
    let today = run(&[TODAYS_WARNING]);
    assert!(today.contains("OXID_RUN_CONTEXT ignored"), "{today}");
    for level in ["WARN", "error", "OFF", ""] {
        assert_eq!(run(&[TODAYS_WARNING, ("TF_LOG", level)]), today, "{level}");
    }
}

#[test]
fn test_tf_log_json_lines_carry_hclog_keys() {
    let _serial = serial();
    let (o, _) = apply(
        workspace(1, "").path(),
        &[("TF_LOG", "json"), TODAYS_WARNING],
    );
    succeeded(&o);
    let lines: Vec<serde_json::Value> = stderr(&o)
        .lines()
        .filter(|l| l.starts_with('{'))
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    for line in &lines {
        for key in ["@level", "@message", "@module", "@timestamp"] {
            assert!(line.get(key).is_some(), "{key} in {line}");
        }
        let ts = line["@timestamp"].as_str().unwrap();
        chrono::DateTime::parse_from_rfc3339(ts).unwrap();
        // Microseconds: `…:SS.ffffff±HH:MM`.
        let fraction = ts.split('.').nth(1).unwrap_or_default();
        assert_eq!(fraction.find(['+', '-', 'Z']), Some(6), "{ts}");
    }
    let node = lines
        .iter()
        .find(|l| l["@message"] == "Node completed")
        .unwrap_or_else(|| panic!("{lines:#?}"));
    assert_eq!(node["@level"], "debug");
    assert_eq!(node["@module"], "oxid.dag.walker");
    assert!(node.get("address").is_some(), "{node}");
    assert!(lines
        .iter()
        .any(|l| l["@level"] == "warn"
            && l["@message"].as_str().unwrap().contains("OXID_RUN_CONTEXT")));
}

#[cfg(unix)]
#[test]
fn test_tf_log_path_is_owner_only_appends_and_leaves_stderr_alone() {
    use std::os::unix::fs::PermissionsExt;
    let _serial = serial();
    // A sensitive value, which the log must never hold (design 0006, 10.4).
    let secret = "SECRET-5d1e0b7a";
    let config = format!(
        "variable \"s\" {{\n  sensitive = true\n  default = \"{secret}\"\n}}\n\
         resource \"terraform_data\" \"s\" {{\n  input = var.s\n}}\n"
    );
    let dir = workspace(1, &config);
    let log = dir.path().join("tf.log");
    let log_arg = log.to_str().unwrap();
    let (baseline, _) = apply(workspace(1, &config).path(), &[TODAYS_WARNING]);
    succeeded(&baseline);

    // TF_LOG_PATH alone does nothing.
    let (o, _) = apply(dir.path(), &[TODAYS_WARNING, ("TF_LOG_PATH", log_arg)]);
    succeeded(&o);
    assert_eq!(untimed(&o), untimed(&baseline));
    assert!(!log.exists());

    let (o, _) = oxid(
        dir.path(),
        &["destroy", "--auto-approve"],
        &[
            TODAYS_WARNING,
            ("TF_LOG", "TRACE"),
            ("TF_LOG_PATH", log_arg),
        ],
    );
    succeeded(&o);
    assert_eq!(untimed(&o), untimed(&baseline));
    let first = std::fs::read_to_string(&log).unwrap();
    assert!(first.contains("Node completed"), "{first}");
    assert!(!first.contains(secret), "{first}");
    assert!(first.contains("OXID_RUN_CONTEXT ignored"), "{first}");
    // The text format names a span `oxid{oxid.command=…}`: none of the spans or audit events.
    for needle in ["run.started", "oxid.command", "invocation_id", "run_audit"] {
        assert!(!first.contains(needle), "{needle} in {first}");
    }
    let mode = std::fs::metadata(&log).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);

    // A saved plan, the value given by `-var` and by `TF_VAR_`: still none of it.
    let (secret_var, secret_env) = ("SECRET-0c9e4f21", "SECRET-a83b6d07");
    let var_arg = format!("s={secret_var}");
    let (o, _) = oxid(
        dir.path(),
        &["plan", "-out", "tfplan", "-var", &var_arg],
        &[
            ("TF_VAR_s", secret_env),
            ("TF_LOG", "TRACE"),
            ("TF_LOG_PATH", log_arg),
        ],
    );
    succeeded(&o);
    let first = std::fs::read_to_string(&log).unwrap();
    for s in [secret, secret_var, secret_env] {
        assert!(!first.contains(s), "{s} in {first}");
    }

    let (o, _) = apply(
        dir.path(),
        &[TODAYS_WARNING, ("TF_LOG", "JSON"), ("TF_LOG_PATH", log_arg)],
    );
    succeeded(&o);
    assert_eq!(untimed(&o), untimed(&baseline));
    let both = std::fs::read_to_string(&log).unwrap();
    let added = both.strip_prefix(first.as_str()).expect("appended");
    assert!(!added.is_empty());
    assert!(!added.contains(secret), "{added}");
    for line in added.lines() {
        let line: serde_json::Value = serde_json::from_str(line).unwrap();
        assert!(line.get("@message").is_some(), "{line}");
    }

    // A file that cannot be opened is one warning, and the run goes on.
    let missing = dir.path().join("missing").join("tf.log");
    let (o, _) = apply(
        dir.path(),
        &[
            ("TF_LOG", "DEBUG"),
            ("TF_LOG_PATH", missing.to_str().unwrap()),
        ],
    );
    succeeded(&o);
    assert_eq!(warnings(&o), 1, "{}", stderr(&o));
    assert!(stderr(&o).contains("TF_LOG_PATH"), "{}", stderr(&o));
    assert!(!missing.exists());
}

/// A stub provider writes `CANARY` to stderr at debug level, then fails to start: `TF_LOG`
/// alone never shows it (design 0007, 5.10).
#[cfg(unix)]
#[test]
fn test_tf_log_keeps_provider_stderr_quiet_without_tf_log_provider() {
    use std::os::unix::fs::PermissionsExt;
    let _serial = serial();
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let dev = d.join("dev");
    std::fs::create_dir_all(&dev).unwrap();
    let bin = dev.join("terraform-provider-stub");
    // The sleep gives oxid's stderr drain time to log the lines before the start fails.
    std::fs::write(
        &bin,
        format!(
            "#!/bin/sh\necho '{{\"@level\":\"debug\",\"@message\":\"json {CANARY}\"}}' >&2\n\
             echo 'plain {CANARY}' >&2\nsleep 2\nexit 1\n"
        ),
    )
    .unwrap();
    std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    let rc = d.join("cli.tfrc");
    std::fs::write(
        &rc,
        format!(
            "provider_installation {{\n  dev_overrides {{\n    \"example.com/acme/stub\" = \"{}\"\n  }}\n}}\n",
            dev.display()
        ),
    )
    .unwrap();
    std::fs::write(
        d.join("main.tf"),
        "terraform {\n  required_providers {\n    stub = { source = \"example.com/acme/stub\" }\n  }\n}\nprovider \"stub\" {}\nresource \"stub_thing\" \"a\" {}\n",
    )
    .unwrap();
    let rc = rc.to_str().unwrap();
    succeeded(&oxid(d, &["init"], &[("TF_CLI_CONFIG_FILE", rc)]).0);
    let log = d.join("tf.log");
    let plan = |args: &[&str], env: &[(&str, &str)]| {
        let mut env = env.to_vec();
        env.push(("TF_CLI_CONFIG_FILE", rc));
        let mut all = args.to_vec();
        all.push("plan");
        let (o, _) = oxid(d, &all, &env);
        assert!(!o.status.success());
        stderr(&o)
    };

    for level in ["DEBUG", "TRACE", "JSON"] {
        let err = plan(&[], &[("TF_LOG", level)]);
        assert!(!err.contains(CANARY), "{level}: {err}");
    }
    let err = plan(
        &[],
        &[("TF_LOG", "TRACE"), ("TF_LOG_PATH", log.to_str().unwrap())],
    );
    assert!(!err.contains(CANARY), "{err}");
    let file = std::fs::read_to_string(&log).unwrap();
    assert!(file.contains("Starting provider"), "{file}");
    assert!(!file.contains(CANARY), "{file}");

    // The controls: TF_LOG_PROVIDER shows it, and so does --verbose, as today.
    for (args, env) in [
        (vec![], vec![("TF_LOG_PROVIDER", "DEBUG")]),
        (
            vec![],
            vec![("TF_LOG", "DEBUG"), ("TF_LOG_PROVIDER", "trace")],
        ),
        (vec!["--verbose"], vec![("TF_LOG", "DEBUG")]),
    ] {
        let err = plan(&args, &env);
        assert!(err.contains(&format!("json {CANARY}")), "{env:?}: {err}");
        assert!(err.contains(&format!("plain {CANARY}")), "{env:?}: {err}");
    }
}

/// Spans the batch queue had no room for are counted in one warning at exit (here a queue of
/// one, exported only at exit): the dropped ones and those the collector got add up.
#[test]
fn test_otel_dropped_spans_are_counted_in_a_warning() {
    let _serial = serial();
    let collector = Collector::start(Answer::Ok);
    let dir = workspace(20, "");
    let mut env = otel_env(&collector.endpoint());
    env.push(("OTEL_LOGS_EXPORTER", "none".to_string()));
    env.push(("OTEL_BSP_MAX_QUEUE_SIZE", "1".to_string()));
    env.push(("OTEL_BSP_SCHEDULE_DELAY", "600000".to_string()));
    let (o, _) = apply(dir.path(), &refs(&env));
    succeeded(&o);
    let err = stderr(&o);
    let line = (err.lines())
        .find(|l| l.contains("OpenTelemetry dropped"))
        .unwrap_or_else(|| panic!("{err}"));
    let words: Vec<&str> = line.split_whitespace().collect();
    let at = words.iter().position(|w| *w == "dropped").unwrap();
    let (dropped, ended): (usize, usize) = (
        words[at + 1].parse().unwrap(),
        words[at + 3].parse().unwrap(),
    );
    assert!(dropped > 0, "{line}");
    assert_eq!(dropped + collector.spans().len(), ended, "{line}");
    assert!(
        line.contains("its queue of 1 was full (OTEL_BSP_MAX_QUEUE_SIZE)"),
        "{line}"
    );
    assert_eq!(warnings(&o), 1, "{err}");
}
