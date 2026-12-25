//! A provider's environment (design 0006, 5.3, 5.4 and the stub-provider part of 10.4): a stub
//! provider installed through `dev_overrides` dumps its environment and exits: a shell script,
//! or on Windows a batch file (Rust runs a `.cmd` through `cmd.exe`).

#[allow(dead_code)]
mod common;

use std::path::Path;
use std::process::{Command, Output, Stdio};

const CANARY: &str = "CANARY-7f3a9c1e";
const HEADERS: [&str; 4] = [
    "OTEL_EXPORTER_OTLP_HEADERS",
    "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
    "OTEL_EXPORTER_OTLP_LOGS_HEADERS",
    "OTEL_EXPORTER_OTLP_METRICS_HEADERS",
];

/// `oxid plan` with a stub `example.com/acme/stub` provider; the stub's `env` output.
fn stub_env(env: &[(&str, String)]) -> (Output, String) {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let dev = d.join("dev");
    std::fs::create_dir_all(&dev).unwrap();
    let dump = d.join("env.txt");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let bin = dev.join("terraform-provider-stub");
        let script = format!("#!/bin/sh\nenv > '{}'\nexit 1\n", dump.display());
        std::fs::write(&bin, script).unwrap();
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    #[cfg(windows)]
    std::fs::write(
        dev.join("terraform-provider-stub.cmd"),
        format!("@set > \"{}\"\r\n@exit 1\r\n", dump.display()),
    )
    .unwrap();
    let rc = d.join("cli.tfrc");
    std::fs::write(
        &rc,
        format!(
            "provider_installation {{\n  dev_overrides {{\n    \"example.com/acme/stub\" = \"{}\"\n  }}\n}}\n",
            // Forward slashes: a Windows path's backslashes are escapes in an HCL string.
            dev.display().to_string().replace('\\', "/")
        ),
    )
    .unwrap();
    std::fs::write(
        d.join("main.tf"),
        "terraform {\n  required_providers {\n    stub = { source = \"example.com/acme/stub\" }\n  }\n}\nprovider \"stub\" {}\nresource \"stub_thing\" \"a\" {}\n",
    )
    .unwrap();
    let mut out = None;
    for step in ["init", "plan"] {
        let o = oxid(d, &rc, step, env);
        if step == "init" {
            assert!(o.status.success(), "{}", String::from_utf8_lossy(&o.stderr));
            // init may start the provider too: only plan's environment is checked.
            let _ = std::fs::remove_file(&dump);
        }
        out = Some(o);
    }
    let out = out.unwrap();
    let dumped = std::fs::read_to_string(&dump).unwrap_or_else(|e| {
        panic!(
            "stub never ran ({e}): {}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    });
    (out, dumped)
}

/// oxid `step` in `d`, with only `env`, PATH and (Windows) the system's variables from outside.
fn oxid(d: &Path, rc: &Path, step: &str, env: &[(&str, String)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_oxid"));
    cmd.current_dir(d)
        .args(["-c", ".", "-w", ".oxid", step])
        .env_clear()
        .env("PATH", std::env::var("PATH").unwrap_or_default())
        .env("HOME", d)
        .env("NO_COLOR", "1")
        .env("TF_CLI_CONFIG_FILE", rc)
        .envs(common::system_env())
        .stdin(Stdio::null());
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd.output().unwrap()
}

fn var<'a>(env: &'a str, name: &str) -> Option<&'a str> {
    env.lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix('='))
}

fn token_of(value: &str) -> &str {
    let at = value.find("oxid-invocation/").expect("user-agent token");
    &value[at..at + "oxid-invocation/".len() + 32]
}

#[test]
fn test_provider_env_drops_collector_headers_and_tags_user_agent() {
    let mut env: Vec<(&str, String)> = HEADERS
        .iter()
        .map(|h| (*h, format!("authorization=Bearer {CANARY}")))
        .collect();
    env.push(("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:1".into()));
    env.push((
        "TRACEPARENT",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into(),
    ));
    env.push(("AWS_SECRET_ACCESS_KEY", "inherited".into()));
    env.push(("TF_APPEND_USER_AGENT", "mine/1".into()));
    let (out, dumped) = stub_env(&env);
    assert!(!out.status.success());
    assert!(!dumped.contains(CANARY), "{dumped}");
    for h in HEADERS {
        assert_eq!(var(&dumped, h), None, "{h}");
    }
    // Everything else is inherited unchanged.
    assert_eq!(
        var(&dumped, "OTEL_EXPORTER_OTLP_ENDPOINT"),
        Some("http://127.0.0.1:1")
    );
    assert_eq!(
        var(&dumped, "TRACEPARENT"),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    );
    assert_eq!(var(&dumped, "AWS_SECRET_ACCESS_KEY"), Some("inherited"));
    let ua = var(&dumped, "TF_APPEND_USER_AGENT").unwrap();
    let token = token_of(ua);
    assert_eq!(ua, format!("mine/1 {token}"));
    assert!(token["oxid-invocation/".len()..]
        .bytes()
        .all(|b| b.is_ascii_hexdigit()));
    assert_eq!(var(&dumped, "GOOGLE_TERRAFORM_USERAGENT_EXTENSION"), None);
    // Not leaked to oxid's own output either.
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(!text.contains(CANARY), "{text}");
}

#[test]
fn test_provider_env_user_agent_opt_out() {
    let (_, dumped) = stub_env(&[
        ("OXID_NO_USER_AGENT_TAG", "1".into()),
        ("TF_APPEND_USER_AGENT", "mine/1".into()),
        ("GOOGLE_TERRAFORM_USERAGENT_EXTENSION", "goog/2".into()),
    ]);
    assert_eq!(var(&dumped, "TF_APPEND_USER_AGENT"), Some("mine/1"));
    assert_eq!(
        var(&dumped, "GOOGLE_TERRAFORM_USERAGENT_EXTENSION"),
        Some("goog/2")
    );
    assert!(!dumped.contains("oxid-invocation/"));
}

#[test]
fn test_provider_env_drops_collector_endpoints_with_credentials() {
    let (_, dumped) = stub_env(&[
        (
            "OTEL_EXPORTER_OTLP_ENDPOINT",
            format!("https://user:{CANARY}@collector.example:4318"),
        ),
        (
            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
            format!("https://{CANARY}@collector.example/v1/traces"),
        ),
        (
            "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT",
            "https://collector.example/v1/logs".into(),
        ),
        (
            "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
            format!("https://collector.example/v1/metrics?token={CANARY}"),
        ),
    ]);
    assert!(!dumped.contains(CANARY), "{dumped}");
    assert_eq!(var(&dumped, "OTEL_EXPORTER_OTLP_ENDPOINT"), None);
    assert_eq!(var(&dumped, "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"), None);
    assert_eq!(var(&dumped, "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"), None);
    // Without credentials, an endpoint is inherited as it is.
    assert_eq!(
        var(&dumped, "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT"),
        Some("https://collector.example/v1/logs")
    );
}
