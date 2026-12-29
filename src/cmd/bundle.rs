//! `oxid migration assess -bundle FILE` (design 0010, 6.3, M1.3): an owner-only tar of the
//! report, the versions and this run's masked log, to attach to a support request. The log is
//! masked whole (dependencies' debug lines too): every run secret, every value of a variable
//! whose name says it holds a credential, the tokens of the CLI configuration's credentials
//! files and of GCP credentials files, and any `Authorization` header or bearer token. The
//! environment itself is never written.

use std::path::Path;

use anyhow::{Context, Result};

use crate::migration::report::Report;
use crate::Cli;

/// Write the bundle of `report` to `path`, owner-only; refuses a file that exists. `secrets`:
/// more values to mask (the backend settings' credentials).
pub async fn write(cli: &Cli, path: &Path, report: &Report, secrets: &[String]) -> Result<()> {
    let report_json = serde_json::to_string_pretty(&crate::cli_json::Document::new(report))?;
    let mut providers = std::collections::BTreeMap::new();
    for p in report.workspaces.iter().flat_map(|w| &w.providers) {
        providers.insert(p.source.clone(), p.locked.clone());
    }
    let versions = serde_json::json!({
        "oxid": env!("CARGO_PKG_VERSION"),
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "providers": providers,
        "opentofu": opentofu_version().await,
    });
    let log = mask(
        cli,
        &crate::telemetry::captured_log().unwrap_or_default(),
        secrets,
    );
    let files = [
        ("report.json", report_json),
        ("versions.json", serde_json::to_string_pretty(&versions)?),
        ("log.txt", log),
    ];
    let file = crate::private_fs::create_new(path)
        .with_context(|| format!("Cannot create the bundle {}", path.display()))?;
    let mut tar = tar::Builder::new(file);
    for (name, text) in files {
        let mut header = tar::Header::new_gnu();
        header.set_size(text.len() as u64);
        header.set_mode(0o600);
        header.set_mtime(chrono::Utc::now().timestamp().max(0) as u64);
        header.set_cksum();
        tar.append_data(&mut header, name, text.as_bytes())?;
    }
    tar.into_inner()?.sync_all()?;
    eprintln!("Bundle written to {}", path.display());
    Ok(())
}

/// `tofu version` of the OpenTofu on `PATH` (its first line), if any; within 10 s, outside the
/// configuration (it reads none).
async fn opentofu_version() -> Option<String> {
    let run = tokio::process::Command::new("tofu")
        .arg("version")
        .env("CHECKPOINT_DISABLE", "1")
        .current_dir(std::env::temp_dir())
        .stdin(std::process::Stdio::null())
        .kill_on_drop(true)
        .output();
    let out = tokio::time::timeout(std::time::Duration::from_secs(10), run)
        .await
        .ok()?
        .ok()?;
    let text = String::from_utf8_lossy(&out.stdout);
    text.lines().next().map(str::to_string)
}

/// Whether an environment variable's name says its value is a credential.
pub(super) fn credential_name(name: &str) -> bool {
    let n = name.to_ascii_uppercase();
    n.starts_with("TF_VAR_")
        || n.starts_with("TF_TOKEN_")
        || [
            "TOKEN",
            "SECRET",
            "PASSW",
            "PASSPHRASE",
            "CREDENTIAL",
            "KEY",
            "AUTH",
            "SESSION",
            "CONN_STR",
            "DATABASE_URL",
            "PRIVATE",
        ]
        .iter()
        .any(|p| n.contains(p))
}

/// `text` with every secret of this run (see the module's comment) replaced.
fn mask(cli: &Cli, text: &str, more: &[String]) -> String {
    let mut secrets = crate::executor::eval::run_secrets();
    secrets.extend_from_slice(more);
    secrets.extend(
        std::env::vars()
            .filter(|(k, _)| credential_name(k))
            .map(|(_, v)| v),
    );
    secrets.extend(
        cli.var
            .iter()
            .filter_map(|v| Some(v.split_once('=')?.1.to_string())),
    );
    let mut files = crate::svchost::cli_config_files();
    files.extend(std::env::var_os("GOOGLE_APPLICATION_CREDENTIALS").map(Into::into));
    files.extend(
        crate::svchost::home()
            .map(|h| h.join(".config/gcloud/application_default_credentials.json")),
    );
    let token = regex::Regex::new(
        r#"(?i)"?(token|access_token|refresh_token|private_key|private_key_id|client_secret)"?\s*[:=]\s*"([^"]+)""#,
    )
    .expect("valid");
    for f in files {
        if let Ok(body) = std::fs::read_to_string(&f) {
            secrets.extend(token.captures_iter(&body).map(|c| c[2].to_string()));
        }
    }
    let mut masked = text.to_string();
    let mut forms: Vec<String> = (secrets.into_iter())
        .filter(|s| s.len() >= 4)
        .flat_map(|s| {
            let escaped = serde_json::to_string(&s).unwrap_or_default();
            [escaped[1..escaped.len() - 1].to_string(), s]
        })
        .collect();
    forms.sort_by_key(|f| std::cmp::Reverse(f.len()));
    forms.dedup();
    for s in &forms {
        masked = masked.replace(s.as_str(), crate::executor::engine::SENSITIVE_VALUE);
    }
    // Headers and tokens no file or variable named: an Authorization value, a bearer token,
    // a GCP access token, an AWS session token.
    let patterns = [
        r#"(?i)(authorization["']?\s*[:=]\s*["']?)[^"'\r\n]+"#,
        r"(?i)(bearer\s+)[A-Za-z0-9._~+/=-]+",
        r"()ya29\.[A-Za-z0-9._-]+",
        r#"(?i)(x-amz-security-token["']?\s*[:=]\s*["']?)[^"'\s]+"#,
    ];
    for p in patterns {
        let re = regex::Regex::new(p).expect("valid");
        masked = re
            .replace_all(
                &masked,
                format!("${{1}}{}", crate::executor::engine::SENSITIVE_VALUE),
            )
            .into_owned();
    }
    masked
}
