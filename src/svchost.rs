//! Remote service discovery (`https://<host>/.well-known/terraform.json`) and registry
//! credentials (`TF_TOKEN_<host>`, `credentials` blocks of the CLI configuration), for module
//! and provider registries alike (design 0007, section 5.7).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::{bail, Context, Result};

/// A discovery document is small; anything larger is refused.
const MAX_DISCOVERY: usize = 1 << 20;

/// Send `req`, an idempotent GET, retrying it (3 attempts in all) on a connection error or
/// timeout, a 429 (after its `Retry-After` seconds, at most 30) or a 5xx answer, after 1 s
/// then 2 s plus up to a quarter more. The answer's body, size and hash checks are the
/// caller's, so a hash or signature mismatch is never retried.
pub async fn send_retrying(req: reqwest::RequestBuilder) -> reqwest::Result<reqwest::Response> {
    const ATTEMPTS: u32 = 3;
    let mut attempt = 1;
    loop {
        let Some(this) = (attempt < ATTEMPTS).then(|| req.try_clone()).flatten() else {
            return req.send().await;
        };
        let backoff = {
            let base = std::time::Duration::from_secs(1 << (attempt - 1));
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.subsec_nanos());
            base + base.mul_f64(f64::from(nanos % 1000) / 4000.0)
        };
        let wait = match this.send().await {
            Ok(r) if r.status() == reqwest::StatusCode::TOO_MANY_REQUESTS => (r.headers())
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()?.trim().parse::<u64>().ok())
                .map_or(backoff, |s| std::time::Duration::from_secs(s.min(30))),
            Ok(r) if r.status().is_server_error() => backoff,
            Ok(r) => return Ok(r),
            Err(e) if e.is_connect() || e.is_timeout() || e.is_request() => backoff,
            Err(e) => return Err(e),
        };
        tracing::debug!("request failed (attempt {attempt} of {ATTEMPTS}); retrying in {wait:?}");
        tokio::time::sleep(wait).await;
        attempt += 1;
    }
}

/// Discovery documents by `scheme://host`, fetched once per process.
static DISCOVERED: Mutex<Option<HashMap<String, serde_json::Value>>> = Mutex::new(None);

/// The URL of `service` (`modules.v1`, `providers.v1`) at `host`, as its
/// `/.well-known/terraform.json` gives it (absolute, or relative to the document), always
/// ending in `/`. The request carries the host's token. Over `http` only when `allow_http`
/// (the debug-only local test servers); a service that is not https is refused otherwise.
pub async fn discover(
    http: &reqwest::Client,
    host: &str,
    service: &str,
    allow_http: bool,
) -> Result<reqwest::Url> {
    let scheme = if allow_http { "http" } else { "https" };
    let disco = reqwest::Url::parse(&format!("{scheme}://{host}/.well-known/terraform.json"))
        .with_context(|| format!("invalid registry host {host:?}"))?;
    let key = format!("{scheme}://{host}");
    let cached = lock().as_ref().and_then(|m| m.get(&key).cloned());
    let doc = match cached {
        Some(doc) => doc,
        None => {
            let resp = send_retrying(with_token(http.get(disco.clone()), host))
                .await
                .map_err(|e| e.without_url())
                .with_context(|| format!("discovering the services of {host}"))?;
            let status = resp.status();
            if !status.is_success() {
                bail!("{disco} answered HTTP {status}");
            }
            let body = read_small(resp)
                .await
                .with_context(|| format!("discovering the services of {host}"))?;
            let doc: serde_json::Value = serde_json::from_slice(&body)
                .ok()
                .filter(serde_json::Value::is_object)
                .with_context(|| format!("{host} answered invalid service discovery"))?;
            lock()
                .get_or_insert_with(HashMap::new)
                .insert(key, doc.clone());
            doc
        }
    };
    let rel = doc
        .get(service)
        .and_then(|v| v.as_str())
        .with_context(|| format!("{host} does not offer the {service} service"))?;
    let mut url = disco.join(rel)?;
    if url.scheme() != "https" && !allow_http {
        bail!("{host}'s {service} service is not served over https");
    }
    if !url.path().ends_with('/') {
        url.set_path(&format!("{}/", url.path()));
    }
    Ok(url)
}

fn lock() -> std::sync::MutexGuard<'static, Option<HashMap<String, serde_json::Value>>> {
    DISCOVERED.lock().unwrap_or_else(|p| p.into_inner())
}

async fn read_small(mut resp: reqwest::Response) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(|e| e.without_url())? {
        if body.len() + chunk.len() > MAX_DISCOVERY {
            bail!("the response is larger than {} KiB", MAX_DISCOVERY >> 10);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// `req` with the bearer token of `host` (`host[:port]`), when it has one.
pub fn with_token(req: reqwest::RequestBuilder, host: &str) -> reqwest::RequestBuilder {
    match registry_token(host) {
        Some(token) => req.bearer_auth(token),
        None => req,
    }
}

/// `host[:port]` of `url`, as credentials are keyed.
pub fn host_port(url: &reqwest::Url) -> String {
    let host = url.host_str().unwrap_or("").to_ascii_lowercase();
    match url.port() {
        Some(p) => format!("{host}:{p}"),
        None => host,
    }
}

// ─── Credentials ─────────────────────────────────────────────────────────────

/// The registry token for `host`, as OpenTofu finds it: `TF_TOKEN_<host>` (dots as `_`,
/// hyphens as `__`), then `credentials "<host>" { token = … }` in the CLI configuration and
/// its directory's `*.tfrc` / `*.tfrc.json` files (`credentials.tfrc.json` among them).
pub fn registry_token(host: &str) -> Option<String> {
    for (name, value) in std::env::vars_os() {
        let (Some(name), Some(value)) = (name.to_str(), value.to_str()) else {
            continue;
        };
        if let Some(h) = name.strip_prefix("TF_TOKEN_") {
            if token_env_host(h).eq_ignore_ascii_case(host) && !value.is_empty() {
                return Some(value.to_string());
            }
        }
    }
    // Later files override earlier ones, as OpenTofu merges them.
    cli_config_files()
        .into_iter()
        .rev()
        .find_map(|f| credentials_in(&f, host))
}

/// The host a `TF_TOKEN_` variable names: `__` is `-`, `_` is `.`.
pub fn token_env_host(name: &str) -> String {
    name.replace("__", "\u{0}")
        .replace('_', ".")
        .replace('\u{0}', "-")
}

/// The home directory as go-homedir finds it: `HOME`, then on Windows `USERPROFILE`.
pub(crate) fn home() -> Option<PathBuf> {
    let var = |k: &str| std::env::var_os(k).filter(|h| !h.is_empty());
    var("HOME")
        .or_else(|| cfg!(windows).then(|| var("USERPROFILE")).flatten())
        .map(PathBuf::from)
}

/// Windows: the roaming application data directory (`%APPDATA%`), where OpenTofu keeps its
/// CLI configuration (`tofu.rc`, `terraform.rc`, `terraform.d`).
pub(crate) fn app_data() -> Option<PathBuf> {
    std::env::var_os("APPDATA")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

/// The CLI configuration file, then the configuration directory's `*.tfrc` and `*.tfrc.json`
/// (`credentials.tfrc.json` among them), which OpenTofu skips when `TF_CLI_CONFIG_FILE` or
/// `TERRAFORM_CONFIG` names the file.
pub(crate) fn cli_config_files() -> Vec<PathBuf> {
    let env = |k: &str| {
        std::env::var_os(k)
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
    };
    let mut files = Vec::new();
    let xdg = env("XDG_CONFIG_HOME");
    if let Some(f) = env("TF_CLI_CONFIG_FILE").or_else(|| env("TERRAFORM_CONFIG")) {
        return vec![f];
    }
    // Windows: `%APPDATA%\tofu.rc` (or `terraform.rc`) and `%APPDATA%\terraform.d`, no XDG.
    if cfg!(windows) {
        if let Some(dir) = app_data() {
            let (new, legacy) = (dir.join("tofu.rc"), dir.join("terraform.rc"));
            files.push(match !new.exists() && legacy.exists() {
                true => legacy,
                false => new,
            });
        }
    } else if let Some(home) = home() {
        let (new, legacy) = (home.join(".tofurc"), home.join(".terraformrc"));
        files.push(match &xdg {
            Some(x) if !new.exists() && !legacy.exists() => x.join("opentofu").join("tofurc"),
            _ if !new.exists() && legacy.exists() => legacy,
            _ => new,
        });
    }
    let dir = match cfg!(windows) {
        true => app_data().map(|d| d.join("terraform.d")),
        false => home()
            .map(|h| h.join(".terraform.d"))
            .map(|d| match (&xdg, d.exists()) {
                (Some(x), false) => x.join("opentofu"),
                _ => d,
            }),
    };
    if let Some(Ok(entries)) = dir.map(std::fs::read_dir) {
        let mut found: Vec<PathBuf> = entries
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.ends_with(".tfrc") || n.ends_with(".tfrc.json"))
            })
            .collect();
        found.sort();
        files.extend(found);
    }
    files
}

/// The token of a `credentials "<host>"` block in an HCL or JSON CLI configuration file.
fn credentials_in(file: &Path, host: &str) -> Option<String> {
    let text = std::fs::read_to_string(file).ok()?;
    let matches = |h: &str| h.eq_ignore_ascii_case(host);
    if file.to_string_lossy().ends_with(".json") {
        let doc: serde_json::Value = serde_json::from_str(&text).ok()?;
        let creds = doc.get("credentials")?.as_object()?;
        return creds
            .iter()
            .find(|(h, _)| matches(h))
            .and_then(|(_, v)| v.get("token")?.as_str().map(str::to_string));
    }
    let body = parse_cli_config_hcl(&text).ok()?;
    body.blocks()
        .filter(|b| b.identifier() == "credentials" && b.labels().len() == 1)
        .find(|b| matches(b.labels()[0].as_str()))
        .and_then(|b| {
            b.body()
                .attributes()
                .find(|a| a.key() == "token")
                .and_then(|a| match a.expr() {
                    hcl::Expression::String(s) => Some(s.clone()),
                    _ => None,
                })
        })
}

/// Prefix of the identifier [`parse_cli_config_hcl`] gives a quoted attribute name.
pub(crate) const QUOTED_KEY_PREFIX: &str = "__oxid_quoted_";

/// Parse a CLI configuration file in HCL syntax. It is HCL 1, which also allows a quoted
/// attribute name (`"hashicorp/null" = "/path"` in `dev_overrides`): such a name at the start
/// of a line is read as an identifier, [`QUOTED_KEY_PREFIX`] and the name's bytes in hex
/// (see [`quoted_key`]).
pub fn parse_cli_config_hcl(text: &str) -> Result<hcl::Body> {
    let mut out = String::with_capacity(text.len());
    for line in text.split_inclusive('\n') {
        let trimmed = line.trim_start();
        let quoted = trimmed
            .strip_prefix('"')
            .and_then(|rest| rest.split_once('"'))
            .filter(|(name, after)| !name.contains('\\') && after.trim_start().starts_with('='));
        match quoted {
            Some((name, after)) => {
                out.push_str(&line[..line.len() - trimmed.len()]);
                out.push_str(QUOTED_KEY_PREFIX);
                out.push_str(&hex::encode(name));
                out.push_str(after);
            }
            None => out.push_str(line),
        }
    }
    crate::hcl::parser::check_operand_nesting(&out, false)?;
    hcl::from_str(&out).map_err(|e| anyhow::anyhow!("{e}"))
}

/// The attribute name `key` of a body [`parse_cli_config_hcl`] parsed, unquoted.
pub(crate) fn quoted_key(key: &str) -> String {
    key.strip_prefix(QUOTED_KEY_PREFIX)
        .and_then(|h| hex::decode(h).ok())
        .and_then(|b| String::from_utf8(b).ok())
        .unwrap_or_else(|| key.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_token_env_names() {
        assert_eq!(token_env_host("app_terraform_io"), "app.terraform.io");
        assert_eq!(
            token_env_host("my__registry_example_com"),
            "my-registry.example.com"
        );
    }
}
