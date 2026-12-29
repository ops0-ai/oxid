//! The `remote` and `cloud` backend reader (design 0008, 3.2 and 5.2.5): HCP Terraform or
//! Terraform Enterprise, read only (decision D2: GET requests, never a lock or a write). The
//! workspace by name, its current state version, then the state body from
//! `hosted-state-download-url`. The token (`token`, `TF_TOKEN_<host>`, or the CLI
//! configuration's `credentials`) goes only to the configured host; redirects are not followed.

use anyhow::{bail, Context, Result};
use serde_json::Value;

use super::{text, Read, Settings};

const DEFAULT_HOST: &str = "app.terraform.io";

/// What an HCP workspace depends on that a migration does not move (design 0010, 6.1): read
/// with GET only, never a variable's value.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize)]
pub struct HcpDependencies {
    pub organization: String,
    pub workspace: String,
    pub execution_mode: Option<String>,
    pub agent_pool: Option<String>,
    pub variables: Vec<HcpVariable>,
    pub variable_sets: Vec<String>,
    /// The source workspaces of inbound run triggers.
    pub run_triggers: Vec<String>,
}

/// A workspace variable, without its value.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize)]
pub struct HcpVariable {
    pub name: String,
    /// `terraform` or `env`.
    pub category: String,
    pub hcl: bool,
    pub sensitive: bool,
}

/// The HCP dependencies of Terraform workspace `workspace` (GET only). Filled in by track R.
pub async fn dependencies(_settings: &Settings, _workspace: &str) -> Result<HcpDependencies> {
    Ok(HcpDependencies::default())
}

/// The HCP workspace name that Terraform workspace `workspace` reads: `cloud`'s `workspaces {
/// name }` (TF_WORKSPACE must be unset or equal), `remote`'s `name` or `prefix` + workspace,
/// or with `tags` / `project` the workspace itself.
pub fn workspace_name(backend_type: &str, settings: &Settings, workspace: &str) -> Result<String> {
    let ws = settings.get("workspaces").and_then(|w| w.as_object());
    let field = |k: &str| {
        ws.and_then(|w| w.get(k))
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
    };
    let asked = std::env::var("TF_WORKSPACE").ok().filter(|v| !v.is_empty());
    if let Some(name) = field("name") {
        if let Some(workspace) = asked.as_deref().filter(|w| *w != name) {
            bail!(
                "backend \"{backend_type}\" reads HCP workspace \"{name}\" (workspaces {{ name }}), \
                 not \"{workspace}\": unset TF_WORKSPACE, or set it to \"{name}\""
            );
        }
        return Ok(name.to_string());
    }
    if let Some(prefix) = field("prefix") {
        return Ok(format!("{prefix}{workspace}"));
    }
    let selects = ws.is_some_and(|w| w.contains_key("tags") || w.contains_key("project"));
    match (selects, asked) {
        (_, Some(name)) => Ok(name),
        (true, None) if workspace != "default" => Ok(workspace.to_string()),
        _ => bail!(
            "backend \"{backend_type}\": which HCP workspace to read is not set: give \
             `workspaces {{ name }}`, or TF_WORKSPACE with `workspaces {{ tags }}` or `project`"
        ),
    }
}

/// The host, and the API's base URL on it.
fn host_and_base(settings: &Settings) -> (String, String) {
    let host = text(settings, "hostname")
        .unwrap_or(DEFAULT_HOST)
        .to_string();
    let scheme = match super::test_plain_http() {
        true => "http",
        false => "https",
    };
    let base = format!("{scheme}://{host}");
    (host, base)
}

/// The token for `host`: the `token` setting, else `TF_TOKEN_<host>` or the CLI
/// configuration's `credentials "<host>"`.
fn token(settings: &Settings, host: &str) -> Result<String> {
    // `host:443` is `host`; any other port is another service, which never gets its token.
    let bare = host.strip_suffix(":443").unwrap_or(host);
    text(settings, "token")
        .map(str::to_string)
        .or_else(|| crate::svchost::registry_token(host))
        .or_else(|| crate::svchost::registry_token(bare))
        .with_context(|| {
            format!(
                "No token for {host}: set TF_TOKEN_{} or run `tofu login {host}` (oxid reads \
                 credentials.tfrc.json)",
                host.replace('.', "_").replace('-', "__")
            )
        })
}

/// GET `url` on the configured host, with the token: the JSON body, `None` on 404.
async fn api_get(client: &reqwest::Client, url: &str, token: &str) -> Result<Option<Value>> {
    let resp = client
        .get(url)
        .bearer_auth(token)
        .header("Accept", "application/vnd.api+json")
        .send()
        .await
        .with_context(|| format!("GET {url} failed"))?;
    let status = resp.status();
    match status.as_u16() {
        200 => Ok(Some(
            crate::provider::registry::read_json_capped(resp, crate::provider::registry::MAX_JSON)
                .await
                .with_context(|| format!("GET {url}: not JSON"))?,
        )),
        404 => Ok(None),
        401 => bail!("GET {url} was refused (401): the token is not valid for this host"),
        403 => bail!("GET {url} was refused (403): the token cannot read this"),
        _ => bail!("GET {url} returned {status}"),
    }
}

/// The workspace's metadata and its current state version's, without the state body: what
/// a live test may read (decision D9).
pub async fn metadata(
    backend_type: &str,
    settings: &Settings,
    workspace: &str,
) -> Result<(Value, Option<Value>)> {
    let org = text(settings, "organization").with_context(|| {
        format!("backend \"{backend_type}\": `organization` is not set (or TF_CLOUD_ORGANIZATION)")
    })?;
    let name = workspace_name(backend_type, settings, workspace)?;
    let (host, base) = host_and_base(settings);
    let token = token(settings, &host)?;
    let client = super::reader_client(false)?;
    let ws_url = format!(
        "{base}/api/v2/organizations/{}/workspaces/{}",
        enc(org),
        enc(&name)
    );
    let ws = api_get(&client, &ws_url, &token).await?.with_context(|| {
        format!("HCP workspace \"{name}\" not found in organization \"{org}\" on {host}")
    })?;
    let id = ws
        .pointer("/data/id")
        .and_then(|v| v.as_str())
        .context("the workspace response has no id")?;
    let sv_url = format!("{base}/api/v2/workspaces/{}/current-state-version", enc(id));
    let sv = api_get(&client, &sv_url, &token).await?;
    Ok((ws, sv))
}

pub async fn read(backend_type: &str, settings: &Settings, workspace: &str) -> Result<Read> {
    let (host, _) = host_and_base(settings);
    let name = workspace_name(backend_type, settings, workspace)?;
    let org = text(settings, "organization").unwrap_or("");
    let source = format!("{backend_type} {host}/{org}/{name}");
    let (ws, sv) = metadata(backend_type, settings, workspace).await?;
    let mut notes = Vec::new();
    let mode = ws
        .pointer("/data/attributes/execution-mode")
        .and_then(|v| v.as_str());
    if matches!(mode, Some("remote") | Some("agent")) {
        notes.push(format!(
            "HCP workspace \"{name}\" runs plans and applies in HCP (execution mode {}): runs \
             started there after this import will not see oxid's changes. Lock it in HCP \
             (Settings > Locking) once oxid manages it; oxid never locks or writes HCP.",
            mode.unwrap_or_default()
        ));
    }
    let Some(sv) = sv else {
        return Ok(Read {
            state: None,
            source,
            notes,
            version: None,
        });
    };
    let url = sv
        .pointer("/data/attributes/hosted-state-download-url")
        .and_then(|v| v.as_str())
        .context("the state version has no hosted-state-download-url")?;
    let url = reqwest::Url::parse(url).context("hosted-state-download-url is not a URL")?;
    let mut req = super::reader_client(false)?.get(url.clone());
    // The token only to the configured host: the download URL is signed, and may be another.
    if crate::svchost::host_port(&url) == host.to_ascii_lowercase() {
        req = req.bearer_auth(token(settings, &host)?);
    }
    if url.scheme() != "https" && !super::test_plain_http() {
        bail!(
            "hosted-state-download-url is not https: {}",
            url.host_str().unwrap_or("")
        );
    }
    let mut resp = req
        .send()
        .await
        .map_err(|e| e.without_url())
        .context("downloading the HCP state version failed")?;
    // The signed URL may answer with one redirect to the object store: followed by hand, https
    // only, without the token.
    if resp.status().is_redirection() {
        let next = (resp.headers().get(reqwest::header::LOCATION))
            .and_then(|l| l.to_str().ok())
            .and_then(|l| url.join(l).ok())
            .context("the HCP state download redirected nowhere")?;
        if next.scheme() != "https" && !super::test_plain_http() {
            bail!("the HCP state download redirected to a URL that is not https");
        }
        resp = super::reader_client(false)?
            .get(next)
            .send()
            .await
            .map_err(|e| e.without_url())
            .context("downloading the HCP state version failed")?;
    }
    let status = resp.status();
    if !status.is_success() {
        bail!("downloading the HCP state version returned {status}");
    }
    let body =
        crate::provider::registry::read_text_capped(resp, crate::provider::registry::MAX_LARGE)
            .await
            .context("reading the HCP state version failed")?;
    Ok(Read {
        state: Some(body).filter(|b| !b.trim().is_empty()),
        source,
        notes,
        version: None,
    })
}

/// A path segment, percent-encoded.
fn enc(s: &str) -> String {
    let mut url = reqwest::Url::parse("http://x/").expect("a URL");
    url.path_segments_mut().expect("a base").push(s);
    url.path().trim_start_matches('/').to_string()
}

/// Refuse the settings this reader does not take, with no I/O (design 0009, section 8): none,
/// since it reads with every setting of OpenTofu's remote and cloud backends; which workspace
/// it reads also depends on `TF_WORKSPACE`, so [`workspace_name`] is checked when reading.
pub fn check_settings(settings: &Settings) -> Result<()> {
    let _ = settings;
    Ok(())
}
