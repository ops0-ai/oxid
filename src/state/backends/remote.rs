//! The `remote` and `cloud` backend reader (design 0008, 3.2 and 5.2.5): HCP Terraform or
//! Terraform Enterprise, read only (decision D2: GET requests, never a lock or a write). The
//! workspace by name, its current state version, then the state body from
//! `hosted-state-download-url`. The token (`token`, `TF_TOKEN_<host>`, or the CLI
//! configuration's `credentials`) goes only to the configured host; redirects are not followed.

use anyhow::{bail, Context, Result};
use serde_json::Value;

use super::{text, Read, Settings, Stat};
use crate::state::source::SourceVersion;

const DEFAULT_HOST: &str = "app.terraform.io";

/// What an HCP workspace depends on that a migration does not move (design 0010, 6.1): read
/// with GET only, never a variable's value.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize)]
pub struct HcpDependencies {
    pub organization: String,
    pub workspace: String,
    pub execution_mode: Option<String>,
    /// The agent pool's id (its name needs another GET).
    pub agent_pool_id: Option<String>,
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

/// The HCP dependencies of Terraform workspace `workspace` of a `backend_type` (`remote` or
/// `cloud`) backend (design 0010, 6.1), GET only,
/// within [`super::reader_timeout`]: its execution mode and agent pool, its variables (name,
/// category, `hcl`, `sensitive`: the answer's values are never deserialized, so never kept or
/// shown), its variable sets, and the source workspaces of its inbound run triggers.
pub async fn dependencies(
    backend_type: &str,
    settings: &Settings,
    workspace: &str,
) -> Result<HcpDependencies> {
    let settings = &super::effective(backend_type, settings.clone());
    super::deadline(backend_type, settings, async {
        let hcp = Hcp::new(backend_type, settings, workspace)?;
        let ws = hcp.workspace().await?;
        let id = workspace_id(&ws)?;
        let text = |p: &str| ws.pointer(p).and_then(|v| v.as_str()).map(str::to_string);
        let variables: Vec<VariableAttributes> = hcp.all(&format!("workspaces/{id}/vars")).await?;
        let sets: Vec<Named> = hcp.all(&format!("workspaces/{id}/varsets")).await?;
        let triggers: Vec<RunTrigger> = hcp
            .all(&format!(
                "workspaces/{id}/run-triggers?filter%5Brun-trigger%5D%5Btype%5D=inbound"
            ))
            .await?;
        Ok(HcpDependencies {
            organization: hcp.org.clone(),
            workspace: hcp.name.clone(),
            execution_mode: text("/data/attributes/execution-mode"),
            agent_pool_id: text("/data/relationships/agent-pool/data/id"),
            variables: (variables.into_iter())
                .map(|v| HcpVariable {
                    name: v.key,
                    category: v.category,
                    hcl: v.hcl,
                    sensitive: v.sensitive,
                })
                .collect(),
            variable_sets: sets.into_iter().map(|s| s.name).collect(),
            run_triggers: (triggers.into_iter())
                .filter_map(|t| t.sourceable_name.or(t.workspace_name))
                .collect(),
        })
    })
    .await
}

/// A variable's attributes without `value`: serde skips the field, so a non-sensitive
/// variable's value in the answer is never kept.
#[derive(serde::Deserialize)]
struct VariableAttributes {
    key: String,
    category: String,
    #[serde(default)]
    hcl: bool,
    #[serde(default)]
    sensitive: bool,
}

#[derive(serde::Deserialize)]
struct Named {
    name: String,
}

#[derive(serde::Deserialize)]
struct RunTrigger {
    #[serde(rename = "sourceable-name")]
    sourceable_name: Option<String>,
    #[serde(rename = "workspace-name")]
    workspace_name: Option<String>,
}

/// One page of a JSON:API list: each item's attributes as `T`, and the next page's number.
#[derive(serde::Deserialize)]
struct Page<T> {
    data: Vec<Item<T>>,
    #[serde(default)]
    meta: Option<PageMeta>,
}

#[derive(serde::Deserialize)]
struct Item<T> {
    attributes: T,
}

#[derive(serde::Deserialize)]
struct PageMeta {
    pagination: Option<Pagination>,
}

#[derive(serde::Deserialize)]
struct Pagination {
    #[serde(rename = "next-page")]
    next_page: Option<u64>,
}

/// Pages a list is read in at most (100 items each).
const MAX_PAGES: u64 = 100;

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

/// GET `url` on the configured host, with the token.
async fn api_send(client: &reqwest::Client, url: &str, token: &str) -> Result<reqwest::Response> {
    client
        .get(url)
        .bearer_auth(token)
        .header("Accept", "application/vnd.api+json")
        .send()
        .await
        .with_context(|| format!("GET {url} failed"))
}

/// The refusal of a GET of `url` that answered `status`, or `None` for 200 and 404.
fn refused(url: &str, status: reqwest::StatusCode) -> Option<anyhow::Error> {
    match status.as_u16() {
        200 | 404 => None,
        401 => Some(anyhow::anyhow!(
            "GET {url} was refused (401): the token is not valid for this host"
        )),
        403 => Some(anyhow::anyhow!(
            "GET {url} was refused (403): the token cannot read this"
        )),
        _ => Some(anyhow::anyhow!("GET {url} returned {status}")),
    }
}

/// GET `url` on the configured host, with the token: the JSON body, `None` on 404.
async fn api_get(client: &reqwest::Client, url: &str, token: &str) -> Result<Option<Value>> {
    let resp = api_send(client, url, token).await?;
    if let Some(e) = refused(url, resp.status()) {
        return Err(e);
    }
    match resp.status().as_u16() {
        404 => Ok(None),
        _ => Ok(Some(
            crate::provider::registry::read_json_capped(resp, crate::provider::registry::MAX_JSON)
                .await
                .with_context(|| format!("GET {url}: not JSON"))?,
        )),
    }
}

/// The HCP workspace a Terraform workspace reads, and how to reach its API.
struct Hcp {
    client: reqwest::Client,
    host: String,
    base: String,
    token: String,
    org: String,
    name: String,
}

impl Hcp {
    fn new(backend_type: &str, settings: &Settings, workspace: &str) -> Result<Hcp> {
        let org = text(settings, "organization").with_context(|| {
            format!(
                "backend \"{backend_type}\": `organization` is not set (or TF_CLOUD_ORGANIZATION)"
            )
        })?;
        let name = workspace_name(backend_type, settings, workspace)?;
        let (host, base) = host_and_base(settings);
        let token = token(settings, &host)?;
        Ok(Hcp {
            client: super::reader_client(false)?,
            host,
            base,
            token,
            org: org.to_string(),
            name,
        })
    }

    /// The workspace's URL.
    fn workspace_url(&self) -> String {
        format!(
            "{}/api/v2/organizations/{}/workspaces/{}",
            self.base,
            enc(&self.org),
            enc(&self.name)
        )
    }

    /// The workspace's metadata.
    async fn workspace(&self) -> Result<Value> {
        (api_get(&self.client, &self.workspace_url(), &self.token).await?).with_context(|| {
            format!(
                "HCP workspace \"{}\" not found in organization \"{}\" on {}",
                self.name, self.org, self.host
            )
        })
    }

    /// The URL of the workspace's current state version (its metadata, not its body).
    fn state_version_url(&self, ws: &Value) -> Result<String> {
        Ok(format!(
            "{}/api/v2/workspaces/{}/current-state-version",
            self.base,
            enc(workspace_id(ws)?)
        ))
    }

    /// The workspace's current state version's metadata (never its body), `None`: no state.
    async fn current_state_version(&self, ws: &Value) -> Result<Option<Value>> {
        api_get(&self.client, &self.state_version_url(ws)?, &self.token).await
    }

    /// GET `url`: its JSON, not found, or refused (401, 403); another status is an error.
    async fn answer(&self, url: &str) -> Result<Answer> {
        let resp = api_send(&self.client, url, &self.token).await?;
        let status = resp.status();
        match status.as_u16() {
            404 => Ok(Answer::NotFound),
            401 | 403 => Ok(Answer::Refused(
                refused(url, status).map_or_else(String::new, |e| e.to_string()),
            )),
            _ => match refused(url, status) {
                Some(e) => Err(e),
                None => Ok(Answer::Found(
                    crate::provider::registry::read_json_capped(
                        resp,
                        crate::provider::registry::MAX_JSON,
                    )
                    .await
                    .with_context(|| format!("GET {url}: not JSON"))?,
                )),
            },
        }
    }

    /// Every item of the list at `/api/v2/<path>` (a query allowed), its attributes as `T`.
    async fn all<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<Vec<T>> {
        let sep = if path.contains('?') { '&' } else { '?' };
        let mut out = Vec::new();
        for number in 1..=MAX_PAGES {
            let url = format!(
                "{}/api/v2/{path}{sep}page%5Bnumber%5D={number}&page%5Bsize%5D=100",
                self.base
            );
            let resp = api_send(&self.client, &url, &self.token).await?;
            match refused(&url, resp.status()) {
                Some(e) => return Err(e),
                None if resp.status() == reqwest::StatusCode::NOT_FOUND => {
                    bail!("GET {url} returned 404")
                }
                None => {}
            }
            let body = crate::provider::registry::read_body_capped(
                resp,
                crate::provider::registry::MAX_JSON,
            )
            .await?;
            let page: Page<T> = serde_json::from_slice(&body)
                .with_context(|| format!("GET {url}: not the list expected"))?;
            out.extend(page.data.into_iter().map(|i| i.attributes));
            if (page.meta.and_then(|m| m.pagination))
                .and_then(|p| p.next_page)
                .is_none()
            {
                return Ok(out);
            }
        }
        bail!("the list at /api/v2/{path} has more than {MAX_PAGES} pages")
    }
}

/// A workspace answer's id.
fn workspace_id(ws: &Value) -> Result<&str> {
    ws.pointer("/data/id")
        .and_then(|v| v.as_str())
        .context("the workspace response has no id")
}

/// The workspace's metadata and its current state version's, without the state body: what
/// a live test may read (decision D9).
pub async fn metadata(
    backend_type: &str,
    settings: &Settings,
    workspace: &str,
) -> Result<(Value, Option<Value>)> {
    let hcp = Hcp::new(backend_type, settings, workspace)?;
    let ws = hcp.workspace().await?;
    let sv = hcp.current_state_version(&ws).await?;
    Ok((ws, sv))
}

/// The id of the workspace's current state version (design 0010, 5.6 and 6.1), from two
/// metadata GETs, never the state body: the workspace and its current state version. A
/// workspace that is not there (deleted, or not visible to this token: HCP answers both with
/// 404) or a refused GET is denied; a workspace with no state version holds no state.
pub(super) async fn stat(backend_type: &str, settings: &Settings, workspace: &str) -> Result<Stat> {
    let hcp = Hcp::new(backend_type, settings, workspace)?;
    let ws = match hcp.answer(&hcp.workspace_url()).await? {
        Answer::Found(ws) => ws,
        Answer::NotFound => {
            return Ok(Stat::Denied(format!(
                "HCP workspace \"{}\" in organization \"{}\" on {} is gone, or not visible to \
                 this token",
                hcp.name, hcp.org, hcp.host
            )))
        }
        Answer::Refused(why) => return Ok(Stat::Denied(why)),
    };
    Ok(match hcp.answer(&hcp.state_version_url(&ws)?).await? {
        Answer::Found(sv) => Stat::Found(SourceVersion {
            state_version_id: Some(state_version_id(&sv)?),
            ..SourceVersion::default()
        }),
        Answer::NotFound => Stat::Missing,
        Answer::Refused(why) => Stat::Denied(why),
    })
}

/// What a metadata GET answered.
enum Answer {
    Found(Value),
    NotFound,
    /// 401 or 403 (why).
    Refused(String),
}

/// A state version answer's id.
fn state_version_id(sv: &Value) -> Result<String> {
    sv.pointer("/data/id")
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .context("the state version response has no id")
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
    let meta = SourceVersion {
        state_version_id: Some(state_version_id(&sv)?),
        ..SourceVersion::default()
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
    let state = Some(body).filter(|b| !b.trim().is_empty());
    Ok(Read {
        version: super::version_of(state.as_deref(), meta),
        state,
        source,
        notes,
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
