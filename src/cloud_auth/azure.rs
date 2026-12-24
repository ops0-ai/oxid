//! Azure credentials for the `azurerm` backend (design 0008, 6), on `reqwest` without Azure's
//! SDK (decision D13), as OpenTofu 1.11's azurerm backend finds them: the cloud's endpoints
//! (`environment` or `metadata_host`), Azure AD tokens in its order (client secret, OIDC, managed
//! identity, AKS workload identity, the Azure CLI), the account key through `listKeys`, and
//! Shared Key signing. Tokens and keys are never logged.

use anyhow::{bail, Context, Result};
use base64::Engine as _;
use serde_json::Value;

use crate::state::backends::{flag, switch, text, Settings};

/// The storage scope Azure's blob clients ask for, in every cloud.
pub const STORAGE_RESOURCE: &str = "https://storage.azure.com/";

/// An Azure cloud's endpoints.
#[derive(Debug, Clone)]
pub struct Cloud {
    /// Azure AD (`https://login.microsoftonline.com`).
    pub login: String,
    /// Resource Manager (`https://management.azure.com/`).
    pub resource_manager: String,
    /// Resource Manager's token audience.
    pub arm_audience: String,
    /// The storage suffix: blobs are at `<account>.blob.<suffix>`.
    pub storage_suffix: String,
}

/// The cloud `environment` or `metadata_host` names (the public cloud by default).
pub async fn cloud(settings: &Settings) -> Result<Cloud> {
    let fixed = |login: &str, rm: &str, aud: &str, suffix: &str| Cloud {
        login: login.into(),
        resource_manager: rm.into(),
        arm_audience: aud.into(),
        storage_suffix: suffix.into(),
    };
    let environment = text(settings, "environment");
    let Some(host) = text(settings, "metadata_host") else {
        // As OpenTofu (the names of the library it replaced).
        return Ok(match environment.unwrap_or("public") {
            "public" | "global" | "canary" => fixed(
                "https://login.microsoftonline.com",
                "https://management.azure.com/",
                "https://management.core.windows.net/",
                "core.windows.net",
            ),
            "usgovernment" | "usgovernmentl4" | "dod" | "usgovernmentl5" => fixed(
                "https://login.microsoftonline.us",
                "https://management.usgovcloudapi.net/",
                "https://management.core.usgovcloudapi.net/",
                "core.usgovcloudapi.net",
            ),
            "china" => fixed(
                "https://login.chinacloudapi.cn",
                "https://management.chinacloudapi.cn/",
                "https://management.core.chinacloudapi.cn/",
                "core.chinacloudapi.cn",
            ),
            other => bail!("backend \"azurerm\": unknown environment identifier: {other}"),
        });
    };
    if environment.is_some() {
        bail!("backend \"azurerm\": `metadata_host` and `environment` conflict: set one");
    }
    let scheme = match crate::state::backends::test_plain_http() {
        true => "http",
        false => "https",
    };
    let url = format!("{scheme}://{host}/metadata/endpoints?api-version=2023-11-01");
    let req = crate::state::backends::client(false)?
        .get(url)
        .timeout(timeout(settings)?);
    let doc = send(req)
        .await
        .and_then(|r| r.error_for_status())
        .map_err(|e| e.without_url())
        .with_context(|| format!("retrieving the Azure environment from metadata host {host}"))?;
    let doc = crate::provider::registry::read_json_capped(doc, crate::provider::registry::MAX_JSON)
        .await
        .context("decoding the Azure metadata host's response")?;
    let field = |p: &str| doc.pointer(p).and_then(|v| v.as_str()).map(str::to_string);
    let cloud = Cloud {
        login: field("/authentication/loginEndpoint")
            .context("the metadata host names no login endpoint")?,
        resource_manager: field("/resourceManager")
            .context("the metadata host names no resource manager")?,
        arm_audience: field("/authentication/audiences/0")
            .context("could not find token audience in given metadata host")?,
        storage_suffix: field("/suffixes/storage")
            .context("could not find storage endpoint in given metadata host")?,
    };
    // Secrets and tokens go to these: never in plain text (a test's loopback stub aside).
    for url in [&cloud.login, &cloud.resource_manager] {
        let loopback = (reqwest::Url::parse(url).ok())
            .and_then(|u| u.host_str().map(|h| h == "127.0.0.1" || h == "localhost"))
            .unwrap_or(false);
        if !url.starts_with("https://") && !(loopback && crate::state::backends::test_plain_http())
        {
            bail!("backend \"azurerm\": the metadata host's endpoint {url} is not https");
        }
    }
    Ok(cloud)
}

/// `timeout_seconds` (or ARM_TIMEOUT_SECONDS): how long a blob or metadata request may take,
/// 300 seconds by default as OpenTofu.
pub fn timeout(settings: &Settings) -> Result<std::time::Duration> {
    let secs = match settings.get("timeout_seconds") {
        None | Some(Value::Null) => Some(300),
        Some(Value::Number(n)) => n.as_u64(),
        Some(Value::String(s)) => s.trim().parse().ok(),
        Some(_) => None,
    };
    secs.map(std::time::Duration::from_secs)
        .context("backend \"azurerm\": timeout_seconds expected to be a non-negative integer")
}

/// The boolean settings, checked once: a value that is not a boolean is refused, not read as
/// false.
pub fn check_switches(settings: &Settings) -> Result<()> {
    for name in [
        "use_azuread_auth",
        "use_msi",
        "use_oidc",
        "use_aks_workload_identity",
        "use_cli",
        "snapshot",
    ] {
        switch(settings, name).map_err(|e| anyhow::anyhow!("backend \"azurerm\": {e}"))?;
    }
    Ok(())
}

/// `req` sent, retried up to three times on 429, 5xx and 410 (the instance metadata service
/// while it starts), after `Retry-After` (at most 30s) or 1, 2 and 4 seconds.
pub async fn send(req: reqwest::RequestBuilder) -> reqwest::Result<reqwest::Response> {
    let mut wait = 1;
    for _ in 0..3 {
        let Some(attempt) = req.try_clone() else {
            break;
        };
        let resp = attempt.send().await?;
        let status = resp.status().as_u16();
        if !(status == 429 || status == 410 || status >= 500) {
            return Ok(resp);
        }
        let after = (resp.headers().get("retry-after"))
            .and_then(|v| v.to_str().ok()?.trim().parse::<u64>().ok())
            .unwrap_or(wait)
            .min(30);
        tokio::time::sleep(std::time::Duration::from_secs(after)).await;
        wait *= 2;
    }
    req.send().await
}

/// A setting given directly or as a file's content (`<name>_file_path`); both must agree.
fn value_or_file(settings: &Settings, name: &str, file_setting: &str) -> Result<Option<String>> {
    let value = text(settings, name).map(str::to_string);
    let file = match text(settings, file_setting) {
        Some(path) => Some(
            std::fs::read_to_string(path)
                .with_context(|| format!("error reading the {name} file {path}"))?
                .trim()
                .to_string(),
        ),
        None => None,
    };
    match (value, file.filter(|f| !f.is_empty())) {
        (Some(v), Some(f)) if v != f => bail!(
            "backend \"azurerm\": `{name}` and `{file_setting}` do not match; set one, or the same \
             value in both"
        ),
        (v, f) => Ok(v.or(f)),
    }
}

/// An Azure AD access token for `resource` (its `/.default` scope), from the first credential
/// OpenTofu's azurerm backend would use.
pub async fn token(settings: &Settings, cloud: &Cloud, resource: &str) -> Result<String> {
    let client = crate::state::backends::client(false)?;
    let tenant = text(settings, "tenant_id");
    let client_id = value_or_file(settings, "client_id", "client_id_file_path")?;
    let scope = format!("{}/.default", resource.trim_end_matches('/'));
    let token_url = |tenant: &str| {
        format!(
            "{}/{tenant}/oauth2/v2.0/token",
            cloud.login.trim_end_matches('/')
        )
    };
    if text(settings, "client_certificate").is_some()
        || text(settings, "client_certificate_path").is_some()
    {
        bail!(
            "backend \"azurerm\": oxid does not authenticate with a client certificate. Use a \
             client secret, OIDC, a managed identity or the Azure CLI, or import through tofu: \
             `TF_WORKSPACE=<workspace> tofu state pull | oxid import tfstate -`"
        );
    }
    let secret = value_or_file(settings, "client_secret", "client_secret_file_path")?;
    if let (Some(tenant), Some(id), Some(secret)) = (tenant, &client_id, &secret) {
        let form = [
            ("grant_type", "client_credentials"),
            ("client_id", id),
            ("client_secret", secret),
            ("scope", &scope),
        ];
        let req = client.post(token_url(tenant)).form(&form);
        return token_response(req, "client secret").await;
    }
    if flag(settings, "use_oidc") {
        let (Some(tenant), Some(id)) = (tenant, &client_id) else {
            bail!("backend \"azurerm\": use_oidc needs tenant_id and client_id");
        };
        let assertion = match value_or_file(settings, "oidc_token", "oidc_token_file_path")? {
            Some(t) => t,
            None => oidc_request_token(&client, settings).await?,
        };
        return client_assertion(&client, &token_url(tenant), id, &assertion, &scope).await;
    }
    if flag(settings, "use_msi") {
        return managed_identity(&client, settings, client_id.as_deref(), resource).await;
    }
    if flag(settings, "use_aks_workload_identity") {
        // As Azure's libraries: the identity the AKS webhook injects.
        let env = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        let (Some(tenant), Some(id), Some(file)) = (
            env("AZURE_TENANT_ID").or(tenant.map(str::to_string)),
            env("AZURE_CLIENT_ID").or(client_id.clone()),
            env("AZURE_FEDERATED_TOKEN_FILE"),
        ) else {
            bail!(
                "backend \"azurerm\": use_aks_workload_identity needs AZURE_TENANT_ID, \
                 AZURE_CLIENT_ID and AZURE_FEDERATED_TOKEN_FILE"
            );
        };
        let assertion = std::fs::read_to_string(&file)
            .with_context(|| format!("reading the federated token file {file}"))?;
        // The cloud's login endpoint, never AZURE_AUTHORITY_HOST: OpenTofu always passes the
        // cloud, which takes precedence in Azure's libraries.
        let url = token_url(&tenant);
        return client_assertion(&client, &url, &id, assertion.trim(), &scope).await;
    }
    if cli_enabled(settings) {
        return cli_token(settings, resource).await;
    }
    bail!(
        "backend \"azurerm\": no Azure credentials found: set `access_key` (ARM_ACCESS_KEY), \
         `sas_token` (ARM_SAS_TOKEN), `client_id`, `client_secret` and `tenant_id`, `use_oidc`, \
         `use_msi`, or log in with `az login`"
    )
}

/// `use_cli`: true unless set false, as OpenTofu.
fn cli_enabled(settings: &Settings) -> bool {
    switch(settings, "use_cli").ok().flatten().unwrap_or(true)
}

/// The ID token GitHub Actions (or a compatible service) issues for Azure AD.
async fn oidc_request_token(client: &reqwest::Client, settings: &Settings) -> Result<String> {
    let (Some(url), Some(bearer)) = (
        text(settings, "oidc_request_url"),
        text(settings, "oidc_request_token"),
    ) else {
        bail!(
            "backend \"azurerm\": use_oidc needs `oidc_token`, `oidc_token_file_path`, or \
             `oidc_request_url` with `oidc_request_token` (ACTIONS_ID_TOKEN_REQUEST_URL and \
             ACTIONS_ID_TOKEN_REQUEST_TOKEN in GitHub Actions)"
        );
    };
    let mut url = reqwest::Url::parse(url).context("`oidc_request_url` is not a URL")?;
    url.query_pairs_mut()
        .append_pair("audience", "api://AzureADTokenExchange");
    let req =
        (client.get(url).bearer_auth(bearer)).header("Accept", "application/json; api-version=2.0");
    let resp = send(req)
        .await
        .map_err(|e| e.without_url())
        .context("requesting the OIDC token")?;
    let status = resp.status();
    if !status.is_success() {
        bail!("backend \"azurerm\": the OIDC token request returned {status}");
    }
    let body =
        crate::provider::registry::read_json_capped(resp, crate::provider::registry::MAX_TOKEN)
            .await
            .context("the OIDC token response")?;
    body.get("value")
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .context("the OIDC token response has no value")
}

/// A token for a federated credential (OIDC, workload identity).
async fn client_assertion(
    client: &reqwest::Client,
    url: &str,
    client_id: &str,
    assertion: &str,
    scope: &str,
) -> Result<String> {
    let form = [
        ("grant_type", "client_credentials"),
        ("client_id", client_id),
        (
            "client_assertion_type",
            "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
        ),
        ("client_assertion", assertion),
        ("scope", scope),
    ];
    token_response(client.post(url).form(&form), "federated credential").await
}

/// A managed identity's token, from the endpoint the host provides, as Azure's libraries pick
/// it: App Service (`IDENTITY_ENDPOINT` + `IDENTITY_HEADER`), Cloud Shell (`MSI_ENDPOINT`, or
/// `msi_endpoint`), else the instance metadata service.
async fn managed_identity(
    client: &reqwest::Client,
    settings: &Settings,
    client_id: Option<&str>,
    resource: &str,
) -> Result<String> {
    let env = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    let mut query = vec![("resource", resource)];
    if let Some(id) = client_id {
        query.push(("client_id", id));
    }
    let req = if let Some(endpoint) = env("IDENTITY_ENDPOINT") {
        let (Some(header), None) = (env("IDENTITY_HEADER"), env("IDENTITY_SERVER_THUMBPRINT"))
        else {
            bail!(
                "backend \"azurerm\": oxid reads managed identities on VMs, App Service and Cloud \
                 Shell, not Azure Arc or Service Fabric. Import through tofu: \
                 `TF_WORKSPACE=<workspace> tofu state pull | oxid import tfstate -`"
            );
        };
        query.push(("api-version", "2019-08-01"));
        client
            .get(endpoint)
            .query(&query)
            .header("X-IDENTITY-HEADER", header)
    } else if let Some(endpoint) =
        env("MSI_ENDPOINT").or(text(settings, "msi_endpoint").map(str::to_string))
    {
        client
            .post(endpoint)
            .header("Metadata", "true")
            .form(&query)
    } else {
        let host =
            env("AZURE_POD_IDENTITY_AUTHORITY_HOST").unwrap_or("http://169.254.169.254".into());
        query.push(("api-version", "2018-02-01"));
        client
            .get(format!(
                "{}/metadata/identity/oauth2/token",
                host.trim_end_matches('/')
            ))
            .query(&query)
            .header("Metadata", "true")
            .timeout(std::time::Duration::from_secs(5))
    };
    token_response(req, "managed identity").await
}

/// A token from `az account get-access-token`, as Azure's CLI credential gets it.
async fn cli_token(settings: &Settings, resource: &str) -> Result<String> {
    let mut args = vec![
        "account",
        "get-access-token",
        "--output",
        "json",
        "--resource",
        resource,
    ];
    if let Some(t) = text(settings, "tenant_id") {
        args.extend(["--tenant", t]);
    }
    if let Some(s) = text(settings, "subscription_id") {
        args.extend(["--subscription", s]);
    }
    let out = az(&args).await?;
    out.get("accessToken")
        .and_then(|t| t.as_str())
        .map(str::to_string)
        .context("`az account get-access-token` returned no accessToken")
}

/// How long an Azure CLI call may take, as the external key command.
const AZ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// `az <args>`'s JSON output.
async fn az(args: &[&str]) -> Result<Value> {
    // Windows installs the Azure CLI as `az.cmd`, which Go's PATH lookup (PATHEXT) finds
    // and a plain `az` does not.
    let program = if cfg!(windows) { "az.cmd" } else { "az" };
    // The environment providers get: none of oxid's own secrets (`provenance::child_env`).
    let (set, remove) = crate::provenance::child_env(|k| std::env::var(k).ok());
    let mut cmd = tokio::process::Command::new(program);
    for k in remove {
        cmd.env_remove(k);
    }
    let child = cmd
        .envs(set)
        .args(args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context(
            "backend \"azurerm\": no Azure credentials found (and the Azure CLI `az` is not on \
             PATH): set `access_key` (ARM_ACCESS_KEY), `sas_token` (ARM_SAS_TOKEN), `client_id`, \
             `client_secret` and `tenant_id`, `use_oidc`, `use_msi`, or install the Azure CLI \
             and run `az login`",
        )?;
    // A login waiting on a browser, or a broken proxy, would otherwise hang the run.
    let bound = match crate::executor::test_fault("short-timeout", "az") {
        true => std::time::Duration::from_secs(2),
        false => AZ_TIMEOUT,
    };
    let what = format!("`az {}`", args[..2].join(" "));
    let out = tokio::time::timeout(
        bound,
        super::output_capped(child, crate::provider::registry::MAX_TOKEN),
    )
    .await
    .map_err(|_| {
        anyhow::anyhow!(
            "backend \"azurerm\": the Azure CLI ({what}) did not finish within {} s: run it \
                 yourself to see what it waits for (an expired `az login`, a proxy)",
            bound.as_secs()
        )
    })?
    .with_context(|| format!("backend \"azurerm\": the Azure CLI ({what})"))?;
    if !out.status.success() {
        bail!(
            "backend \"azurerm\": `az {}` failed (run `az login`): {}",
            args[..2].join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    serde_json::from_slice(&out.stdout)
        .with_context(|| format!("`az {}` output", args[..2].join(" ")))
}

/// The subscription to list the account keys in: `subscription_id`, else the Azure CLI's
/// (only when the CLI is the credential, as OpenTofu).
async fn subscription(settings: &Settings) -> Result<Option<String>> {
    if let Some(s) = text(settings, "subscription_id") {
        return Ok(Some(s.to_string()));
    }
    // The credentials [`token`] tries before the CLI.
    let secret = text(settings, "tenant_id").is_some()
        && value_or_file(settings, "client_id", "client_id_file_path")?.is_some()
        && value_or_file(settings, "client_secret", "client_secret_file_path")?.is_some();
    let others = ["use_oidc", "use_msi", "use_aks_workload_identity"];
    if secret || others.iter().any(|f| flag(settings, f)) || !cli_enabled(settings) {
        return Ok(None);
    }
    let show = az(&["account", "show", "--output", "json"]).await?;
    Ok(show.get("id").and_then(|v| v.as_str()).map(str::to_string))
}

/// The storage account's first access key, through Resource Manager's `listKeys` (OpenTofu's
/// way when neither a key, a SAS token nor `use_azuread_auth` is set).
pub async fn list_keys(settings: &Settings, cloud: &Cloud, account: &str) -> Result<String> {
    let rg = text(settings, "resource_group_name");
    let sub = subscription(settings).await?;
    let (Some(rg), Some(sub)) = (rg, sub) else {
        bail!(
            "backend \"azurerm\": to read the storage account's access key, set \
             `resource_group_name` and `subscription_id` (ARM_SUBSCRIPTION_ID); or set \
             `access_key`, `sas_token`, or `use_azuread_auth = true`"
        );
    };
    let token = token(settings, cloud, &cloud.arm_audience).await?;
    let url = format!(
        "{}/subscriptions/{sub}/resourceGroups/{rg}/providers/Microsoft.Storage/storageAccounts/\
         {account}/listKeys?api-version=2023-05-01",
        cloud.resource_manager.trim_end_matches('/')
    );
    let req = (crate::state::backends::client(false)?.post(url))
        .bearer_auth(token)
        .header("Content-Length", "0");
    let resp = send(req)
        .await
        .map_err(|e| e.without_url())
        .context("listing the storage account's access keys")?;
    let status = resp.status();
    let body =
        crate::provider::registry::read_json_capped(resp, crate::provider::registry::MAX_TOKEN)
            .await
            .unwrap_or_default();
    if !status.is_success() {
        let why = body.pointer("/error/message").unwrap_or(&Value::Null);
        bail!("backend \"azurerm\": listing the access keys of {account} returned {status}: {why}");
    }
    body.pointer("/keys/0/value")
        .and_then(|v| v.as_str())
        .map(str::to_string)
        .context("malformed structure returned from the ListKeys function")
}

/// The `access_token` of an OAuth token response (Azure AD, IMDS).
async fn token_response(req: reqwest::RequestBuilder, what: &str) -> Result<String> {
    let resp = send(req)
        .await
        .map_err(|e| e.without_url())
        .with_context(|| format!("Azure token request ({what}) failed"))?;
    let status = resp.status();
    let body =
        crate::provider::registry::read_json_capped(resp, crate::provider::registry::MAX_TOKEN)
            .await
            .unwrap_or_default();
    if !status.is_success() {
        // The error code and description only: never the request.
        let why = body.get("error_description").or(body.get("error"));
        bail!(
            "Azure AD refused the {what} ({status}): {}",
            why.unwrap_or(&Value::Null)
        );
    }
    body.get("access_token")
        .and_then(|t| t.as_str())
        .map(str::to_string)
        .with_context(|| format!("Azure's token response ({what}) has no access_token"))
}

/// The `Authorization` header of a Shared Key request (`SharedKey <account>:<signature>`):
/// `method` on `url` with these `x-ms-*` headers, no body.
pub fn shared_key(
    account: &str,
    key: &str,
    method: &str,
    url: &reqwest::Url,
    ms_headers: &[(&str, &str)],
    content_length: usize,
) -> Result<String> {
    use hmac::Mac;
    let key = base64::engine::general_purpose::STANDARD
        .decode(key)
        .context("backend \"azurerm\": `access_key` is not base64")?;
    let mut headers: Vec<(String, &str)> = (ms_headers.iter())
        .map(|(k, v)| (k.to_ascii_lowercase(), *v))
        .collect();
    headers.sort();
    let length = match content_length {
        0 => String::new(),
        n => n.to_string(),
    };
    // VERB, Content-Encoding, -Language, -Length, -MD5, -Type, Date, If-Modified-Since,
    // If-Match, If-None-Match, If-Unmodified-Since, Range.
    let mut sts = format!("{method}\n\n\n{length}\n\n\n\n\n\n\n\n\n");
    for (k, v) in &headers {
        sts.push_str(&format!("{k}:{v}\n"));
    }
    sts.push_str(&format!("/{account}{}", url.path()));
    let mut query: std::collections::BTreeMap<String, Vec<String>> = Default::default();
    for (k, v) in url.query_pairs() {
        query
            .entry(k.to_ascii_lowercase())
            .or_default()
            .push(v.into_owned());
    }
    for (k, mut v) in query {
        v.sort();
        sts.push_str(&format!("\n{k}:{}", v.join(",")));
    }
    let mut mac = hmac::Hmac::<sha2::Sha256>::new_from_slice(&key)
        .context("backend \"azurerm\": `access_key` is not a key")?;
    mac.update(sts.as_bytes());
    let signature = base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes());
    Ok(format!("SharedKey {account}:{signature}"))
}
