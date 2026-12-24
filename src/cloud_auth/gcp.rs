//! Google credentials (design 0008, 5.1), on `reqwest` without Google's SDK (decision D13):
//! `access_token`, `credentials` (a service-account key or gcloud's `authorized_user` file, as a
//! path or its JSON), then Application Default Credentials (`GOOGLE_APPLICATION_CREDENTIALS`,
//! gcloud's `application_default_credentials.json`, the metadata server), and
//! `impersonate_service_account` through IAM Credentials. Tokens are never logged.

use anyhow::{bail, Context, Result};
use base64::Engine as _;
use serde_json::Value;

const TOKEN_URI: &str = "https://oauth2.googleapis.com/token";
const CLOUD_PLATFORM: &str = "https://www.googleapis.com/auth/cloud-platform";

/// An OAuth access token for `scopes`, from the credential settings of a `gcs` backend or a
/// `gcp_kms` key provider (`credentials`, `access_token`, `impersonate_service_account`).
pub async fn access_token(
    settings: &serde_json::Map<String, Value>,
    scopes: &[&str],
) -> Result<String> {
    let text = |k: &str| {
        settings
            .get(k)
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
    };
    let client = crate::state::backends::client(false)?;
    let source = match text("access_token") {
        Some(token) => token.to_string(),
        None => {
            let creds = match text("credentials") {
                Some(c) => Some(credentials_json(c)?),
                None => adc_file()?,
            };
            // Impersonation starts from a cloud-platform token, as Google's libraries do.
            let source_scopes = match text("impersonate_service_account") {
                Some(_) => vec![CLOUD_PLATFORM],
                None => scopes.to_vec(),
            };
            match creds {
                Some(json) => token_from(&client, &json, &source_scopes).await?,
                None => metadata_token(&client).await?,
            }
        }
    };
    match text("impersonate_service_account") {
        Some(sa) => {
            let delegates: Vec<String> = (settings.get("impersonate_service_account_delegates"))
                .and_then(|v| v.as_array())
                .map(|a| {
                    (a.iter().filter_map(|d| d.as_str()))
                        .map(|d| format!("projects/-/serviceAccounts/{d}"))
                        .collect()
                })
                .unwrap_or_default();
            impersonate(&client, &source, sa, &delegates, scopes).await
        }
        None => Ok(source),
    }
}

/// A `credentials` setting: the JSON itself, or a path to it.
fn credentials_json(value: &str) -> Result<Value> {
    let text = match value.trim_start().starts_with('{') {
        true => value.to_string(),
        false => std::fs::read_to_string(value).with_context(|| {
            // Named only when it looks like a path: the value may be a key.
            match value.len() < 1024 && !value.contains(['\n', '"']) {
                true => format!("Failed to read the Google credentials file {value}"),
                false => "Failed to read the Google credentials (not a file, not JSON)".into(),
            }
        })?,
    };
    serde_json::from_str(&text).context("Google credentials are not JSON")
}

/// Application Default Credentials from a file: `GOOGLE_APPLICATION_CREDENTIALS`, then gcloud's
/// well-known file. `None`: neither exists (the metadata server is next).
fn adc_file() -> Result<Option<Value>> {
    if let Some(path) = std::env::var_os("GOOGLE_APPLICATION_CREDENTIALS").filter(|p| !p.is_empty())
    {
        let path = path.to_string_lossy().into_owned();
        return credentials_json(&path).map(Some);
    }
    let dir = match std::env::var_os("CLOUDSDK_CONFIG").filter(|p| !p.is_empty()) {
        Some(d) => std::path::PathBuf::from(d),
        // gcloud's configuration directory: `%APPDATA%\gcloud` on Windows.
        None if cfg!(windows) => match crate::svchost::app_data() {
            Some(d) => d.join("gcloud"),
            None => return Ok(None),
        },
        None => match crate::svchost::home() {
            Some(h) => h.join(".config").join("gcloud"),
            None => return Ok(None),
        },
    };
    let file = dir.join("application_default_credentials.json");
    match file.is_file() {
        true => credentials_json(&file.to_string_lossy()).map(Some),
        false => Ok(None),
    }
}

/// A token from a credentials file's JSON, by its `type`.
async fn token_from(client: &reqwest::Client, json: &Value, scopes: &[&str]) -> Result<String> {
    let field = |k: &str| json.get(k).and_then(|v| v.as_str()).unwrap_or_default();
    match field("type") {
        "service_account" => {
            let assertion = service_account_jwt(json, scopes)?;
            let uri = Some(field("token_uri"))
                .filter(|u| !u.is_empty())
                .unwrap_or(TOKEN_URI);
            let form = [
                ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
                ("assertion", assertion.as_str()),
            ];
            token_response(client.post(uri).form(&form), "service account key").await
        }
        "authorized_user" => {
            let form = [
                ("grant_type", "refresh_token"),
                ("client_id", field("client_id")),
                ("client_secret", field("client_secret")),
                ("refresh_token", field("refresh_token")),
            ];
            let uri = Some(field("token_uri"))
                .filter(|u| !u.is_empty())
                .unwrap_or(TOKEN_URI);
            token_response(client.post(uri).form(&form), "gcloud user credentials").await
        }
        // `gcloud auth application-default login --impersonate-service-account`.
        "impersonated_service_account" => {
            let source = json
                .get("source_credentials")
                .context("impersonated_service_account credentials without source_credentials")?;
            let token = Box::pin(token_from(client, source, &[CLOUD_PLATFORM])).await?;
            let url = field("service_account_impersonation_url");
            let sa = url
                .rsplit_once("serviceAccounts/")
                .and_then(|(_, rest)| rest.split_once(':'))
                .map(|(sa, _)| sa)
                .context("impersonated_service_account credentials without a service account")?;
            impersonate(client, &token, sa, &[], scopes).await
        }
        other => bail!(
            "Google credentials of type {other:?} are not supported by oxid (service_account, \
             authorized_user and impersonated_service_account are); use `access_token`, or \
             import through tofu: `TF_WORKSPACE=<workspace> tofu state pull | oxid import \
             tfstate -`"
        ),
    }
}

/// A service-account key's signed JWT (RS256) for the token endpoint.
fn service_account_jwt(json: &Value, scopes: &[&str]) -> Result<String> {
    use rsa::pkcs8::DecodePrivateKey;
    use rsa::signature::{SignatureEncoding, Signer};
    let field = |k: &str| json.get(k).and_then(|v| v.as_str()).unwrap_or_default();
    let key = rsa::RsaPrivateKey::from_pkcs8_pem(field("private_key"))
        .context("the service account key's private_key is not a PKCS#8 RSA key")?;
    let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let now = chrono::Utc::now().timestamp();
    let uri = Some(field("token_uri"))
        .filter(|u| !u.is_empty())
        .unwrap_or(TOKEN_URI);
    let header = serde_json::json!({"alg": "RS256", "typ": "JWT", "kid": field("private_key_id")});
    let claims = serde_json::json!({
        "iss": field("client_email"),
        "scope": scopes.join(" "),
        "aud": uri,
        "iat": now,
        "exp": now + 3600,
    });
    let input = format!(
        "{}.{}",
        b64.encode(header.to_string()),
        b64.encode(claims.to_string())
    );
    let signer = rsa::pkcs1v15::SigningKey::<sha2::Sha256>::new(key);
    let signature = signer.sign(input.as_bytes()).to_bytes();
    Ok(format!("{input}.{}", b64.encode(signature)))
}

/// The `access_token` of an OAuth token response.
async fn token_response(req: reqwest::RequestBuilder, what: &str) -> Result<String> {
    let resp = req
        .send()
        .await
        .with_context(|| format!("Google token request ({what}) failed"))?;
    let status = resp.status();
    let body =
        crate::provider::registry::read_json_capped(resp, crate::provider::registry::MAX_TOKEN)
            .await
            .unwrap_or_default();
    if !status.is_success() {
        // The error code and description only: never the request.
        let why = body.get("error_description").or(body.get("error"));
        bail!(
            "Google refused the {what} ({status}): {}",
            why.unwrap_or(&Value::Null)
        );
    }
    body.get("access_token")
        .and_then(|t| t.as_str())
        .map(str::to_string)
        .with_context(|| format!("Google's token response ({what}) has no access_token"))
}

/// A token from the GCE/GKE metadata server.
async fn metadata_token(client: &reqwest::Client) -> Result<String> {
    let host = std::env::var("GCE_METADATA_HOST").unwrap_or("metadata.google.internal".into());
    let url = format!("http://{host}/computeMetadata/v1/instance/service-accounts/default/token");
    let req = client
        .get(url)
        .header("Metadata-Flavor", "Google")
        .timeout(std::time::Duration::from_secs(3));
    token_response(req, "metadata server credentials")
        .await
        .context(
            "No Google credentials found: set `credentials` or `access_token`, \
             GOOGLE_APPLICATION_CREDENTIALS, or run `gcloud auth application-default login`",
        )
}

/// A token of service account `sa` for `scopes`, through IAM Credentials' generateAccessToken.
async fn impersonate(
    client: &reqwest::Client,
    source: &str,
    sa: &str,
    delegates: &[String],
    scopes: &[&str],
) -> Result<String> {
    let url = format!(
        "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/{sa}:generateAccessToken"
    );
    let resp = client
        .post(url)
        .bearer_auth(source)
        .json(&serde_json::json!({ "scope": scopes, "delegates": delegates }))
        .send()
        .await
        .with_context(|| format!("impersonating {sa} failed"))?;
    let status = resp.status();
    let body =
        crate::provider::registry::read_json_capped(resp, crate::provider::registry::MAX_TOKEN)
            .await
            .unwrap_or_default();
    if !status.is_success() {
        let why = body.pointer("/error/message").unwrap_or(&Value::Null);
        bail!("Google refused impersonating {sa} ({status}): {why}");
    }
    body.get("accessToken")
        .and_then(|t| t.as_str())
        .map(str::to_string)
        .context("generateAccessToken returned no accessToken")
}
