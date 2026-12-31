//! The `http` backend reader (design 0008, 5.2.4): GET `address`, basic auth from `username`
//! and `password` (or `TF_HTTP_*`). No workspaces, as OpenTofu. Locking is not used to read.

use anyhow::{bail, Context, Result};

use super::{flag, refuse_settings, text, Probe, Read, Settings};
use crate::state::source::SourceVersion;

pub async fn read(settings: &Settings, _workspace: &str) -> Result<Read> {
    // Its one state lands in whichever oxid workspace is selected; only asking for a named
    // Terraform workspace is refused.
    let asked = std::env::var("TF_WORKSPACE").ok().filter(|w| !w.is_empty());
    if let Some(workspace) = asked.filter(|w| w != "default") {
        bail!(
            "The http backend has no workspaces (tofu: \"workspaces not supported\"), so it \
             holds no state for Terraform workspace \"{workspace}\". Unset TF_WORKSPACE, or use \
             OXID_WORKSPACE=<name> to choose where its one state lands."
        );
    }
    let (req, source) = request(settings, reqwest::Method::GET)?;
    let resp = req
        .send()
        .await
        .map_err(|e| e.without_url())
        .with_context(|| format!("backend \"http\": GET {source} failed"))?;
    let status = resp.status();
    let meta = SourceVersion {
        etag: (resp.headers().get(reqwest::header::ETAG))
            .and_then(|v| v.to_str().ok())
            .map(str::to_string),
        ..SourceVersion::default()
    };
    // As OpenTofu: 200 is the state, 204 and 404 (and an empty body) are none.
    let state = match status.as_u16() {
        200 => {
            let body = crate::provider::registry::read_text_capped(
                resp,
                crate::provider::registry::MAX_LARGE,
            )
            .await
            .context("backend \"http\": reading the state")?;
            (!body.trim().is_empty()).then_some(body)
        }
        204 | 404 => None,
        401 | 403 => bail!(
            "backend \"http\": GET {source} was refused ({status}): check username and password \
             (or TF_HTTP_USERNAME and TF_HTTP_PASSWORD)"
        ),
        _ => bail!("backend \"http\": GET {source} returned {status}"),
    };
    Ok(Read {
        version: super::version_of(state.as_deref(), meta),
        state,
        source,
        notes: Vec::new(),
    })
}

/// `HEAD` of the address (design 0010, 6.1): never a GET, whose body is the state. A server
/// that does not answer HEAD leaves it unchecked.
pub(super) async fn probe(settings: &Settings) -> Result<Probe> {
    let (req, source) = request(settings, reqwest::Method::HEAD)?;
    let resp = req
        .send()
        .await
        .map_err(|e| e.without_url())
        .with_context(|| format!("backend \"http\": HEAD {source} failed"))?;
    let status = resp.status();
    Ok(match status.as_u16() {
        200..=299 | 404 => Probe::Ready,
        401 | 403 => Probe::Denied(format!(
            "backend \"http\": HEAD {source} was refused ({status}): check username and \
             password (or TF_HTTP_USERNAME and TF_HTTP_PASSWORD)"
        )),
        405 | 501 => Probe::Unchecked(format!(
            "backend \"http\": {source} does not answer HEAD ({status}), and a GET would read \
             the state"
        )),
        _ => Probe::Unchecked(format!("backend \"http\": HEAD {source} returned {status}")),
    })
}

/// A `method` request for `address`, with basic auth from `username` and `password` (or the
/// address's own), and the address as messages show it (no credentials, no query).
fn request(
    settings: &Settings,
    method: reqwest::Method,
) -> Result<(reqwest::RequestBuilder, String)> {
    check_settings(settings)?;
    let Some(address) = text(settings, "address") else {
        bail!(
            "backend \"http\": `address` is not set (in the block, -backend-config, or \
             TF_HTTP_ADDRESS)"
        );
    };
    // Not echoed: it may hold a password or a token.
    let url = reqwest::Url::parse(address)
        .map_err(|_| anyhow::anyhow!("backend \"http\": `address` is not a URL"))?;
    if !matches!(url.scheme(), "https" | "http") {
        bail!("backend \"http\": `address` must be an http or https URL");
    }
    let insecure = flag(settings, "skip_cert_verification");
    if insecure {
        eprintln!(
            "warning: backend \"http\": skip_cert_verification is set, so the server's \
             certificate is not checked"
        );
    }
    // The address without its credentials, for the request (an error prints its URL); and
    // without its query too (it may hold a token), for messages and the run record.
    let mut bare = url.clone();
    let _ = bare.set_password(None);
    let _ = bare.set_username("");
    let mut shown = bare.clone();
    shown.set_query(None);
    shown.set_fragment(None);
    let source = shown.to_string();
    let mut req = super::reader_client(insecure)?.request(method, bare);
    let decode = |s: &str| super::percent_decode(s);
    let user = (text(settings, "username").map(str::to_string))
        .or(Some(decode(url.username())).filter(|u| !u.is_empty()));
    if let Some(user) = user {
        let password =
            (text(settings, "password").map(str::to_string)).or(url.password().map(decode));
        if url.scheme() == "http" && password.is_some() && !is_loopback(&url) {
            eprintln!(
                "warning: backend \"http\": the password is sent in plain text over http:// \
                 to {source}; use an https:// address"
            );
        }
        req = req.basic_auth(user, password);
    }
    Ok((req, source))
}

/// `url`'s host is this machine (`localhost`, `127.0.0.0/8`, `::1`).
fn is_loopback(url: &reqwest::Url) -> bool {
    let host = url.host_str().unwrap_or("");
    host.eq_ignore_ascii_case("localhost")
        || (host.trim_start_matches('[').trim_end_matches(']'))
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// Refuse the settings this reader does not take, with no I/O (design 0009, section 8): client
/// certificates (mutual TLS) and extra headers. [`read`] calls it.
pub fn check_settings(settings: &Settings) -> Result<()> {
    refuse_settings(
        "http",
        settings,
        &[
            "client_certificate_pem",
            "client_private_key_pem",
            "client_ca_certificate_pem",
            "headers",
        ],
    )
}
