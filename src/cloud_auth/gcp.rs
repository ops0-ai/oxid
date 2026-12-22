//! Google credentials (design 0008, 5.1): Application Default Credentials, `credentials`,
//! `access_token` and `impersonate_service_account`. Track K1 builds it; the `gcs` reader
//! and the `gcp_kms` key provider (track X) use it.

use anyhow::Result;

/// An OAuth access token for `scopes`, from the credential settings of a `gcs` backend or a
/// `gcp_kms` key provider (`credentials`, `access_token`, `impersonate_service_account`).
pub async fn access_token(
    settings: &serde_json::Map<String, serde_json::Value>,
    scopes: &[&str],
) -> Result<String> {
    let _ = (settings, scopes);
    Err(crate::state::error::Refused::error(
        "unsupported",
        "Google credentials are not built yet (track K1, design 0008 section 5.1)",
    ))
}
