//! Readers of Terraform backends for state import (design 0008, section 5): one file per
//! backend type, each reading the state a workspace holds from the backend block's evaluated
//! settings.

use anyhow::Result;

pub mod azurerm;
pub mod gcs;
pub mod http;
pub mod local;
pub mod pg;
pub mod remote;
pub mod s3;

/// A backend block's evaluated arguments, nested blocks as objects.
pub type Settings = serde_json::Map<String, serde_json::Value>;

/// What a reader found.
#[derive(Debug, Default)]
pub struct Read {
    /// The state JSON; `None` when the workspace holds no state yet.
    pub state: Option<String>,
    /// Where it was read from, for messages (`s3://bucket/key`).
    pub source: String,
    /// What the caller must print (an HCP workspace's execution mode, say).
    pub notes: Vec<String>,
}

/// Read the state of `workspace` from the `backend_type` backend that `settings` configure.
pub async fn read(backend_type: &str, settings: &Settings, workspace: &str) -> Result<Read> {
    match backend_type {
        "s3" => s3::read(settings, workspace).await,
        "gcs" => gcs::read(settings, workspace).await,
        "azurerm" => azurerm::read(settings, workspace).await,
        "http" => http::read(settings, workspace).await,
        "remote" | "cloud" => remote::read(backend_type, settings, workspace).await,
        "pg" => pg::read(settings, workspace).await,
        "local" => local::read(settings, workspace).await,
        other => Err(not_supported(other)),
    }
}

/// The refusal of a backend type oxid does not read.
pub(crate) fn not_supported(backend_type: &str) -> anyhow::Error {
    crate::state::error::Refused::error(
        "unsupported",
        format!(
            "Backend type '{backend_type}' is not yet supported for remote state import.\n\
             Supported backends: s3, local\n\
             Workaround: export the state (terraform state pull > terraform.tfstate) and run \
             'oxid import tfstate terraform.tfstate'"
        ),
    )
}
