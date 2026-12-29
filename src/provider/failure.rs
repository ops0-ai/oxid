//! A provider failure, classified (design 0010, 11, M6.3): which provider, at which stage, and
//! whether a retry may succeed (from the gRPC status or the transport, never from diagnostic
//! text). Attached as `anyhow` context; JSON shows it as `details.provider_failure`. Attached
//! by track X.

use serde::Serialize;

/// Where in a provider's life the call failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    Install,
    Start,
    Schema,
    Configure,
    Validate,
    Plan,
    Apply,
    Read,
    Import,
    Upgrade,
    Close,
}

impl Stage {
    pub fn as_str(self) -> &'static str {
        match self {
            Stage::Install => "install",
            Stage::Start => "start",
            Stage::Schema => "schema",
            Stage::Configure => "configure",
            Stage::Validate => "validate",
            Stage::Plan => "plan",
            Stage::Apply => "apply",
            Stage::Read => "read",
            Stage::Import => "import",
            Stage::Upgrade => "upgrade",
            Stage::Close => "close",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ProviderFailure {
    /// The provider's source (`registry.terraform.io/hashicorp/aws`).
    pub provider: String,
    pub address: Option<String>,
    pub stage: Stage,
    pub retryable: bool,
    pub run_id: Option<String>,
}

impl std::fmt::Display for ProviderFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let retryable = if self.retryable { "yes" } else { "no" };
        write!(
            f,
            "provider {}, stage {}, retryable: {retryable}",
            self.provider,
            self.stage.as_str()
        )
    }
}
