//! A provider failure, classified (design 0010, 11, M6.3): which provider, at which stage, and
//! whether a retry may succeed (from the gRPC status or the transport, never from diagnostic
//! text). Attached as `anyhow` context by `manager.rs` (so `{:#}` reads `provider …, stage
//! apply, retryable: no: <the error>`); JSON shows it as `details.provider_failure`.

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

impl ProviderFailure {
    /// The failure classified in `e` (a context somewhere in its chain), if any.
    pub fn of(e: &anyhow::Error) -> Option<&ProviderFailure> {
        e.downcast_ref::<ProviderFailure>()
    }
}

/// gRPC codes a retry may get past: the provider or its cloud API was unreachable, too slow or
/// throttled. Everything else (a diagnostic, a bad request, a crash) fails the same way again.
fn retryable_code(code: tonic::Code) -> bool {
    matches!(
        code,
        tonic::Code::Unavailable | tonic::Code::DeadlineExceeded | tonic::Code::ResourceExhausted
    )
}

/// Whether `e` failed on a retryable gRPC status (kept by `protocol::RpcError` or as the
/// `tonic::Status` itself) or on the transport (gRPC's, or a registry download's). Never from
/// the text.
pub fn retryable(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        if let Some(r) = c.downcast_ref::<super::protocol::RpcError>() {
            return retryable_code(r.code);
        }
        if let Some(s) = c.downcast_ref::<tonic::Status>() {
            return retryable_code(s.code());
        }
        if let Some(r) = c.downcast_ref::<reqwest::Error>() {
            // A download (install) that could not connect or timed out.
            return r.is_connect() || r.is_timeout();
        }
        c.is::<tonic::transport::Error>()
    })
}

/// Whether `e` failed past a deadline (the provider's, or oxid's own RPC deadline).
fn past_deadline(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        let rpc = c
            .downcast_ref::<super::protocol::RpcError>()
            .map(|r| r.code);
        let status = c.downcast_ref::<tonic::Status>().map(|s| s.code());
        rpc.or(status) == Some(tonic::Code::DeadlineExceeded)
    })
}

/// Attach a [`ProviderFailure`] to the error of a call to `provider` at `stage`, once: an error
/// classified already (an install failing a start) keeps its stage. An apply past its deadline
/// is not retryable: the object may exist (its journal row stays), so it is reconciled
/// (`oxid state pending`) before anything is tried again.
pub trait Classify<T> {
    fn classify(self, provider: &str, stage: Stage) -> anyhow::Result<T>;
}

impl<T> Classify<T> for anyhow::Result<T> {
    fn classify(self, provider: &str, stage: Stage) -> anyhow::Result<T> {
        self.map_err(|e| {
            if ProviderFailure::of(&e).is_some() {
                return e;
            }
            let failure = ProviderFailure {
                provider: provider.to_string(),
                address: None,
                stage,
                retryable: retryable(&e) && !(stage == Stage::Apply && past_deadline(&e)),
                run_id: None,
            };
            e.context(failure)
        })
    }
}

/// Fill in the instance and run a classified failure in `e` happened in (the engine knows
/// them, the provider manager does not).
pub fn locate(mut e: anyhow::Error, address: &str, run_id: Option<&str>) -> anyhow::Error {
    if let Some(f) = e.downcast_mut::<ProviderFailure>() {
        f.address.get_or_insert_with(|| address.to_string());
        if f.run_id.is_none() {
            f.run_id = run_id.map(String::from);
        }
    }
    e
}

/// A failure classified in `e` made not retryable: its provider process has exited (a crash:
/// the gRPC status says unavailable, but a retry meets the same bug).
pub fn crashed(mut e: anyhow::Error) -> anyhow::Error {
    if let Some(f) = e.downcast_mut::<ProviderFailure>() {
        f.retryable = false;
    }
    e
}
