use thiserror::Error;

/// Typed state errors. Returned inside `anyhow::Error`; callers recover them with
/// `err.downcast_ref::<StateError>()`.
#[derive(Debug, Error)]
pub enum StateError {
    /// Optimistic concurrency check failed. `None` means "does not exist".
    #[error(
        "state for {address} changed concurrently (expected version {expected:?}, found {actual:?})"
    )]
    StaleResource {
        address: String,
        expected: Option<i64>,
        actual: Option<i64>,
    },

    #[error("{address} is locked by {holder} since {acquired_at}")]
    LockHeld {
        address: String,
        holder: String,
        acquired_at: String,
    },

    #[error(
        "state database schema version {found} is newer than this oxid supports, or a version it lacks (it knows up to {supported}); upgrade oxid"
    )]
    SchemaTooNew { found: i64, supported: i64 },

    /// Run locks that no longer exist (expired and taken by another run, or force-unlocked).
    #[error(
        "{lost} of {held} state locks were lost (expired and taken by another run, or unlocked)"
    )]
    LocksLost { lost: usize, held: usize },

    /// A run's write whose address its lock no longer covers (fencing): nothing was written.
    #[error(
        "the state lock on {address} is gone (expired, taken by another run, or unlocked); nothing was written"
    )]
    NotLocked { address: String },
}

/// A command refused before it changed anything, with a stable code (`lock_held`,
/// `plan_stale`, `saved_plan_mismatch`, `pending_operations`): `apply` records it as a
/// `refused` run. Displays as its message alone.
#[derive(Debug, Error)]
#[error("{message}")]
pub struct Refused {
    pub code: &'static str,
    pub message: String,
    /// Structured facts about the refusal (the addresses, the construct), for `--json`.
    pub details: Option<serde_json::Value>,
}

impl Refused {
    /// A refusal as an error.
    pub fn error(code: &'static str, message: impl Into<String>) -> anyhow::Error {
        Refused {
            code,
            message: message.into(),
            details: None,
        }
        .into()
    }

    /// A refusal with `details`, as an error.
    pub fn with_details(
        code: &'static str,
        message: impl Into<String>,
        details: serde_json::Value,
    ) -> anyhow::Error {
        Refused {
            code,
            message: message.into(),
            details: Some(details),
        }
        .into()
    }

    /// The state of `lineage` is already imported as workspace `name` (design 0008, 10.3).
    pub fn lineage_taken(lineage: &str, name: &str) -> anyhow::Error {
        Refused::with_details(
            "state_mismatch",
            format!(
                "This state (lineage {lineage}) is already imported as workspace \"{name}\": one \
                 state belongs in one workspace. Use that workspace (`OXID_WORKSPACE={name}`), or \
                 if this really is a copy that must live apart, import a copy with a new lineage."
            ),
            serde_json::json!({ "workspace": name, "lineage": lineage }),
        )
    }
}

/// A transaction's COMMIT failed, so whether its writes were saved is unknown: they must not
/// be written again (a replay would duplicate them, or see them as stale).
#[derive(Debug, Error)]
#[error("committing the state transaction failed; whether it was saved is unknown")]
pub struct CommitUnknown;

/// Hide credentials and query parameters in a database URL before printing it:
/// `postgres://user:pass@host/db?password=x` -> `postgres://user:***@host/db`. Text that is not
/// a URL (the keyword form `host=... password=...`) is not shown at all.
pub fn redact_url(url: &str) -> String {
    let url = url.trim();
    let Some((scheme, rest)) = url.split_once("://").filter(|(s, _)| {
        !s.is_empty()
            && s.chars()
                .all(|c| c.is_ascii_alphanumeric() || "+.-".contains(c))
    }) else {
        return "(a connection string that is not a postgres:// URL, not shown)".to_string();
    };
    let rest = rest.split(['?', '#']).next().unwrap_or("");
    match rest.rsplit_once('@') {
        Some((userinfo, host)) => {
            let user = userinfo.split(':').next().unwrap_or("");
            format!("{scheme}://{user}:***@{host}")
        }
        // A URL without a user may still carry `?password=` (or a token in its fragment).
        None => format!("{scheme}://{rest}"),
    }
}
