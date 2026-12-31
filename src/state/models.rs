use serde::{Deserialize, Serialize};

// ─── Resource-Level State ───────────────────────────────────────────────────

/// A resource's state as stored in the database.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceState {
    pub id: String,
    pub workspace_id: String,
    pub module_path: String,
    pub resource_type: String,
    pub resource_name: String,
    pub resource_mode: String,
    pub provider_source: String,
    pub index_key: Option<String>,
    pub address: String,
    pub status: String,
    pub attributes_json: String,
    pub sensitive_attrs: Vec<String>,
    /// The provider's resource schema version the attributes were written with.
    /// `None` for rows written before oxid recorded it (taken as the current version).
    pub schema_version: Option<i32>,
    pub created_at: String,
    pub updated_at: String,
    /// Optimistic-concurrency version: +1 on every write. An insert starts above every version
    /// the address could have had before (the workspace serial + 1), so versions never repeat.
    #[serde(default)]
    pub version: i64,
    /// Opaque provider data stored with the instance (`private` in the provider protocol),
    /// passed back on every later RPC for it. Empty when the provider sent none.
    #[serde(default, skip_serializing)]
    pub private: Vec<u8>,
    /// `lifecycle { destroy = false }` as last applied (OpenTofu's `skip_destroy`): the object
    /// is forgotten, not destroyed, also once its configuration is gone.
    #[serde(default)]
    pub skip_destroy: bool,
    /// The configuration revision that last wrote the row (design 0008, 21.3); all `None` for
    /// rows written before 0.11 or outside a repository.
    #[serde(default, skip_serializing)]
    pub revision: Revision,
}

/// A configuration revision: the commit and tree a run applied, whether its checkout had
/// uncommitted changes, which checkout it was, a hash of its configuration files, and the run.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Revision {
    pub commit: Option<String>,
    pub dirty: Option<bool>,
    pub tree: Option<String>,
    pub worktree: Option<String>,
    pub config_hash: Option<String>,
    pub run_id: Option<String>,
}

/// A workspace's revision pin (design 0008, 21.6): plans and applies need a commit containing it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pin {
    pub commit: String,
    pub tree: Option<String>,
    /// The pin moves to each commit an apply wholly applies.
    pub advance: bool,
}

/// What a workspace's runs say about where its state came from.
#[derive(Debug, Clone, Default)]
pub struct Origin {
    /// The newest succeeded run that recorded a `state_source`: its id and `provenance_json`.
    pub source: Option<(String, serde_json::Value)>,
    /// The newest succeeded run that wrote state (not a plan or a pin change): its id and
    /// operation. The workspace mirrors Terraform state while that is a `sync`.
    pub last_write: Option<(String, String)>,
}

/// The run operations that are not oxid writing the state as its owner (`Origin::last_write`
/// skips them), so none ends a `sync` mirror or blocks the next sync: an export's serial bump,
/// a journal row cleared, values decrypted in place (or, with `-lost-key`, dropped: a sync
/// brings them back).
pub const NON_WRITING_OPERATIONS: &[&str] = &[
    PLAN_OPERATION,
    "workspace pin",
    "workspace unpin",
    "state export",
    "state pending clear",
    "encryption disable",
    "encryption disable -lost-key",
];

/// The provenance entry of every 0.11.3 run: `true` when a `terraform_remote_state` it read
/// (or planned to read at apply) had a sensitive output, `false` when those it read had none,
/// and for a run that reads none the newest state-writing run's value (`null` when that is
/// unknown). A flag only (agent mode, design 0009, 9.1).
pub const READ_REMOTE_SENSITIVE: &str = "read_remote_sensitive";

/// What a workspace's state-writing runs (not plans) recorded of [`READ_REMOTE_SENSITIVE`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RemoteReads {
    /// One recorded `true`.
    pub writer_true: bool,
    /// One recorded nothing (0.11.2 or older).
    pub writer_absent: bool,
    /// One recorded `true` or `false`.
    pub writer_bool: bool,
    /// The newest one's `true` or `false`.
    pub newest: Option<bool>,
}

/// Whether agent mode refuses to print values for a workspace with `reads` (design 0009,
/// 9.1): when a writer recorded a sensitive read, whatever the configuration; or when the
/// configuration declares a `terraform_remote_state` (or does not load: `declares`) and this
/// command read a sensitive one (`current`) or the newest writer recorded neither value (an
/// older runner, an import or sync of Terraform state, or no writer yet: unknown, failing
/// closed). A writer that recorded nothing does not refuse on its own, and an older one is
/// lifted by a newer writer that recorded `false`: `true` alone is sticky.
pub fn remote_values_refused(reads: RemoteReads, declares: bool, current: bool) -> bool {
    reads.writer_true || (declares && (current || reads.newest.is_none()))
}

/// SQL (on `runs`, both backends) for a run that wrote the state: it succeeded, or it committed
/// rows before it failed or stopped (a partly failed `destroy -target`), which its history shows.
// shortcut: the history lookup uses the workspace index (no index on run_id) and runs only for
// runs that did not succeed; add one if a workspace's failed runs ever get many.
pub const RUN_WROTE: &str = "status = 'succeeded' OR EXISTS (SELECT 1 FROM resource_history h
    WHERE h.workspace_id = runs.workspace_id AND h.run_id = runs.id)";

/// Who ran a run that wrote a row, and when, for the stale-write guard (design 0008, 21.5).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunWriter {
    /// RFC 3339.
    pub started_at: String,
    pub actor: Option<String>,
    pub agent: Option<String>,
    pub ci_run_url: Option<String>,
    pub hostname: Option<String>,
    /// The configuration revision the run applied (`runs.config_*`), its `run_id` the run.
    pub revision: Revision,
}

impl ResourceState {
    /// Create a new resource state with default values.
    pub fn new(
        workspace_id: &str,
        resource_type: &str,
        resource_name: &str,
        address: &str,
    ) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            workspace_id: workspace_id.to_string(),
            module_path: crate::config::address::module_of(address),
            resource_type: resource_type.to_string(),
            resource_name: resource_name.to_string(),
            resource_mode: "managed".to_string(),
            provider_source: String::new(),
            index_key: None,
            address: address.to_string(),
            status: "planned".to_string(),
            attributes_json: "{}".to_string(),
            sensitive_attrs: vec![],
            schema_version: None,
            created_at: chrono::Utc::now().to_rfc3339(),
            updated_at: chrono::Utc::now().to_rfc3339(),
            version: 0,
            private: vec![],
            skip_destroy: false,
            revision: Revision::default(),
        }
    }
}

/// A stored provider as an instance source: oxid's `hashicorp/aws[.alias]` as is, imported
/// Terraform/OpenTofu state's `provider["<host>/hashicorp/aws"][.alias]` unwrapped to
/// `<host>/hashicorp/aws[.alias]`.
pub fn provider_instance(stored: &str) -> String {
    let p = stored.trim();
    match p
        .strip_prefix("provider[\"")
        .and_then(|rest| rest.split_once("\"]"))
    {
        Some((source, after)) => {
            crate::provider::manager::instance_source(source, after.strip_prefix('.'))
        }
        None => p.to_string(),
    }
}

/// The registry host a short provider source (`hashicorp/aws`) names, as `state export` writes it.
pub const DEFAULT_PROVIDER_HOST: &str = "registry.terraform.io";

/// OpenTofu's registry: a short provider source names it as much as [`DEFAULT_PROVIDER_HOST`].
pub const OPENTOFU_PROVIDER_HOST: &str = "registry.opentofu.org";

/// A provider source (`aws`, `hashicorp/aws` or `<host>/hashicorp/aws`, no alias) as
/// `host/namespace/type`, lowercase, short forms on [`DEFAULT_PROVIDER_HOST`] (a bare type in
/// the `hashicorp` namespace); `None` when it is not one. Namespace and type are checked as
/// `RegistryClient::parse_source` checks them, a host as the provider manager does, so every
/// address accepted here is one later commands install from.
pub fn provider_fqn(source: &str) -> Option<String> {
    // Terraform 0.13's legacy namespace (`-/null`) is the hashicorp provider.
    let legacy = source.replace("/-/", "/hashicorp/");
    let source = match source.strip_prefix("-/") {
        Some(ty) => format!("hashicorp/{ty}"),
        None => legacy,
    };
    let source = source.as_str();
    let parse = crate::provider::registry::RegistryClient::parse_source;
    let host = |h: &str| {
        h.starts_with(|c: char| c.is_ascii_alphanumeric())
            && !h.contains("..")
            && h.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | ':'))
    };
    let fqn = match source.split('/').collect::<Vec<_>>()[..] {
        [t] => {
            parse(&format!("hashicorp/{t}")).ok()?;
            format!("{DEFAULT_PROVIDER_HOST}/hashicorp/{t}")
        }
        [_, _] => {
            parse(source).ok()?;
            format!("{DEFAULT_PROVIDER_HOST}/{source}")
        }
        [h, _, _] if host(h) => {
            parse(source).ok()?;
            source.to_string()
        }
        _ => return None,
    };
    Some(fqn.to_ascii_lowercase())
}

/// `replace_provider`'s `from` and `to` as [`provider_fqn`]s, or an error naming the bad one.
pub fn provider_pair(from: &str, to: &str) -> anyhow::Result<(String, String)> {
    let fqn = |s: &str| {
        provider_fqn(s.trim()).ok_or_else(|| {
            anyhow::anyhow!("Invalid provider address {s:?}: expected [<host>/]<namespace>/<type>")
        })
    };
    Ok((fqn(from)?, fqn(to)?))
}

/// Why `replace_provider` wrote nothing: a row changed or went away while it ran.
pub fn replace_provider_raced(address: &str) -> String {
    format!(
        "{address} changed while its provider was being replaced; nothing was written, run it \
         again"
    )
}

/// The history attributes of a `replace-provider` row.
pub fn replace_provider_history(old: &str, new: &str) -> String {
    serde_json::json!({"from": old, "to": new}).to_string()
}

/// A stored provider (any form `provider_source` holds: `hashicorp/aws[.alias]`,
/// `<host>/hashicorp/aws[.alias]`, `provider["<host>/hashicorp/aws"][.alias]`, or a child
/// module's `module.x.provider["…"][.alias]`) rewritten to `to` (a [`provider_fqn`]) when its
/// provider is `from` (also one), with its alias and its form kept; a short form whose new
/// host is not the default one is written as `<host>/<ns>/<type>[.alias]`. A short form names
/// no host, so it matches `from` on [`DEFAULT_PROVIDER_HOST`] or [`OPENTOFU_PROVIDER_HOST`]
/// alike (either is what the user means by it); a row with a host matches that host only.
/// `None` when it uses another provider, when `from` is `to`, when nothing would change, or
/// when it is empty (the engine then takes the provider from the configuration: nothing
/// stored to replace).
pub fn replaced_provider(stored: &str, from: &str, to: &str) -> Option<String> {
    let p = stored.trim();
    let (prefix, inner) = match p.find("provider[\"") {
        Some(at) if at == 0 || p.starts_with("module.") => p.split_at(at),
        _ => ("", p),
    };
    // A 0.12 (`provider.null`) or legacy-namespace (`-/null`) row is the hashicorp one.
    let normalized = legacy_provider(inner);
    let legacy_row = normalized != inner;
    let inner = normalized.as_str();
    let instance = provider_instance(inner);
    let (source, alias) = crate::provider::manager::split_instance(&instance);
    let fqn = provider_fqn(source)?;
    let short_row = source.matches('/').count() < 2;
    fn on<'a>(host: &str, a: &'a str) -> Option<&'a str> {
        a.strip_prefix(host)?.strip_prefix('/')
    }
    let matches = fqn == from
        || (short_row && on(OPENTOFU_PROVIDER_HOST, from) == on(DEFAULT_PROVIDER_HOST, &fqn));
    if (from == to && !legacy_row) || !matches {
        return None;
    }
    let alias = alias.map(|a| format!(".{a}")).unwrap_or_default();
    let short = to.strip_prefix(&format!("{DEFAULT_PROVIDER_HOST}/"));
    let new = match (
        inner.starts_with("provider[\""),
        source.matches('/').count(),
        short,
    ) {
        (true, ..) => format!("{prefix}provider[\"{to}\"]{alias}"),
        (false, 0 | 1, Some(short)) => format!("{short}{alias}"),
        _ => format!("{to}{alias}"),
    };
    (new != p).then_some(new)
}

/// The address of a Terraform state instance as the configuration expands it: `type.name`,
/// `type.name[0]` (count) or `type.name["key"]` (for_each), with `data.` for data sources.
pub fn tfstate_address(
    mode: &str,
    resource_type: &str,
    name: &str,
    key: Option<&serde_json::Value>,
) -> String {
    let prefix = if mode == "data" { "data." } else { "" };
    match key {
        Some(serde_json::Value::String(k)) => format!("{prefix}{resource_type}.{name}[\"{k}\"]"),
        Some(k) => format!("{prefix}{resource_type}.{name}[{k}]"),
        None => format!("{prefix}{resource_type}.{name}"),
    }
}

/// A Terraform state `index_key` as stored in the `index_key` column (unquoted).
pub fn tfstate_index_key(key: Option<&serde_json::Value>) -> Option<String> {
    key.map(|k| match k {
        serde_json::Value::String(s) => s.clone(),
        other => other.to_string(),
    })
}

/// An address's instance key as Terraform state writes `index_key`: a number or a string.
pub fn instance_key(key: crate::config::address::Key) -> serde_json::Value {
    match key {
        crate::config::address::Key::Int(n) => n.into(),
        crate::config::address::Key::Str(s) => s.into(),
    }
}

/// Decode a Terraform state instance's base64 `private` field (invalid or empty: none).
pub fn decode_tfstate_private(private: Option<&str>) -> Option<Vec<u8>> {
    use base64::Engine;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(private?)
        .ok()?;
    (!bytes.is_empty()).then_some(bytes)
}

/// The saved marks (`result`, `triggers["s"]`, `l[0]`) of a stored `sensitive_attrs` value:
/// oxid's own (strings), or a Terraform state's `sensitive_attributes`, cty paths such as
/// `[[{"type":"get_attr","value":"triggers"},{"type":"index","value":{"value":"s","type":"string"}}]]`.
/// Never fails open: a path read only in part marks what contains it, and anything else not
/// understood marks every top-level attribute of `attributes` but `id`.
pub fn stored_marks(stored: &serde_json::Value, attributes: &serde_json::Value) -> Vec<String> {
    let all = || -> Vec<String> {
        let keys = attributes.as_object().into_iter().flatten().map(|(k, _)| k);
        keys.filter(|k| *k != "id").cloned().collect()
    };
    let Some(items) = stored.as_array() else {
        return if stored.is_null() { Vec::new() } else { all() };
    };
    let mut marks = Vec::new();
    for item in items {
        match item {
            serde_json::Value::String(mark) => marks.push(mark.clone()),
            serde_json::Value::Array(steps) => match cty_path_mark(steps) {
                Some(mark) => marks.push(mark),
                None => return all(),
            },
            _ => return all(),
        }
    }
    marks.sort();
    marks.dedup();
    marks
}

/// [`stored_marks`] of a `sensitive_attrs` column as JSON text (not JSON: every attribute).
pub fn read_marks(stored: &str, attributes_json: &str) -> Vec<String> {
    if let Ok(marks) = serde_json::from_str::<Vec<String>>(stored) {
        return marks;
    }
    let attributes = serde_json::from_str(attributes_json).unwrap_or_default();
    let stored = serde_json::from_str(stored).unwrap_or(serde_json::Value::Bool(false));
    stored_marks(&stored, &attributes)
}

/// A cty path as a saved mark; steps after the first not understood (e.g. a set element) are
/// left out, so the mark covers what contains them.
fn cty_path_mark(steps: &[serde_json::Value]) -> Option<String> {
    let step = |s: &serde_json::Value| -> Option<serde_json::Value> {
        let value = s.get("value")?;
        match s.get("type")?.as_str()? {
            "get_attr" => value.as_str().map(serde_json::Value::from),
            "index" => value
                .get("value")
                .filter(|k| k.is_string() || k.is_u64())
                .cloned(),
            _ => None,
        }
    };
    let (first, rest) = steps.split_first()?;
    let mut mark = match step(first)? {
        serde_json::Value::String(top) if first["type"] == "get_attr" => top,
        _ => return None,
    };
    for s in rest.iter().map(step) {
        let Some(key) = s else { break };
        mark.push_str(&format!("[{key}]"));
    }
    Some(mark)
}

/// Resource status values.
pub mod status {
    pub const PLANNED: &str = "planned";
    pub const CREATING: &str = "creating";
    pub const CREATED: &str = "created";
    pub const UPDATING: &str = "updating";
    pub const DELETING: &str = "deleting";
    pub const DELETED: &str = "deleted";
    pub const TAINTED: &str = "tainted";
    pub const FAILED: &str = "failed";
}

// ─── Workspace ──────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Workspace {
    pub id: String,
    pub name: String,
    pub created_at: String,
    pub updated_at: String,
    /// Stable UUID identifying this workspace's state history.
    #[serde(default)]
    pub lineage: String,
    /// Incremented on every state-changing write in this workspace.
    #[serde(default)]
    pub serial: i64,
    /// The revision pin, if any.
    #[serde(default)]
    pub pin: Option<Pin>,
}

// ─── Dependencies ───────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceDependency {
    pub resource_id: String,
    pub depends_on_id: String,
    pub dependency_type: String,
}

pub mod dep_type {
    pub const EXPLICIT: &str = "explicit";
    pub const IMPLICIT: &str = "implicit";
}

// ─── Outputs ────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutputValue {
    pub id: String,
    pub workspace_id: String,
    pub module_path: String,
    pub output_name: String,
    pub output_value: String,
    pub sensitive: bool,
    /// Why a sensitive value could not be decrypted (PostgreSQL); `output_value` is then empty.
    /// The value's cty type as JSON, when known (imported from Terraform state, kept while
    /// the value stays the same); else export infers one (see [`cty_type`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_type: Option<String>,
    #[serde(default, skip)]
    pub decrypt_error: Option<String>,
}

// ─── Locking ────────────────────────────────────────────────────────────────

/// Reserved lock address covering the whole workspace (destroy, import, state mv).
/// Conflicts with every per-resource lock in the same workspace.
pub const WORKSPACE_LOCK_ADDRESS: &str = "__workspace__";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Lock {
    pub resource_address: String,
    pub workspace_id: String,
    pub locked_at: String,
    pub locked_by: String,
    pub lock_id: String,
    pub operation: String,
    pub expires_at: Option<String>,
    pub info: Option<String>,
}

#[derive(Debug, Clone)]
pub struct LockInfo {
    pub locked_by: String,
    pub operation: String,
    pub info: Option<String>,
    pub ttl_secs: Option<u64>,
}

// ─── Runs ───────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunRecord {
    pub id: String,
    pub workspace_id: String,
    pub started_at: String,
    pub completed_at: Option<String>,
    pub status: String,
    pub operation: String,
    pub resources_planned: i32,
    pub resources_succeeded: i32,
    pub resources_failed: i32,
    pub error_message: Option<String>,
    /// The process that ran it, as it holds locks (`lock::process_holder`); `None` for runs
    /// recorded before oxid stored it.
    #[serde(default)]
    pub holder: Option<String>,
    /// `OXID_AGENT_ID` of the process that ran it, if set.
    #[serde(default)]
    pub agent_id: Option<String>,
    /// Why a failed or refused run stopped (`lock_held`, `plan_stale`, ...).
    #[serde(default)]
    pub error_code: Option<String>,
}

/// Who or what started a run, written with its row by the INSERT only (design 0006, 3.2).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RunProvenance {
    /// As `lock::process_holder`.
    pub holder: String,
    /// As `lock::agent_id` (`OXID_AGENT_ID`).
    pub agent_id: Option<String>,
    pub invocation_id: Option<String>,
    /// `human`, `agent`, `ci` or `unknown`.
    pub initiator_kind: Option<String>,
    pub actor: Option<String>,
    pub actor_source: Option<String>,
    pub os_user: Option<String>,
    pub hostname: Option<String>,
    pub agent: Option<String>,
    pub agent_session: Option<String>,
    pub ci_system: Option<String>,
    pub ci_run_url: Option<String>,
    pub vcs_commit: Option<String>,
    pub reason: Option<String>,
    pub plan_sha256: Option<String>,
    pub trace_id: Option<String>,
    pub oxid_version: Option<String>,
    /// Stored as `provenance_json`.
    pub details: Option<serde_json::Value>,
    pub cloud_identities: Option<serde_json::Value>,
    /// The configuration revision the run applies (its `run_id` unused).
    #[serde(default)]
    pub revision: Revision,
    /// `-allow-stale` was given.
    #[serde(default)]
    pub allow_stale: Option<bool>,
}

/// Who made a saved plan, as embedded in the plan file (design 0006, 3.5).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PlanMaker {
    pub invocation_id: Option<String>,
    pub initiator_kind: Option<String>,
    pub actor: Option<String>,
    pub actor_source: Option<String>,
    pub agent: Option<String>,
    pub ci_system: Option<String>,
    pub ci_run_url: Option<String>,
    pub vcs_commit: Option<String>,
    pub reason: Option<String>,
    pub trace_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceResult {
    pub address: String,
    pub action: String,
    pub status: String,
    pub started_at: Option<String>,
    pub completed_at: Option<String>,
    pub error_message: Option<String>,
    pub diff_json: Option<String>,
}

pub mod action {
    pub const CREATE: &str = "create";
    pub const UPDATE: &str = "update";
    pub const DELETE: &str = "delete";
    pub const REPLACE: &str = "replace";
    pub const READ: &str = "read";
    pub const NOOP: &str = "no-op";
    pub const IMPORT: &str = "import";
    /// A refresh-only apply saved the object as read (0.10 on).
    pub const REFRESH: &str = "refresh";
    pub const TAINT: &str = "taint";
    pub const UNTAINT: &str = "untaint";
    /// `state replace-provider`: `attributes_json` is `{"from": old, "to": new}`, the stored
    /// `provider_source` before and after.
    pub const REPLACE_PROVIDER: &str = "replace-provider";
}

/// `runs.operation` words of 0.10's commands (older ones are written where they run).
/// `state migrate` writes no run.
pub mod operation {
    pub const REFRESH: &str = "refresh";
    pub const TAINT: &str = "taint";
    pub const UNTAINT: &str = "untaint";
    pub const STATE_REPLACE_PROVIDER: &str = "state replace-provider";
}

/// The operation of a `plan -out` run (`record_plan_run`): recorded already completed, and not
/// a run anywhere oxid asks whether a workspace has run.
pub const PLAN_OPERATION: &str = "plan";

pub mod run_status {
    pub const RUNNING: &str = "running";
    pub const SUCCEEDED: &str = "succeeded";
    pub const FAILED: &str = "failed";
    pub const CANCELLED: &str = "cancelled";
    /// Its process died without finishing it (found by a later run on the same host, or
    /// released with `oxid state unlock --run`).
    pub const CRASHED: &str = "crashed";
    /// Refused before it changed anything (a held lock, a stale plan, ...): recorded as already
    /// completed, and not a run anywhere oxid asks whether a workspace has run.
    pub const REFUSED: &str = "refused";
}

// ─── Intent journal ─────────────────────────────────────────────────────────

/// A provider operation that may create, change or delete a real object, written
/// (`pending_ops`) before the request is sent and removed in the transaction that saves its
/// outcome. A row left behind means the process died in between: the object may exist without
/// being in state (or be gone, or changed, while still in it).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingOp {
    pub id: String,
    pub workspace_id: String,
    pub run_id: Option<String>,
    pub address: String,
    /// `create`, `update`, `replace-create`, `delete` or `replace-destroy`.
    pub action: String,
    /// The planned object (create) or the object being deleted, as JSON.
    pub planned_json: Option<String>,
    pub created_at: String,
}

/// How [`ChangeCommit`] writes the resource row.
#[derive(Debug, Clone, Copy)]
pub enum RowWrite<'a> {
    /// `upsert_resource_checked(resource, expected_version)`.
    Upsert(&'a ResourceState, Option<i64>),
    /// `delete_resource_checked(.., expected_version)`.
    Delete(i64),
    /// The row stays as it is (e.g. the old object of a create_before_destroy replacement).
    Keep,
}

/// One row move of [`crate::state::backend::StateBackend::move_resources`]: the row at
/// `from`, if it still has `expected_version`, to the free address `to`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Move {
    pub from: String,
    pub to: String,
    pub expected_version: i64,
    /// The revision the moved row takes (a `moved` block); `None` keeps its own (`state mv`).
    pub revision: Option<Revision>,
}

/// Which `pending_ops` rows a [`ChangeCommit`] removes.
#[derive(Debug, Clone, Copy)]
pub enum JournalClear<'a> {
    /// The operation whose outcome this saves (others at the address are other runs').
    Op(&'a str),
    /// Every operation of the address (import, recover: the address is resolved), but not the
    /// objects journaled there (deposed, replace-destroy), which still exist and no row tracks.
    Address,
    /// None (a change that was not journaled, e.g. saved without a provider call).
    Nothing,
}

/// The outcome of one provider operation, saved in one transaction: the resource row, a
/// history row, the end of its journal row(s), and optionally a new journal row (the old
/// object of a create_before_destroy replacement, still to be destroyed).
#[derive(Debug, Clone, Copy)]
pub struct ChangeCommit<'a> {
    pub workspace_id: &'a str,
    pub address: &'a str,
    pub run_id: Option<&'a str>,
    pub write: RowWrite<'a>,
    pub history_action: &'a str,
    pub history_attributes: Option<&'a str>,
    pub clears: JournalClear<'a>,
    pub journal: Option<&'a PendingOp>,
}

/// One write of [`crate::state::backend::StateBackend::commit_batch`].
#[derive(Debug, Clone, Copy)]
pub enum BatchWrite<'a> {
    /// As `commit_change`.
    Change(ChangeCommit<'a>),
    /// As `add_pending_op`.
    Journal(&'a PendingOp),
}

impl BatchWrite<'_> {
    /// The (workspace, address) it writes.
    pub fn target(&self) -> (&str, &str) {
        match self {
            BatchWrite::Change(c) => (c.workspace_id, c.address),
            BatchWrite::Journal(op) => (&op.workspace_id, &op.address),
        }
    }
}

// ─── Query Results ──────────────────────────────────────────────────────────

#[derive(Debug, Clone, Default)]
pub struct ResourceFilter {
    pub resource_type: Option<String>,
    pub module_path: Option<String>,
    pub status: Option<String>,
    pub address_pattern: Option<String>,
}

// ─── Import ─────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct ImportResult {
    pub imported: usize,
    pub skipped: usize,
    pub warnings: Vec<String>,
    /// What the import wrote, for the fidelity report (design 0010, 7).
    pub written: Written,
}

#[derive(Debug, Clone)]
pub struct SyncResult {
    pub updated: usize,
    pub added: usize,
    pub removed: usize,
    /// What the sync wrote, for the fidelity report (design 0010, 7).
    pub written: Written,
}

/// The rows, root outputs and deposed journal rows an import or sync wrote, built inside its
/// transaction, so the fidelity report needs no second read or lock (design 0010, 7).
#[derive(Debug, Clone, Default)]
pub struct Written {
    pub rows: Vec<ResourceState>,
    pub outputs: Vec<OutputValue>,
    pub deposed: Vec<PendingOp>,
}

// ─── Workspace migrations (design 0010) ─────────────────────────────────────

/// A row of the `migration_records` side table (design 0010, 5.1): JSON columns as stored,
/// times as RFC 3339.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MigrationRecordRow {
    /// The migration id (a UUID).
    pub id: String,
    pub workspace_id: String,
    /// A `migration::record::MigrationState`, as stored.
    pub state: String,
    /// Until aborted, `source_owned` or retired.
    pub active: bool,
    /// The source fingerprints by step (design 0010, 5.6).
    pub source_json: String,
    /// `{by, at, paused}` once `source_frozen`.
    pub attestation_json: Option<String>,
    /// The last verify: `{run_id, at, serial, result, report_sha256}`, and the stored run ids.
    pub verify_json: Option<String>,
    /// The plan-operation run of the newest event.
    pub last_event_run_id: Option<String>,
    pub last_event_at: String,
    pub created_at: String,
    /// Any put.
    pub updated_at: String,
    /// The last put that changed `state` (the commit guard's cut-off).
    pub state_changed_at: String,
    /// Compare and set.
    pub version: i64,
}

/// The runs of one oxid version on one host in a workspace (design 0010, 5.5).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunnerSeen {
    pub oxid_version: Option<String>,
    pub hostname: Option<String>,
    pub holder: Option<String>,
    pub last_started_at: String,
    pub runs: i64,
}

/// A write by an older oxid, noted by PostgreSQL's write functions (`client_sightings`,
/// design 0010, 5.5).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClientSighting {
    pub db_user: String,
    /// The `oxid.client` setting it wrote with (none: older than 0.11.4).
    pub client: Option<String>,
    pub last_seen: String,
}

/// The newest succeeded encryption event of a workspace (design 0010, 12.1).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EncryptionEvent {
    /// `enable`, `rotate-key`, `rekey` or a disable.
    pub kind: String,
    pub kid: Option<String>,
    pub run_id: String,
    pub at: String,
}

/// A snapshot of a resource change for audit history.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceHistory {
    pub id: String,
    pub workspace_id: String,
    pub address: String,
    pub action: String,
    pub attributes_json: Option<String>,
    pub run_id: Option<String>,
    pub captured_at: String,
}

// ─── Legacy types (kept for backward compatibility) ─────────────────────────

#[derive(Debug, Clone)]
pub struct ModuleState {
    pub name: String,
    pub source: String,
    pub version: Option<String>,
    pub status: String,
    pub last_plan_at: Option<String>,
    pub last_apply_at: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ModuleOutput {
    pub module_name: String,
    pub output_key: String,
    pub output_value: String,
}

// ─── Terraform state files (import, sync, export) ───────────────────────────

/// A Terraform state file (format version 4): read by import and sync, written by
/// `oxid state export`.
#[derive(Debug, Deserialize, Serialize)]
pub struct TfState {
    #[serde(default)]
    version: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    terraform_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub serial: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lineage: Option<String>,
    #[serde(default)]
    pub(crate) outputs: std::collections::BTreeMap<String, TfOutput>,
    #[serde(default)]
    pub(crate) resources: Vec<TfStateResource>,
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct TfStateResource {
    /// The module instance (`module.a`, `module.a[0].module.b`); absent at the root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    module: Option<String>,
    #[serde(default = "default_mode")]
    pub mode: String,
    #[serde(rename = "type")]
    pub resource_type: String,
    pub name: String,
    /// Absent when each instance has its own (a provider `for_each`, OpenTofu 1.9).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub provider: String,
    #[serde(default)]
    pub instances: Vec<TfInstance>,
}

/// A provider address of Terraform 0.12 (`provider.null`, `provider.aws.west`) or of a 0.13
/// upgrade's legacy namespace (`provider["registry.terraform.io/-/null"]`) in today's form,
/// `provider["registry.terraform.io/hashicorp/null"]` (alias kept), as `terraform 0.13upgrade`
/// and `tofu state replace-provider` leave them. Any other address is unchanged.
pub fn legacy_provider(stored: &str) -> String {
    let (base, alias) = match stored.strip_prefix("provider.") {
        // `provider.aws.west`: type, then alias.
        Some(rest) => {
            let (ty, alias) = rest
                .split_once('.')
                .map_or((rest, None), |(t, a)| (t, Some(a)));
            match ty {
                // 0.12's `terraform_remote_state` provider is the built-in one.
                "terraform" => ("terraform.io/builtin/terraform".to_string(), alias),
                _ => (format!("{DEFAULT_PROVIDER_HOST}/hashicorp/{ty}"), alias),
            }
        }
        None => {
            let Some(inner) = stored
                .strip_prefix("provider[\"")
                .and_then(|s| s.split_once("\"]"))
            else {
                return stored.to_string();
            };
            let (source, rest) = inner;
            let alias = rest.strip_prefix('.');
            match source.split('/').collect::<Vec<_>>()[..] {
                [host, "-", ty] => (format!("{host}/hashicorp/{ty}"), alias),
                _ => return stored.to_string(),
            }
        }
    };
    if base.contains(['"', '[', ']']) || alias.is_some_and(|a| a.contains(['"', '[', ']'])) {
        return stored.to_string();
    }
    match alias {
        Some(a) => format!("provider[\"{base}\"].{a}"),
        None => format!("provider[\"{base}\"]"),
    }
}

fn default_mode() -> String {
    "managed".to_string()
}

/// The journal action of a deposed object (see [`TfState::deposed_ops`]).
pub const DEPOSED_ACTION: &str = "deposed";

/// A deposed object, as its journal row (`pending_ops.planned_json`) holds it.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct DeposedObject {
    /// Terraform's deposed key.
    pub key: String,
    pub resource_type: String,
    /// As the instance's row stores it (Terraform state's `provider` string).
    pub provider_source: String,
    pub attributes: serde_json::Value,
    /// Base64, as Terraform writes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private: Option<String>,
    #[serde(default)]
    pub schema_version: Option<i32>,
}

impl DeposedObject {
    fn to_json(&self) -> String {
        serde_json::to_string(self).expect("serializes")
    }

    /// A journal row's deposed object, if it is one.
    pub fn of(op: &PendingOp) -> Option<Self> {
        (op.action == DEPOSED_ACTION)
            .then(|| serde_json::from_str(op.planned_json.as_deref()?).ok())
            .flatten()
    }

    pub fn private_bytes(&self) -> Vec<u8> {
        decode_tfstate_private(self.private.as_deref()).unwrap_or_default()
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct TfInstance {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_key: Option<serde_json::Value>,
    /// `tainted`, or absent for an object that is ready.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    status: Option<String>,
    /// Set on the old object of a create_before_destroy replacement Terraform did not finish.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deposed: Option<String>,
    #[serde(default)]
    pub schema_version: Option<i32>,
    /// The instance's provider when its configuration has `for_each` (OpenTofu 1.9 writes it
    /// here, not on the resource): `provider["<host>/hashicorp/aws"].r["x"]`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default)]
    pub attributes: serde_json::Value,
    /// Terraform 0.11's flat attributes (`attributes_flat`), which only a provider's schema
    /// upgrade reads: refused on import, never dropped.
    #[serde(default, skip_serializing)]
    attributes_flat: Option<serde_json::Value>,
    #[serde(default)]
    pub sensitive_attributes: serde_json::Value,
    /// Base64 provider private data, as Terraform writes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    private: Option<String>,
    /// What the object depends on, by configuration address (written by export from the
    /// configuration; not read by import, which keeps none).
    #[serde(default, skip_serializing_if = "Vec::is_empty", skip_deserializing)]
    dependencies: Vec<String>,
    /// `lifecycle { destroy = false }` as last applied (OpenTofu 1.12).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub skip_destroy: bool,
    /// The resource identity newer Terraform and OpenTofu write: not stored yet, so an import
    /// says it is dropped (see [`TfState::identity_addresses`]).
    #[serde(default, skip_serializing)]
    identity: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct TfOutput {
    pub value: serde_json::Value,
    /// The value's cty type: written by export, not needed by import.
    #[serde(rename = "type", default)]
    pub value_type: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sensitive: Option<bool>,
}

impl TfOutput {
    /// The output's cty type as JSON text, when the state gives one (`output_type`).
    pub fn type_json(&self) -> Option<String> {
        (!self.value_type.is_null()).then(|| self.value_type.to_string())
    }
}

/// The cty type of a JSON value, as Terraform state and `output -json` give it. oxid does not
/// store output types: lists and maps read as the tuple and object types of expressions
/// (`[a, b]`, `{ k = v }`, `[for ...]`, splats).
/// shortcut: an output of a list, set or map attribute gets a tuple or object type, which
/// Terraform counts as an output change; store the type with the output to fix.
pub fn cty_type(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::String(_) | serde_json::Value::Null => serde_json::json!("string"),
        serde_json::Value::Number(_) => serde_json::json!("number"),
        serde_json::Value::Bool(_) => serde_json::json!("bool"),
        serde_json::Value::Array(items) => {
            let types: Vec<_> = items.iter().map(cty_type).collect();
            serde_json::json!(["tuple", types])
        }
        serde_json::Value::Object(obj) => {
            let types: serde_json::Map<_, _> =
                obj.iter().map(|(k, v)| (k.clone(), cty_type(v))).collect();
            serde_json::json!(["object", types])
        }
    }
}

/// A stored provider (`hashicorp/aws[.alias]`, or as imported) as Terraform state writes it:
/// `provider["registry.terraform.io/hashicorp/aws"][.alias]`; one configured in a child
/// module (`module.x.provider["…"]`, as imported) verbatim. `None` when there is none.
fn tfstate_provider(stored: &str) -> Option<String> {
    let stored = stored.trim();
    if stored.starts_with("module.") && stored.contains(".provider[\"") {
        return Some(stored.to_string());
    }
    let instance = provider_instance(stored);
    if instance.is_empty() {
        return None;
    }
    let (source, alias) = crate::provider::manager::split_instance(&instance);
    let source = match source.matches('/').count() {
        0 => format!("{DEFAULT_PROVIDER_HOST}/hashicorp/{source}"),
        1 => format!("{DEFAULT_PROVIDER_HOST}/{source}"),
        _ => source.to_string(),
    };
    Some(match alias {
        Some(alias) => format!("provider[\"{source}\"].{alias}"),
        None => format!("provider[\"{source}\"]"),
    })
}

/// The `namespace/type` (lowercase) of a stored provider in oxid's short form, which names no
/// registry host (`hashicorp/random[.alias]`); `None` for any other form.
fn short_source(stored: &str) -> Option<String> {
    let stored = stored.trim();
    if stored.contains("provider[\"") {
        return None;
    }
    let instance = provider_instance(stored);
    let source = crate::provider::manager::split_instance(&instance).0;
    match source.matches('/').count() {
        0 if !source.is_empty() => Some(format!("hashicorp/{}", source.to_ascii_lowercase())),
        1 => Some(source.to_ascii_lowercase()),
        _ => None,
    }
}

/// Whether a stored provider (any form) is an instance of a provider `for_each`
/// configuration: its alias holds a key (`by["x"]`).
fn is_keyed_provider(stored: &str) -> bool {
    let instance = provider_instance(stored.trim());
    (crate::provider::manager::split_instance(&instance).1).is_some_and(|a| a.contains('['))
}

/// A Terraform state provider address without its instance key (`provider["…"].by` of
/// `provider["…"].by["x"]`).
fn provider_configuration(p: &str) -> &str {
    let source_end = p.find("\"]").map_or(0, |i| i + 2);
    match p[source_end..].find('[') {
        Some(at) => &p[..source_end + at],
        None => p,
    }
}

/// One resource's providers as Terraform state writes them, from each instance's own (or the
/// resource's): on the resource, or for instances of a provider `for_each` configuration on
/// every instance, as OpenTofu writes them. A short source names either default registry
/// (`hashicorp/random` written by oxid next to `registry.opentofu.org/hashicorp/random`
/// imported from tofu): written as the OpenTofu one, which tofu reads. `Err` when instances
/// are of two configurations (keys left out), a state OpenTofu refuses to read ("Provider
/// instance field conflict in state").
fn settle_providers(r: &mut TfStateResource) -> Result<(), String> {
    let resource = std::mem::take(&mut r.provider);
    for i in &mut r.instances {
        if i.provider.as_deref().is_none_or(str::is_empty) {
            i.provider = Some(resource.clone());
        }
    }
    let opentofu = (r.instances.iter()).any(|i| i.provider_of(r).contains(OPENTOFU_PROVIDER_HOST));
    for p in r.instances.iter_mut().filter_map(|i| i.provider.as_mut()) {
        if opentofu {
            *p = p.replace(DEFAULT_PROVIDER_HOST, OPENTOFU_PROVIDER_HOST);
        }
    }
    let keyed = r
        .instances
        .iter()
        .any(|i| is_keyed_provider(i.provider_of(r)));
    let mut first: Option<&str> = None;
    for i in &r.instances {
        let p = i.provider_of(r);
        match first {
            None => first = Some(p),
            Some(f) if provider_configuration(f) != provider_configuration(p) => {
                return Err(format!(
                    "{}: provider {p}, but another instance has {f} (OpenTofu reads one \
                     provider configuration per resource)",
                    r.address(i.index_key.as_ref())
                ))
            }
            _ => {}
        }
    }
    let first = first.unwrap_or_default().to_string();
    if !keyed {
        r.provider = first;
        r.instances.iter_mut().for_each(|i| i.provider = None);
    }
    Ok(())
}

/// Where a mark's path points while it is walked: into a block of the resource schema, a
/// nested block with its nesting mode, a cty type, or anything (no schema).
#[derive(Clone, Copy)]
enum SchemaAt<'a> {
    Any,
    Block(&'a serde_json::Value),
    Nested(i64, &'a serde_json::Value),
    Type(&'a serde_json::Value),
}

/// The cty path steps of mark step `step` from `at`, and where they lead; `None` when the
/// path cannot go further (a set, a primitive, a name the schema does not have).
fn path_step<'a>(
    at: SchemaAt<'a>,
    step: &serde_json::Value,
    elements: Option<usize>,
) -> Option<(Vec<serde_json::Value>, SchemaAt<'a>)> {
    use serde_json::json;
    let get_attr = |name: &str| json!({"type": "get_attr", "value": name});
    let index = |key: &serde_json::Value| {
        let ty = if key.is_string() { "string" } else { "number" };
        json!({"type": "index", "value": {"value": key, "type": ty}})
    };
    let named = |items: &'a serde_json::Value, field: &str, name: &str| {
        let items = items.as_array()?.iter();
        items
            .into_iter()
            .find(|i| i.get(field).and_then(|n| n.as_str()) == Some(name))
    };
    match at {
        SchemaAt::Any if step.is_string() || step.is_u64() => Some((vec![index(step)], at)),
        SchemaAt::Any => None,
        SchemaAt::Block(block) => {
            let name = step.as_str()?;
            if let Some(a) = named(block.get("attributes")?, "name", name) {
                return Some((vec![get_attr(name)], SchemaAt::Type(a.get("type")?)));
            }
            let bt = named(block.get("block_types")?, "type_name", name)?;
            let nesting = bt.get("nesting")?.as_i64()?;
            Some((
                vec![get_attr(name)],
                SchemaAt::Nested(nesting, bt.get("block")?),
            ))
        }
        // SINGLE and GROUP blocks are objects; LIST blocks lists (one written once is
        // element 0; otherwise, or not known, a step without an index ends at the block), MAP
        // blocks maps of objects; SET elements have no path.
        SchemaAt::Nested(1 | 5, block) => path_step(SchemaAt::Block(block), step, None),
        SchemaAt::Nested(2, block) if step.is_u64() => {
            Some((vec![index(step)], SchemaAt::Block(block)))
        }
        SchemaAt::Nested(2, block) => {
            // Only when the stored value shows a single element.
            if elements != Some(1) {
                return None;
            }
            let (mut steps, next) = path_step(SchemaAt::Block(block), step, None)?;
            steps.insert(0, index(&0.into()));
            Some((steps, next))
        }
        SchemaAt::Nested(4, block) if step.is_string() => {
            Some((vec![index(step)], SchemaAt::Block(block)))
        }
        SchemaAt::Nested(..) => None,
        // An object or map in a dynamic attribute (`terraform_remote_state`'s `outputs`): its
        // keys are stable; a position may be a set's.
        SchemaAt::Type(serde_json::Value::String(ty)) if ty == "dynamic" && step.is_string() => {
            Some((vec![index(step)], at))
        }
        SchemaAt::Type(ty) => {
            let (kind, inner) = (ty.get(0)?.as_str()?, ty.get(1)?);
            match kind {
                "object" => {
                    let name = step.as_str()?;
                    Some((vec![get_attr(name)], SchemaAt::Type(inner.get(name)?)))
                }
                "map" if step.is_string() => Some((vec![index(step)], SchemaAt::Type(inner))),
                "list" if step.is_u64() => Some((vec![index(step)], SchemaAt::Type(inner))),
                "tuple" => {
                    let elem = inner.get(usize::try_from(step.as_u64()?).ok()?)?;
                    Some((vec![index(step)], SchemaAt::Type(elem)))
                }
                _ => None,
            }
        }
    }
}

/// A saved mark (`result`, `triggers["s"]`, `subject["common_name"]`, `l[0]`) as a Terraform
/// state cty path, following the resource `schema` when there is one: `get_attr` into objects
/// and blocks, number `index` into lists (a list block written once is element 0, as the
/// stored `attributes` show), string `index` into maps. A step not understood ends the path
/// there, so it covers what contains it (never fails open).
pub fn mark_path<'a>(
    mark: &str,
    schema: Option<&'a serde_json::Value>,
    attributes: Option<&'a serde_json::Value>,
) -> serde_json::Value {
    let (top, steps) = crate::cty::path::path_steps(mark);
    let mut path = vec![serde_json::json!({"type": "get_attr", "value": top})];
    let mut at = match schema.and_then(|s| s.get("block")) {
        Some(block) => path_step(SchemaAt::Block(block), &top.into(), None).map(|(_, at)| at),
        None => Some(SchemaAt::Any),
    };
    // The stored value the path points to so far.
    let mut value = attributes.and_then(|a| a.get(top));
    for step in steps.iter().flatten() {
        // A dynamic attribute's value is stored with its type: follow that type, as OpenTofu
        // writes the path (`get_attr` into an object, `index` into a map).
        use crate::cty::json::{JSONB_TYPED_KEY, TYPED_KEY};
        let typed = value.and_then(|v| v.get(TYPED_KEY).or_else(|| v.get(JSONB_TYPED_KEY)));
        if let (Some(SchemaAt::Type(serde_json::Value::String(ty))), Some(typed)) = (&at, typed) {
            if ty == "dynamic" {
                if let (Some(t), Some(v)) = (typed.get(0), typed.get(1)) {
                    at = Some(SchemaAt::Type(t));
                    value = Some(v);
                }
            }
        }
        let elements = value.and_then(|v| v.as_array()).map(Vec::len);
        let Some((steps, next)) = at.and_then(|at| path_step(at, step, elements)) else {
            break;
        };
        for s in &steps {
            let key = &s["value"];
            value = value.and_then(|v| match key.get("value") {
                Some(serde_json::Value::String(k)) => v.get(k),
                Some(n) => v.get(usize::try_from(n.as_u64()?).ok()?),
                None => v.get(key.as_str()?),
            });
        }
        path.extend(steps);
        at = Some(next);
    }
    serde_json::Value::Array(path)
}

/// `marks` with each path ended where the `schema` cannot follow it, at a set above all: a
/// set's elements have no stable position (the provider orders them), so a mark on one by
/// position would mask another element and show the secret. Such a mark covers the set.
pub fn set_safe_marks(
    marks: &[String],
    schema: Option<&serde_json::Value>,
    attributes: Option<&serde_json::Value>,
) -> Vec<String> {
    if marks.is_empty() {
        return Vec::new();
    }
    // Without a schema any list may be a set: a mark ends before its first position.
    let Some(schema) = schema else {
        let mut out: Vec<String> = marks
            .iter()
            .map(|m| {
                let (top, steps) = crate::cty::path::path_steps(m);
                let mut mark = top.to_string();
                for step in steps.into_iter().flatten() {
                    if !step.is_string() {
                        break;
                    }
                    mark.push_str(&format!("[{step}]"));
                }
                mark
            })
            .collect();
        out.sort();
        out.dedup();
        return out;
    };
    let paths = marks.iter().map(|m| mark_path(m, Some(schema), attributes));
    let none = serde_json::json!({});
    stored_marks(
        &serde_json::Value::Array(paths.collect()),
        attributes.unwrap_or(&none),
    )
}

/// `what` and where `e` is (line and column) without serde's text, which can quote the
/// offending value: state and errored-objects files hold secrets.
pub(crate) fn json_error(what: &str, e: &serde_json::Error) -> anyhow::Error {
    anyhow::anyhow!(
        "{what}: invalid JSON at line {} column {}",
        e.line(),
        e.column()
    )
}

impl TfState {
    /// Parse a Terraform state file, refusing what oxid would import wrongly: a format other
    /// than version 4 (Terraform 0.12+; older ones hold no `resources`, so nothing would be
    /// imported) and a module path it cannot read. Deposed objects are not rows: see
    /// [`TfState::deposed_ops`].
    pub fn parse(state_json: &str) -> anyhow::Result<Self> {
        let mut state: TfState = serde_json::from_str(state_json)
            .map_err(|e| json_error("Failed to parse .tfstate JSON", &e))?;
        if state.version != Some(4) {
            anyhow::bail!(
                "Unsupported Terraform state format version {}: oxid reads version 4 (written by \
                 Terraform 0.12 and later, and by OpenTofu). Upgrade the state with a current \
                 Terraform (`terraform apply` rewrites it), then try again. Nothing was imported.",
                state
                    .version
                    .map_or_else(|| "(none)".to_string(), |v| v.to_string())
            );
        }
        // Addresses (module paths included) are keys of every row: only ones that read back the
        // same. Keys are written unescaped, so a key holding `"` or `\` is refused too.
        for r in &state.resources {
            let module = r.module_path();
            let canonical = crate::config::address::ModuleInstance::parse(module)
                .is_ok_and(|m| m.to_string() == module);
            if !canonical {
                anyhow::bail!(
                    "The state has a resource in module `{module}`, a module address oxid does \
                     not understand. Nothing was imported."
                );
            }
        }
        for (address, r, instance) in state.instances() {
            use crate::config::address::{Address, Key, ModuleInstance};
            let unstorable = |k: &str| k.contains(['"', '\\']);
            let module_keys = ModuleInstance::parse(r.module_path()).unwrap_or_default();
            let bad_key = module_keys
                .0
                .iter()
                .any(|(_, k)| matches!(k, Some(Key::Str(s)) if unstorable(s)))
                || matches!(&instance.index_key, Some(serde_json::Value::String(s)) if unstorable(s));
            let parsed = Address::parse(&address);
            if bad_key || !parsed.is_ok_and(|a| a.to_string() == address) {
                anyhow::bail!(
                    "The state has an address oxid cannot store: {address} (instance keys \
                     holding `\"` or `\\` are not supported). Nothing was imported."
                );
            }
        }
        let flat: Vec<String> = state
            .instances()
            .filter(|(_, _, i)| i.attributes_flat.is_some() && i.attributes.is_null())
            .map(|(a, _, _)| a)
            .collect();
        if !flat.is_empty() {
            anyhow::bail!(
                "The state has objects in Terraform 0.11's flat format (`attributes_flat`), which \
                 only the provider's schema upgrade reads: {}. Run `terraform apply` or `tofu \
                 apply -refresh-only` with a current version first (it rewrites them), then try \
                 again. Nothing was imported.",
                flat.join(", ")
            );
        }
        for r in &mut state.resources {
            // `module.x.provider.aws` (0.12) keeps its module prefix.
            r.provider = match r.provider.find("provider") {
                Some(at) if at > 0 && r.provider.starts_with("module.") => {
                    let (prefix, p) = r.provider.split_at(at);
                    format!("{prefix}{}", legacy_provider(p))
                }
                _ => legacy_provider(&r.provider),
            };
            // Readers of the resource's provider (`init` installs it) take an instance's.
            if r.provider.is_empty() {
                r.provider =
                    (r.instances.iter().find_map(|i| i.provider.clone())).unwrap_or_default();
            }
            for i in &mut r.instances {
                // Dynamic values in oxid's form, as apply stores them.
                crate::cty::json::cty_wrappers_as_oxid(&mut i.attributes);
            }
        }
        Ok(state)
    }

    /// Refuses an import into a workspace holding rows that oxid v0.5.1 or earlier imported
    /// at root addresses for what this state has in modules: an existing managed root row
    /// (`existing`: address, type, attributes JSON) at the address of an incoming managed
    /// module instance without its module path, with its `id`, unless the state has that
    /// object at that root address too. Importing next to it would track one object twice.
    pub(crate) fn refuse_collapsed(
        &self,
        existing: &[(String, String, String)],
    ) -> anyhow::Result<()> {
        let id_of = |attrs: &serde_json::Value| -> Option<String> {
            Some(
                attrs
                    .get("id")?
                    .as_str()
                    .filter(|id| !id.is_empty())?
                    .to_string(),
            )
        };
        // (root address, type, id) of each managed instance: the module ones by the root
        // address an older oxid stored them at.
        let managed = self.instances().filter(|(_, r, _)| r.mode == "managed");
        let (mut in_modules, mut at_root) = (std::collections::HashMap::new(), Vec::new());
        for (address, r, i) in managed {
            let Some(id) = id_of(&i.attributes) else {
                continue;
            };
            let key = |root: String| (root, r.resource_type.clone(), id.clone());
            match r.module_path() {
                "" => at_root.push(key(address)),
                module => {
                    let root = address[module.len() + 1..].to_string();
                    in_modules.insert(key(root), address);
                }
            }
        }
        for root in &at_root {
            in_modules.remove(root);
        }
        let mut collapsed: Vec<String> = existing
            .iter()
            .filter_map(|(address, ty, attrs)| {
                let id = id_of(&serde_json::from_str(attrs).ok()?)?;
                let module = in_modules.get(&(address.clone(), ty.clone(), id))?;
                Some(format!("{address} (the same object as {module})"))
            })
            .collect();
        collapsed.sort();
        if !collapsed.is_empty() {
            anyhow::bail!(
                "This workspace has rows an earlier oxid imported at root addresses for \
                 resources this state has in modules: {}. Importing would track those objects \
                 twice. Import into a new workspace instead (`oxid workspace new <name>`, then \
                 `oxid import tfstate`). Nothing was imported.",
                collapsed.join(", ")
            );
        }
        Ok(())
    }

    /// Refuses an import that would add an address for an object a row already tracks at
    /// another one (`existing`: address, type, provider, attributes JSON of each managed row):
    /// the state moved it since those rows were imported (`count` added, a `moved` block). An
    /// import only adds rows, so the object would be tracked twice, and the next plan would
    /// destroy it as the orphan at its old address.
    pub(crate) fn refuse_moved(
        &self,
        existing: &[(String, String, String, String)],
    ) -> anyhow::Result<()> {
        let id_of = |attrs: &serde_json::Value| {
            Some(
                attrs
                    .get("id")?
                    .as_str()
                    .filter(|id| !id.is_empty())?
                    .to_string(),
            )
        };
        // `namespace/type[.alias]`: oxid stores `hashicorp/aws`, an imported state
        // `provider["registry.terraform.io/hashicorp/aws"]`, and either registry host.
        let provider = |stored: &str| {
            let p = provider_instance(stored).to_lowercase();
            let parts: Vec<&str> = p.split('/').collect();
            parts[parts.len().saturating_sub(2)..].join("/")
        };
        let held: std::collections::HashMap<(&str, String, String), &str> = existing
            .iter()
            .filter_map(|(address, ty, p, attrs)| {
                let id = id_of(&serde_json::from_str(attrs).ok()?)?;
                Some(((ty.as_str(), provider(p), id), address.as_str()))
            })
            .collect();
        let addresses: std::collections::HashSet<&str> =
            existing.iter().map(|(a, ..)| a.as_str()).collect();
        let mut pairs: Vec<String> = Vec::new();
        for (address, r, i) in self.instances().filter(|(_, r, _)| r.mode == "managed") {
            if addresses.contains(address.as_str()) {
                continue; // kept as it is: an import skips addresses it has
            }
            let Some(id) = id_of(&i.attributes) else {
                continue;
            };
            let key = (
                r.resource_type.as_str(),
                provider(i.provider_of(r)),
                id.clone(),
            );
            if let Some(old) = held.get(&key) {
                pairs.push(format!("{old} -> {address} ({} \"{id}\")", r.resource_type));
            }
        }
        pairs.sort();
        if !pairs.is_empty() {
            anyhow::bail!(
                "This state has objects the workspace holds at other addresses: {}. An import \
                 only adds rows, so each object would be tracked twice, and the next plan would \
                 destroy it at its old address. On a workspace that mirrors Terraform, `oxid \
                 sync` replaces the rows with this state; otherwise move them first (`oxid state \
                 mv OLD NEW`) or import into a new workspace. Nothing was imported.",
                pairs.join(", ")
            );
        }
        Ok(())
    }

    /// The addresses of the instances whose resource identity an import drops (oxid does not
    /// store it, so `state export` writes them without it).
    pub(crate) fn identity_addresses(&self) -> Vec<String> {
        (self.resources.iter())
            .flat_map(|r| {
                (r.instances.iter())
                    .filter(|i| i.identity.as_ref().is_some_and(|v| !v.is_null()))
                    .map(|i| r.address(i.index_key.as_ref()))
            })
            .collect()
    }

    /// The state's sensitive strings (marked attribute values, sensitive outputs): what an
    /// import into an encrypted workspace looks for in the values that are not marked.
    pub(crate) fn sensitive_strings(&self) -> Vec<String> {
        fn leaves(v: &serde_json::Value, out: &mut Vec<String>) {
            match v {
                serde_json::Value::String(s) => out.push(s.clone()),
                serde_json::Value::Array(a) => a.iter().for_each(|i| leaves(i, out)),
                serde_json::Value::Object(m) => m.values().for_each(|i| leaves(i, out)),
                _ => {}
            }
        }
        let mut out = Vec::new();
        for (_, _, i) in self.instances() {
            for m in i.marks() {
                let top = crate::cty::path::path_steps(&m).0;
                if top != "id" {
                    if let Some(v) = i.attributes.get(top) {
                        leaves(v, &mut out);
                    }
                }
            }
        }
        for o in self.outputs.values().filter(|o| o.sensitive == Some(true)) {
            leaves(&o.value, &mut out);
        }
        out
    }

    /// Every instance with its address and resource.
    /// The current objects (not the deposed ones), each with its address.
    pub(crate) fn instances(
        &self,
    ) -> impl Iterator<Item = (String, &TfStateResource, &TfInstance)> {
        self.resources.iter().flat_map(|r| {
            let current = r.instances.iter().filter(|i| i.deposed.is_none());
            let n = current.clone().count();
            current.enumerate().map(move |(idx, i)| {
                let key = i.index_key.clone().or_else(|| (n > 1).then(|| idx.into()));
                (r.address(key.as_ref()), r, i)
            })
        })
    }

    /// `self` with the workspace's journaled deposed objects back as deposed instances, as
    /// Terraform and OpenTofu keep them (exported state hands them over, still to destroy).
    pub(crate) fn with_deposed(mut self, ops: &[PendingOp]) -> anyhow::Result<Self> {
        use crate::config::address::Address;
        for op in ops {
            let Some(d) = DeposedObject::of(op) else {
                continue;
            };
            let a = Address::parse(&op.address)?;
            let module = (!a.module.is_empty()).then(|| a.module.clone());
            let at = self.resources.iter().position(|r| {
                r.module == module
                    && r.mode == a.mode.as_str()
                    && r.resource_type == a.type_
                    && r.name == a.name
            });
            let at = match at {
                Some(at) => at,
                None => {
                    self.resources.push(TfStateResource {
                        module,
                        mode: a.mode.as_str().to_string(),
                        resource_type: a.type_.clone(),
                        name: a.name.clone(),
                        provider: String::new(),
                        instances: Vec::new(),
                    });
                    self.resources.len() - 1
                }
            };
            self.resources[at].instances.push(TfInstance {
                index_key: a.key.map(instance_key),
                status: None,
                deposed: Some(d.key.clone()),
                provider: tfstate_provider(&d.provider_source),
                schema_version: d.schema_version.or(Some(0)),
                attributes: d.attributes.clone(),
                attributes_flat: None,
                sensitive_attributes: serde_json::json!([]),
                private: d.private.clone(),
                dependencies: Vec::new(),
                skip_destroy: false,
                identity: None,
            });
            settle_providers(&mut self.resources[at]).map_err(|e| {
                anyhow::anyhow!("Cannot export this state faithfully; nothing was written:\n  {e}")
            })?;
        }
        Ok(self)
    }

    /// Each object's `dependencies` from `deps` (by instance address); deposed objects keep none.
    pub(crate) fn with_dependencies(
        mut self,
        deps: &std::collections::HashMap<String, Vec<String>>,
    ) -> Self {
        for r in &mut self.resources {
            for i in 0..r.instances.len() {
                let address = r.address(r.instances[i].index_key.as_ref());
                if let (None, Some(d)) = (&r.instances[i].deposed, deps.get(&address)) {
                    r.instances[i].dependencies = d.clone();
                }
            }
        }
        self
    }

    /// The deposed objects (old objects of a create_before_destroy replacement Terraform or
    /// OpenTofu did not finish) as journal rows of action [`DEPOSED_ACTION`]: plan lists their
    /// destroy and apply destroys them, as OpenTofu does.
    pub(crate) fn deposed_ops(&self, workspace_id: &str, run_id: Option<&str>) -> Vec<PendingOp> {
        self.resources
            .iter()
            .flat_map(|r| {
                r.instances.iter().filter_map(move |i| {
                    let key = i.deposed.as_deref()?;
                    Some(PendingOp {
                        id: uuid::Uuid::new_v4().to_string(),
                        workspace_id: workspace_id.to_string(),
                        run_id: run_id.map(str::to_string),
                        address: r.address(i.index_key.as_ref()),
                        action: DEPOSED_ACTION.to_string(),
                        planned_json: Some(
                            DeposedObject {
                                key: key.to_string(),
                                resource_type: r.resource_type.clone(),
                                provider_source: i.provider_of(r).to_string(),
                                attributes: i.attributes.clone(),
                                private: i.private.clone(),
                                schema_version: i.schema_version,
                            }
                            .to_json(),
                        ),
                        created_at: chrono::Utc::now().to_rfc3339(),
                    })
                })
            })
            .collect()
    }

    /// [`Self::deposed_ops`] less those `known` (opened journal rows) already has, by address
    /// and deposed key: what an import adds.
    pub(crate) fn new_deposed_ops(
        &self,
        workspace_id: &str,
        run_id: Option<&str>,
        known: &[PendingOp],
    ) -> Vec<PendingOp> {
        let key = |op: &PendingOp| DeposedObject::of(op).map(|d| (op.address.clone(), d.key));
        let known: std::collections::HashSet<_> = known.iter().filter_map(key).collect();
        let mut ops = self.deposed_ops(workspace_id, run_id);
        ops.retain(|op| key(op).is_none_or(|k| !known.contains(&k)));
        ops
    }

    /// The Terraform state of a workspace's rows and root outputs, as Terraform writes it.
    /// Refuses, naming every row, what it cannot write faithfully: a row in a status other than
    /// created or tainted, without a provider or a recorded schema version, or whose address
    /// disagrees with its columns.
    /// Sensitive values are written in plain text (as in Terraform state); an output that
    /// could not be decrypted is refused. `sensitive_paths` holds, by address, the
    /// `sensitive_attributes` to write instead of the stored marks (Terraform saves only those
    /// the configuration gives); `sensitive_outputs` whether an output is sensitive, instead
    /// of the stored flag (which values showing a secret also set).
    pub(crate) fn export(
        workspace: &Workspace,
        resources: &[ResourceState],
        outputs: &[OutputValue],
        sensitive_paths: &std::collections::HashMap<String, Vec<serde_json::Value>>,
        sensitive_outputs: &std::collections::HashMap<String, bool>,
    ) -> anyhow::Result<Self> {
        use anyhow::Context;
        use base64::Engine;
        let mut grouped: std::collections::BTreeMap<_, Vec<TfInstance>> = Default::default();
        let mut problems = Vec::new();
        // The providers (`namespace/type`, lowercase) an imported row names on
        // registry.opentofu.org: a row oxid wrote in its short form (no host) is written there
        // too, so OpenTofu reads one provider. A row with a host keeps it.
        let opentofu: std::collections::HashSet<String> = (resources.iter())
            .filter_map(|r| {
                let instance = provider_instance(&r.provider_source);
                let source = crate::provider::manager::split_instance(&instance).0;
                let rest = source.strip_prefix(&format!("{OPENTOFU_PROVIDER_HOST}/"))?;
                Some(rest.to_ascii_lowercase())
            })
            .collect();
        for r in resources {
            let status = match r.status.as_str() {
                status::CREATED => None,
                status::TAINTED => Some(status::TAINTED.to_string()),
                other => {
                    problems.push(format!("{}: status `{other}`", r.address));
                    continue;
                }
            };
            let Some(mut provider) = tfstate_provider(&r.provider_source) else {
                problems.push(format!("{}: no provider recorded", r.address));
                continue;
            };
            if short_source(&r.provider_source).is_some_and(|s| opentofu.contains(&s)) {
                provider = provider.replacen(DEFAULT_PROVIDER_HOST, OPENTOFU_PROVIDER_HOST, 1);
            }
            let Some(schema_version) = r.schema_version else {
                problems.push(format!(
                    "{}: schema version not recorded (`oxid apply` records it)",
                    r.address
                ));
                continue;
            };
            // The address gives the key (`name["k"]` a for_each string, `name[0]` a count
            // number) and must agree with the row's module, mode, type and name.
            let parsed = crate::config::address::Address::parse(&r.address).ok();
            let Some(parsed) = parsed.filter(|a| {
                a.module == r.module_path
                    && a.mode.as_str() == r.resource_mode
                    && a.type_ == r.resource_type
                    && a.name == r.resource_name
            }) else {
                problems.push(format!(
                    "{}: the address does not match the row's module, mode, type and name",
                    r.address
                ));
                continue;
            };
            let index_key = parsed.key.map(instance_key);
            let mut attributes = serde_json::from_str(&r.attributes_json)
                .with_context(|| format!("{}: stored attributes are not JSON", r.address))?;
            // Dynamic values oxid keeps with their type, in Terraform's form.
            crate::cty::json::wrappers_as_cty(&mut attributes);
            let instance = TfInstance {
                index_key,
                status,
                deposed: None,
                attributes_flat: None,
                schema_version: Some(schema_version),
                // Where it is written: see `settle_providers`.
                provider: Some(provider),
                attributes,
                sensitive_attributes: match sensitive_paths.get(&r.address) {
                    Some(paths) => paths.clone().into(),
                    None => r
                        .sensitive_attrs
                        .iter()
                        .map(|m| mark_path(m, None, None))
                        .collect(),
                },
                private: (!r.private.is_empty())
                    .then(|| base64::engine::general_purpose::STANDARD.encode(&r.private)),
                dependencies: Vec::new(),
                skip_destroy: r.skip_destroy,
                identity: None,
            };
            let key = (
                r.module_path.clone(),
                r.resource_mode.clone(),
                r.resource_type.clone(),
                r.resource_name.clone(),
            );
            grouped.entry(key).or_default().push(instance);
        }
        let resources: Vec<TfStateResource> = grouped
            .into_iter()
            .map(|((module, mode, resource_type, name), instances)| {
                let mut r = TfStateResource {
                    module: (!module.is_empty()).then_some(module),
                    mode,
                    resource_type,
                    name,
                    provider: String::new(),
                    instances,
                };
                if let Err(e) = settle_providers(&mut r) {
                    problems.push(e);
                }
                r
            })
            .collect();
        if !problems.is_empty() {
            anyhow::bail!(
                "Cannot export this state faithfully; nothing was written:\n  {}",
                problems.join("\n  ")
            );
        }
        let mut tf_outputs = std::collections::BTreeMap::new();
        for o in outputs.iter().filter(|o| o.module_path.is_empty()) {
            if let Some(e) = &o.decrypt_error {
                anyhow::bail!("{e}; nothing was written");
            }
            let value = serde_json::from_str(&o.output_value)
                .unwrap_or_else(|_| serde_json::Value::String(o.output_value.clone()));
            // Terraform keeps no null outputs.
            if value.is_null() {
                continue;
            }
            let output = TfOutput {
                value_type: o
                    .output_type
                    .as_deref()
                    .and_then(|t| serde_json::from_str(t).ok())
                    .unwrap_or_else(|| cty_type(&value)),
                value,
                sensitive: sensitive_outputs
                    .get(&o.output_name)
                    .copied()
                    .unwrap_or(o.sensitive)
                    .then_some(true),
            };
            tf_outputs.insert(o.output_name.clone(), output);
        }
        Ok(TfState {
            version: Some(4),
            // The OpenTofu language version oxid implements (Terraform 1.5 reads it too).
            terraform_version: Some(crate::config::loader::OPENTOFU_LANGUAGE_VERSION.to_string()),
            // Above every serial the workspace held (an imported state keeps its own): a
            // push back over that state is accepted without `-force`.
            serial: Some(workspace.serial + 1),
            lineage: Some(workspace.lineage.clone()),
            outputs: tf_outputs,
            resources,
        })
    }
}

/// Debug builds only: `OXID_TEST_FAULT=fail-tfstate-row:<address>` fails the import or sync
/// write of that row (the regression tests' way to break one row in the middle).
pub(crate) fn fail_tfstate_row(address: &str) -> anyhow::Result<()> {
    if crate::executor::test_fault("fail-tfstate-row", address) {
        anyhow::bail!("{address}: injected state write failure");
    }
    Ok(())
}

/// Debug builds only: `OXID_TEST_FAULT=fail-move-row:<from address>` fails that row's move
/// (the regression tests' way to break a multi-row move in the middle).
pub(crate) fn fail_move_row(address: &str) -> anyhow::Result<()> {
    if crate::executor::test_fault("fail-move-row", address) {
        anyhow::bail!("{address}: injected state move failure");
    }
    Ok(())
}

/// What a move writes to the row at `to`: its module path, name and index key, from `to`.
pub(crate) fn move_target(to: &str) -> anyhow::Result<(String, String, Option<String>)> {
    let to = crate::config::address::Address::parse(to)?;
    Ok((to.module, to.name, to.key.map(|k| k.stored())))
}

impl TfStateResource {
    /// The address of this resource's instance with index key `key`, with its module path.
    pub fn address(&self, key: Option<&serde_json::Value>) -> String {
        let address = tfstate_address(&self.mode, &self.resource_type, &self.name, key);
        match self.module_path() {
            "" => address,
            module => format!("{module}.{address}"),
        }
    }

    /// The module instance path (`module.a[0]`), `""` at the root.
    pub fn module_path(&self) -> &str {
        self.module.as_deref().unwrap_or_default()
    }
}

impl TfInstance {
    /// Its provider: its own (a provider `for_each` instance), else its resource's.
    pub fn provider_of<'a>(&'a self, r: &'a TfStateResource) -> &'a str {
        self.provider.as_deref().unwrap_or(&r.provider)
    }

    /// The `status` of the row it is stored as.
    pub fn row_status(&self) -> &'static str {
        match self.status.as_deref() {
            Some("tainted") => status::TAINTED,
            _ => status::CREATED,
        }
    }

    pub fn private_bytes(&self) -> Option<Vec<u8>> {
        decode_tfstate_private(self.private.as_deref())
    }

    /// The saved marks of `sensitive_attributes`.
    pub fn marks(&self) -> Vec<String> {
        stored_marks(&self.sensitive_attributes, &self.attributes)
    }

    /// The attributes as `resource_history` stores them: masked by `marks`, as apply does.
    pub fn history(&self, marks: &[String]) -> anyhow::Result<String> {
        crate::executor::engine::history_attributes(&self.attributes, marks)
    }
}

#[cfg(test)]
mod tests {
    use super::mark_path;
    use serde_json::json;

    fn attr(name: &str) -> serde_json::Value {
        json!({"type": "get_attr", "value": name})
    }

    fn index(key: serde_json::Value) -> serde_json::Value {
        let ty = if key.is_string() { "string" } else { "number" };
        json!({"type": "index", "value": {"value": key, "type": ty}})
    }

    /// Marks follow the schema to Terraform's cty paths: blocks and objects by attribute,
    /// list blocks by element (a block written once is element 0), maps by key; a set ends
    /// the path at the set.
    #[test]
    fn mark_paths_follow_the_type_of_a_dynamic_value() {
        let schema = json!({"block": {"attributes": [{"name": "input", "type": "dynamic"}]}});
        let typed = |ty: serde_json::Value, v: serde_json::Value| json!({"input": {crate::cty::json::TYPED_KEY: [ty, v]}});
        let object = typed(json!(["object", {"p": "string"}]), json!({"p": "x"}));
        assert_eq!(
            mark_path(r#"input["p"]"#, Some(&schema), Some(&object)),
            json!([attr("input"), attr("p")])
        );
        let map = typed(json!(["map", "string"]), json!({"p": "x"}));
        assert_eq!(
            mark_path(r#"input["p"]"#, Some(&schema), Some(&map)),
            json!([attr("input"), index(json!("p"))])
        );
        let set = typed(json!(["set", "string"]), json!(["x"]));
        assert_eq!(
            mark_path("input[0]", Some(&schema), Some(&set)),
            json!([attr("input")])
        );
        // A row as PostgreSQL stores it.
        let jsonb =
            json!({"input": {crate::cty::json::JSONB_TYPED_KEY: [["map", "string"], {"p": "x"}]}});
        assert_eq!(
            mark_path(r#"input["p"]"#, Some(&schema), Some(&jsonb)),
            json!([attr("input"), index(json!("p"))])
        );
    }

    #[test]
    fn mark_paths_follow_the_schema() {
        let schema = json!({"block": {
            "attributes": [
                {"name": "tags", "type": ["map", "string"]},
                {"name": "obj", "type": ["object", {"a": "string"}]},
                {"name": "ids", "type": ["set", "string"]},
            ],
            "block_types": [
                {"type_name": "subject", "nesting": 2, "block": {
                    "attributes": [{"name": "cn", "type": "string"}]}},
                {"type_name": "one", "nesting": 1, "block": {
                    "attributes": [{"name": "x", "type": "string"}]}},
            ],
        }});
        let path = |m: &str| mark_path(m, Some(&schema), None);
        assert_eq!(
            path(r#"tags["k"]"#),
            json!([attr("tags"), index(json!("k"))])
        );
        assert_eq!(path(r#"obj["a"]"#), json!([attr("obj"), attr("a")]));
        // The element count not known: the whole block.
        assert_eq!(path(r#"subject["cn"]"#), json!([attr("subject")]));
        assert_eq!(
            path(r#"subject[1]["cn"]"#),
            json!([attr("subject"), index(json!(1)), attr("cn")])
        );
        assert_eq!(path(r#"one["x"]"#), json!([attr("one"), attr("x")]));
        assert_eq!(path(r#"ids["a"]"#), json!([attr("ids")]));
        assert_eq!(path("unknown[0]"), json!([attr("unknown")]));
        // A list block holding more than one element: a step without an index cannot say
        // which, so the path ends at the block.
        let two = json!({"subject": [{"cn": "a"}, {"cn": "b"}]});
        let one = json!({"subject": [{"cn": "a"}]});
        let with = |m: &str, a| mark_path(m, Some(&schema), Some(a));
        assert_eq!(with(r#"subject["cn"]"#, &two), json!([attr("subject")]));
        assert_eq!(
            with(r#"subject["cn"]"#, &one),
            json!([attr("subject"), index(json!(0)), attr("cn")])
        );
        assert_eq!(
            with(r#"subject[1]["cn"]"#, &two),
            json!([attr("subject"), index(json!(1)), attr("cn")])
        );
        // Without a schema, strings index maps and numbers lists.
        assert_eq!(
            mark_path(r#"t["k"][0]"#, None, None),
            json!([attr("t"), index(json!("k")), index(json!(0))])
        );
    }
}
