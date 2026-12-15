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
            module_path: String::new(),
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
}

pub mod run_status {
    pub const RUNNING: &str = "running";
    pub const SUCCEEDED: &str = "succeeded";
    pub const FAILED: &str = "failed";
    pub const CANCELLED: &str = "cancelled";
    /// Its process died without finishing it (found by a later run on the same host, or
    /// released with `oxid state unlock --run`).
    pub const CRASHED: &str = "crashed";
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

/// Which `pending_ops` rows a [`ChangeCommit`] removes.
#[derive(Debug, Clone, Copy)]
pub enum JournalClear<'a> {
    /// The operation whose outcome this saves (others at the address are other runs').
    Op(&'a str),
    /// Every row of the address (import, recover: the address is resolved).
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
}

#[derive(Debug, Clone)]
pub struct SyncResult {
    pub updated: usize,
    pub added: usize,
    pub removed: usize,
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

// ─── Terraform state files (import, sync) ───────────────────────────────────

#[derive(Debug, Deserialize)]
pub(crate) struct TfState {
    #[serde(default)]
    version: Option<u64>,
    #[serde(default)]
    pub resources: Vec<TfStateResource>,
    #[serde(default)]
    pub outputs: std::collections::HashMap<String, TfOutput>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct TfStateResource {
    /// The module instance (`module.a`, `module.a[0].module.b`); absent at the root.
    #[serde(default)]
    module: Option<String>,
    #[serde(default = "default_mode")]
    pub mode: String,
    #[serde(rename = "type")]
    pub resource_type: String,
    pub name: String,
    #[serde(default)]
    pub provider: String,
    #[serde(default)]
    pub instances: Vec<TfInstance>,
}

fn default_mode() -> String {
    "managed".to_string()
}

#[derive(Debug, Deserialize)]
pub(crate) struct TfInstance {
    #[serde(default)]
    pub index_key: Option<serde_json::Value>,
    /// Set on the old object of a create_before_destroy replacement Terraform did not finish.
    #[serde(default)]
    deposed: Option<String>,
    #[serde(default)]
    pub schema_version: Option<i32>,
    /// Base64 provider private data, as Terraform writes it.
    #[serde(default)]
    private: Option<String>,
    #[serde(default)]
    pub attributes: serde_json::Value,
    #[serde(default)]
    pub sensitive_attributes: serde_json::Value,
}

#[derive(Debug, Deserialize)]
pub(crate) struct TfOutput {
    pub value: serde_json::Value,
    pub sensitive: Option<bool>,
}

impl TfState {
    /// Parse a Terraform state file, refusing what oxid would import wrongly: a format other
    /// than version 4 (Terraform 0.12+; older ones hold no `resources`, so nothing would be
    /// imported), resources in modules (stored at root addresses, where copies of one name
    /// collapse into one row), and deposed objects (one would replace the current object).
    pub(crate) fn parse(state_json: &str) -> anyhow::Result<Self> {
        use anyhow::Context;
        let state: TfState =
            serde_json::from_str(state_json).context("Failed to parse .tfstate JSON")?;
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
        let mut in_modules: Vec<String> = state
            .resources
            .iter()
            .filter_map(|r| {
                let module = r.module.as_deref().filter(|m| !m.is_empty())?;
                Some(format!("{module}.{}", r.address(None)))
            })
            .collect();
        in_modules.sort();
        in_modules.dedup();
        if !in_modules.is_empty() {
            anyhow::bail!(
                "The state has resources in modules, which oxid does not support yet: {}. \
                 They would be stored at root addresses. Nothing was imported.",
                in_modules.join(", ")
            );
        }
        let deposed: Vec<String> = state
            .resources
            .iter()
            .flat_map(|r| {
                r.instances.iter().filter_map(move |i| {
                    let id = i.deposed.as_deref()?;
                    Some(format!(
                        "{} (deposed {id})",
                        r.address(i.index_key.as_ref())
                    ))
                })
            })
            .collect();
        if !deposed.is_empty() {
            anyhow::bail!(
                "The state has deposed objects, the old objects of a create_before_destroy \
                 replacement Terraform did not finish: {}. Finish it with `terraform apply` \
                 first, then try again. Nothing was imported.",
                deposed.join(", ")
            );
        }
        Ok(state)
    }

    /// Every instance with its address and resource.
    pub(crate) fn instances(
        &self,
    ) -> impl Iterator<Item = (String, &TfStateResource, &TfInstance)> {
        self.resources.iter().flat_map(|r| {
            r.instances.iter().enumerate().map(move |(idx, i)| {
                let key = i
                    .index_key
                    .clone()
                    .or_else(|| (r.instances.len() > 1).then(|| idx.into()));
                (r.address(key.as_ref()), r, i)
            })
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

impl TfStateResource {
    /// The address of this resource's instance with index key `key`.
    pub fn address(&self, key: Option<&serde_json::Value>) -> String {
        tfstate_address(&self.mode, &self.resource_type, &self.name, key)
    }
}

impl TfInstance {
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
